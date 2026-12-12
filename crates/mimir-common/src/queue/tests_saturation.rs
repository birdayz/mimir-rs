//! Saturation and multi-dimensional queue scenarios.
//! Ported from github.com/grafana/mimir/pkg/queue/multi_queuing_algorithm_tree_queue_benchmark_test.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rand::Rng;

use crate::queue::consumer_connections::{ConsumerContext, ConsumerWorkerDequeueRequest};
use crate::queue::queue::Queue;
use crate::queue::tenant_consumer_shards::TenantConsumerShards;
use crate::queue::tree::{
    ConsumerWorkerQueuePriorityAlgo, MultiAlgorithmTreeQueue, RoundRobinState,
    TenantConsumerQueuingAlgorithm, Tree,
};
use crate::queue::{first_tenant, ConsumerWorkerConn, ReservationKey};
use crate::services::{self, ServiceContext};

use super::{
    TestItem, INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION, INGESTER_QUEUE_DIMENSION,
    STORE_GATEWAY_QUEUE_DIMENSION,
};

const CONSUMER_FORGET_DELAY: Duration = Duration::ZERO;
const MAX_OUTSTANDING_PER_TENANT: usize = 1_000_000;
const SLOW_CONSUMER_QUEUE_DIMENSION: &str = STORE_GATEWAY_QUEUE_DIMENSION;

fn service_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

fn test_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn new_queue(max_outstanding: usize) -> Queue {
    Queue::new(
        max_outstanding,
        CONSUMER_FORGET_DELAY,
        super::test_gauge_vec("test_queue_length"),
        None,
        super::test_counter_vec("test_discarded_requests"),
        super::test_histogram("test_enqueue_duration"),
        None,
    )
    .unwrap()
}

fn start_queue(queue: &Queue) {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = service_runtime();
        runtime
            .block_on(services::start_and_await_running(
                ServiceContext::background(),
                &queue,
            ))
            .unwrap();
        std::mem::forget(runtime);
    })
    .join()
    .unwrap();
}

fn stop_queue(queue: &Queue) {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = test_runtime();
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

fn register_consumer(queue: &Queue, conn: ConsumerWorkerConn) -> ConsumerWorkerConn {
    let queue = queue.clone();
    std::thread::spawn(move || {
        let runtime = test_runtime();
        let conn = runtime
            .block_on(queue.await_register_consumer_worker_conn(conn))
            .unwrap();
        std::mem::forget(runtime);
        conn
    })
    .join()
    .unwrap()
}

#[derive(Debug, Clone, Default)]
struct DimensionReport {
    dimension_name: String,
    mean_seconds_in_queue: f64,
    std_dev_seconds_in_queue: f64,
}

#[derive(Debug, Default)]
struct QueueDurationReport {
    query_component_reports: Vec<DimensionReport>,
    tenant_id_reports: Vec<DimensionReport>,
}

impl QueueDurationReport {
    fn query_component_report_string(&self) -> String {
        format!(
            "seconds in queue: {:?}",
            self.query_component_reports
                .iter()
                .map(|report| format!(
                    "{}: mean: {:.4} stddev: {:.2}",
                    report.dimension_name,
                    report.mean_seconds_in_queue,
                    report.std_dev_seconds_in_queue
                ))
                .collect::<Vec<_>>()
        )
    }

    fn tenant_id_report_string(&self) -> String {
        format!(
            "seconds in queue:{:?}",
            self.tenant_id_reports
                .iter()
                .map(|report| format!(
                    "{}: mean: {:.4} stddev: {:.2}",
                    report.dimension_name,
                    report.mean_seconds_in_queue,
                    report.std_dev_seconds_in_queue
                ))
                .collect::<Vec<_>>()
        )
    }
}

#[derive(Debug, Default)]
struct QueueDurationObservations {
    tenant_id_observations: std::sync::Mutex<HashMap<String, Vec<f64>>>,
    query_component_observations: std::sync::Mutex<HashMap<String, Vec<f64>>>,
}

impl QueueDurationObservations {
    fn observe(&self, tenant_id: &str, query_component: &str, queue_duration: f64) {
        let mut query_components = self.query_component_observations.lock().unwrap();
        query_components
            .entry(query_component.to_string())
            .or_default()
            .push(queue_duration);
        if query_component != SLOW_CONSUMER_QUEUE_DIMENSION {
            let mut tenants = self.tenant_id_observations.lock().unwrap();
            tenants
                .entry(tenant_id.to_string())
                .or_default()
                .push(queue_duration);
        }
    }

    fn report(&self) -> QueueDurationReport {
        let query_components = self.query_component_observations.lock().unwrap();
        let tenants = self.tenant_id_observations.lock().unwrap();
        let mut query_component_names: Vec<_> = query_components.keys().cloned().collect();
        query_component_names.sort();
        let mut tenant_ids: Vec<_> = tenants.keys().cloned().collect();
        tenant_ids.sort();
        QueueDurationReport {
            query_component_reports: query_component_names
                .into_iter()
                .map(|name| {
                    let values = &query_components[&name];
                    let mean = mean(values);
                    DimensionReport {
                        dimension_name: name,
                        mean_seconds_in_queue: mean,
                        std_dev_seconds_in_queue: stddev(values, mean),
                    }
                })
                .collect(),
            tenant_id_reports: tenant_ids
                .into_iter()
                .map(|name| {
                    let values = &tenants[&name];
                    let mean = mean(values);
                    DimensionReport {
                        dimension_name: format!("tenant-{name}"),
                        mean_seconds_in_queue: mean,
                        std_dev_seconds_in_queue: stddev(values, mean),
                    }
                })
                .collect(),
        }
    }
}

fn mean(values: &[f64]) -> f64 {
    values.iter().sum::<f64>() / values.len() as f64
}

fn stddev(values: &[f64], mean: f64) -> f64 {
    (values
        .iter()
        .map(|value| (value - mean) * (value - mean))
        .sum::<f64>()
        / values.len() as f64)
        .sqrt()
}

fn weighted_dimension(weights: &HashMap<String, f64>, rng: &mut impl Rng) -> String {
    let total = (weights.values().sum::<f64>() * 10.0).round() / 10.0;
    assert_eq!(1.0, total, "dimension weights must sum to 1.0");
    let value = rng.gen::<f64>();
    let mut sum = 0.0;
    for (dimension, weight) in weights {
        sum += weight;
        if value < sum {
            return dimension.clone();
        }
    }
    panic!("no dimension selected");
}

fn queue_actor_iteration_count(total_iters: usize, num_actors: usize, actor_idx: usize) -> usize {
    let actor_iters = total_iters / num_actors;
    let remainder = total_iters % num_actors;
    if remainder != 0 && actor_idx < remainder {
        actor_iters + 1
    } else {
        actor_iters
    }
}

fn spawn_producers(
    queue: Queue,
    max_consumers: i64,
    total_requests: usize,
    num_producers: usize,
    num_tenants: usize,
    weights: Arc<HashMap<String, HashMap<String, f64>>>,
) -> (Arc<std::sync::Barrier>, Vec<std::thread::JoinHandle<()>>) {
    let barrier = Arc::new(std::sync::Barrier::new(num_producers + 1));
    let mut handles = Vec::new();
    for producer_index in 0..num_producers {
        let queue = queue.clone();
        let barrier = barrier.clone();
        let weights = weights.clone();
        handles.push(std::thread::spawn(move || {
            let mut rng = rand::thread_rng();
            let iterations =
                queue_actor_iteration_count(total_requests, num_producers, producer_index);
            let mut tenant_index = producer_index % num_tenants;
            barrier.wait();
            for _ in 0..iterations {
                let tenant_id = tenant_index.to_string();
                let dimension = weighted_dimension(&weights[&tenant_id], &mut rng);
                let item = TestItem::new(tenant_id.clone(), vec![dimension.clone()]);
                loop {
                    match queue.submit_item_to_enqueue(
                        tenant_id.clone(),
                        Box::new(item.clone()),
                        dimension.clone(),
                        max_consumers,
                        None,
                    ) {
                        Ok(()) => break,
                        Err(error) if error.is_too_many_requests() => std::thread::yield_now(),
                        Err(error) => panic!("producer failed: {error}"),
                    }
                }
                tenant_index = (tenant_index + 1) % num_tenants;
            }
        }));
    }
    (barrier, handles)
}

#[allow(clippy::too_many_arguments)]
fn spawn_consumers(
    queue: Queue,
    total_requests: usize,
    num_consumers: usize,
    workers_per_consumer: usize,
    consumer_ctx: ConsumerContext,
    observations: Option<Arc<QueueDurationObservations>>,
    slow_latency: Duration,
    normal_latency: Duration,
) -> (
    Arc<std::sync::Barrier>,
    Arc<AtomicUsize>,
    Vec<std::thread::JoinHandle<()>>,
) {
    let barrier = Arc::new(std::sync::Barrier::new(
        num_consumers * workers_per_consumer + 1,
    ));
    let consumed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for consumer_index in 0..num_consumers {
        for _ in 0..workers_per_consumer {
            let queue = queue.clone();
            let barrier = barrier.clone();
            let consumed = consumed.clone();
            let consumer_ctx = consumer_ctx.clone();
            let observations = observations.clone();
            handles.push(std::thread::spawn(move || {
                let runtime = test_runtime();
                let conn = ConsumerWorkerConn::new_unregistered(
                    consumer_ctx,
                    format!("consumer-{consumer_index}"),
                );
                let conn = runtime
                    .block_on(queue.await_register_consumer_worker_conn(conn))
                    .unwrap();
                let mut index = first_tenant();
                barrier.wait();
                loop {
                    let (item, next, result) = runtime.block_on(queue.await_item_for_consumer(
                        ConsumerWorkerDequeueRequest::new(conn.clone(), index),
                    ));
                    let Some(item) = item else {
                        break;
                    };
                    if result.is_err() {
                        break;
                    }
                    index = next;
                    let item = *item.downcast::<TestItem>().unwrap();
                    let mut query_component = item.expected_query_component_name();
                    if query_component == INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION {
                        query_component = STORE_GATEWAY_QUEUE_DIMENSION.to_string();
                    }
                    if let Some(observations) = &observations {
                        let duration = item
                            .enqueue_time
                            .elapsed()
                            .unwrap_or_default()
                            .as_secs_f64();
                        observations.observe(&item.user_id, &query_component, duration);
                    }
                    if query_component == SLOW_CONSUMER_QUEUE_DIMENSION {
                        std::thread::sleep(slow_latency);
                    } else {
                        std::thread::sleep(normal_latency);
                    }
                    consumed.fetch_add(1, Ordering::AcqRel);
                    if consumed.load(Ordering::Acquire) >= total_requests {
                        break;
                    }
                }
            }));
        }
    }
    (barrier, consumed, handles)
}

fn wait_consumed(consumed: &AtomicUsize, total: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while consumed.load(Ordering::Acquire) < total {
        assert!(
            std::time::Instant::now() < deadline,
            "consumers did not drain every item"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

// Upstream: pkg/queue/multi_queuing_algorithm_tree_queue_benchmark_test.go::TestMultiDimensionalQueueAlgorithmSlowConsumerEffects
#[test]
fn TestMultiDimensionalQueueAlgorithmSlowConsumerEffects() {
    let scenarios = [
        (
            "1 tenant, 10pct slow queries",
            vec![("0", 0.90, 0.05, 0.05)],
        ),
        (
            "1 tenant, 25pct slow queries",
            vec![("0", 0.75, 0.125, 0.125)],
        ),
        (
            "1 tenant, 50pct slow queries",
            vec![("0", 0.50, 0.25, 0.25)],
        ),
        (
            "1 tenant, 75pct slow queries",
            vec![("0", 0.25, 0.375, 0.375)],
        ),
        (
            "1 tenant, 90pct slow queries",
            vec![("0", 0.10, 0.45, 0.45)],
        ),
        (
            "2 tenants, first with 10pct slow queries, second with 90pct slow queries",
            vec![("0", 0.90, 0.05, 0.05), ("1", 0.10, 0.45, 0.45)],
        ),
        (
            "2 tenants, first with 25pct slow queries, second with 75pct slow queries",
            vec![("0", 0.75, 0.125, 0.125), ("1", 0.25, 0.375, 0.375)],
        ),
        (
            "2 tenants, first with 50pct slow queries, second with 50pct slow queries",
            vec![("0", 0.50, 0.25, 0.25), ("1", 0.50, 0.25, 0.25)],
        ),
    ];

    let total_requests = 1000;
    let num_producers = 10;
    let num_consumers = 8;
    let num_workers_per_consumer = 12;
    let normal_latency = Duration::from_millis(1);
    let slow_latency = Duration::from_millis(100);
    let max_consumers_per_tenant = (num_consumers - 1) as i64;

    let mut test_case_names = Vec::new();
    let mut reports = HashMap::new();

    for (scenario_name, tenant_weights) in scenarios {
        let mut weights = HashMap::new();
        for (tenant, ingester, store_gateway, both) in tenant_weights {
            weights.insert(
                tenant.to_string(),
                HashMap::from([
                    (INGESTER_QUEUE_DIMENSION.to_string(), ingester),
                    (STORE_GATEWAY_QUEUE_DIMENSION.to_string(), store_gateway),
                    (INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION.to_string(), both),
                ]),
            );
        }
        let weights = Arc::new(weights);
        let num_tenants = weights.len();

        let tqa_flipped = Arc::new(TenantConsumerQueuingAlgorithm::new());
        let tqa_prioritized = Arc::new(TenantConsumerQueuingAlgorithm::new());
        let tree_scenarios = [
            (
                "query component round-robin -> tenant-consumer tree",
                MultiAlgorithmTreeQueue::new(vec![
                    Arc::new(RoundRobinState::new()),
                    tqa_flipped.clone(),
                ])
                .unwrap(),
                tqa_flipped,
            ),
            (
                "worker-queue prioritization -> tenant-consumer tree",
                MultiAlgorithmTreeQueue::new(vec![
                    Arc::new(ConsumerWorkerQueuePriorityAlgo::new()),
                    tqa_prioritized.clone(),
                ])
                .unwrap(),
                tqa_prioritized,
            ),
        ];

        for (tree_name, tree, tqa) in tree_scenarios {
            let test_case_name = format!("tree: {tree_name}, {scenario_name}");
            let observations = Arc::new(QueueDurationObservations::default());

            let queue = new_queue(MAX_OUTSTANDING_PER_TENANT);
            {
                let mut state = queue.state_for_test();
                state.queue_broker.tree = tree;
                state.queue_broker.tenant_consumer_assignments = TenantConsumerShards {
                    consumer_ids_sorted: Vec::new(),
                    tenants_by_id: HashMap::new(),
                    queuing_algorithm: tqa.clone(),
                };
                state.queue_broker.tenant_consumer_algorithm = tqa.clone();
            }
            start_queue(&queue);

            let (producer_barrier, producers) = spawn_producers(
                queue.clone(),
                max_consumers_per_tenant,
                total_requests,
                num_producers,
                num_tenants,
                weights.clone(),
            );
            let consumer_ctx = ConsumerContext::background();
            let (consumer_barrier, consumed, consumers) = spawn_consumers(
                queue.clone(),
                total_requests,
                num_consumers,
                num_workers_per_consumer,
                consumer_ctx.clone(),
                Some(observations.clone()),
                slow_latency,
                normal_latency,
            );

            producer_barrier.wait();
            for producer in producers {
                producer.join().unwrap();
            }
            consumer_barrier.wait();
            wait_consumed(&consumed, total_requests);
            consumer_ctx.cancel();
            for consumer in consumers {
                consumer.join().unwrap();
            }

            let report = observations.report();
            test_case_names.push(test_case_name.clone());
            reports.insert(test_case_name.clone(), report);
            stop_queue(&queue);
            assert!(!tqa.current_consumer().is_empty());
            let (path, value) = queue.state_for_test().queue_broker.tree.dequeue(None);
            assert!(path.is_empty());
            assert!(value.is_none());
        }
    }

    for test_case_name in &test_case_names {
        let report = &reports[test_case_name];
        eprintln!(
            "{test_case_name}: {}",
            report.query_component_report_string()
        );
        eprintln!("{test_case_name}: {}", report.tenant_id_report_string());
    }
}

#[derive(Debug, Clone, Copy)]
struct ParentItem {
    parent: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct AdmissionResult {
    completed: usize,
    poisoned: usize,
    rejected: usize,
}

fn run_parent_admission(reserved: bool) -> AdmissionResult {
    const MAX_TENANT_QUEUE_SIZE: usize = 70;
    const SUB_REQUESTS_PER_PARENT: usize = 16;
    const TOTAL_PARENTS: usize = 1000 / SUB_REQUESTS_PER_PARENT;
    const CONSUMERS: usize = 4;
    const SERVICE_TIME: Duration = Duration::from_millis(10);
    const ARRIVAL_INTERVAL: Duration = Duration::from_millis(20);

    let queue = new_queue(MAX_TENANT_QUEUE_SIZE);
    start_queue(&queue);
    let accepted = Arc::new(AtomicUsize::new(0));
    let drained = Arc::new(AtomicUsize::new(0));
    let poisoned = Arc::new(std::sync::Mutex::new(HashMap::<usize, bool>::new()));
    let consumer_ctx = ConsumerContext::background();
    let mut consumers = Vec::new();
    for consumer_index in 0..CONSUMERS {
        let queue = queue.clone();
        let conn = ConsumerWorkerConn::new_unregistered(
            consumer_ctx.clone(),
            format!("consumer-{consumer_index}"),
        );
        let conn = register_consumer(&queue, conn);
        let accepted = accepted.clone();
        let drained = drained.clone();
        let poisoned = poisoned.clone();
        consumers.push(std::thread::spawn(move || {
            let runtime = test_runtime();
            let mut index = first_tenant();
            loop {
                let (item, next, result) = runtime.block_on(queue.await_item_for_consumer(
                    ConsumerWorkerDequeueRequest::new(conn.clone(), index),
                ));
                if result.is_err() {
                    break;
                }
                index = next;
                let parent = item.unwrap().downcast::<ParentItem>().unwrap().parent;
                let cancelled = *poisoned.lock().unwrap().get(&parent).unwrap_or(&false);
                if !cancelled {
                    std::thread::sleep(SERVICE_TIME);
                }
                drained.fetch_add(1, Ordering::AcqRel);
            }
            let _ = accepted;
        }));
    }

    let mut result = AdmissionResult::default();
    for parent in 0..TOTAL_PARENTS {
        let mut admitted = 0;
        if reserved {
            let key = ReservationKey {
                owner: "frontend".into(),
                id: format!("parent-{parent}"),
            };
            match queue.submit_open_reservation(
                key.clone(),
                "tenant-a",
                "",
                SUB_REQUESTS_PER_PARENT,
                SystemTime::now(),
            ) {
                Ok(()) => {
                    for _ in 0..SUB_REQUESTS_PER_PARENT {
                        queue
                            .submit_item_into_reservation(
                                key.clone(),
                                "tenant-a",
                                Box::new(ParentItem { parent }),
                                "",
                                0,
                                SystemTime::now(),
                                Some(Box::new(|_| {})),
                            )
                            .unwrap();
                    }
                    queue.submit_complete_reservation(key).unwrap();
                    admitted = SUB_REQUESTS_PER_PARENT;
                }
                Err(error) => assert!(error.is_too_many_requests(), "{error:?}"),
            }
        } else {
            for _ in 0..SUB_REQUESTS_PER_PARENT {
                match queue.submit_item_to_enqueue(
                    "tenant-a",
                    Box::new(ParentItem { parent }),
                    "",
                    0,
                    Some(Box::new(|| {})),
                ) {
                    Ok(()) => admitted += 1,
                    Err(error) => {
                        assert!(error.is_too_many_requests(), "{error:?}");
                        if admitted > 0 {
                            poisoned.lock().unwrap().insert(parent, true);
                        }
                        break;
                    }
                }
            }
        }

        accepted.fetch_add(admitted, Ordering::AcqRel);
        match admitted {
            SUB_REQUESTS_PER_PARENT => result.completed += 1,
            0 => result.rejected += 1,
            _ => result.poisoned += 1,
        }
        std::thread::sleep(ARRIVAL_INTERVAL);
    }

    let accepted_count = accepted.load(Ordering::Acquire);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while drained.load(Ordering::Acquire) != accepted_count {
        assert!(
            std::time::Instant::now() < deadline,
            "consumers did not drain admitted items"
        );
        std::thread::sleep(SERVICE_TIME);
    }
    consumer_ctx.cancel();
    for consumer in consumers {
        consumer.join().unwrap();
    }
    stop_queue(&queue);
    result
}

// Upstream: pkg/queue/multi_queuing_algorithm_tree_queue_benchmark_test.go::TestReservationAdmission_ParentQueryCompletionUnderSaturation
#[test]
fn TestReservationAdmission_ParentQueryCompletionUnderSaturation() {
    const TOTAL_PARENTS: usize = 1000 / 16;
    let per_sub_request = run_parent_admission(false);
    assert_eq!(
        TOTAL_PARENTS,
        per_sub_request.completed + per_sub_request.poisoned + per_sub_request.rejected
    );
    assert!(
        per_sub_request.poisoned > 0,
        "expected poisoned parents once the queue saturates"
    );

    let reservation = run_parent_admission(true);
    assert_eq!(TOTAL_PARENTS, reservation.completed + reservation.rejected);
    assert!(
        reservation.rejected > 0,
        "expected the queue to saturate, for a fair comparison"
    );
    assert!(
        reservation.completed > per_sub_request.completed,
        "reservation-based admission must complete more parents"
    );
}
