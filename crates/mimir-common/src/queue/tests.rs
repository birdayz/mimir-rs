//! Parent queue tests.
//! Ported from github.com/grafana/mimir/pkg/queue/*_test.go

#![allow(non_snake_case)]

use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use prometheus::core::Collector;
use prometheus::{CounterVec, GaugeVec, Histogram, Opts};

use crate::queue::consumer_connections::{ConsumerConnections, ConsumerContext};
use crate::queue::max_queue_length::MaxQueueLengthGauge;
use crate::queue::tenant_consumer_shards::{GoRand, QueueTenant, TenantConsumerShards};
use crate::queue::tree::TenantConsumerQueuingAlgorithm;
use crate::queue::{ConsumerWorkerConn, Queue, QueueBroker};

pub(crate) const UNKNOWN_DIMENSION: &str = crate::queue::queue_broker::UNKNOWN_DIMENSION;
pub(crate) const INGESTER_QUEUE_DIMENSION: &str = "ingester";
pub(crate) const STORE_GATEWAY_QUEUE_DIMENSION: &str = "store-gateway";
pub(crate) const INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION: &str = "ingester-and-store-gateway";

#[derive(Debug, Clone)]
pub(crate) struct TestItem {
    pub(crate) user_id: String,
    pub(crate) url: String,
    pub(crate) enqueue_time: SystemTime,
    pub(crate) additional_queue_dimensions: Vec<String>,
}

impl TestItem {
    pub(crate) fn new(
        tenant_id: impl Into<String>,
        additional_queue_dimensions: Vec<String>,
    ) -> Self {
        let tenant_id = tenant_id.into();
        Self {
            user_id: tenant_id,
            url: "/prometheus/api/v1/query_range?query=rate%28go_goroutines%5B10m%5D%29"
                .to_string(),
            enqueue_time: SystemTime::now(),
            additional_queue_dimensions,
        }
    }

    pub(crate) fn simple(
        tenant_id: impl Into<String>,
        additional_queue_dimensions: Vec<String>,
    ) -> Self {
        Self {
            user_id: tenant_id.into(),
            url: "/hello".to_string(),
            enqueue_time: SystemTime::now(),
            additional_queue_dimensions,
        }
    }

    pub(crate) fn expected_query_component_name(&self) -> String {
        self.additional_queue_dimensions
            .first()
            .cloned()
            .unwrap_or_else(|| UNKNOWN_DIMENSION.to_string())
    }
}

pub(crate) fn queue_dimensions() -> Vec<String> {
    vec![
        INGESTER_QUEUE_DIMENSION.to_string(),
        STORE_GATEWAY_QUEUE_DIMENSION.to_string(),
        INGESTER_AND_STORE_GATEWAY_QUEUE_DIMENSION.to_string(),
        UNKNOWN_DIMENSION.to_string(),
    ]
}

pub(crate) fn rand_additional_queue_dimension() -> Vec<String> {
    let options = queue_dimensions();
    let index = rand::random::<usize>() % (options.len() + 1);
    if index == options.len() {
        Vec::new()
    } else {
        vec![options[index].clone()]
    }
}

pub(crate) fn new_queue_broker(
    max_tenant_queue_size: usize,
    forget_delay: Duration,
) -> QueueBroker {
    QueueBroker::new(max_tenant_queue_size, forget_delay)
}

pub(crate) fn test_gauge_vec(name: &str) -> GaugeVec {
    GaugeVec::new(Opts::new(name, "test metric"), &["user"]).unwrap()
}

pub(crate) fn test_counter_vec(name: &str) -> CounterVec {
    CounterVec::new(Opts::new(name, "test metric"), &["user"]).unwrap()
}

pub(crate) fn test_histogram(name: &str) -> Histogram {
    Histogram::with_opts(prometheus::HistogramOpts::new(name, "test metric")).unwrap()
}

pub(crate) fn new_unstarted_queue(max_outstanding_per_tenant: usize) -> Queue {
    Queue::new(
        max_outstanding_per_tenant,
        Duration::ZERO,
        test_gauge_vec("test_queue_length"),
        None,
        test_counter_vec("test_discarded_requests"),
        test_histogram("test_enqueue_duration"),
        None,
    )
    .unwrap()
}

pub(crate) fn collect_gauge(gauge: &dyn Collector) -> Vec<(String, f64)> {
    let mut result = Vec::new();
    for family in gauge.collect() {
        for metric in family.get_metric() {
            let tenant = metric
                .get_label()
                .iter()
                .find(|label| label.get_name() == "user")
                .map(|label| label.get_value().to_string())
                .unwrap_or_default();
            result.push((tenant, metric.get_gauge().get_value()));
        }
    }
    result.sort_by(|left, right| left.0.cmp(&right.0));
    result
}

pub(crate) fn histogram_count(histogram: &Histogram) -> u64 {
    let mut count = 0;
    for family in histogram.collect() {
        for metric in family.get_metric() {
            count += metric.get_histogram().get_sample_count();
        }
    }
    count
}

pub(crate) fn panic_payload_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        String::new()
    }
}

#[path = "tests_broker.rs"]
mod tests_broker;
#[path = "tests_queue.rs"]
mod tests_queue;
#[path = "tests_reservation.rs"]
mod tests_reservation;
#[path = "tests_saturation.rs"]
mod tests_saturation;

// Upstream: pkg/queue/consumer_connections_test.go::Test_ConsumerConnections
#[test]
fn Test_ConsumerConnections() {
    let mut consumer_conns = ConsumerConnections::new(Duration::ZERO);

    let mut consumer1_conn1 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1");
    consumer_conns.add_consumer_worker_conn(&mut consumer1_conn1);
    assert_eq!(0, consumer1_conn1.worker_id);
    let mut consumer1_conn2 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1");
    consumer_conns.add_consumer_worker_conn(&mut consumer1_conn2);
    assert_eq!(1, consumer1_conn2.worker_id);
    let mut consumer1_conn3 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1");
    consumer_conns.add_consumer_worker_conn(&mut consumer1_conn3);
    assert_eq!(2, consumer1_conn3.worker_id);

    let mut consumer2_conn1 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2");
    consumer_conns.add_consumer_worker_conn(&mut consumer2_conn1);
    assert_eq!(0, consumer2_conn1.worker_id);
    let mut consumer2_conn2 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2");
    consumer_conns.add_consumer_worker_conn(&mut consumer2_conn2);
    assert_eq!(1, consumer2_conn2.worker_id);
    let mut consumer2_conn3 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-2");
    consumer_conns.add_consumer_worker_conn(&mut consumer2_conn3);
    assert_eq!(2, consumer2_conn3.worker_id);

    consumer_conns.remove_consumer_worker_conn(&mut consumer1_conn2, Instant::now());
    assert!(!consumer1_conn2.is_registered());
    consumer_conns.remove_consumer_worker_conn(&mut consumer1_conn1, Instant::now());
    assert!(!consumer1_conn1.is_registered());
    assert_eq!(2, consumer1_conn3.worker_id);

    let mut consumer1_conn4 =
        ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "consumer-1");
    consumer_conns.add_consumer_worker_conn(&mut consumer1_conn4);
    assert_eq!(0, consumer1_conn4.worker_id);

    consumer_conns.add_consumer_worker_conn(&mut consumer1_conn1);
    assert_eq!(1, consumer1_conn1.worker_id);
}

// Upstream: pkg/queue/consumer_connections_test.go::Test_ConsumerConnectionsPanics
#[test]
fn Test_ConsumerConnectionsPanics() {
    let mut consumer_conns = ConsumerConnections::new(Duration::from_secs(10));
    let mut consumer_conn = ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "");

    let payload = catch_unwind(AssertUnwindSafe(|| {
        consumer_conns.remove_consumer_worker_conn(&mut consumer_conn, Instant::now());
    }))
    .unwrap_err();
    assert_eq!(
        "unexpected number of connections for consumer",
        panic_payload_message(payload)
    );

    consumer_conns.add_consumer_worker_conn(&mut consumer_conn);

    let payload = catch_unwind(AssertUnwindSafe(|| {
        consumer_conns.add_consumer_worker_conn(&mut consumer_conn);
    }))
    .unwrap_err();
    assert_eq!(
        "received request to register a consumer-worker which was already registered",
        panic_payload_message(payload)
    );

    let payload = catch_unwind(AssertUnwindSafe(|| {
        let mut unregistered =
            ConsumerWorkerConn::new_unregistered(ConsumerContext::background(), "");
        consumer_conns.remove_consumer_worker_conn(&mut unregistered, Instant::now());
    }))
    .unwrap_err();
    assert_eq!(
        "received request to deregister a consumer-worker which was not already registered",
        panic_payload_message(payload)
    );
}

const MAX_QUEUE_LENGTH_METRIC_NAME: &str = "cortex_query_scheduler_max_queue_length";
const MAX_QUEUE_LENGTH_METRIC_HELP: &str = "Maximum number of queries observed in a tenant's queue since the last metric collection (reset on each scrape). Captures the true peak queue depth between scrapes.";

fn new_test_max_queue_length_gauge() -> MaxQueueLengthGauge {
    MaxQueueLengthGauge::new(
        MAX_QUEUE_LENGTH_METRIC_NAME,
        MAX_QUEUE_LENGTH_METRIC_HELP,
        HashMap::new(),
    )
}

fn require_max_queue_length(gauge: &MaxQueueLengthGauge, expected: &[(&str, f64)]) {
    let actual = collect_gauge(gauge);
    let expected: Vec<(String, f64)> = expected
        .iter()
        .map(|(tenant, value)| ((*tenant).to_string(), *value))
        .collect();
    assert_eq!(expected, actual);
}

// Upstream: pkg/queue/max_queue_length_test.go::TestMaxQueueLengthGauge_TracksPeak
#[test]
fn TestMaxQueueLengthGauge_TracksPeak() {
    let gauge = new_test_max_queue_length_gauge();
    gauge.inc("a");
    gauge.inc("a");
    gauge.inc("a");
    require_max_queue_length(&gauge, &[("a", 3.0)]);
}

// Upstream: pkg/queue/max_queue_length_test.go::TestMaxQueueLengthGauge_PeakIsIntraWindowMaxNotEndValue
#[test]
fn TestMaxQueueLengthGauge_PeakIsIntraWindowMaxNotEndValue() {
    let gauge = new_test_max_queue_length_gauge();
    gauge.inc("a");
    gauge.inc("a");
    gauge.inc("a");
    gauge.dec("a");
    gauge.dec("a");
    gauge.inc("a");
    require_max_queue_length(&gauge, &[("a", 3.0)]);
}

// Upstream: pkg/queue/max_queue_length_test.go::TestMaxQueueLengthGauge_ResetsToStandingDepth
#[test]
fn TestMaxQueueLengthGauge_ResetsToStandingDepth() {
    let gauge = new_test_max_queue_length_gauge();
    gauge.inc("a");
    gauge.inc("a");
    gauge.inc("a");
    require_max_queue_length(&gauge, &[("a", 3.0)]);

    gauge.dec("a");
    gauge.dec("a");
    require_max_queue_length(&gauge, &[("a", 3.0)]);
    require_max_queue_length(&gauge, &[("a", 1.0)]);
}

// Upstream: pkg/queue/max_queue_length_test.go::TestMaxQueueLengthGauge_DecNeverGoesNegative
#[test]
fn TestMaxQueueLengthGauge_DecNeverGoesNegative() {
    let gauge = new_test_max_queue_length_gauge();
    gauge.dec("a");
    gauge.inc("a");
    gauge.dec("a");
    gauge.dec("a");
    require_max_queue_length(&gauge, &[("a", 1.0)]);
    require_max_queue_length(&gauge, &[("a", 0.0)]);
}

// Upstream: pkg/queue/max_queue_length_test.go::TestMaxQueueLengthGauge_PerTenantAndDelete
#[test]
fn TestMaxQueueLengthGauge_PerTenantAndDelete() {
    let gauge = new_test_max_queue_length_gauge();
    gauge.inc("a");
    gauge.inc("a");
    gauge.inc("b");
    require_max_queue_length(&gauge, &[("a", 2.0), ("b", 1.0)]);

    gauge.delete_tenant("a");
    require_max_queue_length(&gauge, &[("b", 1.0)]);
}

// Upstream: pkg/queue/tenant_consumer_shards_test.go::TestShuffleConsumers
#[test]
fn TestShuffleConsumers() {
    let all_consumers = vec![
        "a".to_string(),
        "b".to_string(),
        "c".to_string(),
        "d".to_string(),
        "e".to_string(),
    ];
    let mut tenants_by_id = HashMap::new();
    tenants_by_id.insert(
        "team-a".to_string(),
        QueueTenant {
            tenant_id: "team-a".to_string(),
            max_consumers: 0,
            shuffle_shard_seed: 12345,
            order_index: 0,
        },
    );
    let mut tqs = TenantConsumerShards {
        consumer_ids_sorted: all_consumers.clone(),
        tenants_by_id,
        queuing_algorithm: Arc::new(TenantConsumerQueuingAlgorithm::new()),
    };

    tqs.shuffle_tenant_consumers("team-a", None);
    assert!(tqs.consumers_for_tenant("team-a").is_none());

    tqs.tenants_by_id.get_mut("team-a").unwrap().max_consumers = all_consumers.len();
    tqs.shuffle_tenant_consumers("team-a", None);
    assert!(tqs.consumers_for_tenant("team-a").is_none());

    tqs.tenants_by_id.get_mut("team-a").unwrap().max_consumers = all_consumers.len() + 1;
    tqs.shuffle_tenant_consumers("team-a", None);
    assert!(tqs.consumers_for_tenant("team-a").is_none());

    tqs.tenants_by_id.get_mut("team-a").unwrap().max_consumers = 3;
    tqs.shuffle_tenant_consumers("team-a", None);
    let r1 = tqs.consumers_for_tenant("team-a").unwrap();
    assert_eq!(3, r1.len());

    tqs.shuffle_tenant_consumers("team-a", None);
    let r2 = tqs.consumers_for_tenant("team-a").unwrap();
    assert_eq!(3, r2.len());
    assert_eq!(r1, r2);
}

// Upstream: pkg/queue/tenant_consumer_shards_test.go::TestShuffleConsumersCorrectness
#[test]
fn TestShuffleConsumersCorrectness() {
    const CONSUMERS_COUNT: usize = 100;
    let mut all_sorted_consumers: Vec<String> =
        (0..CONSUMERS_COUNT).map(|i| i.to_string()).collect();
    all_sorted_consumers.sort();

    let mut tenants_by_id = HashMap::new();
    tenants_by_id.insert(
        "team-a".to_string(),
        QueueTenant {
            tenant_id: "team-a".to_string(),
            max_consumers: 0,
            shuffle_shard_seed: 12345,
            order_index: 0,
        },
    );
    let mut tqs = TenantConsumerShards {
        consumer_ids_sorted: all_sorted_consumers.clone(),
        tenants_by_id,
        queuing_algorithm: Arc::new(TenantConsumerQueuingAlgorithm::new()),
    };

    let seed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64;
    let mut r = GoRand::new(seed);
    for _ in 0..1000 {
        let mut to_select = r.intn(CONSUMERS_COUNT);
        if to_select == 0 {
            to_select = 3;
        }
        let tenant = tqs.tenants_by_id.get_mut("team-a").unwrap();
        tenant.max_consumers = to_select;
        tenant.shuffle_shard_seed = r.int63();

        tqs.shuffle_tenant_consumers("team-a", None);
        let selected = tqs.consumers_for_tenant("team-a").unwrap();
        assert_eq!(to_select, selected.len());

        let mut previous = String::new();
        for consumer in &all_sorted_consumers {
            assert!(previous < *consumer, "non-unique consumer");
            previous = consumer.clone();
            let index = all_sorted_consumers.binary_search(consumer).unwrap();
            assert!(index < all_sorted_consumers.len() && all_sorted_consumers[index] == *consumer);
        }
    }
}
