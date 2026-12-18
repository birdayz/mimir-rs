//! PR #131 review regressions for gRPC inflight timers, HA raw-byte dedupe,
//! and the distributor ingester-client gauge.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

static TIMER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

use bytes::Bytes;
use mimir_cmd::grpc_call_check::{DskitGrpcMethodLimiter, FinishFn, GrpcInflightLimitCheck};
use mimir_cmd::mimir_distributor as md;
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::cortexpb::{LabelPair, TimeSeries, WriteRequest};
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::ring::replication_set_tracker::BoxDynError;
use tonic::metadata::MetadataMap;

struct NoopLimiter;

impl DskitGrpcMethodLimiter for NoopLimiter {
    type CallCtx = ();

    fn rpc_call_starting(&self, _: &str, _: &MetadataMap) -> Result<(), tonic::Status> {
        Ok(())
    }

    fn rpc_call_processing(&self, _: &(), _: &str) -> Result<Option<FinishFn>, tonic::Status> {
        Ok(None)
    }

    fn rpc_call_finished(&self, _: &()) {}

    fn tracks_call(_: &()) -> bool {
        false
    }
}

#[tokio::test]
async fn w43_active_timer_is_visible_before_the_spawned_task_polls() {
    let _timer_guard = TIMER_TEST_LOCK.lock().await;
    struct Tracked;
    impl DskitGrpcMethodLimiter for Tracked {
        type CallCtx = ();

        fn rpc_call_starting(&self, _: &str, _: &MetadataMap) -> Result<(), tonic::Status> {
            Ok(())
        }

        fn rpc_call_processing(&self, _: &(), _: &str) -> Result<Option<FinishFn>, tonic::Status> {
            Ok(None)
        }

        fn rpc_call_finished(&self, _: &()) {}
    }

    let check =
        GrpcInflightLimitCheck::new(Arc::new(Tracked)).with_timeout(Duration::from_secs(60));
    let state = check
        .tap_handle(
            "/test.Service/Tracked",
            &MetadataMap::new(),
            Arc::new(|| false),
        )
        .unwrap()
        .unwrap();
    // tap_handle must publish the timer synchronously. No yield is needed for
    // the spawned task to become visible to active_timer_count().
    assert_eq!(check.active_timer_count(), 1);
    check.handle_rpc_in_header(&state);
    // Abort is visible synchronously, even if the spawned task never polls.
    assert_eq!(check.active_timer_count(), 0);
    check.handle_rpc_end(&state);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w43_200_rpcs_leak_no_timers_and_tracked_timeout_still_fires() {
    let _timer_guard = TIMER_TEST_LOCK.lock().await;
    let check = GrpcInflightLimitCheck::new(Arc::new(NoopLimiter));
    for _ in 0..200 {
        let state = check
            .tap_handle(
                "/test.Service/Unary",
                &MetadataMap::new(),
                Arc::new(|| false),
            )
            .unwrap()
            .unwrap();
        assert!(!GrpcInflightLimitCheck::<NoopLimiter>::has_timer_for_test(
            &state
        ));
        check.handle_rpc_in_header(&state);
        check.handle_rpc_end(&state);
    }
    assert_eq!(check.active_timer_count(), 0);

    struct TrackedLimiter(Arc<AtomicUsize>);
    impl DskitGrpcMethodLimiter for TrackedLimiter {
        type CallCtx = ();

        fn rpc_call_starting(&self, _: &str, _: &MetadataMap) -> Result<(), tonic::Status> {
            Ok(())
        }

        fn rpc_call_processing(&self, _: &(), _: &str) -> Result<Option<FinishFn>, tonic::Status> {
            Ok(None)
        }

        fn rpc_call_finished(&self, _: &()) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let tracked =
        GrpcInflightLimitCheck::new(Arc::new(TrackedLimiter(Arc::new(AtomicUsize::new(0)))))
            .with_timeout(Duration::from_secs(60));
    for _ in 0..200 {
        let state = tracked
            .tap_handle(
                "/test.Service/Tracked",
                &MetadataMap::new(),
                Arc::new(|| false),
            )
            .unwrap()
            .unwrap();
        assert!(GrpcInflightLimitCheck::<TrackedLimiter>::has_timer_for_test(&state));
        tracked.handle_rpc_in_header(&state);
        tracked.handle_rpc_end(&state);
    }
    for _ in 0..1000 {
        if tracked.active_timer_count() == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(tracked.active_timer_count(), 0);

    let finished = Arc::new(AtomicUsize::new(0));
    let check = GrpcInflightLimitCheck::new(Arc::new(TrackedLimiter(Arc::clone(&finished))))
        .with_timeout(Duration::from_millis(10));
    let state = check
        .tap_handle("/test.Service/Slow", &MetadataMap::new(), Arc::new(|| true))
        .unwrap()
        .unwrap();
    assert!(GrpcInflightLimitCheck::<TrackedLimiter>::has_timer_for_test(&state));
    // The timer fires after the timeout and observes that the RPC context is
    // done, so it invokes RPCCallFinished.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(finished.load(Ordering::SeqCst), 1, "timeout did not fire");
    assert_eq!(check.active_timer_count(), 0);
}

// Blocker #3: b"\xff" and b"\xfe" are different Go strings. They must not
// collapse to U+FFFD through String::from_utf8_lossy and elect each other.
#[derive(Clone, Default)]
struct FirstReplicaWins {
    elected: Arc<parking_lot::Mutex<Option<(String, String)>>>,
}

#[async_trait::async_trait]
impl md::ha_tracker::HaTracker for FirstReplicaWins {
    async fn check_replica(
        &self,
        _user: &str,
        cluster: &str,
        replica: &str,
        _now_ms: i64,
        _sample_time_ms: i64,
    ) -> Result<(), md::ha_tracker::HaTrackerError> {
        let mut elected = self.elected.lock();
        let (elected_cluster, elected_replica) = elected
            .get_or_insert_with(|| (cluster.to_string(), replica.to_string()))
            .clone();
        if cluster == elected_cluster && replica == elected_replica {
            return Ok(());
        }
        Err(md::ha_tracker::HaTrackerError::ReplicasDidNotMatch(
            md::errors::ReplicasDidNotMatchError::new(replica, elected_replica),
        ))
    }

    fn max_label_value_length(&self, _user: &str) -> i64 {
        1024
    }
}

fn ha_request(replica: &[u8], sample_value: f64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                LabelPair {
                    name: Bytes::from_static(b"cluster"),
                    value: Bytes::from_static(b"c"),
                },
                LabelPair {
                    name: Bytes::from_static(b"__replica__"),
                    value: Bytes::copy_from_slice(replica),
                },
            ],
            samples: vec![mimir_proto::cortexpb::Sample {
                value: sample_value,
                timestamp_ms: 1,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn ha_deduper(tracker: Arc<FirstReplicaWins>) -> md::ha_dedupe::HaDedupe {
    md::ha_dedupe::HaDedupe::new(
        Arc::new(Overrides::new(LimitsConfig::default())),
        tracker,
        None,
        None,
    )
}

#[tokio::test]
async fn w43_ha_dedupe_distinguishes_invalid_utf8_replicas() {
    let tracker = Arc::new(FirstReplicaWins::default());
    let dedupe = ha_deduper(Arc::clone(&tracker));

    let mut first = ha_request(b"\xff", 1.0);
    dedupe
        .dedupe_per_request("user", &mut first, 1, "", &mut |_| Ok(()))
        .await
        .unwrap();

    // Only the replica byte differs. With lossy conversion both become U+FFFD
    // and this request would incorrectly be accepted.
    let mut second = ha_request(b"\xfe", 2.0);
    let err = dedupe
        .dedupe_per_request("user", &mut second, 1, "", &mut |_| Ok(()))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        md::errors::HaDedupeError::Tracker(md::ha_tracker::HaTrackerError::ReplicasDidNotMatch(_))
    ));
}

#[tokio::test]
async fn w43_ha_per_sample_dedupe_distinguishes_invalid_utf8_replicas() {
    let limits = LimitsConfig {
        ha_tracker_per_sample_dedupe: true,
        ..Default::default()
    };
    let tracker = Arc::new(FirstReplicaWins::default());
    let dedupe =
        md::ha_dedupe::HaDedupe::new(Arc::new(Overrides::new(limits)), tracker, None, None);

    let mut first = ha_request(b"\xff", 1.0);
    let (accepted, err) = dedupe
        .dedupe_per_sample_split("user", &mut first, 1, "")
        .await;
    assert!(accepted);
    assert!(err.is_none());

    // Same request except b"\xfe": it must be deduped, not elected as a new
    // replica because both invalid bytes previously became U+FFFD.
    let mut second = ha_request(b"\xfe", 2.0);
    let (accepted, err) = dedupe
        .dedupe_per_sample_split("user", &mut second, 1, "")
        .await;
    assert!(!accepted);
    assert!(matches!(
        err,
        Some(md::errors::HaDedupeError::Tracker(
            md::ha_tracker::HaTrackerError::ReplicasDidNotMatch(_)
        ))
    ));
}

// Blocker #4: both pools register in one shared refcounted address tracker.
struct ProbePool {
    metrics: Arc<parking_lot::Mutex<Option<md::distributor::IngesterClientMetrics>>>,
}

impl ProbePool {
    fn new() -> (
        Arc<Self>,
        Arc<parking_lot::Mutex<Option<md::distributor::IngesterClientMetrics>>>,
    ) {
        let metrics = Arc::new(parking_lot::Mutex::new(None));
        (
            Arc::new(Self {
                metrics: Arc::clone(&metrics),
            }),
            metrics,
        )
    }

    fn attach(&self, metrics: md::distributor::IngesterClientMetrics) -> bool {
        *self.metrics.lock() = Some(metrics);
        true
    }
}

impl md::distributor::IngesterPushPool for ProbePool {
    fn get_client_for_instance<'a>(
        &'a self,
        _instance: &'a InstanceDesc,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Arc<dyn md::distributor::IngesterPushClient>, BoxDynError>,
    > {
        Box::pin(async { panic!("not used") })
    }

    fn attach_client_metrics(&self, metrics: md::distributor::IngesterClientMetrics) -> bool {
        self.attach(metrics)
    }
}

impl md::query::IngesterClientPool for ProbePool {
    fn get_client_for_instance<'a>(
        &'a self,
        _instance: &'a InstanceDesc,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Arc<dyn md::query::IngesterQueryClient>, md::query::QueryError>,
    > {
        Box::pin(async { panic!("not used") })
    }

    fn attach_client_metrics(&self, metrics: md::distributor::IngesterClientMetrics) -> bool {
        self.attach(metrics)
    }
}

fn build_with_shared_tracker(
    push: Arc<ProbePool>,
    query: Arc<ProbePool>,
    gauge: &prometheus::Gauge,
) -> md::distributor::Distributor {
    let prepared = md::distributor_test_support::prepare(Default::default())
        .into_iter()
        .next()
        .unwrap();
    let mut builder = md::distributor::Distributor::builder(
        md::distributor::Config::default(),
        Arc::new(Overrides::new(LimitsConfig::default())),
        Arc::clone(&prepared.distributor.ingesters_ring),
        push,
    );
    builder.reg = Some(prometheus::Registry::new());
    builder.ingester_clients = Some(gauge.clone());
    builder.query_client_pool = Some(query);
    builder.try_build().unwrap()
}

#[test]
fn w43_ingester_clients_gauge_tracks_each_target_mode() {
    let gauge = prometheus::Gauge::new("gauge", "gauge").unwrap();
    let (push_probe, _) = ProbePool::new();
    let (query_probe, _) = ProbePool::new();
    let _distributor =
        build_with_shared_tracker(Arc::clone(&push_probe), Arc::clone(&query_probe), &gauge);

    let push_tracker = push_probe.metrics.lock().as_ref().unwrap().tracker();
    let query_tracker = query_probe.metrics.lock().as_ref().unwrap().tracker();
    // Both pool metrics must reference the distributor's shared tracker.
    assert_eq!(push_tracker.ref_count("ingester-a"), 0);
    query_tracker.register("ingester-a");
    assert_eq!(push_tracker.ref_count("ingester-a"), 1);
    query_tracker.unregister("ingester-a");

    // -target=distributor: only the push pool has this ingester.
    push_tracker.register("ingester-a");
    assert_eq!(gauge.get(), 1.0);
    push_tracker.unregister("ingester-a");
    assert_eq!(gauge.get(), 0.0);

    // -target=querier: only the query pool has this ingester.
    query_tracker.register("ingester-a");
    assert_eq!(gauge.get(), 1.0);
    query_tracker.unregister("ingester-a");
    assert_eq!(gauge.get(), 0.0);

    // -target=all: both pools see the same address, but the gauge counts it once.
    push_tracker.register("ingester-a");
    query_tracker.register("ingester-a");
    assert_eq!(gauge.get(), 1.0);
    push_tracker.unregister("ingester-a");
    assert_eq!(gauge.get(), 1.0);
    query_tracker.unregister("ingester-a");
    assert_eq!(gauge.get(), 0.0);
}
