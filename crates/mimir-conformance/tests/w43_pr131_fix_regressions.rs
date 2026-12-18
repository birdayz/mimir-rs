//! PR #131 review regressions for gRPC inflight timers, HA raw-byte dedupe,
//! and the distributor ingester-client gauge.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mimir_cmd::grpc_call_check::{DskitGrpcMethodLimiter, FinishFn, GrpcInflightLimitCheck};
use mimir_cmd::mimir_distributor as md;
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::cortexpb::{LabelPair, TimeSeries};
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::ring::replication_set_tracker::BoxDynError;
use tonic::metadata::MetadataMap;

#[cfg(target_os = "linux")]
fn process_thread_count() -> usize {
    std::fs::read_dir("/proc/self/task")
        .map(|entries| entries.count())
        .unwrap_or(0)
}

#[cfg(not(target_os = "linux"))]
fn process_thread_count() -> usize {
    0
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w43_200_rpcs_leak_no_timers_and_tracked_timeout_still_fires() {
    let _timer_guard = TIMER_TEST_LOCK.lock().await;
    let threads_before = process_thread_count();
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
    assert_eq!(process_thread_count(), threads_before, "OS threads leaked");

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

// Should-fix #2: distinct invalid UTF-8 replica values must stay distinct.
#[test]
fn w43_ha_replica_keys_preserve_invalid_utf8_bytes() {
    use md::ha_dedupe::{find_ha_labels_in_series, HaReplica};

    let mk = |replica: &[u8]| TimeSeries {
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
        ..Default::default()
    };
    let a = mk(&[0xff, 0xfe, b'a']);
    let b = mk(&[0xff, 0xfe, b'b']);
    let (cluster_a, replica_a) = find_ha_labels_in_series("__replica__", "cluster", &a);
    let (cluster_b, replica_b) = find_ha_labels_in_series("__replica__", "cluster", &b);
    assert_eq!(cluster_a, b"c");
    assert_ne!(replica_a, replica_b);
    assert_ne!(
        HaReplica {
            cluster: cluster_a,
            replica: replica_a,
        },
        HaReplica {
            cluster: cluster_b,
            replica: replica_b,
        }
    );
}

// Should-fix #3: only the distributor push pool updates the global gauge.
struct PushPoolProbe {
    got_gauge: Arc<AtomicBool>,
}

impl md::distributor::IngesterPushPool for PushPoolProbe {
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
        self.got_gauge
            .store(metrics.ingester_clients.is_some(), Ordering::SeqCst);
        true
    }
}

struct QueryPoolProbe {
    got_gauge: Arc<AtomicBool>,
}

impl md::query::IngesterClientPool for QueryPoolProbe {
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
        self.got_gauge
            .store(metrics.ingester_clients.is_some(), Ordering::SeqCst);
        true
    }
}

#[test]
fn w43_query_pool_does_not_receive_ingester_clients_gauge() {
    let prepared = md::distributor_test_support::prepare(Default::default())
        .into_iter()
        .next()
        .unwrap();
    let push_got = Arc::new(AtomicBool::new(false));
    let query_got = Arc::new(AtomicBool::new(false));
    let mut builder = md::distributor::Distributor::builder(
        md::distributor::Config::default(),
        Arc::new(Overrides::new(LimitsConfig::default())),
        Arc::clone(&prepared.distributor.ingesters_ring),
        Arc::new(PushPoolProbe {
            got_gauge: Arc::clone(&push_got),
        }),
    );
    builder.reg = Some(prometheus::Registry::new());
    builder.ingester_clients = Some(prometheus::Gauge::new("gauge", "gauge").unwrap());
    builder.query_client_pool = Some(Arc::new(QueryPoolProbe {
        got_gauge: Arc::clone(&query_got),
    }));
    let _ = builder.try_build().unwrap();
    assert!(push_got.load(Ordering::SeqCst), "push pool must own gauge");
    assert!(
        !query_got.load(Ordering::SeqCst),
        "querier pool must not touch cortex_distributor_ingester_clients"
    );
}
