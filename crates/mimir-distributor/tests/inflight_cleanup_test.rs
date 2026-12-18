//! PR #131 review regressions for shared inflight cleanup ownership.
//!
//! Ported behavior from github.com/grafana/mimir/pkg/distributor/distributor.go
//! startPushRequest/FinishPushRequest/limitsMiddleware.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_config::{LimitsConfig, ModelDuration};
use mimir_distributor::distributor::{Distributor, RequestState, SharedRequestState};

static TIMER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
use mimir_distributor::distributor_test_support::{make_write_request, prepare, PrepConfig};
use mimir_proto::cortexpb::WriteRequest;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn inflight_zero(distributor: &Distributor) {
    assert_eq!(
        distributor.inflight_push_requests.load(Ordering::SeqCst),
        0,
        "inflight request count leaked"
    );
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0,
        "inflight byte count leaked"
    );
}

fn request(name: &str) -> WriteRequest {
    make_write_request(now_ms(), 1, 0, false, false, name)
}

// Cancel after the handler took ownership but before it completes. The shared
// cleanup guard must release exactly once, even if the gRPC limiter finishes
// the RPC afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_push_cancellation_releases_inflight_exactly_once() {
    let _timer_guard = TIMER_TEST_LOCK.lock().await;
    let prepared = prepare(PrepConfig {
        limits: LimitsConfig {
            ingestion_artificial_delay: ModelDuration::from_secs(60),
            ..Default::default()
        },
        ..Default::default()
    })
    .remove(0);
    let mut d = prepared.distributor;
    let delay_started = Arc::new(tokio::sync::Notify::new());
    let started = Arc::clone(&delay_started);
    d.async_sleep = Arc::new(move |_| {
        let started = Arc::clone(&started);
        Box::pin(async move {
            started.notify_one();
            std::future::pending::<()>().await;
        })
    });
    let distributor = Arc::new(d);
    let shared = SharedRequestState::new(RequestState::default());
    let mut state = shared.lock().clone();
    distributor.start_push_request(&mut state, 128).unwrap();
    *shared.lock() = state;

    let task = tokio::spawn({
        let distributor = Arc::clone(&distributor);
        let shared = shared.clone();
        async move {
            distributor
                .push_with_state_shared("user", request("blocked"), shared)
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), delay_started.notified())
        .await
        .expect("inner push reached the artificial delay");
    // Go releases inflight counters at the end of the inner push, before the
    // outer artificial delay middleware finishes.
    inflight_zero(&distributor);

    task.abort();
    let _ = task.await;
    let state = shared.lock().clone();
    distributor.finish_push_request(&state);
    inflight_zero(&distributor);
}

// Drop the future while the inner push is awaiting the ingester. The shared
// RAII guard must release exactly once, and repeated cleanup must not drive
// the counters negative.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_push_drop_during_ingester_await_releases_once() {
    use mimir_distributor::distributor::{IngesterPushClient, IngesterPushPool};
    use mimir_proto::cortexpb::WriteResponse;
    use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};

    struct BlockingClient {
        started: Arc<Barrier>,
        release: Arc<Barrier>,
    }
    impl IngesterPushClient for BlockingClient {
        fn push<'a>(
            &'a self,
            _ctx: &'a RingContext,
            _user_id: &'a str,
            _req: &'a WriteRequest,
            _metadata: &'a tonic::metadata::MetadataMap,
        ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            Box::pin(async move {
                tokio::task::spawn_blocking(move || {
                    started.wait();
                    release.wait();
                })
                .await
                .unwrap();
                Ok(WriteResponse::default())
            })
        }
    }
    struct Pool(Arc<BlockingClient>);
    impl IngesterPushPool for Pool {
        fn get_client_for_instance<'a>(
            &'a self,
            _instance: &'a mimir_proto::ringpb::InstanceDesc,
        ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>>
        {
            let client = Arc::clone(&self.0) as Arc<dyn IngesterPushClient>;
            Box::pin(async move { Ok(client) })
        }
    }

    let prepared = prepare(PrepConfig::default()).remove(0);
    let mut d = prepared.distributor;
    let started = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    d.ingester_pool = Arc::new(Pool(Arc::new(BlockingClient {
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    })));
    let distributor = Arc::new(d);
    let shared = SharedRequestState::new(RequestState::default());
    let mut state = shared.lock().clone();
    distributor.start_push_request(&mut state, 128).unwrap();
    *shared.lock() = state;

    let task = tokio::spawn({
        let distributor = Arc::clone(&distributor);
        let shared = shared.clone();
        async move {
            distributor
                .push_with_state_shared("user", request("pending"), shared)
                .await
        }
    });
    tokio::task::spawn_blocking({
        let started = Arc::clone(&started);
        move || started.wait()
    })
    .await
    .unwrap();
    assert_eq!(distributor.inflight_push_requests.load(Ordering::SeqCst), 1);
    task.abort();
    let _ = task.await;
    release.wait();
    inflight_zero(&distributor);

    let state = shared.lock().clone();
    distributor.finish_push_request(&state);
    inflight_zero(&distributor);
}

// Go's startPushRequest is idempotent for a logical request; direct callers
// must still see exactly one release.
#[test]
fn direct_start_finish_request_releases_once() {
    let prepared = prepare(PrepConfig::default()).remove(0);
    let distributor = &prepared.distributor;
    let mut state = RequestState::default();
    distributor.start_push_request(&mut state, 64).unwrap();
    distributor.start_push_request(&mut state, 64).unwrap();
    distributor.finish_push_request(&state);
    inflight_zero(distributor);
    distributor.finish_push_request(&state);
    inflight_zero(distributor);
}

// A failed admission is cleaned by startPushRequest itself and must not poison
// the shared state for a later retry.
#[test]
fn failed_admission_does_not_block_retry_cleanup() {
    let mut prepared = prepare(PrepConfig::default()).remove(0);
    let limit = Arc::new(std::sync::atomic::AtomicI64::new(1));
    let limit_for_cfg = Arc::clone(&limit);
    prepared.distributor.cfg.instance_limits_fn = Some(Arc::new(move || {
        mimir_distributor::instance_limits::InstanceLimits {
            max_inflight_push_requests_bytes: limit_for_cfg.load(Ordering::SeqCst),
            ..Default::default()
        }
    }));
    let distributor = &prepared.distributor;
    let mut state = RequestState::default();
    assert!(distributor.start_push_request(&mut state, 128).is_err());
    inflight_zero(distributor);

    limit.store(i64::MAX, Ordering::SeqCst);
    let mut state = RequestState::default();
    distributor.start_push_request(&mut state, 1).unwrap();
    distributor.finish_push_request(&state);
    inflight_zero(distributor);
}

// Shared cancellation path: used by the gRPC-limiter/HTTP-handler tests.
#[test]
fn shared_cleanup_claim_is_idempotent() {
    let prepared = prepare(PrepConfig::default()).remove(0);
    let distributor = Arc::new(prepared.distributor);
    let shared = SharedRequestState::new(RequestState::default());
    let mut state = shared.lock().clone();
    distributor.start_push_request(&mut state, 64).unwrap();
    *shared.lock() = state;

    shared.claim_cleanup();
    let first = {
        let state = shared.lock();
        distributor.inflight_cleanup_guard(&state)
    };
    let second = {
        let state = shared.lock();
        distributor.inflight_cleanup_guard(&state)
    };
    drop(first);
    inflight_zero(&distributor);
    drop(second);
    inflight_zero(&distributor);

    let state = shared.lock().clone();
    distributor.finish_push_request(&state);
    inflight_zero(&distributor);
}
