#![allow(warnings)]

//! Lifecycle tests for store-gateway streams: dropping readers and queriers must release the
//! stream, and streaming call metrics must be recorded exactly once.

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_config::CompartmentsConfig;
use mimir_proto::client::streaming::{MemoryConsumptionTracker, QueryLimiter};
use mimir_proto::storepb::SeriesResponse;
use mimir_querier::block_streaming::{
    BlocksStoreQueryableMetrics, StoreGatewayStreamClient, StoreGatewayStreamReader, StreamContext,
    StreamError,
};
use mimir_querier::query_context::{query_cancellation, with_query_cancellation};
use mimir_querier::stats::SafeStats;
use mimir_querier::store_gateway_client::{StoreGatewayRequestContext, StreamMetricsGuard};
use prometheus::{HistogramOpts, HistogramVec};
use support::{MockFinder, MockStore};

struct BlockingClient {
    entered: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

impl StoreGatewayStreamClient for BlockingClient {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, StreamError> {
        loop {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn recv_with_cancel(
        &mut self,
        ctx: &StreamContext,
    ) -> Result<Option<SeriesResponse>, StreamError> {
        self.entered.store(true, Ordering::SeqCst);
        while !ctx.wait_timeout(Duration::from_millis(5)) {}
        Err(StreamError::canceled("context canceled"))
    }
}

impl Drop for BlockingClient {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

struct Probe {
    entered: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

fn blocking_reader(ctx: StreamContext) -> (Arc<StoreGatewayStreamReader>, Probe) {
    let entered = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let reader = StoreGatewayStreamReader::new(
        ctx,
        Box::new(BlockingClient {
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
        }),
        1,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(SafeStats::default()),
        Arc::new(BlocksStoreQueryableMetrics::new(
            CompartmentsConfig::default(),
            None,
        )),
        None,
    );
    (reader, Probe { entered, dropped })
}

fn wait_for(flag: &AtomicBool, within: Duration) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if flag.load(Ordering::SeqCst) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    flag.load(Ordering::SeqCst)
}

#[test]
fn dropping_reader_while_recv_is_pending_releases_the_client() {
    let ctx = StreamContext::background();
    let (reader, probe) = blocking_reader(ctx.clone());
    reader.start_buffering();
    assert!(wait_for(&probe.entered, Duration::from_secs(2)));
    assert!(!probe.dropped.load(Ordering::SeqCst));

    let started = Instant::now();
    drop(reader);
    assert!(
        wait_for(&probe.dropped, Duration::from_millis(200)),
        "client was not dropped after the reader was dropped"
    );
    assert!(started.elapsed() < Duration::from_millis(200));
    assert!(ctx.is_cancelled());
}

#[test]
fn dropping_reader_before_start_closes_the_client() {
    let (reader, probe) = blocking_reader(StreamContext::background());
    drop(reader);
    assert!(wait_for(&probe.dropped, Duration::from_millis(200)));
}

#[test]
fn dropping_querier_aborts_all_open_stream_readers() {
    let finder = Arc::new(MockFinder::new(Ok((support::blocks(&[]), None))));
    let stores = Arc::new(MockStore::new(vec![]));
    let querier = support::single_querier(finder, stores, None);
    let cancel = querier.cancel.clone();

    let mut probes = Vec::new();
    let mut ctxs = Vec::new();
    for _ in 0..3 {
        let ctx = querier.cancel.child();
        let (reader, probe) = blocking_reader(ctx.clone());
        reader.start_buffering();
        querier.stream_readers.lock().unwrap().push(reader);
        probes.push(probe);
        ctxs.push(ctx);
    }
    for probe in &probes {
        assert!(wait_for(&probe.entered, Duration::from_secs(2)));
    }

    drop(querier);

    assert!(cancel.is_cancelled());
    for (probe, ctx) in probes.iter().zip(&ctxs) {
        assert!(ctx.is_cancelled());
        assert!(
            wait_for(&probe.dropped, Duration::from_millis(200)),
            "stream reader client survived the querier"
        );
    }
}

#[test]
fn child_and_linked_contexts_follow_their_parents() {
    let parent = StreamContext::background();
    let child = parent.child();
    assert!(!child.is_cancelled());
    parent.cancel_with("query gone");
    assert!(child.is_cancelled());
    assert_eq!(
        child.cause().as_deref(),
        Some("context canceled: query gone")
    );
    assert!(parent.child().is_cancelled());

    let a = StreamContext::background();
    let b = StreamContext::background();
    let linked = StreamContext::linked(&a, &b);
    let grandchild = linked.child();
    drop(linked);
    b.cancel();
    assert!(grandchild.is_cancelled());

    let a = StreamContext::background();
    let b = StreamContext::background();
    let linked = StreamContext::linked(&a, &b);
    a.cancel();
    assert!(linked.is_cancelled());
    assert!(!b.is_cancelled());
}

#[tokio::test]
async fn cancelled_future_wakes_on_cancel_and_when_already_cancelled() {
    let ctx = StreamContext::background();
    let waiter = {
        let ctx = ctx.clone();
        tokio::spawn(async move { ctx.cancelled().await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waiter.is_finished());
    ctx.child().cancel();
    assert!(!waiter.is_finished());
    ctx.cancel();
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), ctx.cancelled())
        .await
        .unwrap();
}

#[test]
fn query_cancellation_round_trips_through_propagation_context() {
    let base = mimir_common::propagation::Context::background();
    assert!(query_cancellation(&base).is_none());
    let cancel = StreamContext::background();
    let ctx = with_query_cancellation(&base, cancel.clone());
    let found = query_cancellation(&ctx).unwrap();
    cancel.cancel();
    assert!(found.is_cancelled());
}

#[test]
fn request_context_equality_ignores_cancellation() {
    let a = StoreGatewayRequestContext {
        tenant_id: Some("t".into()),
        bucket_index_updated_at: Some(1),
        cancellation: None,
    };
    let b = StoreGatewayRequestContext {
        cancellation: Some(StreamContext::background()),
        ..a.clone()
    };
    assert_eq!(a, b);
}

fn duration_histogram() -> HistogramVec {
    HistogramVec::new(
        HistogramOpts::new("test_request_duration_seconds", "test"),
        &["operation", "status_code"],
    )
    .unwrap()
}

fn observations(histogram: &HistogramVec, code: &str) -> u64 {
    histogram
        .with_label_values(&["/gatewaypb.StoreGateway/Series", code])
        .get_sample_count()
}

fn guard(histogram: &HistogramVec) -> StreamMetricsGuard {
    StreamMetricsGuard::new(
        histogram.clone(),
        "/gatewaypb.StoreGateway/Series",
        Instant::now(),
    )
}

#[test]
fn stream_metrics_guard_records_2xx_on_eof_once() {
    let histogram = duration_histogram();
    let guard = guard(&histogram);
    guard.finish_ok();
    guard.finish_err(&tonic::Status::internal("late"));
    drop(guard);
    assert_eq!(observations(&histogram, "2xx"), 1);
    assert_eq!(observations(&histogram, "cancel"), 0);
    assert_eq!(observations(&histogram, "error"), 0);
}

#[test]
fn stream_metrics_guard_records_cancel_when_dropped_early_or_cancelled() {
    let histogram = duration_histogram();
    drop(guard(&histogram));
    assert_eq!(observations(&histogram, "cancel"), 1);

    let explicit = guard(&histogram);
    explicit.finish_canceled();
    drop(explicit);
    assert_eq!(observations(&histogram, "cancel"), 2);

    let cancelled_status = guard(&histogram);
    cancelled_status.finish_err(&tonic::Status::cancelled("context canceled"));
    drop(cancelled_status);
    assert_eq!(observations(&histogram, "cancel"), 3);
    assert_eq!(observations(&histogram, "2xx"), 0);
}

#[test]
fn stream_metrics_guard_records_error_for_failed_streams() {
    let histogram = duration_histogram();
    let failed = guard(&histogram);
    failed.finish_err(&tonic::Status::internal("boom"));
    drop(failed);
    assert_eq!(observations(&histogram, "error"), 1);
    assert_eq!(observations(&histogram, "cancel"), 0);
}
