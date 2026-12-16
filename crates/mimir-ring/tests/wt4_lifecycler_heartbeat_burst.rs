//! Ported from github.com/grafana/dskit/ring/lifecycler.go (`loop`'s heartbeat `time.Ticker`).
//! Go's heartbeat ticker drops missed ticks; a slow KV must not turn into a burst of back-to-back
//! heartbeats once it recovers.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::Notify;
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, ServiceContext,
};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::{BoxFuture, CasFn, KvClient, KvError};
use mimir_ring::lifecycler::{Lifecycler, LifecyclerConfig, NoopFlushTransferer};
use mimir_ring::ring::model::ring_desc_codec;

struct GatedKv {
    inner: InMemoryKv,
    blocked: AtomicBool,
    /// CAS calls that reached the gate while it was closed.
    entered: AtomicUsize,
    /// CAS calls that went through.
    cas_calls: AtomicUsize,
    released: Notify,
}

impl KvClient for GatedKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        self.inner.list(prefix)
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn Any + Send + Sync>>, KvError>> {
        self.inner.get(key)
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        self.inner.delete(key)
    }
    fn cas<'a>(&'a self, key: &'a str, f: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            if self.blocked.load(Ordering::SeqCst) {
                self.entered.fetch_add(1, Ordering::SeqCst);
                loop {
                    let notified = self.released.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if !self.blocked.load(Ordering::SeqCst) {
                        break;
                    }
                    notified.await;
                }
            }
            self.cas_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.cas(key, f).await
        })
    }
    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        f: mimir_ring::kv::WatchKeyFn,
    ) -> BoxFuture<'a, ()> {
        self.inner.watch_key(key, cancel, f)
    }
    fn watch_prefix<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        f: mimir_ring::kv::WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        self.inner.watch_prefix(prefix, cancel, f)
    }
}

// Paused clock: the heartbeat enters the blocked CAS, ten periods elapse, and recovery happens at a
// known instant, so the number of heartbeats is exact instead of depending on wall-clock phase.
#[tokio::test(start_paused = true)]
async fn lifecycler_heartbeat_does_not_burst_after_kv_outage() {
    let kv = Arc::new(GatedKv {
        inner: InMemoryKv::new(ring_desc_codec()),
        blocked: AtomicBool::new(false),
        entered: AtomicUsize::new(0),
        cas_calls: AtomicUsize::new(0),
        released: Notify::new(),
    });
    let cfg = LifecyclerConfig {
        addr: "0.0.0.0".to_string(),
        port: 1,
        num_tokens: 1,
        id: "ing-hb".to_string(),
        zone: "zone1".to_string(),
        final_sleep: Duration::ZERO,
        heartbeat_period: Duration::from_millis(50),
        heartbeat_timeout: Duration::from_secs(60),
        observe_period: Duration::ZERO,
        join_after: Duration::ZERO,
        min_ready_duration: Duration::from_secs(15),
        unregister_on_shutdown: true,
        readiness_check_ring_health: true,
        ..Default::default()
    };
    let lc = Lifecycler::with_store(
        cfg,
        Arc::clone(&kv) as Arc<dyn KvClient>,
        Some(Arc::new(NoopFlushTransferer)),
        "ingester",
        "ring",
        true,
        None,
    );
    let svc = lc.clone().into_service();
    start_and_await_running(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();

    // Healthy: heartbeats keep arriving.
    let healthy_start = kv.cas_calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert!(
        kv.cas_calls.load(Ordering::SeqCst) >= healthy_start + 3,
        "heartbeats must run while the KV is healthy"
    );

    // Outage: the next heartbeat blocks inside the CAS, then many periods go by.
    kv.blocked.store(true, Ordering::SeqCst);
    while kv.entered.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(1, kv.entered.load(Ordering::SeqCst), "the loop is stuck in one heartbeat");
    let before = kv.cas_calls.load(Ordering::SeqCst);

    // Recovery: the stuck heartbeat completes and at most the one overdue tick fires right away;
    // the ten missed ones are dropped.
    kv.blocked.store(false, Ordering::SeqCst);
    kv.released.notify_waiters();
    tokio::time::sleep(Duration::from_millis(1)).await;
    let immediate = kv.cas_calls.load(Ordering::SeqCst) - before;
    assert!(
        (1..=2).contains(&immediate),
        "{immediate} CAS calls right after the KV recovered; the blocked heartbeat must finish and missed ticks must be skipped"
    );

    // And the heartbeat resumes on its normal cadence afterwards.
    tokio::time::sleep(Duration::from_millis(125)).await;
    let later = kv.cas_calls.load(Ordering::SeqCst) - before - immediate;
    assert!(
        (2..=3).contains(&later),
        "{later} heartbeats in the next 125ms of a 50ms period"
    );

    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
}
