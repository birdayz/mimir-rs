//! Go's lifecycler heartbeat `time.Ticker` drops missed ticks; a slow KV must not turn into a burst
//! of back-to-back heartbeats once it recovers.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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
    cas_calls: AtomicUsize,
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
            while self.blocked.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(2)).await;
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

#[tokio::test]
async fn lifecycler_heartbeat_does_not_burst_after_kv_outage() {
    let kv = Arc::new(GatedKv {
        inner: InMemoryKv::new(ring_desc_codec()),
        blocked: AtomicBool::new(false),
        cas_calls: AtomicUsize::new(0),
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
    tokio::time::sleep(Duration::from_millis(200)).await;

    kv.blocked.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = kv.cas_calls.load(Ordering::SeqCst);
    kv.blocked.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(60)).await;
    let burst = kv.cas_calls.load(Ordering::SeqCst) - before;

    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert!(
        burst <= 3,
        "{burst} CAS calls right after the KV recovered; missed heartbeat ticks must be skipped"
    );
}
