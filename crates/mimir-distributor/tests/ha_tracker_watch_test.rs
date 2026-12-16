//! Supervision and consistency of the HA tracker's KV watch.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/ha_tracker.go (`loop`,
//! `syncHATrackerStateOnStart`, `cleanupDeletedReplica`); Go relies on a blocking WatchPrefix, the
//! Rust port resynchronises the cache from a complete KV snapshot whenever it (re)subscribes.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::services::ServiceContext;
use mimir_distributor::errors::TooManyClustersError;
use mimir_distributor::ha_tracker::{
    DefaultHaTracker, HATrackerConfig, HaTracker, HaTrackerError, HaTrackerLimitsConfig,
};
use mimir_ring::kv::ha_replica::{replica_desc_codec, ReplicaDesc};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::{
    BoxFuture, CasFn, KeyDeleted, KvClient, KvError, WatchKeyFn, WatchPrefixFn, WatchReadyFn,
};
use tokio::sync::{mpsc, Semaphore};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

enum Event {
    Put(String, ReplicaDesc),
    Deleted(String),
    Disconnect,
}

/// In-memory store whose prefix watch only replays what the test emits, and only subscribes once
/// the test lets it (`gate`), like a real backend that connects asynchronously.
struct ScriptedKv {
    inner: Arc<dyn KvClient>,
    gate: Semaphore,
    watch_calls: AtomicUsize,
    list_calls: AtomicUsize,
    fail_list: AtomicBool,
    fail_get: Mutex<Option<String>>,
    events: Mutex<Option<mpsc::UnboundedSender<Event>>>,
}

impl ScriptedKv {
    fn new(gate_permits: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemoryKv::new(replica_desc_codec())),
            gate: Semaphore::new(gate_permits),
            watch_calls: AtomicUsize::new(0),
            list_calls: AtomicUsize::new(0),
            fail_list: AtomicBool::new(false),
            fail_get: Mutex::new(None),
            events: Mutex::new(None),
        })
    }

    async fn put(&self, key: &str, replica: &str, deleted_at: i64) {
        let desc = ReplicaDesc {
            replica: replica.to_string(),
            received_at: now_ms(),
            deleted_at,
            elected_at: now_ms(),
            elected_changes: 0,
        };
        mimir_ring::kv::cas_typed::<ReplicaDesc, _>(self.inner.as_ref(), key, move |_| {
            Ok(Some((desc.clone(), true)))
        })
        .await
        .unwrap();
    }

    async fn emit(&self, ev: Event) {
        let mut ev = Some(ev);
        wait_until("a subscribed watch", || {
            let guard = self.events.lock().unwrap();
            match guard.as_ref() {
                Some(tx) => {
                    if let Some(e) = ev.take() {
                        let _ = tx.send(e);
                    }
                    true
                }
                None => false,
            }
        })
        .await;
    }
}

impl KvClient for ScriptedKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_list.load(Ordering::SeqCst) {
            return Box::pin(async { Err(KvError::Other("list failed".into())) });
        }
        self.inner.list(prefix)
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn Any + Send + Sync>>, KvError>> {
        if self.fail_get.lock().unwrap().as_deref() == Some(key) {
            return Box::pin(async { Err(KvError::Other("get failed".into())) });
        }
        self.inner.get(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        self.inner.delete(key)
    }

    fn cas<'a>(&'a self, key: &'a str, f: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        self.inner.cas(key, f)
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        f: WatchKeyFn,
    ) -> BoxFuture<'a, ()> {
        self.inner.watch_key(key, cancel, f)
    }

    fn watch_prefix<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        f: WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        self.watch_prefix_ready(prefix, cancel, Box::new(|| {}), f)
    }

    fn watch_prefix_ready<'a>(
        &'a self,
        _prefix: &'a str,
        cancel: ServiceContext,
        ready: WatchReadyFn,
        mut f: WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            self.watch_calls.fetch_add(1, Ordering::SeqCst);
            let permit = tokio::select! {
                _ = cancel.canceled() => return,
                p = self.gate.acquire() => p.unwrap(),
            };
            permit.forget();
            let (tx, mut rx) = mpsc::unbounded_channel();
            *self.events.lock().unwrap() = Some(tx);
            ready();
            loop {
                let ev = tokio::select! {
                    _ = cancel.canceled() => break,
                    ev = rx.recv() => ev,
                };
                match ev {
                    None | Some(Event::Disconnect) => break,
                    Some(Event::Put(key, desc)) => {
                        f(&key, Box::new(desc));
                    }
                    Some(Event::Deleted(key)) => {
                        f(&key, Box::new(KeyDeleted));
                    }
                }
            }
            *self.events.lock().unwrap() = None;
        })
    }
}

async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn tracker(kv: &Arc<ScriptedKv>, max_clusters: i64) -> Arc<DefaultHaTracker> {
    let limits = HaTrackerLimitsConfig {
        max_clusters,
        update_timeout: Duration::from_secs(15),
        update_timeout_jitter_max: Duration::ZERO,
        failover_timeout: Duration::from_secs(30),
        ..HaTrackerLimitsConfig::default()
    };
    let t = Arc::new(DefaultHaTracker::new(
        HATrackerConfig {
            enable_ha_tracker: true,
            ..HATrackerConfig::default()
        },
        Arc::new(limits),
        Arc::clone(kv) as Arc<dyn KvClient>,
        None,
    ));
    t.set_watch_retry_backoff(Duration::from_millis(10), Duration::from_millis(40));
    t
}

fn elected(t: &DefaultHaTracker, user: &str, cluster: &str) -> Option<String> {
    t.debug_cluster(user, cluster).map(|i| i.elected.replica)
}

#[tokio::test]
async fn election_between_initial_list_and_subscription_is_not_missed() {
    let kv = ScriptedKv::new(0);
    let t = tracker(&kv, 100);
    kv.put("user/c", "r1", 0).await;

    let ctx = ServiceContext::background();
    let watch = t.start_watching(ctx.clone());
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(0, kv.list_calls.load(Ordering::SeqCst), "must not snapshot before subscribing");
    assert_eq!(None, elected(&t, "user", "c"));

    kv.put("user/c", "r2", 0).await;
    kv.gate.add_permits(1);
    wait_until("the elected replica to be r2", || {
        elected(&t, "user", "c").as_deref() == Some("r2")
    })
    .await;

    kv.emit(Event::Put("user/c".into(), ReplicaDesc {
        replica: "r3".into(),
        received_at: now_ms(),
        deleted_at: 0,
        elected_at: now_ms(),
        elected_changes: 1,
    }))
    .await;
    wait_until("the watch event", || elected(&t, "user", "c").as_deref() == Some("r3")).await;

    ctx.cancel();
    watch.await.unwrap();
}

#[tokio::test]
async fn terminated_watch_is_resubscribed_and_evicts_physically_deleted_clusters() {
    let kv = ScriptedKv::new(1);
    let t = tracker(&kv, 1);
    kv.put("user/a", "r1", 0).await;

    let ctx = ServiceContext::background();
    let watch = t.start_watching(ctx.clone());
    wait_until("cluster a in the cache", || elected(&t, "user", "a").is_some()).await;

    kv.emit(Event::Disconnect).await;
    wait_until("the watch to be re-attempted", || kv.watch_calls.load(Ordering::SeqCst) >= 2).await;
    kv.inner.delete("user/a").await.unwrap();

    let now = now_ms();
    match t.check_replica("user", "b", "r1", now, now).await {
        Err(HaTrackerError::TooManyClusters(e)) => assert_eq!(e, TooManyClustersError::new(1)),
        other => panic!("expected TooManyClusters while the stale cluster is cached, got {other:?}"),
    }

    kv.gate.add_permits(1);
    wait_until("cluster a to be evicted", || elected(&t, "user", "a").is_none()).await;
    t.check_replica("user", "b", "r1", now, now).await.unwrap();

    kv.emit(Event::Put("user/b".into(), ReplicaDesc {
        replica: "r2".into(),
        received_at: now_ms(),
        deleted_at: 0,
        elected_at: now_ms(),
        elected_changes: 1,
    }))
    .await;
    wait_until("events after the reconnect", || {
        elected(&t, "user", "b").as_deref() == Some("r2")
    })
    .await;

    ctx.cancel();
    watch.await.unwrap();
}

#[tokio::test]
async fn failed_initial_sync_is_retried_until_complete() {
    let kv = ScriptedKv::new(1);
    let t = tracker(&kv, 100);
    kv.put("user/a", "r1", 0).await;
    kv.put("user/b", "r1", 0).await;
    kv.fail_list.store(true, Ordering::SeqCst);

    let ctx = ServiceContext::background();
    let watch = t.start_watching(ctx.clone());
    wait_until("repeated sync attempts", || kv.list_calls.load(Ordering::SeqCst) >= 3).await;
    assert_eq!(None, elected(&t, "user", "a"));

    kv.fail_list.store(false, Ordering::SeqCst);
    *kv.fail_get.lock().unwrap() = Some("user/b".into());
    let before = kv.list_calls.load(Ordering::SeqCst);
    wait_until("a partial snapshot to be retried", || {
        kv.list_calls.load(Ordering::SeqCst) >= before + 2
    })
    .await;
    assert_eq!(None, elected(&t, "user", "a"), "a snapshot missing key b must not be applied");

    *kv.fail_get.lock().unwrap() = None;
    wait_until("both clusters", || {
        elected(&t, "user", "a").is_some() && elected(&t, "user", "b").is_some()
    })
    .await;
    assert_eq!(1, kv.watch_calls.load(Ordering::SeqCst), "the watch itself stays up");

    ctx.cancel();
    watch.await.unwrap();
}

#[tokio::test]
async fn failed_resync_never_purges_live_entries() {
    let kv = ScriptedKv::new(0);
    let t = tracker(&kv, 100);
    kv.put("user/a", "r1", 0).await;
    t.sync_state_on_start().await.unwrap();
    assert!(elected(&t, "user", "a").is_some());

    kv.fail_list.store(true, Ordering::SeqCst);
    assert!(t.resync_from_kv().await.is_err());
    t.cleanup_old_replicas(0).await;
    assert!(elected(&t, "user", "a").is_some());

    kv.fail_list.store(false, Ordering::SeqCst);
    *kv.fail_get.lock().unwrap() = Some("user/a".into());
    assert!(t.resync_from_kv().await.is_err());
    assert!(elected(&t, "user", "a").is_some());
    *kv.fail_get.lock().unwrap() = None;

    kv.inner.delete("user/a").await.unwrap();
    t.resync_from_kv().await.unwrap();
    assert_eq!(None, elected(&t, "user", "a"));
}

#[tokio::test]
async fn periodic_cleanup_reconciles_cache_entries_missing_from_the_kv() {
    let kv = ScriptedKv::new(0);
    let t = tracker(&kv, 100);
    kv.put("user/a", "r1", 0).await;
    kv.put("user/b", "r1", 0).await;
    t.sync_state_on_start().await.unwrap();
    assert_eq!(2, t.debug_user_cluster_count("user"));

    kv.inner.delete("user/a").await.unwrap();
    t.cleanup_old_replicas(0).await;
    assert_eq!(None, elected(&t, "user", "a"));
    assert!(elected(&t, "user", "b").is_some());
}

#[tokio::test]
async fn deletion_event_still_evicts_immediately() {
    let kv = ScriptedKv::new(1);
    let t = tracker(&kv, 100);
    kv.put("user/a", "r1", 0).await;
    let ctx = ServiceContext::background();
    let watch = t.start_watching(ctx.clone());
    wait_until("cluster a", || elected(&t, "user", "a").is_some()).await;
    kv.emit(Event::Deleted("user/a".into())).await;
    wait_until("eviction", || elected(&t, "user", "a").is_none()).await;
    ctx.cancel();
    watch.await.unwrap();
}
