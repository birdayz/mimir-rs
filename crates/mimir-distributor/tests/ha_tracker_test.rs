//! Ports of github.com/grafana/mimir/pkg/distributor/ha_tracker_test.go.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::services::ServiceContext;
use mimir_config::server::MemberlistConfig;
use mimir_distributor::errors::{ReplicasDidNotMatchError, TooManyClustersError};
use mimir_distributor::ha_tracker::{
    compute_update_timeout_jitter, find_ha_labels, merge_replica_desc, prefixed_client,
    DefaultHaTracker, HATrackerConfig, HaTracker, HaTrackerError, HaTrackerLimitsConfig,
};
use mimir_ring::kv::ha_replica::{replica_desc_codec, ReplicaDesc};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::memberlist::MemberlistKvClient;
use mimir_ring::kv::metrics::{new_metrics_client, registerer_with_kv_name, Registerer};
use mimir_ring::kv::{get_typed, KvClient, KvError};
use prometheus::proto::{MetricFamily, MetricType};
use prometheus::Registry;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn limits(update_ms: i64, failover_ms: i64) -> HaTrackerLimitsConfig {
    HaTrackerLimitsConfig {
        update_timeout: Duration::from_millis(update_ms as u64),
        update_timeout_jitter_max: Duration::ZERO,
        failover_timeout: Duration::from_millis(failover_ms as u64),
        ..HaTrackerLimitsConfig::default()
    }
}

fn config() -> HATrackerConfig {
    HATrackerConfig {
        enable_ha_tracker: true,
        ..HATrackerConfig::default()
    }
}

struct TestTracker {
    tracker: Arc<DefaultHaTracker>,
    client: Arc<dyn KvClient>,
}

impl TestTracker {
    fn new(
        client: Arc<dyn KvClient>,
        limits_cfg: HaTrackerLimitsConfig,
        reg: Option<&Registry>,
    ) -> Self {
        let client = match reg {
            Some(reg) => {
                let base = Registerer::new(reg).wrap_with_prefix("cortex_");
                let wrapped = registerer_with_kv_name(Some(&base), "distributor-hatracker")
                    .expect("KV registerer");
                new_metrics_client("inmemory", client, &wrapped).expect("KV metrics client")
            }
            None => client,
        };
        Self {
            tracker: Arc::new(DefaultHaTracker::new(
                config(),
                Arc::new(limits_cfg),
                Arc::clone(&client),
                reg,
            )),
            client,
        }
    }

    fn in_memory(limits_cfg: HaTrackerLimitsConfig, reg: Option<&Registry>) -> Self {
        Self::in_memory_with_prefix("prefix", limits_cfg, reg)
    }

    fn in_memory_with_prefix(
        prefix: &str,
        limits_cfg: HaTrackerLimitsConfig,
        reg: Option<&Registry>,
    ) -> Self {
        let raw: Arc<dyn KvClient> = Arc::new(InMemoryKv::new(replica_desc_codec()));
        let client = prefixed_client(raw, prefix);
        Self::new(client, limits_cfg, reg)
    }

    async fn check(
        &self,
        user: &str,
        cluster: &str,
        replica: &str,
        now: i64,
        sample: i64,
    ) -> Result<(), HaTrackerError> {
        self.tracker
            .check_replica(user, cluster, replica, now, sample)
            .await
    }

    async fn update_all(&self, now: i64) {
        self.tracker.update_kv_store_all(now).await;
    }

    async fn sync(&self) -> Result<(), HaTrackerError> {
        self.tracker.sync_state_on_start().await
    }

    fn info(
        &self,
        user: &str,
        cluster: &str,
    ) -> Option<mimir_distributor::ha_tracker::HaClusterInfoDebug> {
        self.tracker.debug_cluster(user, cluster)
    }
}

fn desc(
    replica: &str,
    received_at: i64,
    deleted_at: i64,
    elected_at: i64,
    changes: i64,
) -> ReplicaDesc {
    ReplicaDesc {
        replica: replica.to_string(),
        received_at,
        deleted_at,
        elected_at,
        elected_changes: changes,
    }
}

async fn check_replica_timestamp(
    t: &TestTracker,
    user: &str,
    cluster: &str,
    replica: &str,
    received_at: i64,
    elected_at: i64,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let got = t.info(user, cluster);
        let ok = got.as_ref().is_some_and(|info| {
            info.elected.replica == replica
                && info.elected.deleted_at == 0
                && info.elected.received_at == received_at
                && info.elected.elected_at - elected_at <= 1000
        });
        if ok {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cached replica mismatch: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_cluster_count(t: &TestTracker, user: &str, expected: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let got = t.tracker.debug_user_cluster_count(user);
        if got == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cluster count: expected {expected}, got {got}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_cache_absent(t: &TestTracker, user: &str, cluster: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if t.info(user, cluster).is_none() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cache entry was not removed"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn stored_desc(client: &dyn KvClient, key: &str) -> Option<ReplicaDesc> {
    get_typed::<ReplicaDesc>(client, key)
        .await
        .expect("read KV")
}

async fn check_deletion_state(
    t: &TestTracker,
    user: &str,
    cluster: &str,
    in_memory: bool,
    in_kv: bool,
    marked: bool,
) {
    wait_for_cluster_count(t, user, if in_memory { 1 } else { 0 }).await;
    let value = stored_desc(t.client.as_ref(), &format!("{user}/{cluster}")).await;
    assert_eq!(value.is_some(), in_kv, "KV existence");
    if let Some(value) = value {
        assert_eq!(value.deleted_at > 0, marked, "marked for deletion");
    }
}

fn metric_family<'a>(families: &'a [MetricFamily], name: &str) -> Option<&'a MetricFamily> {
    families.iter().find(|family| family.get_name() == name)
}

fn metric_value(family: &MetricFamily, labels: &[(&str, &str)]) -> Option<f64> {
    family.get_metric().iter().find_map(|metric| {
        let matches = labels.iter().all(|(name, value)| {
            metric
                .get_label()
                .iter()
                .any(|pair| pair.get_name() == *name && pair.get_value() == *value)
        });
        if !matches {
            return None;
        }
        Some(match family.get_field_type() {
            MetricType::COUNTER => metric.get_counter().get_value(),
            MetricType::GAUGE => metric.get_gauge().get_value(),
            _ => return None,
        })
    })
}

fn assert_kv_cas_metrics(reg: &Registry, failed: u64, successful: u64) {
    let families = reg.gather();
    let Some(family) = metric_family(&families, "cortex_kv_request_duration_seconds") else {
        assert_eq!(successful, 0, "KV request metric is absent");
        return;
    };
    let count_for = |code_prefix: &str| -> u64 {
        family
            .get_metric()
            .iter()
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|p| p.get_name() == "operation" && p.get_value() == "CAS")
                    && metric.get_label().iter().any(|p| {
                        p.get_name() == "status_code" && p.get_value().starts_with(code_prefix)
                    })
            })
            .map(|metric| metric.get_histogram().get_sample_count())
            .sum()
    };
    assert_eq!(count_for("5"), failed, "CAS 5xx count");
    assert!(
        count_for("2") > successful.saturating_sub(1),
        "CAS 2xx count must be > 0"
    );
}

struct CountingClient {
    inner: Arc<dyn KvClient>,
    list_calls: AtomicUsize,
    get_calls: AtomicUsize,
}

impl CountingClient {
    fn new(inner: Arc<dyn KvClient>) -> Self {
        Self {
            inner,
            list_calls: AtomicUsize::new(0),
            get_calls: AtomicUsize::new(0),
        }
    }

    fn list_calls(&self) -> usize {
        self.list_calls.load(Ordering::SeqCst)
    }

    fn get_calls(&self) -> usize {
        self.get_calls.load(Ordering::SeqCst)
    }
}

impl KvClient for CountingClient {
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> mimir_ring::kv::BoxFuture<'a, Result<Vec<String>, KvError>> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix)
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> mimir_ring::kv::BoxFuture<'a, Result<Option<Box<dyn std::any::Any + Send + Sync>>, KvError>>
    {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> mimir_ring::kv::BoxFuture<'a, Result<(), KvError>> {
        self.inner.delete(key)
    }

    fn cas<'a>(
        &'a self,
        key: &'a str,
        f: mimir_ring::kv::CasFn,
    ) -> mimir_ring::kv::BoxFuture<'a, Result<(), KvError>> {
        self.inner.cas(key, f)
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        f: mimir_ring::kv::WatchKeyFn,
    ) -> mimir_ring::kv::BoxFuture<'a, ()> {
        self.inner.watch_key(key, cancel, f)
    }

    fn watch_prefix<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        f: mimir_ring::kv::WatchPrefixFn,
    ) -> mimir_ring::kv::BoxFuture<'a, ()> {
        self.inner.watch_prefix(prefix, cancel, f)
    }
}

async fn memberlist_client(
    prefix: &str,
    notify_interval: Duration,
) -> TestResult<(
    Arc<dyn KvClient>,
    Arc<mimir_ring::kv::memberlist::MemberlistKv>,
)> {
    let codec = replica_desc_codec();
    let cfg = MemberlistConfig {
        bind_addr: vec!["127.0.0.1".to_string()],
        bind_port: 0,
        node_name: format!("ha-test-{}", rand::random::<u64>()),
        notify_interval: mimir_config::GoDuration::from_millis(notify_interval.as_millis() as i64),
        ..MemberlistConfig::default()
    };
    let kv =
        mimir_ring::kv::memberlist::MemberlistKv::start(cfg, vec![codec.clone()], "", None).await?;
    let inner: Arc<dyn KvClient> = Arc::new(MemberlistKvClient::new(Arc::clone(&kv), codec)?);
    Ok((prefixed_client(inner, prefix), kv))
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestReplicaDescMerge
#[test]
fn replica_desc_merge() {
    let now = now_ms();
    let first = || desc("r1", now, 0, now, 1);
    let first_higher = || desc("r1", now + 5, 0, now, 1);
    let second = || desc("r2", now, 0, now + 5, 2);
    let third = || desc("r3", now, 0, now + 10, 3);
    let merge = |a: &ReplicaDesc, b: &ReplicaDesc| {
        let mut a = a.clone();
        let change = merge_replica_desc(&mut a, b);
        (a, change)
    };

    let (got, change) = merge(&first(), &first_higher());
    assert_eq!(got, first_higher());
    assert_eq!(change, Some(first_higher()));
    let (_, change) = merge(&first(), &first());
    assert_eq!(change, None);

    let (left, _) = merge(&first(), &second());
    let (right, _) = merge(&second(), &first());
    assert_eq!(left, right, "commutative");
    assert_eq!(left, second());

    let (left, _) = merge(&first(), &second());
    let (left, _) = merge(&left, &third());
    let (right, _) = merge(&second(), &third());
    let (right, _) = merge(&first(), &right);
    assert_eq!(left, right, "associative");
    assert_eq!(left, third());

    let (merged, _) = merge(&first(), &second());
    let (_, change) = merge(&merged, &first());
    assert_eq!(change, None, "idempotent");
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHaTrackerWithMemberList
#[tokio::test]
async fn ha_tracker_with_member_list() -> TestResult {
    let (client, kv) = memberlist_client("ha-tracker/", Duration::from_millis(25)).await?;
    let t = TestTracker::new(client, limits(100, 2), None);
    let start = now_ms();
    t.check("user", "cluster", "r1", start, start).await?;
    assert!(t
        .check("user", "cluster", "r2", start, start)
        .await
        .is_err());

    let now = start + 102;
    assert!(t.check("user", "cluster", "r2", now, now).await.is_err());
    t.update_all(now).await;
    check_replica_timestamp(&t, "user", "cluster", "r2", now, now).await;
    t.check("user", "cluster", "r2", now, now).await?;
    assert!(t.check("user", "cluster", "r1", now, now).await.is_err());
    kv.shutdown().await;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHaTrackerWithMemberlistWhenReplicaDescIsMarkedDeletedThenKVStoreUpdateIsNotFailing
#[tokio::test]
async fn ha_tracker_with_memberlist_when_replica_desc_is_marked_deleted_then_kvstore_update_is_not_failing(
) -> TestResult {
    let t = TestTracker::in_memory(limits(100, 2), None);
    let ctx = ServiceContext::background();
    let watch = t.tracker.start_watching(ctx.clone());
    let start = now_ms();
    tokio::time::sleep(Duration::from_millis(20)).await;
    t.check("tenant", "cluster", "r1", start, start).await?;
    mimir_ring::kv::cas_typed::<ReplicaDesc, _>(t.client.as_ref(), "tenant/cluster", |current| {
        let mut d = current.cloned().expect("entry exists");
        d.deleted_at = now_ms();
        Ok(Some((d, true)))
    })
    .await?;
    wait_for_cache_absent(&t, "tenant", "cluster").await;

    let now = start + 102;
    t.check("tenant", "cluster", "r2", now, now).await?;
    let err = t
        .check("tenant", "cluster", "r1", now, now)
        .await
        .unwrap_err();
    match err {
        HaTrackerError::ReplicasDidNotMatch(e) => {
            assert_eq!(e, ReplicasDidNotMatchError::new("r1", "r2"))
        }
        other => panic!("expected replicas-did-not-match, got {other:?}"),
    }
    ctx.cancel();
    watch.await?;
    Ok(())
}

#[tokio::test]
async fn hatracker_recreating_deleted_entry_sets_elected_at() -> TestResult {
    let t = TestTracker::in_memory(limits(100, 2), None);
    let t0 = now_ms();
    let tombstone = desc("r1", t0, t0, t0, 3);
    let stored = tombstone.clone();
    mimir_ring::kv::cas_typed::<ReplicaDesc, _>(t.client.as_ref(), "tenant/cluster", move |_| {
        Ok(Some((stored.clone(), true)))
    })
    .await?;

    let now = t0 + 1000;
    t.check("tenant", "cluster", "r2", now, now).await?;
    let got = stored_desc(t.client.as_ref(), "tenant/cluster")
        .await
        .expect("entry exists");
    assert_eq!(got.replica, "r2");
    assert_eq!(got.deleted_at, 0);
    assert_eq!(got.elected_at, now);
    assert_eq!(got.elected_changes, 0);

    let mut left = tombstone.clone();
    merge_replica_desc(&mut left, &got);
    assert_eq!(left, got);
    let mut right = got.clone();
    merge_replica_desc(&mut right, &tombstone);
    assert_eq!(right, got);
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCacheSyncOnStart
#[tokio::test]
async fn hatracker_cache_sync_on_start() -> TestResult {
    let inner: Arc<dyn KvClient> = Arc::new(InMemoryKv::new(replica_desc_codec()));
    let counting = Arc::new(CountingClient::new(Arc::clone(&inner)));
    let t = TestTracker::new(
        Arc::clone(&counting) as Arc<dyn KvClient>,
        limits(100, 2),
        None,
    );
    t.sync().await?;
    assert_eq!(counting.list_calls(), 1);
    assert_eq!(counting.get_calls(), 0);
    t.check("user", "c1", "r1", now_ms(), now_ms()).await?;

    let counting2 = Arc::new(CountingClient::new(Arc::clone(&inner)));
    let t2 = TestTracker::new(
        Arc::clone(&counting2) as Arc<dyn KvClient>,
        limits(100, 2),
        None,
    );
    t2.sync().await?;
    assert_eq!(counting2.list_calls(), 1);
    assert_eq!(counting2.get_calls(), 1);
    let err = t2
        .check("user", "c1", "r2", now_ms(), now_ms())
        .await
        .unwrap_err();
    match err {
        HaTrackerError::ReplicasDidNotMatch(e) => {
            assert_eq!(e, ReplicasDidNotMatchError::new("r2", "r1"))
        }
        other => panic!("expected replicas-did-not-match, got {other:?}"),
    }
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerWatchPrefixAssignment
#[tokio::test]
async fn hatracker_watch_prefix_assignment() -> TestResult {
    let (client, kv) = memberlist_client("prefix", Duration::from_millis(10)).await?;
    let t = TestTracker::new(client, limits(1, 2), None);
    let ctx = ServiceContext::background();
    let watch = t.tracker.start_watching(ctx.clone());
    let now = now_ms();
    t.check("user", "c1", "r1", now, now).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", now, now).await;
    ctx.cancel();
    watch.await?;
    kv.shutdown().await;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaOverwriteTimeout
#[tokio::test]
async fn hatracker_check_replica_overwrite_timeout() -> TestResult {
    let t = TestTracker::in_memory(limits(100, 1000), None);
    let now = now_ms();
    t.check("user", "test", "replica1", now, now).await?;
    assert!(t.check("user", "test", "replica2", now, now).await.is_err());
    let now = now + 1100;
    assert!(t.check("user", "test", "replica2", now, now).await.is_err());
    t.update_all(now).await;
    check_replica_timestamp(&t, "user", "test", "replica2", now, now).await;
    t.check("user", "test", "replica2", now, now).await?;
    assert!(t.check("user", "test", "replica1", now, now).await.is_err());
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaMultiCluster
#[tokio::test]
async fn hatracker_check_replica_multi_cluster() -> TestResult {
    let reg = Registry::new();
    let t = TestTracker::in_memory(limits(100, 1000), Some(&reg));
    let now = now_ms();
    t.check("user", "c1", "replica1", now, now).await?;
    t.check("user", "c2", "replica1", now, now).await?;
    assert!(t.check("user", "c1", "replica2", now, now).await.is_err());
    assert!(t.check("user", "c2", "replica2", now, now).await.is_err());
    t.check("user", "c1", "replica1", now, now).await?;
    t.check("user", "c2", "replica1", now, now).await?;
    assert_kv_cas_metrics(&reg, 0, 1);
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaMultiClusterTimeout
#[tokio::test]
async fn hatracker_check_replica_multi_cluster_timeout() -> TestResult {
    let reg = Registry::new();
    let t = TestTracker::in_memory(limits(100, 1000), Some(&reg));
    let now = now_ms();
    t.check("user", "c1", "replica1", now, now).await?;
    t.check("user", "c2", "replica1", now, now).await?;
    assert!(t.check("user", "c1", "replica2", now, now).await.is_err());
    assert!(t.check("user", "c2", "replica2", now, now).await.is_err());
    let now = now + 500;
    t.check("user", "c2", "replica1", now, now).await?;
    assert!(t.check("user", "c1", "replica2", now, now).await.is_err());
    assert!(t.check("user", "c2", "replica2", now, now).await.is_err());
    let now = now + 1100;
    assert!(t.check("user", "c1", "replica2", now, now).await.is_err());
    t.update_all(now).await;
    check_replica_timestamp(&t, "user", "c1", "replica2", now, now).await;
    t.check("user", "c1", "replica2", now, now).await?;
    assert!(t.check("user", "c1", "replica1", now, now).await.is_err());
    t.check("user", "c2", "replica1", now, now).await?;
    assert_kv_cas_metrics(&reg, 0, 1);
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaUpdateTimeout
#[tokio::test]
async fn hatracker_check_replica_update_timeout() -> TestResult {
    let t = TestTracker::in_memory(limits(1000, 1000), None);
    let start = now_ms();
    t.check("user", "c1", "r1", start, start).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", start, start).await;
    t.check("user", "c1", "r1", start, start).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", start, start).await;

    let update = start + 500;
    t.update_all(update).await;
    t.check("user", "c1", "r1", update, update).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", start, start).await;

    let received_at = update;
    let update = start + 1100;
    t.update_all(update).await;
    check_replica_timestamp(&t, "user", "c1", "r1", received_at, received_at).await;
    t.check("user", "c1", "r1", update, update).await?;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaShouldFixZeroElectedAtTimestamp
#[tokio::test]
async fn hatracker_check_replica_should_fix_zero_elected_at_timestamp() -> TestResult {
    let t = TestTracker::in_memory(limits(1000, 1000), None);
    let initial = now_ms();
    mimir_ring::kv::cas_typed::<ReplicaDesc, _>(t.client.as_ref(), "user/c1", move |_| {
        Ok(Some((desc("r1", initial, 0, 0, 0), true)))
    })
    .await?;
    t.sync().await?;
    check_replica_timestamp(&t, "user", "c1", "r1", initial, 0).await;

    let updated = initial + 2000;
    t.check("user", "c1", "r1", updated, updated).await?;
    t.update_all(updated).await;
    check_replica_timestamp(&t, "user", "c1", "r1", updated, updated).await;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaMultiUser
#[tokio::test]
async fn hatracker_check_replica_multi_user() -> TestResult {
    let t = TestTracker::in_memory(limits(100, 1000), None);
    let now = now_ms();
    t.check("user1", "c1", "r1", now, now).await?;
    check_replica_timestamp(&t, "user1", "c1", "r1", now, now).await;
    t.check("user2", "c1", "r1", now, now).await?;
    check_replica_timestamp(&t, "user2", "c1", "r1", now, now).await;
    let updated = now + 1100;
    t.check("user1", "c1", "r1", updated, updated).await?;
    t.update_all(updated).await;
    check_replica_timestamp(&t, "user1", "c1", "r1", updated, updated).await;
    check_replica_timestamp(&t, "user2", "c1", "r1", now, now).await;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaUpdateTimeoutJitter
#[tokio::test]
async fn hatracker_check_replica_update_timeout_jitter() -> TestResult {
    let cases = [
        ("not expired without jitter", 0, 14_000, 5_000),
        ("expired without jitter", 0, 15_000, 15_000),
        ("not expired with jitter", 2_000, 16_000, 5_000),
        ("expired with jitter", 2_000, 17_000, 17_000),
    ];
    for (name, jitter_ms, update_at, expected_received_at) in cases {
        let t = TestTracker::in_memory(limits(10_000, 1000), None);
        let jitter = Duration::from_millis(jitter_ms);
        t.tracker.set_compute_update_timeout_jitter(move |_| jitter);
        let start = 5_000;
        t.check("user1", "cluster", "replica-1", start, start)
            .await?;
        check_replica_timestamp(&t, "user1", "cluster", "replica-1", start, start).await;
        t.check("user1", "cluster", "replica-1", update_at, update_at)
            .await?;
        t.update_all(update_at).await;
        check_replica_timestamp(
            &t,
            "user1",
            "cluster",
            "replica-1",
            expected_received_at,
            expected_received_at,
        )
        .await;
        assert!(
            expected_received_at == start || update_at - start >= 10_000,
            "{name}"
        );
    }
    assert_eq!(
        compute_update_timeout_jitter(Duration::ZERO),
        Duration::ZERO
    );
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerFindHALabels
#[test]
fn hatracker_find_halabels() {
    let pairs = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect::<Vec<_>>()
    };
    let cases = [
        (
            &[
                ("__name__", "foo"),
                ("bar", "baz"),
                ("sample", "1"),
                ("replica", "1"),
            ][..],
            ("", "1"),
        ),
        (
            &[
                ("__name__", "foo"),
                ("bar", "baz"),
                ("sample", "1"),
                ("cluster", "cluster-2"),
            ][..],
            ("cluster-2", ""),
        ),
        (
            &[
                ("__name__", "foo"),
                ("bar", "baz"),
                ("sample", "1"),
                ("replica", "3"),
                ("cluster", "cluster-3"),
            ][..],
            ("cluster-3", "3"),
        ),
    ];
    for (input, expected) in cases {
        let owned = pairs(input);
        assert_eq!(
            find_ha_labels("replica", "cluster", &owned),
            (expected.0.to_string(), expected.1.to_string())
        );
    }
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerConfig_ShouldCustomizePrefixDefaultValue
#[test]
fn hatracker_config_should_customize_prefix_default_value() {
    let mut ha = HATrackerConfig::default();
    ha.register_defaults();
    assert_eq!(ha.kvstore.prefix, "ha-tracker/");
    assert_ne!(
        ha.kvstore.prefix,
        mimir_config::ingester::KVStoreConfig::default().prefix
    );
    assert_eq!(ha.kvstore.store, "memberlist");
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerClustersLimit
#[tokio::test]
async fn hatracker_clusters_limit() -> TestResult {
    let cfg = HaTrackerLimitsConfig {
        max_clusters: 2,
        ..limits(1000, 1000)
    };
    let t = TestTracker::in_memory(cfg, None);
    let now = now_ms();
    t.check("user", "a", "a1", now, now).await?;
    wait_for_cluster_count(&t, "user", 1).await;
    t.check("user", "b", "b1", now, now).await?;
    wait_for_cluster_count(&t, "user", 2).await;
    let err = t.check("user", "c", "c1", now, now).await.unwrap_err();
    match err {
        HaTrackerError::TooManyClusters(e) => assert_eq!(e, TooManyClustersError::new(2)),
        other => panic!("expected too-many-clusters, got {other:?}"),
    }

    let now = now + 5000;
    assert!(t.check("user", "b", "b2", now, now).await.is_err());
    t.update_all(now).await;
    check_replica_timestamp(&t, "user", "b", "b2", now, now).await;
    t.check("user", "b", "b2", now, now).await?;
    wait_for_cluster_count(&t, "user", 2).await;
    t.tracker.cleanup_old_replicas(now).await;
    wait_for_cluster_count(&t, "user", 1).await;

    t.check("user", "c", "c1", now, now).await?;
    wait_for_cluster_count(&t, "user", 2).await;
    let err = t.check("user", "a", "a2", now, now).await.unwrap_err();
    assert!(matches!(err, HaTrackerError::TooManyClusters(_)));

    let now = now + 5000;
    t.tracker.cleanup_old_replicas(now).await;
    wait_for_cluster_count(&t, "user", 0).await;
    t.check("user", "a", "a1", now, now).await?;
    wait_for_cluster_count(&t, "user", 1).await;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATracker_MetricsCleanup
#[tokio::test]
async fn hatracker_metrics_cleanup() -> TestResult {
    let reg = Registry::new();
    let t = TestTracker::in_memory(limits(1000, 1000), Some(&reg));
    t.tracker
        .elected_replica_changes
        .with_label_values(&["userA", "cluster1"])
        .inc_by(5.0);
    t.tracker
        .elected_replica_changes
        .with_label_values(&["userA", "cluster2"])
        .inc_by(8.0);
    t.tracker
        .elected_replica_changes
        .with_label_values(&["userB", "cluster"])
        .inc_by(10.0);
    t.tracker
        .elected_replica_timestamp
        .with_label_values(&["userA", "cluster1"])
        .add(5.0);
    t.tracker
        .elected_replica_timestamp
        .with_label_values(&["userA", "cluster2"])
        .add(8.0);
    t.tracker
        .elected_replica_timestamp
        .with_label_values(&["userB", "cluster"])
        .add(10.0);
    t.tracker
        .kv_cas_calls
        .with_label_values(&["userA", "cluster1"])
        .inc_by(5.0);
    t.tracker
        .kv_cas_calls
        .with_label_values(&["userA", "cluster2"])
        .inc_by(8.0);
    t.tracker
        .kv_cas_calls
        .with_label_values(&["userB", "cluster"])
        .inc_by(10.0);

    let assert_values = |families: &[MetricFamily], user_a: bool| {
        for name in [
            "cortex_ha_tracker_elected_replica_changes_total",
            "cortex_ha_tracker_elected_replica_timestamp_seconds",
            "cortex_ha_tracker_kv_store_cas_total",
        ] {
            let family = metric_family(families, name).unwrap_or_else(|| panic!("missing {name}"));
            assert_eq!(
                metric_value(family, &[("user", "userB"), ("cluster", "cluster")]),
                Some(10.0)
            );
            assert_eq!(
                metric_value(family, &[("user", "userA"), ("cluster", "cluster1")]).is_some(),
                user_a
            );
        }
    };
    assert_values(&reg.gather(), true);
    t.tracker.cleanup_ha_tracker_metrics_for_user("userA");
    assert_values(&reg.gather(), false);
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATracker_RecordElectedReplicaStatus
#[tokio::test]
async fn hatracker_record_elected_replica_status() -> TestResult {
    let reg = Registry::new();
    let t = TestTracker::in_memory(limits(1000, 1000), Some(&reg));
    let metric = "cortex_ha_tracker_elected_replica_status";
    t.tracker
        .update_cache("user", "c1", &desc("r1", 0, 0, 0, 0));
    assert!(metric_family(&reg.gather(), metric).is_none());

    t.tracker.set_enable_elected_replica_metric(true);
    t.tracker
        .update_cache("user", "c1", &desc("r2", 0, 0, 0, 0));
    let families = reg.gather();
    let family = metric_family(&families, metric).expect("elected replica status");
    assert_eq!(
        metric_value(
            family,
            &[("user", "user"), ("cluster", "c1"), ("replica", "r2")]
        ),
        Some(1.0)
    );

    t.tracker
        .update_cache("user", "c1", &desc("r3", 0, 0, 0, 0));
    let families = reg.gather();
    let family = metric_family(&families, metric).expect("elected replica status");
    assert_eq!(
        metric_value(
            family,
            &[("user", "user"), ("cluster", "c1"), ("replica", "r2")]
        ),
        None
    );
    assert_eq!(
        metric_value(
            family,
            &[("user", "user"), ("cluster", "c1"), ("replica", "r3")]
        ),
        Some(1.0)
    );
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerCheckReplicaCleanup
#[tokio::test]
async fn hatracker_check_replica_cleanup() -> TestResult {
    let reg = Registry::new();
    let t = TestTracker::in_memory(limits(1000, 1000), Some(&reg));
    let now = now_ms();
    t.check("user", "c1", "r1", now, now).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", now, now).await;
    check_deletion_state(&t, "user", "c1", true, true, false).await;

    t.tracker.cleanup_old_replicas(now + 1000).await;
    check_deletion_state(&t, "user", "c1", false, true, true).await;

    let now = now_ms();
    t.check("user", "c1", "r1", now, now).await?;
    check_replica_timestamp(&t, "user", "c1", "r1", now, now).await;
    check_deletion_state(&t, "user", "c1", true, true, false).await;

    t.tracker.cleanup_old_replicas(now + 1000).await;
    check_deletion_state(&t, "user", "c1", false, true, true).await;
    t.tracker.cleanup_old_replicas(now_ms() + 5000).await;
    check_deletion_state(&t, "user", "c1", false, false, false).await;

    let families = reg.gather();
    for (name, expected) in [
        (
            "cortex_ha_tracker_replicas_cleanup_marked_for_deletion_total",
            2.0,
        ),
        ("cortex_ha_tracker_replicas_cleanup_deleted_total", 1.0),
        (
            "cortex_ha_tracker_replicas_cleanup_delete_failed_total",
            0.0,
        ),
    ] {
        let family = metric_family(&families, name).unwrap_or_else(|| panic!("missing {name}"));
        assert_eq!(metric_value(family, &[]), Some(expected), "{name}");
    }
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATrackerChangeInElectedReplicaClearsLastSeenTimestamp
#[tokio::test]
async fn hatracker_change_in_elected_replica_clears_last_seen_timestamp() -> TestResult {
    let inner: Arc<dyn KvClient> = Arc::new(InMemoryKv::new(replica_desc_codec()));
    let t1 = TestTracker::new(
        prefixed_client(Arc::clone(&inner), "prefix"),
        limits(5000, 5000),
        None,
    );
    let t2 = TestTracker::new(
        prefixed_client(Arc::clone(&inner), "prefix"),
        limits(5000, 5000),
        None,
    );
    let ctx = ServiceContext::background();
    let w1 = t1.tracker.start_watching(ctx.clone());
    let w2 = t2.tracker.start_watching(ctx.clone());

    let now = now_ms();
    tokio::time::sleep(Duration::from_millis(20)).await;
    t1.check("user", "cluster", "first", now, now).await?;
    check_replica_timestamp(&t1, "user", "cluster", "first", now, now).await;
    check_replica_timestamp(&t2, "user", "cluster", "first", now, now).await;

    let now = now + 10_000;
    t1.check("user", "cluster", "first", now, now).await?;
    assert!(t2
        .check("user", "cluster", "second", now, now)
        .await
        .is_err());
    t2.update_all(now).await;
    check_replica_timestamp(&t1, "user", "cluster", "second", now, now).await;
    assert_eq!(
        t1.info("user", "cluster")
            .expect("info")
            .elected_last_seen_timestamp,
        0
    );

    let now = now + 9000;
    assert!(t1
        .check("user", "cluster", "first", now, now)
        .await
        .is_err());
    let now = now + 1000;
    assert!(t2
        .check("user", "cluster", "first", now, now)
        .await
        .is_err());
    t1.update_all(now).await;
    check_replica_timestamp(&t2, "user", "cluster", "first", now - 1000, now - 1000).await;
    assert_eq!(
        t2.info("user", "cluster")
            .expect("info")
            .elected_last_seen_timestamp,
        now
    );

    ctx.cancel();
    w1.await?;
    w2.await?;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATracker_UserSpecificTimeouts
#[tokio::test]
async fn hatracker_user_specific_timeouts() -> TestResult {
    const USER: &str = "test-user";
    let mut per_user = HashMap::new();
    per_user.insert(
        USER.to_string(),
        HaTrackerLimitsConfig {
            update_timeout: Duration::from_secs(5),
            update_timeout_jitter_max: Duration::ZERO,
            failover_timeout: Duration::from_secs(10),
            ..HaTrackerLimitsConfig::default()
        },
    );
    let cfg = HaTrackerLimitsConfig {
        update_timeout: Duration::from_secs(15),
        update_timeout_jitter_max: Duration::ZERO,
        failover_timeout: Duration::from_secs(30),
        per_user,
        ..HaTrackerLimitsConfig::default()
    };
    let t = TestTracker::in_memory(cfg, None);
    assert_eq!(
        t.tracker.user_timeouts_for_test(USER).0,
        Duration::from_secs(5)
    );
    assert_eq!(
        t.tracker.user_timeouts_for_test(USER).2,
        Duration::from_secs(10)
    );

    let now = now_ms();
    t.tracker
        .update_kv_store(USER, "test-cluster", "test-replica", now, now, now)
        .await?;
    let info = t.info(USER, "test-cluster").expect("info");
    assert_eq!(info.elected.replica, "test-replica");
    let first_received = info.elected.received_at;

    let now = now + 2000;
    t.tracker
        .update_kv_store(USER, "test-cluster", "test-replica", now, now, now)
        .await?;
    assert_eq!(
        t.info(USER, "test-cluster")
            .expect("info")
            .elected
            .received_at,
        first_received
    );

    let now = now + 5000;
    t.tracker
        .update_kv_store(USER, "test-cluster", "test-replica", now, now, now)
        .await?;
    assert_eq!(
        t.info(USER, "test-cluster")
            .expect("info")
            .elected
            .received_at,
        now
    );
    t.tracker
        .update_kv_store(USER, "test-cluster", "test-other-replica", now, now, now)
        .await?;
    assert_eq!(
        t.info(USER, "test-cluster").expect("info").elected.replica,
        "test-replica"
    );

    let now = now + 10_000;
    t.tracker
        .update_kv_store(USER, "test-cluster", "test-other-replica", now, now, now)
        .await?;
    assert_eq!(
        t.info(USER, "test-cluster").expect("info").elected.replica,
        "test-other-replica"
    );
    Ok(())
}

async fn sample_time_failover(sample_timeout_ms: i64) -> TestResult {
    let cfg = HaTrackerLimitsConfig {
        failover_sample_timeout: Duration::from_millis(sample_timeout_ms as u64),
        ..limits(15_000, 30_000)
    };
    let t = TestTracker::in_memory(cfg, None);
    let now = now_ms();
    let sample_time = now - 20_000;
    t.check("test-user", "test-cluster", "replica-1", now, sample_time)
        .await?;

    let now2 = now + 30_000;
    let sample_time2 = sample_time + 30_000;
    assert!(t
        .check("test-user", "test-cluster", "replica-2", now2, sample_time2)
        .await
        .is_err());
    t.update_all(now2).await;
    check_replica_timestamp(&t, "test-user", "test-cluster", "replica-1", now, now).await;

    let now3 = now2 + 20_000;
    let sample_time3 = sample_time2 + 20_000;
    assert!(t
        .check("test-user", "test-cluster", "replica-2", now3, sample_time3)
        .await
        .is_err());
    t.update_all(now2).await;
    check_replica_timestamp(&t, "test-user", "test-cluster", "replica-2", now3, now3).await;
    t.check("test-user", "test-cluster", "replica-2", now3, sample_time3)
        .await?;
    Ok(())
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATracker_UseSampleTimeForFailoverEnabled
#[tokio::test]
async fn hatracker_use_sample_time_for_failover_enabled() -> TestResult {
    sample_time_failover(30_000).await
}

// Upstream: pkg/distributor/ha_tracker_test.go::TestHATracker_UseSampleTimeForFailoverDisabled
#[tokio::test]
async fn hatracker_use_sample_time_for_failover_disabled() -> TestResult {
    let t = TestTracker::in_memory(limits(15_000, 30_000), None);
    let now = now_ms();
    let sample_time = now - 20_000;
    t.check("test-user", "test-cluster", "replica-1", now, sample_time)
        .await?;
    let now2 = now + 30_000;
    let sample_time2 = sample_time + 30_000;
    assert!(t
        .check("test-user", "test-cluster", "replica-2", now2, sample_time2)
        .await
        .is_err());
    t.update_all(now2).await;
    check_replica_timestamp(&t, "test-user", "test-cluster", "replica-2", now2, now2).await;
    t.check("test-user", "test-cluster", "replica-2", now2, sample_time2)
        .await?;
    Ok(())
}

// Go's WatchPrefix loop never re-lists the KV prefix; the old 250ms poll listed it continuously.
// The supervised watch lists exactly once more, right after subscribing, to close the gap
// between the startup listing and the subscription; a healthy watch never lists again.
#[tokio::test]
async fn ha_tracker_watch_does_not_poll_the_kv_prefix() -> TestResult {
    let raw: Arc<dyn KvClient> = Arc::new(InMemoryKv::new(replica_desc_codec()));
    let counting = Arc::new(CountingClient::new(prefixed_client(raw, "prefix")));
    let t = TestTracker::new(Arc::clone(&counting) as Arc<dyn KvClient>, limits(100, 2), None);
    t.sync().await?;
    assert_eq!(1, counting.list_calls());

    let ctx = ServiceContext::background();
    let watch = t.tracker.start_watching(ctx.clone());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while counting.list_calls() < 2 {
        assert!(std::time::Instant::now() < deadline, "no sync after subscribing");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        2,
        counting.list_calls(),
        "a healthy watch must not list the whole prefix"
    );
    ctx.cancel();
    watch.await?;
    Ok(())
}
