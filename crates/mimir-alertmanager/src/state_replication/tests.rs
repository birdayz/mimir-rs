// Upstream test ports for state_replication.go. The fakes mirror the Go test
// helpers in state_replication_test.go.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, ServiceContext, ServiceError,
    State as ServiceState,
};
use parking_lot::Mutex;

use super::*;
use crate::alertspb::{FullStateDesc, NotFound};
use crate::alertstore::{AlertStore, AlertStoreError};

const TEST_USER: &str = "user-1";

#[derive(Default)]
struct FakeState {
    binary: Vec<u8>,
    merges: Mutex<Vec<Vec<u8>>>,
}

#[async_trait]
impl ClusterState for FakeState {
    fn marshal_binary(&self) -> Result<Vec<u8>, String> {
        Ok(self.binary.clone())
    }
    fn merge(&self, data: &[u8]) -> Result<(), String> {
        self.merges.lock().push(data.to_vec());
        Ok(())
    }
}

#[derive(Clone, Default)]
struct ReadStateResult {
    res: Vec<FullState>,
    err: Option<String>,
    blocking: bool,
}

type OnSend = Arc<dyn Fn(&Part) + Send + Sync>;

#[derive(Default)]
struct FakeReplicator {
    results: Mutex<BTreeMap<String, Part>>,
    sent: Mutex<Vec<Part>>,
    read: Mutex<ReadStateResult>,
    block_replication: Mutex<bool>,
    fail_replication: Mutex<bool>,
    max_part_size: Mutex<Option<usize>>,
    delivered: Mutex<Vec<Part>>,
    on_send: Mutex<Option<OnSend>>,
}

#[async_trait]
impl Replicator for FakeReplicator {
    async fn replicate_state_for_user(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        self.results
            .lock()
            .insert(user_id.to_string(), part.clone());
        self.sent.lock().push(part.clone());
        let on_send = self.on_send.lock().clone();
        if let Some(on_send) = on_send {
            on_send(part);
        }
        if *self.block_replication.lock() {
            std::future::pending::<()>().await;
        }
        if *self.fail_replication.lock() {
            return Err(ReplicateError::Message("context deadline exceeded".into()));
        }
        if self
            .max_part_size
            .lock()
            .is_some_and(|max| part.data.len() > max)
        {
            return Err(ReplicateError::Rejected(
                "grpc: received message larger than max".into(),
            ));
        }
        self.delivered.lock().push(part.clone());
        Ok(())
    }
    fn position_for_user(&self, _user_id: &str) -> usize {
        0
    }
    async fn read_full_state_for_user(
        &self,
        user_id: &str,
        _deadline: tokio::time::Instant,
    ) -> Result<Vec<FullState>, ReplicateError> {
        if user_id != TEST_USER {
            return Err(ReplicateError::Message("unexpected userID".into()));
        }
        let read = self.read.lock().clone();
        if read.blocking {
            std::future::pending::<()>().await;
        }
        match read.err {
            Some(err) if err == AllReplicasUserNotFound.to_string() => {
                Err(ReplicateError::AllReplicasUserNotFound)
            }
            Some(err) => Err(ReplicateError::Message(err)),
            None => Ok(read.res),
        }
    }
}

#[derive(Default)]
struct FakeAlertStore {
    states: Mutex<BTreeMap<String, FullStateDesc>>,
    hang_get: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl AlertStore for FakeAlertStore {
    async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(Vec::new())
    }
    async fn get_alert_configs(
        &self,
        _: &[String],
    ) -> Result<BTreeMap<String, crate::alertspb::AlertConfigDesc>, AlertStoreError> {
        Ok(BTreeMap::new())
    }
    async fn get_alert_config(
        &self,
        _: &str,
    ) -> Result<crate::alertspb::AlertConfigDesc, AlertStoreError> {
        Err(NotFound.into())
    }
    async fn set_alert_config(
        &self,
        _: &crate::alertspb::AlertConfigDesc,
    ) -> Result<(), AlertStoreError> {
        Ok(())
    }
    async fn delete_alert_config(&self, _: &str) -> Result<(), AlertStoreError> {
        Ok(())
    }
    async fn list_users_with_full_state(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(self.states.lock().keys().cloned().collect())
    }
    async fn get_full_state(&self, user: &str) -> Result<FullStateDesc, AlertStoreError> {
        if self.hang_get.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.states
            .lock()
            .get(user)
            .cloned()
            .ok_or_else(|| NotFound.into())
    }
    async fn set_full_state(
        &self,
        user: &str,
        state: &FullStateDesc,
    ) -> Result<(), AlertStoreError> {
        self.states.lock().insert(user.to_string(), state.clone());
        Ok(())
    }
    async fn delete_full_state(&self, user: &str) -> Result<(), AlertStoreError> {
        self.states.lock().remove(user);
        Ok(())
    }
}

fn replicator() -> Arc<FakeReplicator> {
    Arc::new(FakeReplicator::default())
}

fn store() -> Arc<FakeAlertStore> {
    Arc::new(FakeAlertStore::default())
}

fn new_state(
    user: &str,
    replication_factor: usize,
    replicator: Arc<dyn Replicator>,
    store: Arc<dyn AlertStore>,
    registry: &prometheus::Registry,
) -> Arc<ReplicatedState> {
    ReplicatedState::new(
        user.to_string(),
        replication_factor,
        replicator,
        store,
        Duration::ZERO,
        Some(registry),
    )
}

fn part(key: &str, data: &[u8]) -> Part {
    Part {
        key: key.to_string(),
        data: data.to_vec(),
    }
}

fn full_state(parts: Vec<Part>) -> FullState {
    FullState { parts }
}

fn metric_value(registry: &prometheus::Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

fn outcome(registry: &prometheus::Registry, outcome: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == "alertmanager_state_initial_sync_completed_total")
        .and_then(|family| {
            family.get_metric().iter().find(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "outcome" && label.get_value() == outcome)
            })
        })
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

async fn start(state: &ReplicatedState) -> Result<(), ServiceError> {
    start_and_await_running(ServiceContext::background(), state).await
}

async fn stop(state: &ReplicatedState) -> Result<(), ServiceError> {
    stop_and_await_terminated(ServiceContext::background(), state).await
}

// Upstream: pkg/alertmanager/state_replication_test.go::TestStateReplication
#[tokio::test]
async fn test_state_replication() {
    struct Case {
        name: &'static str,
        replication_factor: usize,
        replication_results: usize,
        store_results: BTreeMap<String, Part>,
        initial_sync_outcome: &'static str,
    }
    let cases = [
        Case {
            name: "with a replication factor of <= 1, state is not replicated but loaded from storage.",
            replication_factor: 1,
            replication_results: 0,
            store_results: BTreeMap::from([(TEST_USER.to_string(), part("nflog", b"OK"))]),
            initial_sync_outcome: SYNC_FROM_STORAGE,
        },
        Case {
            name: "with a replication factor of > 1, state is broadcasted for replication.",
            replication_factor: 3,
            replication_results: 1,
            store_results: BTreeMap::new(),
            initial_sync_outcome: SYNC_FROM_REPLICA,
        },
    ];

    for case in cases {
        let registry = prometheus::Registry::new();
        let fake_replicator = replicator();
        let fake_store = store();
        for (user, part) in &case.store_results {
            fake_store
                .set_full_state(user, &FullStateDesc {
                    state: Some(full_state(vec![part.clone()])),
                })
                .await
                .unwrap();
        }
        let state = new_state(
            TEST_USER,
            case.replication_factor,
            fake_replicator.clone(),
            fake_store,
            &registry,
        );
        assert!(!state.ready());
        let ctx = ServiceContext::background().with_timeout(Duration::from_millis(100));
        assert_eq!(
            state.await_running_ctx(ctx).await,
            Err(ServiceError::DeadlineExceeded),
            "{}",
            case.name
        );
        start(&state).await.unwrap();
        assert!(state.ready());
        let ctx = ServiceContext::background().with_timeout(Duration::from_millis(100));
        state.await_running_ctx(ctx).await.unwrap();

        let channel = state.add_state("nflog".into(), Arc::new(FakeState::default()));
        channel.broadcast(b"OK".to_vec());

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        loop {
            if fake_replicator.results.lock().len() == case.replication_results {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "{}", case.name);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for sync_outcome in [
            SYNC_FAILED,
            SYNC_FROM_REPLICA,
            SYNC_FROM_STORAGE,
            SYNC_USER_NOT_FOUND,
        ] {
            let expected = if sync_outcome == case.initial_sync_outcome {
                1.0
            } else {
                0.0
            };
            assert_eq!(outcome(&registry, sync_outcome), expected, "{}", case.name);
        }
        stop(&state).await.unwrap();
    }
}

// Upstream: pkg/alertmanager/state_replication_test.go::TestStateReplication_Settle
#[tokio::test]
async fn test_state_replication_settle() {
    #[derive(Default)]
    struct Case {
        name: &'static str,
        replication_factor: usize,
        read: ReadStateResult,
        store_states: BTreeMap<String, FullStateDesc>,
        results: BTreeMap<String, Vec<Vec<u8>>>,
        fetch_replica_state_failed_total: i64,
    }
    fn merge(key: &str, data: &[u8]) -> (String, Vec<Vec<u8>>) {
        (key.to_string(), vec![data.to_vec()])
    }
    let cases = vec![
        Case {
            name: "with a replication factor of <= 1, no state can be read from peers.",
            replication_factor: 1,
            ..Default::default()
        },
        Case {
            name: "with a replication factor of > 1, state is read from all peers.",
            replication_factor: 3,
            read: ReadStateResult {
                res: vec![
                    full_state(vec![part("key1", b"Datum1"), part("key2", b"Datum2")]),
                    full_state(vec![part("key1", b"Datum3"), part("key2", b"Datum4")]),
                ],
                ..Default::default()
            },
            results: BTreeMap::from([
                ("key1".to_string(), vec![b"Datum1".to_vec(), b"Datum3".to_vec()]),
                ("key2".to_string(), vec![b"Datum2".to_vec(), b"Datum4".to_vec()]),
            ]),
            ..Default::default()
        },
        Case {
            name: "with full state having no parts, nothing is merged.",
            replication_factor: 3,
            read: ReadStateResult {
                res: vec![full_state(vec![])],
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "with an unknown key, parts in the same state are merged.",
            replication_factor: 3,
            read: ReadStateResult {
                res: vec![full_state(vec![
                    part("unknown", b"Wow"),
                    part("key1", b"Datum1"),
                ])],
                ..Default::default()
            },
            results: BTreeMap::from([merge("key1", b"Datum1")]),
            ..Default::default()
        },
        Case {
            name: "with an unknown key, parts in other states are merged.",
            replication_factor: 3,
            read: ReadStateResult {
                res: vec![
                    full_state(vec![part("unknown", b"Wow")]),
                    full_state(vec![part("key1", b"Datum1")]),
                ],
                ..Default::default()
            },
            results: BTreeMap::from([merge("key1", b"Datum1")]),
            ..Default::default()
        },
        Case {
            name: "when reading from replicas fails, state is read from storage.",
            replication_factor: 3,
            read: ReadStateResult {
                err: Some("Read Error 1".into()),
                ..Default::default()
            },
            store_states: BTreeMap::from([(
                TEST_USER.to_string(),
                FullStateDesc {
                    state: Some(full_state(vec![part("key1", b"Datum1")])),
                },
            )]),
            results: BTreeMap::from([merge("key1", b"Datum1")]),
            fetch_replica_state_failed_total: 1,
        },
        Case {
            name: "when reading from replicas and from storage fails, still become ready.",
            replication_factor: 3,
            read: ReadStateResult {
                err: Some("Read Error 1".into()),
                ..Default::default()
            },
            fetch_replica_state_failed_total: 1,
            ..Default::default()
        },
        Case {
            name: "when user not found in all replicas and storage, read not counted as failure and still become ready.",
            replication_factor: 3,
            read: ReadStateResult {
                err: Some("user not found on all replicas".into()),
                ..Default::default()
            },
            ..Default::default()
        },
        Case {
            name: "when reading the full state takes too long, hit timeout but become ready.",
            replication_factor: 3,
            read: ReadStateResult {
                blocking: true,
                ..Default::default()
            },
            fetch_replica_state_failed_total: 1,
            ..Default::default()
        },
    ];

    for case in cases {
        let registry = prometheus::Registry::new();
        let fake_replicator = replicator();
        *fake_replicator.read.lock() = case.read;
        let fake_store = store();
        *fake_store.states.lock() = case.store_states;
        let state = new_state(
            TEST_USER,
            case.replication_factor,
            fake_replicator,
            fake_store,
            &registry,
        );
        let key1_state = Arc::new(FakeState::default());
        let key2_state = Arc::new(FakeState::default());
        state.add_state("key1".into(), key1_state.clone());
        state.add_state("key2".into(), key2_state.clone());
        state.set_settle_read_timeout(Duration::from_millis(50));
        assert!(!state.ready());
        start(&state).await.unwrap();
        assert!(state.ready(), "{}", case.name);
        assert_eq!(
            key1_state.merges.lock().as_slice(),
            case.results.get("key1").map(Vec::as_slice).unwrap_or(&[]),
            "{}",
            case.name
        );
        assert_eq!(
            key2_state.merges.lock().as_slice(),
            case.results.get("key2").map(Vec::as_slice).unwrap_or(&[]),
            "{}",
            case.name
        );
        assert_eq!(
            metric_value(
                &registry,
                "alertmanager_state_fetch_replica_state_failed_total"
            ) as i64,
            case.fetch_replica_state_failed_total,
            "{}",
            case.name
        );
        stop(&state).await.unwrap();
    }
}

// Upstream: pkg/alertmanager/state_replication_test.go::TestStateReplication_GetFullState
#[test]
fn test_state_replication_get_full_state() {
    type Case = (&'static str, BTreeMap<String, Vec<u8>>, Vec<Part>);
    let cases: Vec<Case> = vec![
        ("no keys", BTreeMap::new(), vec![]),
        (
            "zero length data",
            BTreeMap::from([("key1".to_string(), vec![])]),
            vec![part("key1", b"")],
        ),
        (
            "keys with data",
            BTreeMap::from([
                ("key1".to_string(), b"Datum1".to_vec()),
                ("key2".to_string(), b"Datum2".to_vec()),
            ]),
            vec![part("key1", b"Datum1"), part("key2", b"Datum2")],
        ),
    ];
    for (name, data, expected) in cases {
        let registry = prometheus::Registry::new();
        let state = ReplicatedState::new(
            TEST_USER.to_string(),
            1,
            replicator(),
            store(),
            Duration::ZERO,
            Some(&registry),
        );
        for (key, datum) in data {
            state.add_state(
                key,
                Arc::new(FakeState {
                    binary: datum,
                    ..Default::default()
                }),
            );
        }
        let mut result = state.get_full_state().unwrap();
        result.parts.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(result.parts, expected, "{name}");
    }
}

// Upstream: pkg/alertmanager/state_replication_test.go::TestStateReplication_KeepsRunningAfterBroadcastWithRF1
#[tokio::test]
async fn test_state_replication_keeps_running_after_broadcast_with_rf1() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    let state = new_state(
        TEST_USER,
        1,
        fake_replicator,
        store(),
        &registry,
    );
    start(&state).await.unwrap();
    state.send_part(part("nflog", b"OK"));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    while state.state() != ServiceState::Running {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    stop(&state).await.unwrap();
}

// Upstream: pkg/alertmanager/state_replication_test.go::TestStateReplication_BroadcastDoesNotBlockAfterShutdown
#[tokio::test]
async fn test_state_replication_broadcast_does_not_block_after_shutdown() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(
        TEST_USER,
        3,
        fake_replicator,
        store(),
        &registry,
    );
    start(&state).await.unwrap();
    let channel = state.add_state("nflog".into(), Arc::new(FakeState::default()));

    let (blocked_tx, blocked_rx) = tokio::sync::oneshot::channel();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    let first = state.clone();
    let second = state.clone();
    let channel_for_task = channel.clone();
    tokio::spawn(async move {
        first.broadcast("nflog".into(), b"slow-message".to_vec());
        let _ = blocked_tx.send(());
        second.broadcast("nflog".into(), b"blocked-until-shutdown".to_vec());
        let _ = done_tx.send(());
        drop(channel_for_task);
    });
    tokio::time::timeout(Duration::from_secs(1), blocked_rx)
        .await
        .expect("queued messages never sent/blocked")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop(&state).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), done_rx)
        .await
        .expect("broadcast blocked after state shutdown")
        .unwrap();
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn test_state_replication_stalled_peer_falls_back_to_storage() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    fake_replicator.read.lock().blocking = true;
    let fake_store = store();
    fake_store.states.lock().insert(
        TEST_USER.to_string(),
        FullStateDesc {
            state: Some(full_state(vec![part("key1", b"from-storage")])),
        },
    );
    let state = new_state(TEST_USER, 3, fake_replicator, fake_store, &registry);
    let key1 = Arc::new(FakeState::default());
    state.add_state("key1".into(), key1.clone());
    state.set_settle_read_timeout(Duration::from_millis(100));
    tokio::time::timeout(Duration::from_secs(5), start(&state))
        .await
        .expect("a stalled peer must not block initial sync past settle_read_timeout")
        .unwrap();
    assert!(state.ready());
    assert_eq!(key1.merges.lock().as_slice(), &[b"from-storage".to_vec()]);
    assert_eq!(outcome(&registry, SYNC_FROM_STORAGE), 1.0);
    assert_eq!(
        metric_value(&registry, "alertmanager_state_fetch_replica_state_failed_total"),
        1.0
    );
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_state_replication_replays_local_writes_made_before_settle() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    fake_replicator.read.lock().blocking = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let channel = state.add_state("sil:user-1".into(), Arc::new(FakeState::default()));
    state.set_settle_read_timeout(Duration::from_millis(200));
    let starting = state.clone();
    let started = tokio::spawn(async move { start(&starting).await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!state.ready(), "write must happen while still settling");
    channel.broadcast(b"acknowledged-silence".to_vec());
    started.await.unwrap().unwrap();
    assert!(state.ready());
    wait_for("pre-settle write to reach peers", || {
        fake_replicator
            .sent
            .lock()
            .contains(&part("sil:user-1", b"acknowledged-silence"))
    })
    .await;
    stop(&state).await.unwrap();
}

struct EchoState {
    channel: std::sync::OnceLock<Arc<dyn StateChannel>>,
}

impl ClusterState for EchoState {
    fn marshal_binary(&self) -> Result<Vec<u8>, String> {
        Ok(Vec::new())
    }
    fn merge(&self, data: &[u8]) -> Result<(), String> {
        if let Some(channel) = self.channel.get() {
            channel.broadcast(data.to_vec());
        }
        Ok(())
    }
}

#[tokio::test]
async fn test_state_replication_initial_merge_is_not_rebroadcast() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    fake_replicator.read.lock().res = vec![full_state(vec![part("echo", b"from-peer")])];
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let echo = Arc::new(EchoState {
        channel: std::sync::OnceLock::new(),
    });
    let channel = state.add_state("echo".into(), echo.clone());
    let _ = echo.channel.set(channel.clone());
    start(&state).await.unwrap();
    channel.broadcast(b"local".to_vec());
    wait_for("local write", || {
        fake_replicator.sent.lock().contains(&part("echo", b"local"))
    })
    .await;
    assert!(!fake_replicator
        .sent
        .lock()
        .contains(&part("echo", b"from-peer")));
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_state_replication_outbound_queue_is_bounded_and_overflow_resends_full_state() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let channel = state.add_state(
        "nfl:user-1".into(),
        Arc::new(FakeState {
            binary: b"FULL".to_vec(),
            ..Default::default()
        }),
    );
    state.set_peer_send_timeout(Duration::from_millis(20));
    start(&state).await.unwrap();
    channel.broadcast(b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    for i in 0..3 * OUTBOUND_QUEUE_CAPACITY {
        channel.broadcast(i.to_string().into_bytes());
    }
    assert!(
        state.overflowed_parts() >= OUTBOUND_QUEUE_CAPACITY as u64,
        "overflowed {}",
        state.overflowed_parts()
    );
    assert!(state.outbound.tx.capacity() <= OUTBOUND_QUEUE_CAPACITY);
    *fake_replicator.block_replication.lock() = false;
    wait_for("full-state resend of the overflowed key", || {
        fake_replicator.sent.lock().contains(&part("nfl:user-1", b"FULL"))
    })
    .await;
    let failed: f64 = registry
        .gather()
        .iter()
        .filter(|family| family.get_name() == "alertmanager_state_replication_failed_total")
        .flat_map(|family| family.get_metric().iter().map(|m| m.get_counter().get_value()))
        .sum();
    assert!(failed >= 1.0, "stalled send must time out");
    stop(&state).await.unwrap();
}

fn test_silence(alertname: &str) -> crate::silence::Silence {
    let now = chrono::Utc::now();
    crate::silence::Silence {
        matchers: vec![crate::silence::Matcher {
            r#type: crate::silence::MatcherType::Equal as i32,
            name: "alertname".into(),
            pattern: alertname.into(),
        }],
        starts_at: Some(prost_types::Timestamp {
            seconds: now.timestamp() - 60,
            nanos: 0,
        }),
        ends_at: Some(prost_types::Timestamp {
            seconds: now.timestamp() + 3600,
            nanos: 0,
        }),
        created_by: "test".into(),
        comment: alertname.into(),
        ..Default::default()
    }
}

fn silences_in(data: &[u8]) -> crate::silence::Silences {
    let view = crate::silence::Silences::new(Duration::from_secs(3600));
    view.merge(data).unwrap();
    view
}

#[tokio::test]
async fn test_state_replication_dirty_key_is_kept_until_peers_accept_full_state() {
    use crate::silence::{Silences, SilenceState};
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let silences = Arc::new(Silences::new(Duration::from_secs(3600)));
    let channel = state.add_state("sil:user-1".into(), silences.clone());
    silences.set_broadcast(Arc::new(move |b: &[u8]| channel.broadcast(b.to_vec())));
    state.set_peer_send_timeout(Duration::from_millis(20));
    start(&state).await.unwrap();

    let id = silences.set(test_silence("Paging")).unwrap();
    wait_for("the loop to be stuck on a timing-out peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    for _ in 0..=OUTBOUND_QUEUE_CAPACITY {
        state.broadcast("sil:user-1".into(), b"filler".to_vec());
    }
    silences.expire(&id).unwrap();
    assert!(state.outbound.is_dirty("sil:user-1"), "the deletion must overflow the queue");
    let full = part("sil:user-1", &silences.marshal_binary().unwrap());
    assert_eq!(
        silences_in(&full.data).count_state(SilenceState::Expired),
        1,
        "the snapshot carries the deletion"
    );

    *fake_replicator.fail_replication.lock() = true;
    *fake_replicator.block_replication.lock() = false;
    wait_for("the full-state resend to the timing-out peer", || {
        fake_replicator.sent.lock().contains(&full)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        state.outbound.is_dirty("sil:user-1"),
        "a snapshot the peers did not accept must keep the key dirty"
    );
    assert!(!fake_replicator.delivered.lock().contains(&full));

    *fake_replicator.fail_replication.lock() = false;
    wait_for("the deletion to reach the recovered peer", || {
        fake_replicator.delivered.lock().contains(&full)
    })
    .await;
    wait_for("the key to be clean", || !state.outbound.is_dirty("sil:user-1")).await;
    let peer = Silences::new(Duration::from_secs(3600));
    for delivered in fake_replicator.delivered.lock().iter() {
        if delivered.data != b"filler" {
            peer.merge(&delivered.data).unwrap();
        }
    }
    assert_eq!(peer.count_state(SilenceState::Active), 0, "peer must be unmuted");
    assert_eq!(peer.count_state(SilenceState::Expired), 1);
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_persist_after_failed_initial_restore_merges_stored_snapshot_first() {
    use crate::silence::Silences;
    use crate::state_persister::{PersisterConfig, StatePersister};
    let registry = prometheus::Registry::new();
    let fake_store = store();
    let durable = Silences::new(Duration::from_secs(3600));
    let stored_id = durable.set(test_silence("Stored")).unwrap();
    fake_store.states.lock().insert(
        TEST_USER.to_string(),
        FullStateDesc {
            state: Some(full_state(vec![part(
                "sil:user-1",
                &durable.marshal_binary().unwrap(),
            )])),
        },
    );
    fake_store
        .hang_get
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let state = ReplicatedState::new(
        TEST_USER.to_string(),
        1,
        replicator(),
        fake_store.clone(),
        Duration::from_millis(100),
        Some(&registry),
    );
    let silences = Arc::new(Silences::new(Duration::from_secs(3600)));
    state.add_state("sil:user-1".into(), silences.clone());
    start(&state).await.unwrap();
    assert!(state.ready());
    assert!(!state.is_restored(), "the initial GET timed out");
    assert_eq!(outcome(&registry, SYNC_FAILED), 1.0);
    let local_id = silences.set(test_silence("Local")).unwrap();

    let persister = StatePersister::new(
        PersisterConfig {
            interval: Duration::from_secs(3600),
        },
        TEST_USER.into(),
        state.clone(),
        fake_store.clone(),
        None,
    );
    let stored = |store: &FakeAlertStore| {
        let desc = store.states.lock().get(TEST_USER).cloned().unwrap();
        silences_in(&desc.state.unwrap().parts[0].data)
    };
    assert!(persister.persist().await.is_err(), "bucket still down");
    let view = stored(&fake_store);
    assert!(view.get(&stored_id).is_some() && view.get(&local_id).is_none(), "backup was overwritten");
    assert!(!state.is_restored());

    fake_store
        .hang_get
        .store(false, std::sync::atomic::Ordering::SeqCst);
    persister.persist().await.unwrap();
    assert!(state.is_restored());
    assert!(silences.get(&stored_id).is_some(), "stored snapshot merged locally");
    let view = stored(&fake_store);
    assert!(view.get(&stored_id).is_some(), "stored silence must be preserved");
    assert!(view.get(&local_id).is_some(), "local silence must be persisted");
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_restart_synced_from_peer_does_not_resurrect_silence_deleted_on_peer() {
    use crate::silence::{SilenceState, Silences};
    use crate::state_persister::{PersisterConfig, StatePersister};
    let registry = prometheus::Registry::new();
    let older = Silences::new(Duration::ZERO);
    let id = older.set(test_silence("Deleted")).unwrap();
    let fake_store = store();
    fake_store.states.lock().insert(
        TEST_USER.to_string(),
        FullStateDesc {
            state: Some(full_state(vec![part(
                "sil:user-1",
                &older.marshal_binary().unwrap(),
            )])),
        },
    );
    older.expire(&id).unwrap();
    older.gc().unwrap();
    assert!(older.get(&id).is_none(), "retention 0 drops the deleted silence");
    let fake_replicator = replicator();
    fake_replicator.read.lock().res = vec![full_state(vec![part(
        "sil:user-1",
        &older.marshal_binary().unwrap(),
    )])];

    let state = new_state(TEST_USER, 2, fake_replicator, fake_store.clone(), &registry);
    let silences = Arc::new(Silences::new(Duration::ZERO));
    state.add_state("sil:user-1".into(), silences.clone());
    start(&state).await.unwrap();
    assert_eq!(outcome(&registry, SYNC_FROM_REPLICA), 1.0);
    assert!(state.is_restored(), "a peer restore is a successful recovery");

    let persister = StatePersister::new(
        PersisterConfig {
            interval: Duration::from_secs(3600),
        },
        TEST_USER.into(),
        state.clone(),
        fake_store.clone(),
        None,
    );
    persister.persist().await.unwrap();
    assert!(silences.get(&id).is_none(), "stale bucket snapshot was re-merged");
    let desc = fake_store.states.lock().get(TEST_USER).cloned().unwrap();
    let stored = silences_in(&desc.state.unwrap().parts[0].data);
    assert_eq!(stored.count_state(SilenceState::Active), 0, "deleted silence was persisted live");
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_queued_create_is_not_delivered_after_dirty_deletion_snapshot() {
    use crate::silence::{SilenceState, Silences};
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let silences = Arc::new(Silences::new(Duration::ZERO));
    let channel = state.add_state("sil:user-1".into(), silences.clone());
    silences.set_broadcast(Arc::new(move |b: &[u8]| channel.broadcast(b.to_vec())));
    state.set_peer_send_timeout(Duration::from_millis(200));
    start(&state).await.unwrap();

    state.broadcast("nfl:user-1".into(), b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    let id = silences.set(test_silence("Resurrected")).unwrap();
    let create = fake_replicator.sent.lock().len();
    for _ in 0..OUTBOUND_QUEUE_CAPACITY {
        state.broadcast("sil:user-1".into(), b"filler".to_vec());
    }
    assert!(state.outbound.is_dirty("sil:user-1"), "the queue must overflow");
    silences.expire(&id).unwrap();
    silences.gc().unwrap();
    assert!(silences.get(&id).is_none(), "retention 0 drops the deleted silence");
    *fake_replicator.block_replication.lock() = false;

    let snapshot = part("sil:user-1", &silences.marshal_binary().unwrap());
    wait_for("the deletion snapshot to be delivered", || {
        fake_replicator.delivered.lock().contains(&snapshot)
    })
    .await;
    wait_for("the key to be clean", || !state.outbound.is_dirty("sil:user-1")).await;
    state.broadcast("nfl:user-1".into(), b"marker".to_vec());
    wait_for("the queue to drain", || {
        fake_replicator
            .delivered
            .lock()
            .contains(&part("nfl:user-1", b"marker"))
    })
    .await;
    assert_eq!(create, 1, "only the stalled part was sent before the create was queued");
    let peer = Silences::new(Duration::ZERO);
    for delivered in fake_replicator.delivered.lock().iter() {
        if delivered.key == "sil:user-1" && delivered.data != b"filler" {
            peer.merge(&delivered.data).unwrap();
        }
    }
    assert_eq!(peer.count_state(SilenceState::Active), 0, "peer must end unmuted");
    assert!(
        !fake_replicator
            .delivered
            .lock()
            .iter()
            .any(|p| p.data == b"filler"),
        "parts queued before the snapshot must be discarded"
    );
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_rejected_snapshot_does_not_discard_deliverable_queued_parts() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let channel = state.add_state(
        "nfl:user-1".into(),
        Arc::new(FakeState {
            binary: vec![b'F'; 4096],
            ..Default::default()
        }),
    );
    state.set_peer_send_timeout(Duration::from_millis(200));
    start(&state).await.unwrap();
    channel.broadcast(b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    channel.broadcast(b"small".to_vec());
    state.mark_dirty_for_test("nfl:user-1");
    *fake_replicator.max_part_size.lock() = Some(1024);
    *fake_replicator.block_replication.lock() = false;

    wait_for("the queued small part to be delivered", || {
        fake_replicator
            .delivered
            .lock()
            .contains(&part("nfl:user-1", b"small"))
    })
    .await;
    assert!(
        fake_replicator
            .sent
            .lock()
            .iter()
            .any(|p| p.data.len() == 4096),
        "the oversized snapshot was attempted first"
    );
    assert!(state.outbound.is_dirty("nfl:user-1"), "a rejected snapshot keeps the key dirty");
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_queued_zero_retention_deletion_survives_snapshot_without_gced_silence() {
    use crate::silence::{SilenceState, Silences};
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let silences = Arc::new(Silences::new(Duration::ZERO));
    let channel = state.add_state("sil:user-1".into(), silences.clone());
    silences.set_broadcast(Arc::new(move |b: &[u8]| channel.broadcast(b.to_vec())));
    state.set_peer_send_timeout(Duration::from_millis(200));
    start(&state).await.unwrap();

    let id = silences.set(test_silence("Muted")).unwrap();
    wait_for("the create to reach the peer", || {
        fake_replicator.delivered.lock().iter().any(|p| p.key == "sil:user-1")
    })
    .await;
    *fake_replicator.block_replication.lock() = true;
    state.broadcast("nfl:user-1".into(), b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        fake_replicator.sent.lock().iter().any(|p| p.data == b"stalled")
    })
    .await;
    silences.expire(&id).unwrap();
    for _ in 0..OUTBOUND_QUEUE_CAPACITY {
        state.broadcast("sil:user-1".into(), b"filler".to_vec());
    }
    assert!(state.outbound.is_dirty("sil:user-1"), "the queue must overflow");
    silences.gc().unwrap();
    assert!(silences.get(&id).is_none(), "retention 0 drops the deleted silence");
    *fake_replicator.block_replication.lock() = false;

    let snapshot = part("sil:user-1", &silences.marshal_binary().unwrap());
    wait_for("the snapshot to be delivered", || {
        fake_replicator.delivered.lock().contains(&snapshot)
    })
    .await;
    wait_for("the key to be clean", || !state.outbound.is_dirty("sil:user-1")).await;
    state.broadcast("nfl:user-1".into(), b"marker".to_vec());
    wait_for("the queue to drain", || {
        fake_replicator
            .delivered
            .lock()
            .contains(&part("nfl:user-1", b"marker"))
    })
    .await;
    let peer = Silences::new(Duration::ZERO);
    for delivered in fake_replicator.delivered.lock().iter() {
        if delivered.key == "sil:user-1" && delivered.data != b"filler" {
            peer.merge(&delivered.data).unwrap();
        }
    }
    assert_eq!(peer.count_state(SilenceState::Active), 0, "peer must end unmuted");
    assert!(
        !fake_replicator
            .delivered
            .lock()
            .iter()
            .any(|p| p.data == b"filler"),
        "covered parts are still discarded"
    );
    stop(&state).await.unwrap();
}

#[tokio::test]
async fn test_overflowed_expiry_is_delivered_when_peer_rejects_oversized_snapshot() {
    use crate::silence::{state_at, SilenceState, Silences};
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let silences = Arc::new(Silences::new(Duration::from_secs(3600)));
    let channel = state.add_state("sil:user-1".into(), silences.clone());
    silences.set_broadcast(Arc::new(move |b: &[u8]| channel.broadcast(b.to_vec())));
    state.set_peer_send_timeout(Duration::from_millis(500));
    start(&state).await.unwrap();

    let id = silences.set(test_silence("Muted")).unwrap();
    let mut bulky = test_silence("Bulky");
    bulky.comment = "x".repeat(4096);
    silences.set(bulky).unwrap();
    wait_for("both creates to reach the peer", || {
        fake_replicator
            .delivered
            .lock()
            .iter()
            .filter(|p| p.key == "sil:user-1")
            .count()
            == 2
    })
    .await;

    *fake_replicator.block_replication.lock() = true;
    state.broadcast("nfl:user-1".into(), b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        fake_replicator.sent.lock().iter().any(|p| p.data == b"stalled")
    })
    .await;
    for _ in 0..OUTBOUND_QUEUE_CAPACITY {
        state.broadcast("nfl:user-1".into(), b"filler".to_vec());
    }
    assert_eq!(state.outbound.tx.capacity(), 0, "the queue must be full before the delete");
    assert!(!state.outbound.is_dirty("sil:user-1"));
    silences.expire(&id).unwrap();
    assert!(state.outbound.is_dirty("sil:user-1"), "the deletion must overflow the queue");
    let snapshot = part("sil:user-1", &silences.marshal_binary().unwrap());
    assert!(snapshot.data.len() > 1024, "the snapshot must exceed the peer's limit");
    *fake_replicator.max_part_size.lock() = Some(1024);
    *fake_replicator.block_replication.lock() = false;

    let peer = Silences::new(Duration::from_secs(3600));
    wait_for("the expiry to unmute the peer", || {
        for delivered in fake_replicator.delivered.lock().iter() {
            if delivered.key == "sil:user-1" {
                peer.merge(&delivered.data).unwrap();
            }
        }
        peer.get(&id)
            .is_some_and(|s| state_at(&s, chrono::Utc::now()) == SilenceState::Expired)
    })
    .await;
    wait_for("the oversized snapshot to be attempted", || {
        fake_replicator.sent.lock().contains(&snapshot)
    })
    .await;
    assert!(!fake_replicator.delivered.lock().contains(&snapshot));
    assert!(
        state.outbound.is_dirty("sil:user-1"),
        "the rejected snapshot keeps the key dirty"
    );
    assert_eq!(peer.count_state(SilenceState::Active), 1, "only the bulky silence stays active");
    stop(&state).await.unwrap();
}

/// A state whose partial updates no snapshot carries, like silence expiries.
#[derive(Default)]
struct UncoveredState {
    binary: Vec<u8>,
}

impl ClusterState for UncoveredState {
    fn marshal_binary(&self) -> Result<Vec<u8>, String> {
        Ok(self.binary.clone())
    }
    fn merge(&self, _data: &[u8]) -> Result<(), String> {
        Ok(())
    }
    fn covered_by_snapshot(&self, _part: &[u8]) -> bool {
        false
    }
}

#[tokio::test]
async fn test_tenant_states_are_dropped_after_replication_teardown() {
    use crate::silence::Silences;
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let silences = Arc::new(Silences::new(Duration::from_secs(3600)));
    let channel = state.add_state("sil:user-1".into(), silences.clone());
    silences.set_broadcast(Arc::new(move |b: &[u8]| channel.broadcast(b.to_vec())));
    start(&state).await.unwrap();
    silences.set(test_silence("Muted")).unwrap();
    wait_for("the create to reach the peer", || {
        fake_replicator
            .delivered
            .lock()
            .iter()
            .any(|p| p.key == "sil:user-1")
    })
    .await;
    stop(&state).await.unwrap();

    let weak_silences = Arc::downgrade(&silences);
    let weak_state = Arc::downgrade(&state);
    drop(silences);
    drop(state);
    assert!(
        weak_state.upgrade().is_none(),
        "the replicated state must be dropped"
    );
    assert!(
        weak_silences.upgrade().is_none(),
        "the silences must not outlive their tenant's replication"
    );
}

#[tokio::test]
async fn test_held_overflow_is_bounded_under_sustained_flood() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    let channel = state.add_state("sil:user-1".into(), Arc::new(UncoveredState::default()));
    state.set_peer_send_timeout(Duration::from_secs(30));
    start(&state).await.unwrap();
    state.broadcast("nfl:user-1".into(), b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    for _ in 0..OUTBOUND_QUEUE_CAPACITY {
        state.broadcast("nfl:user-1".into(), b"filler".to_vec());
    }
    assert_eq!(state.outbound.tx.capacity(), 0, "the queue must be full");

    let flood = HELD_QUEUE_CAPACITY + 100;
    for i in 0..flood {
        channel.broadcast(format!("expiry-{i}").into_bytes());
        assert!(state.outbound.held.lock().len() <= HELD_QUEUE_CAPACITY);
    }
    {
        let held = state.outbound.held.lock();
        assert_eq!(held.len(), HELD_QUEUE_CAPACITY);
        assert_eq!(
            held.front().unwrap().0.data,
            format!("expiry-{}", flood - HELD_QUEUE_CAPACITY).into_bytes()
        );
        assert_eq!(
            held.back().unwrap().0.data,
            format!("expiry-{}", flood - 1).into_bytes()
        );
    }
    assert!(
        state.outbound.is_dirty("sil:user-1"),
        "evicted parts fall back to the snapshot"
    );
    stop(&state).await.unwrap();
    assert!(
        state.outbound.held.lock().is_empty(),
        "teardown releases held parts"
    );
}

#[tokio::test]
async fn test_sustained_held_overflow_does_not_starve_queued_updates_or_snapshots() {
    let registry = prometheus::Registry::new();
    let fake_replicator = replicator();
    *fake_replicator.block_replication.lock() = true;
    let state = new_state(TEST_USER, 3, fake_replicator.clone(), store(), &registry);
    state.add_state("sil:user-1".into(), Arc::new(UncoveredState::default()));
    state.add_state("nfl:user-1".into(), Arc::new(FakeState::default()));
    state.add_state(
        "snap:user-1".into(),
        Arc::new(FakeState {
            binary: b"SNAPSHOT".to_vec(),
            ..Default::default()
        }),
    );
    state.set_peer_send_timeout(Duration::from_millis(200));
    start(&state).await.unwrap();
    state.broadcast("nfl:user-1".into(), b"stalled".to_vec());
    wait_for("the loop to be stuck on a stalled peer", || {
        !fake_replicator.sent.lock().is_empty()
    })
    .await;
    for i in 0..HELD_QUEUE_CAPACITY {
        state
            .outbound
            .hold(part("sil:user-1", format!("expiry-{i}").as_bytes()), 0);
    }
    for i in 0..32 {
        state.broadcast("nfl:user-1".into(), format!("update-{i}").into_bytes());
    }
    state.broadcast("nfl:user-1".into(), b"marker".to_vec());
    state.mark_dirty_for_test("snap:user-1");

    let outbound = state.outbound.clone();
    let next = Arc::new(std::sync::atomic::AtomicUsize::new(HELD_QUEUE_CAPACITY));
    *fake_replicator.on_send.lock() = Some(Arc::new(move |p: &Part| {
        if p.key == "sil:user-1" {
            let i = next.fetch_add(1, Ordering::SeqCst);
            outbound.hold(part("sil:user-1", format!("expiry-{i}").as_bytes()), 0);
            assert!(outbound.held.lock().len() <= HELD_QUEUE_CAPACITY);
        }
    }));
    *fake_replicator.block_replication.lock() = false;

    wait_for(
        "queued updates to be delivered under sustained overflow",
        || {
            fake_replicator
                .delivered
                .lock()
                .contains(&part("nfl:user-1", b"marker"))
        },
    )
    .await;
    wait_for(
        "the dirty snapshot to be delivered under sustained overflow",
        || !state.outbound.is_dirty("snap:user-1"),
    )
    .await;
    assert!(fake_replicator
        .delivered
        .lock()
        .contains(&part("snap:user-1", b"SNAPSHOT")));
    assert!(
        !state.outbound.held.lock().is_empty(),
        "the overflow must still be sustained"
    );
    *fake_replicator.on_send.lock() = None;
    stop(&state).await.unwrap();
}
