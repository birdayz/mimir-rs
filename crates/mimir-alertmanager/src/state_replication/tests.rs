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

#[derive(Default)]
struct FakeReplicator {
    results: Mutex<BTreeMap<String, Part>>,
    read: Mutex<ReadStateResult>,
    block_replication: Mutex<bool>,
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
        if *self.block_replication.lock() {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
    fn position_for_user(&self, _user_id: &str) -> usize {
        0
    }
    async fn read_full_state_for_user(
        &self,
        user_id: &str,
    ) -> Result<Vec<FullState>, ReplicateError> {
        if user_id != TEST_USER {
            return Err(ReplicateError::Message("unexpected userID".into()));
        }
        let read = self.read.lock().clone();
        if read.blocking {
            std::future::pending::<()>().await;
        }
        match read.err {
            Some(err) => Err(ReplicateError::Message(err)),
            None => Ok(read.res),
        }
    }
}

#[derive(Default)]
struct FakeAlertStore {
    states: Mutex<BTreeMap<String, FullStateDesc>>,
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
            ..Default::default()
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
        state.settle_read_timeout = Duration::from_millis(50);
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
    let cases: Vec<(&str, BTreeMap<String, Vec<u8>>, Vec<Part>)> = vec![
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
    state
        .tx
        .send(part("nflog", b"OK"))
        .expect("replication loop should consume messages");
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
        first.broadcast_for_test("nflog".into(), b"slow-message".to_vec());
        let _ = blocked_tx.send(());
        second.broadcast_for_test("nflog".into(), b"blocked-until-shutdown".to_vec());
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
