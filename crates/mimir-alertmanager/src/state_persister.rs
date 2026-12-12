//! Periodic persistence of Alertmanager state.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/state_persister.go

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::services::{
    basic_service, ManagedBasicService, Service, ServiceContext, ServiceError,
};

use crate::alertspb::FullStateDesc;
use crate::alertstore::AlertStore;
use crate::clusterpb::FullState;

pub const DEFAULT_PERSIST_TIMEOUT: Duration = Duration::from_secs(30);
pub const ERR_INVALID_PERSIST_INTERVAL: &str =
    "invalid alertmanager persist interval, must be greater than zero";

#[derive(Debug, Clone)]
pub struct PersisterConfig {
    pub interval: Duration,
}

impl Default for PersisterConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(15 * 60),
        }
    }
}

impl PersisterConfig {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.interval.is_zero() {
            return Err(ERR_INVALID_PERSIST_INTERVAL);
        }
        Ok(())
    }
}

#[async_trait]
pub trait PersistableState: Send + Sync {
    fn position(&self) -> usize;
    /// Only a replica confirmed at position 0 persists; `None` (ring error,
    /// not a replica of the tenant) skips persisting.
    fn confirmed_position_for_persist(&self) -> Option<usize> {
        Some(self.position())
    }
    /// Must succeed before the stored snapshot may be overwritten: reads and
    /// merges it when the initial restore did not.
    async fn ensure_restored(&self) -> Result<(), String> {
        Ok(())
    }
    async fn get_full_state(&self) -> Result<FullState, String>;
    async fn wait_ready(&self, ctx: ServiceContext) -> Result<(), ServiceError>;
}

type PutHandle = tokio::task::JoinHandle<Result<(), String>>;

pub struct StatePersister {
    persist: Persist,
    service: Arc<ManagedBasicService>,
}

#[derive(Clone)]
struct Persist {
    state: Arc<dyn PersistableState>,
    store: Arc<dyn AlertStore>,
    user: String,
    total: prometheus::IntCounter,
    failed: prometheus::IntCounter,
    timeout: Duration,
    /// A PUT that outlived its timeout. The object store may run it on a
    /// blocking thread a dropped future cannot stop, so it is always joined:
    /// before the next PUT and before the service terminates.
    in_flight: Arc<parking_lot::Mutex<Option<PutHandle>>>,
}

impl StatePersister {
    pub fn new(
        cfg: PersisterConfig,
        user_id: String,
        state: Arc<dyn PersistableState>,
        store: Arc<dyn AlertStore>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let persist_total = prometheus::IntCounter::new(
            "alertmanager_state_persist_total",
            "Number of times we have tried to persist the running state to remote storage.",
        )
        .unwrap_or_else(|_| panic!("invalid alertmanager_state_persist_total definition"));
        let persist_failed = prometheus::IntCounter::new(
            "alertmanager_state_persist_failed_total",
            "Number of times we have failed to persist the running state to remote storage.",
        )
        .unwrap_or_else(|_| panic!("invalid alertmanager_state_persist_failed_total definition"));
        if let Some(reg) = registry {
            let _ = reg.register(Box::new(persist_total.clone()));
            let _ = reg.register(Box::new(persist_failed.clone()));
        }
        let persist = Persist {
            state: state.clone(),
            store,
            user: user_id,
            total: persist_total,
            failed: persist_failed,
            timeout: DEFAULT_PERSIST_TIMEOUT,
            in_flight: Arc::new(parking_lot::Mutex::new(None)),
        };
        let state_for_start = state;
        let persist_for_iter = persist.clone();
        let svc = basic_service(
            Some(Box::new(move |ctx| {
                let state = state_for_start.clone();
                Box::pin(async move { state.wait_ready(ctx).await })
            })),
            Some(Box::new(move |ctx| {
                let persist = persist_for_iter.clone();
                Box::pin(async move {
                    let mut ticker = tokio::time::interval(cfg.interval);
                    ticker.tick().await;
                    loop {
                        tokio::select! {
                            _ = ctx.canceled() => break,
                            _ = ticker.tick() => {
                                let _ = persist.once(Some(&ctx)).await;
                            }
                        }
                    }
                    persist.join_in_flight(None).await;
                    Ok(())
                })
            })),
            None,
        );
        Self {
            persist,
            service: svc,
        }
    }

    pub async fn persist(&self) -> Result<(), String> {
        self.persist.once(None).await
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }
}

impl Persist {
    fn is_primary(&self) -> bool {
        self.state.confirmed_position_for_persist() == Some(0)
    }

    /// One persist. `stop` cancels it up to the PUT; a PUT once issued is
    /// never abandoned.
    async fn once(&self, stop: Option<&ServiceContext>) -> Result<(), String> {
        if !self.is_primary() {
            return Ok(());
        }
        self.total.inc();
        let result = self.write(stop).await;
        if result.is_err() {
            self.failed.inc();
        }
        result
    }

    async fn write(&self, stop: Option<&ServiceContext>) -> Result<(), String> {
        let restore = tokio::time::timeout(self.timeout, self.state.ensure_restored());
        let restored = match stop {
            Some(ctx) => tokio::select! {
                biased;
                _ = ctx.canceled() => return Ok(()),
                restored = restore => restored,
            },
            None => restore.await,
        };
        restored.map_err(|_| "reading stored state before persisting timed out".to_string())??;
        // The ring may have moved the tenant away during the restore GET.
        if !self.is_primary() {
            return Ok(());
        }
        let desc = FullStateDesc {
            state: Some(self.state.get_full_state().await?),
        };
        if !self.join_in_flight(stop).await {
            return Ok(());
        }
        let store = self.store.clone();
        let user = self.user.clone();
        let state = self.state.clone();
        let stop = stop.cloned();
        // Go `SetFullState` is an unconditional overwrite: recheck stop and
        // primacy in the writer task itself, right before the PUT.
        let mut put = tokio::spawn(async move {
            if stop.as_ref().is_some_and(ServiceContext::is_canceled)
                || state.confirmed_position_for_persist() != Some(0)
            {
                return Ok(());
            }
            store
                .set_full_state(&user, &desc)
                .await
                .map_err(|e| e.to_string())
        });
        match tokio::time::timeout(self.timeout, &mut put).await {
            Ok(joined) => joined.map_err(|e| e.to_string())?,
            Err(_) => {
                *self.in_flight.lock() = Some(put);
                Err("persist timed out".into())
            }
        }
    }

    /// Wait for a PUT left over from a timed-out persist. Returns false if
    /// `stop` fired first; the PUT then stays tracked for the final join.
    async fn join_in_flight(&self, stop: Option<&ServiceContext>) -> bool {
        let Some(mut put) = self.in_flight.lock().take() else {
            return true;
        };
        let joined = match stop {
            Some(ctx) => tokio::select! {
                biased;
                _ = &mut put => true,
                _ = ctx.canceled() => false,
            },
            None => {
                let _ = (&mut put).await;
                true
            }
        };
        if !joined {
            *self.in_flight.lock() = Some(put);
        }
        joined
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alertstore::AlertStoreError;
    use crate::clusterpb::Part;
    use std::sync::Mutex;

    struct FakeState {
        position: usize,
        state: FullState,
        ready: tokio::sync::Notify,
        ready_flag: std::sync::atomic::AtomicBool,
        confirmed: Mutex<Option<usize>>,
        moved_during_restore: Option<Option<usize>>,
        checked_in: Mutex<Vec<Option<tokio::task::Id>>>,
        demote_on_check: Option<usize>,
    }

    fn fake_state(position: usize) -> FakeState {
        FakeState {
            position,
            state: full_state(),
            ready: tokio::sync::Notify::new(),
            ready_flag: std::sync::atomic::AtomicBool::new(true),
            confirmed: Mutex::new(Some(position)),
            moved_during_restore: None,
            checked_in: Mutex::new(Vec::new()),
            demote_on_check: None,
        }
    }

    #[async_trait]
    impl PersistableState for FakeState {
        fn position(&self) -> usize {
            self.position
        }
        fn confirmed_position_for_persist(&self) -> Option<usize> {
            let mut checked = self.checked_in.lock().unwrap();
            checked.push(tokio::task::try_id());
            if self.demote_on_check == Some(checked.len()) {
                *self.confirmed.lock().unwrap() = None;
            }
            *self.confirmed.lock().unwrap()
        }
        async fn ensure_restored(&self) -> Result<(), String> {
            tokio::task::yield_now().await;
            if let Some(moved) = self.moved_during_restore {
                *self.confirmed.lock().unwrap() = moved;
            }
            Ok(())
        }
        async fn get_full_state(&self) -> Result<FullState, String> {
            Ok(self.state.clone())
        }
        async fn wait_ready(&self, _ctx: ServiceContext) -> Result<(), ServiceError> {
            if self.ready_flag.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(());
            }
            self.ready.notified().await;
            Ok(())
        }
    }

    #[derive(Default)]
    struct FakeStore {
        writes: Mutex<Vec<(String, FullStateDesc)>>,
        written_in: Mutex<Vec<Option<tokio::task::Id>>>,
    }

    #[async_trait]
    impl AlertStore for FakeStore {
        async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError> {
            Ok(vec![])
        }
        async fn get_alert_configs(
            &self,
            _: &[String],
        ) -> Result<
            std::collections::BTreeMap<String, crate::alertspb::AlertConfigDesc>,
            AlertStoreError,
        > {
            Ok(Default::default())
        }
        async fn get_alert_config(
            &self,
            _: &str,
        ) -> Result<crate::alertspb::AlertConfigDesc, AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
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
            Ok(vec![])
        }
        async fn get_full_state(&self, _: &str) -> Result<FullStateDesc, AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
        }
        async fn set_full_state(
            &self,
            user: &str,
            desc: &FullStateDesc,
        ) -> Result<(), AlertStoreError> {
            self.written_in.lock().unwrap().push(tokio::task::try_id());
            self.writes
                .lock()
                .unwrap()
                .push((user.to_string(), desc.clone()));
            Ok(())
        }
        async fn delete_full_state(&self, _: &str) -> Result<(), AlertStoreError> {
            Ok(())
        }
    }

    fn full_state() -> FullState {
        FullState {
            parts: vec![Part {
                key: "key".into(),
                data: b"data".to_vec(),
            }],
        }
    }

    // Upstream: pkg/alertmanager/state_persister_test.go::TestStatePersister_Position0ShouldWrite
    #[tokio::test]
    async fn test_state_persister_position_0_should_write() {
        let state = Arc::new(fake_state(0));
        let store = Arc::new(FakeStore::default());
        let p = StatePersister::new(
            PersisterConfig {
                interval: Duration::from_secs(1),
            },
            "user-1".into(),
            state,
            store.clone(),
            None,
        );
        p.persist().await.unwrap();
        let writes = store.writes.lock().unwrap();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].0, "user-1");
        assert_eq!(writes[0].1.state, Some(full_state()));
    }

    // Upstream: pkg/alertmanager/state_persister_test.go::TestStatePersister_Position1ShouldNotWrite
    #[tokio::test]
    async fn test_state_persister_position_1_should_not_write() {
        let state = Arc::new(fake_state(1));
        let store = Arc::new(FakeStore::default());
        let p = StatePersister::new(
            PersisterConfig {
                interval: Duration::from_secs(1),
            },
            "x".into(),
            state,
            store.clone(),
            None,
        );
        p.persist().await.unwrap();
        assert!(store.writes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_state_persister_skips_put_when_ring_moves_tenant_during_restore() {
        for (name, moved) in [
            ("demoted to position 1", Some(1)),
            ("removed from replica set", None),
        ] {
            let state = Arc::new(FakeState {
                moved_during_restore: Some(moved),
                ..fake_state(0)
            });
            let store = Arc::new(FakeStore::default());
            let p = StatePersister::new(
                PersisterConfig {
                    interval: Duration::from_secs(1),
                },
                "user-1".into(),
                state.clone(),
                store.clone(),
                None,
            );
            p.persist().await.unwrap();
            assert_eq!(state.confirmed_position_for_persist(), moved, "{name}");
            assert!(
                store.writes.lock().unwrap().is_empty(),
                "{name}: demoted primary issued a PUT"
            );
        }
    }

    #[tokio::test]
    async fn test_state_persister_rechecks_primacy_in_the_writer_task_before_put() {
        let persister = |state: Arc<FakeState>, store: Arc<FakeStore>| {
            StatePersister::new(
                PersisterConfig {
                    interval: Duration::from_secs(1),
                },
                "user-1".into(),
                state,
                store,
                None,
            )
        };
        let state = Arc::new(fake_state(0));
        let store = Arc::new(FakeStore::default());
        persister(state.clone(), store.clone())
            .persist()
            .await
            .unwrap();
        let put_task = store.written_in.lock().unwrap()[0];
        assert!(put_task.is_some(), "the PUT runs in a spawned writer task");
        assert_eq!(
            state.checked_in.lock().unwrap().last().copied(),
            Some(put_task),
            "the last primacy check must run in the writer task"
        );

        let checks = state.checked_in.lock().unwrap().len();
        let state = Arc::new(FakeState {
            demote_on_check: Some(checks),
            ..fake_state(0)
        });
        let store = Arc::new(FakeStore::default());
        persister(state.clone(), store.clone())
            .persist()
            .await
            .unwrap();
        assert_eq!(state.checked_in.lock().unwrap().len(), checks);
        assert!(
            store.writes.lock().unwrap().is_empty(),
            "demoted right before the PUT, the writer task still wrote"
        );
    }
}
