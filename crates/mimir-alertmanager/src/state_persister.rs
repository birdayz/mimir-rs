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

pub struct StatePersister {
    state: Arc<dyn PersistableState>,
    store: Arc<dyn AlertStore>,
    user_id: String,
    timeout: Duration,
    persist_total: prometheus::IntCounter,
    persist_failed: prometheus::IntCounter,
    service: Arc<ManagedBasicService>,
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
        let state_for_start = state.clone();
        let state_for_iter = state.clone();
        let store_for_iter = store.clone();
        let user_for_iter = user_id.clone();
        let total_for_iter = persist_total.clone();
        let failed_for_iter = persist_failed.clone();
        let svc = basic_service(
            Some(Box::new(move |ctx| {
                let state = state_for_start.clone();
                Box::pin(async move { state.wait_ready(ctx).await })
            })),
            Some(Box::new(move |ctx| {
                let state = state_for_iter.clone();
                let store = store_for_iter.clone();
                let user = user_for_iter.clone();
                let total = total_for_iter.clone();
                let failed = failed_for_iter.clone();
                Box::pin(async move {
                    let mut ticker = tokio::time::interval(cfg.interval);
                    ticker.tick().await;
                    loop {
                        tokio::select! {
                            _ = ctx.canceled() => return Ok(()),
                            _ = ticker.tick() => {
                                // Stopping drops an in-flight persist, aborting its PUT,
                                // so nothing is written once the service terminated.
                                tokio::select! {
                                    biased;
                                    _ = ctx.canceled() => return Ok(()),
                                    _ = persist_once(state.clone(), store.clone(), &user, total.clone(), failed.clone(), DEFAULT_PERSIST_TIMEOUT) => {}
                                }
                            }
                        }
                    }
                })
            })),
            None,
        );
        Self {
            state,
            store,
            user_id,
            timeout: DEFAULT_PERSIST_TIMEOUT,
            persist_total,
            persist_failed,
            service: svc,
        }
    }

    pub async fn persist(&self) -> Result<(), String> {
        persist_once(
            self.state.clone(),
            self.store.clone(),
            &self.user_id,
            self.persist_total.clone(),
            self.persist_failed.clone(),
            self.timeout,
        )
        .await
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }
}

async fn persist_once(
    state: Arc<dyn PersistableState>,
    store: Arc<dyn AlertStore>,
    user: &str,
    total: prometheus::IntCounter,
    failed: prometheus::IntCounter,
    timeout: Duration,
) -> Result<(), String> {
    if state.confirmed_position_for_persist() != Some(0) {
        return Ok(());
    }
    total.inc();
    let result = async {
        tokio::time::timeout(timeout, state.ensure_restored())
            .await
            .map_err(|_| "reading stored state before persisting timed out".to_string())??;
        let fs = state.get_full_state().await?;
        let desc = FullStateDesc { state: Some(fs) };
        tokio::time::timeout(timeout, store.set_full_state(user, &desc))
            .await
            .map_err(|_| "persist timed out".to_string())?
            .map_err(|e| e.to_string())
    }
    .await;
    if result.is_err() {
        failed.inc();
    }
    result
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
    }

    #[async_trait]
    impl PersistableState for FakeState {
        fn position(&self) -> usize {
            self.position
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
        let state = Arc::new(FakeState {
            position: 0,
            state: full_state(),
            ready: tokio::sync::Notify::new(),
            ready_flag: std::sync::atomic::AtomicBool::new(true),
        });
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
        let state = Arc::new(FakeState {
            position: 1,
            state: full_state(),
            ready: tokio::sync::Notify::new(),
            ready_flag: std::sync::atomic::AtomicBool::new(true),
        });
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
}
