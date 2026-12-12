// In-memory AlertStore used by wrapper tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;

use crate::alertspb::{AlertConfigDesc, FullStateDesc, NotFound};
use crate::alertstore::{AlertStore, AlertStoreError};

#[derive(Default)]
pub struct MemoryStore {
    configs: Arc<Mutex<BTreeMap<String, AlertConfigDesc>>>,
    states: Arc<Mutex<BTreeMap<String, FullStateDesc>>>,
}

#[async_trait]
impl AlertStore for MemoryStore {
    async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(self.configs.lock().keys().cloned().collect())
    }

    async fn get_alert_configs(
        &self,
        user_ids: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, AlertStoreError> {
        let configs = self.configs.lock();
        Ok(user_ids
            .iter()
            .filter_map(|user| configs.get(user).map(|cfg| (user.clone(), cfg.clone())))
            .collect())
    }

    async fn get_alert_config(&self, user: &str) -> Result<AlertConfigDesc, AlertStoreError> {
        self.configs
            .lock()
            .get(user)
            .cloned()
            .ok_or_else(|| NotFound.into())
    }

    async fn set_alert_config(&self, cfg: &AlertConfigDesc) -> Result<(), AlertStoreError> {
        self.configs.lock().insert(cfg.user.clone(), cfg.clone());
        Ok(())
    }

    async fn delete_alert_config(&self, user: &str) -> Result<(), AlertStoreError> {
        self.configs.lock().remove(user);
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
