//! In-memory fixtures used by ruler tests.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/*_test.go fixtures.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use mimir_proto::rulespb::RuleGroupDesc;
use parking_lot::Mutex;

use crate::manager::RulesLimits;
use crate::query::{RulePusher, RuleQueryable, RuleWrite, RuleWriteResponse};
use crate::rulestore::{group_key, Options, RuleStore, RuleStoreError};

#[derive(Clone, Default)]
pub struct MemoryRuleStore {
    inner: Arc<Mutex<HashMap<String, RuleGroupDesc>>>,
    pub fail_delete_namespace: Arc<Mutex<bool>>,
    pub fail_set_rule_group: Arc<Mutex<Option<String>>>,
}

impl MemoryRuleStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_groups(groups: HashMap<String, Vec<RuleGroupDesc>>) -> Self {
        let store = Self::new();
        {
            let mut inner = store.inner.lock();
            for (_, groups) in groups {
                for group in groups {
                    let key = group_key(&group.user, &group.namespace, &group.name);
                    inner.insert(key, group);
                }
            }
        }
        store
    }

    pub fn snapshot(&self) -> HashMap<String, RuleGroupDesc> {
        self.inner.lock().clone()
    }
}

#[async_trait]
impl RuleStore for MemoryRuleStore {
    async fn list_all_users(&self, _opts: Options) -> Result<Vec<String>, RuleStoreError> {
        let mut users: Vec<String> = self
            .inner
            .lock()
            .keys()
            .filter_map(|key| key.split(char::from(0)).next().map(str::to_string))
            .collect();
        users.sort();
        users.dedup();
        Ok(users)
    }

    async fn list_rule_groups_for_user_and_namespace(
        &self,
        user: &str,
        namespace: &str,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
        let mut groups: Vec<RuleGroupDesc> = self
            .inner
            .lock()
            .values()
            .filter(|group| {
                group.user == user && (namespace.is_empty() || group.namespace == namespace)
            })
            .map(|group| RuleGroupDesc {
                user: group.user.clone(),
                namespace: group.namespace.clone(),
                name: group.name.clone(),
                ..Default::default()
            })
            .collect();
        groups.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
        Ok(groups)
    }

    async fn load_rule_groups(
        &self,
        groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
        let mut missing = Vec::new();
        let inner = self.inner.lock();
        for groups in groups.values_mut() {
            for group in groups.iter_mut() {
                let key = group_key(&group.user, &group.namespace, &group.name);
                match inner.get(&key) {
                    Some(stored) => *group = stored.clone(),
                    None => missing.push(group.clone()),
                }
            }
        }
        Ok(missing)
    }

    async fn get_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
        _opts: Options,
    ) -> Result<RuleGroupDesc, RuleStoreError> {
        self.inner
            .lock()
            .get(&group_key(user, namespace, group))
            .cloned()
            .ok_or(RuleStoreError::GroupNotFound)
    }

    async fn set_rule_group(
        &self,
        _user: &str,
        _namespace: &str,
        group: &RuleGroupDesc,
    ) -> Result<(), RuleStoreError> {
        if let Some(error) = self.fail_set_rule_group.lock().clone() {
            return Err(RuleStoreError::Other(error));
        }
        let key = group_key(&group.user, &group.namespace, &group.name);
        self.inner.lock().insert(key, group.clone());
        Ok(())
    }

    async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
    ) -> Result<(), RuleStoreError> {
        self.inner
            .lock()
            .remove(&group_key(user, namespace, group))
            .map(|_| ())
            .ok_or(RuleStoreError::GroupNotFound)
    }

    async fn delete_namespace(&self, user: &str, namespace: &str) -> Result<(), RuleStoreError> {
        if *self.fail_delete_namespace.lock() {
            return Err(RuleStoreError::Other("unable to delete rg".into()));
        }
        let mut inner = self.inner.lock();
        let keys: Vec<String> = inner
            .keys()
            .filter(|key| {
                let mut parts = key.split(char::from(0));
                matches!((parts.next(), parts.next()), (Some(u), Some(ns)) if u == user && (namespace.is_empty() || ns == namespace))
            })
            .cloned()
            .collect();
        if keys.is_empty() {
            return Err(RuleStoreError::NamespaceNotFound);
        }
        for key in keys {
            inner.remove(&key);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct TestLimits {
    pub defaults: TestLimitValues,
    pub tenants: HashMap<String, TestLimitValues>,
}

#[derive(Clone, Debug)]
pub struct TestLimitValues {
    pub evaluation_delay: std::time::Duration,
    pub tenant_shard_size: i64,
    pub max_groups: i64,
    pub max_groups_by_namespace: BTreeMap<String, i64>,
    pub max_rules: i64,
    pub recording_enabled: bool,
    pub alerting_enabled: bool,
    pub sync_on_changes: bool,
    pub protected_namespaces: Vec<String>,
    pub min_interval: std::time::Duration,
    pub max_results: i64,
    pub name_validation_scheme: mimir_tsdb::labels::ValidationScheme,
}

impl Default for TestLimitValues {
    fn default() -> Self {
        Self {
            evaluation_delay: std::time::Duration::ZERO,
            tenant_shard_size: 0,
            max_groups: 0,
            max_groups_by_namespace: BTreeMap::new(),
            max_rules: 0,
            recording_enabled: true,
            alerting_enabled: true,
            sync_on_changes: true,
            protected_namespaces: Vec::new(),
            min_interval: std::time::Duration::ZERO,
            max_results: 0,
            name_validation_scheme: mimir_tsdb::labels::ValidationScheme::Legacy,
        }
    }
}

impl TestLimits {
    pub fn new() -> Self {
        Self {
            defaults: TestLimitValues::default(),
            tenants: HashMap::new(),
        }
    }

    fn for_user(&self, user: &str) -> &TestLimitValues {
        self.tenants.get(user).unwrap_or(&self.defaults)
    }
}

impl Default for TestLimits {
    fn default() -> Self {
        Self::new()
    }
}

impl RulesLimits for TestLimits {
    fn ruler_evaluation_delay(&self, user: &str) -> std::time::Duration {
        self.for_user(user).evaluation_delay
    }
    fn ruler_tenant_shard_size(&self, user: &str) -> i64 {
        self.for_user(user).tenant_shard_size
    }
    fn ruler_max_rule_groups_per_tenant(&self, user: &str, namespace: &str) -> i64 {
        let values = self.for_user(user);
        values
            .max_groups_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(values.max_groups)
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        user: &str,
        namespace: &str,
    ) -> bool {
        self.for_user(user)
            .max_groups_by_namespace
            .contains_key(namespace)
    }
    fn ruler_max_rules_per_rule_group(&self, user: &str, _namespace: &str) -> i64 {
        self.for_user(user).max_rules
    }
    fn ruler_recording_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).recording_enabled
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).alerting_enabled
    }
    fn ruler_sync_rules_on_changes_enabled(&self, user: &str) -> bool {
        self.for_user(user).sync_on_changes
    }
    fn ruler_protected_namespaces(&self, user: &str) -> Vec<String> {
        self.for_user(user).protected_namespaces.clone()
    }
    fn ruler_min_rule_evaluation_interval(&self, user: &str) -> std::time::Duration {
        self.for_user(user).min_interval
    }
    fn ruler_max_rule_evaluation_results(&self, user: &str) -> i64 {
        self.for_user(user).max_results
    }
    fn name_validation_scheme(&self, user: &str) -> mimir_tsdb::labels::ValidationScheme {
        self.for_user(user).name_validation_scheme
    }
}

#[derive(Clone)]
pub struct ScriptedQueryable {
    pub responses: Arc<Mutex<Vec<Result<crate::query::QueryResult, String>>>>,
    pub calls: Arc<Mutex<Vec<(String, i64)>>>,
}

impl ScriptedQueryable {
    pub fn new(responses: Vec<Result<crate::query::QueryResult, String>>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses)),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[async_trait]
impl RuleQueryable for ScriptedQueryable {
    async fn instant_query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<crate::query::QueryResult, String> {
        self.calls.lock().push((query.to_string(), timestamp_ms));
        self.responses.lock().remove(0)
    }
}

#[derive(Clone, Default)]
pub struct RecordingPusher {
    pub writes: Arc<Mutex<Vec<RuleWrite>>>,
    pub tenant_writes: Arc<Mutex<Vec<(String, RuleWrite)>>>,
    pub error: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl RulePusher for RecordingPusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        self.push_for_tenant("", write).await
    }

    async fn push_for_tenant(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String> {
        if let Some(error) = self.error.lock().clone() {
            return Err(error);
        }
        let count = write.samples.len() as u64;
        self.tenant_writes.lock().push((tenant.to_string(), write.clone()));
        self.writes.lock().push(write);
        Ok(RuleWriteResponse {
            accepted_samples: count,
        })
    }
}
