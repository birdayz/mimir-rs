//! Bucket-backed rule store.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rulestore/bucketclient/bucket_client.go.

mod key;

pub use key::{
    get_namespace_prefix, get_rule_group_object_key, parse_rule_group_object_key,
    parse_rule_group_object_key_with_user, DIR_DELIM, RULES_PREFIX,
};

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use mimir_proto::rulespb::RuleGroupDesc;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use prost::Message;

use crate::rulestore::{Options, RuleStore, RuleStoreError};

#[derive(Clone)]
pub struct LocalBucket {
    store: Arc<dyn ObjectStore>,
}

impl LocalBucket {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, RuleStoreError> {
        let mut stream = self.store.list(Some(&ObjectPath::from(prefix)));
        let mut out = Vec::new();
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            let meta = item.map_err(|e| RuleStoreError::Other(e.to_string()))?;
            out.push(meta.location.to_string());
        }
        Ok(out)
    }

    /// Non-recursive listing: immediate child "directories" of `prefix` (delimiter `/`),
    /// without the trailing delimiter, relative to `prefix`.
    pub async fn iter_dir(&self, prefix: &str) -> Result<Vec<String>, RuleStoreError> {
        let path = ObjectPath::from(prefix.trim_end_matches('/'));
        let listing = self
            .store
            .list_with_delimiter(Some(&path))
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        Ok(listing
            .common_prefixes
            .iter()
            .chain(listing.objects.iter().map(|o| &o.location))
            .filter_map(|p| p.parts().last().map(|part| part.as_ref().to_string()))
            .collect())
    }

    pub async fn get(&self, key: &str) -> Result<Vec<u8>, RuleStoreError> {
        let bytes = self
            .store
            .get(&ObjectPath::from(key))
            .await
            .map_err(|e| match e {
                object_store::Error::NotFound { .. } => RuleStoreError::GroupNotFound,
                other => RuleStoreError::Other(other.to_string()),
            })?
            .bytes()
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        Ok(bytes.to_vec())
    }

    pub async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<(), RuleStoreError> {
        self.store
            .put(&ObjectPath::from(key), PutPayload::from(bytes))
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        Ok(())
    }

    pub async fn delete(&self, key: &str) -> Result<(), RuleStoreError> {
        match self.store.delete(&ObjectPath::from(key)).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Err(RuleStoreError::GroupNotFound),
            Err(e) => Err(RuleStoreError::Other(e.to_string())),
        }
    }
}

pub struct BucketRuleStore {
    bucket: LocalBucket,
}

impl BucketRuleStore {
    pub fn new(bucket: LocalBucket) -> Self {
        Self { bucket }
    }

    fn object_key(user: &str, namespace: &str, group: &str) -> String {
        format!(
            "{RULES_PREFIX}/{user}/{}",
            get_rule_group_object_key(namespace, group)
        )
    }
}

#[async_trait]
impl RuleStore for BucketRuleStore {
    async fn list_all_users(&self, _opts: Options) -> Result<Vec<String>, RuleStoreError> {
        let mut users = self.bucket.iter_dir(&format!("{RULES_PREFIX}/")).await?;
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
        let prefix = if namespace.is_empty() {
            format!("{RULES_PREFIX}/{user}/")
        } else {
            format!("{RULES_PREFIX}/{user}/{}", get_namespace_prefix(namespace))
        };
        let keys = self.bucket.list(&prefix).await?;
        let mut groups = Vec::new();
        for key in keys {
            let Some(rest) = key.strip_prefix(&format!("{RULES_PREFIX}/{user}/")) else {
                continue;
            };
            let Ok((ns, name)) = parse_rule_group_object_key(rest) else {
                continue;
            };
            groups.push(RuleGroupDesc {
                user: user.to_string(),
                namespace: ns,
                name,
                ..Default::default()
            });
        }
        Ok(groups)
    }

    async fn load_rule_groups(
        &self,
        groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
        _opts: Options,
    ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
        let mut missing = Vec::new();
        for groups in groups.values_mut() {
            for group in groups {
                let key = Self::object_key(&group.user, &group.namespace, &group.name);
                match self.bucket.get(&key).await {
                    Ok(bytes) => {
                        let decoded = RuleGroupDesc::decode(bytes.as_slice())
                            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
                        if decoded.user != group.user
                            || decoded.namespace != group.namespace
                            || decoded.name != group.name
                        {
                            return Err(RuleStoreError::Other(format!(
                                "mismatch between requested rule group and loaded rule group, requested: user={:?}, namespace={:?}, group={:?}, loaded: user={:?}, namespace={:?}, group={:?}",
                                group.user, group.namespace, group.name, decoded.user, decoded.namespace, decoded.name
                            )));
                        }
                        *group = decoded;
                    }
                    Err(RuleStoreError::GroupNotFound) => missing.push(group.clone()),
                    Err(error) => return Err(error),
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
        let key = Self::object_key(user, namespace, group);
        let bytes = self.bucket.get(&key).await?;
        RuleGroupDesc::decode(bytes.as_slice()).map_err(|e| RuleStoreError::Other(e.to_string()))
    }

    async fn set_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &RuleGroupDesc,
    ) -> Result<(), RuleStoreError> {
        let key = Self::object_key(user, namespace, &group.name);
        self.bucket.put(&key, group.encode_to_vec()).await
    }

    async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
    ) -> Result<(), RuleStoreError> {
        self.bucket
            .delete(&Self::object_key(user, namespace, group))
            .await
    }

    async fn delete_namespace(&self, user: &str, namespace: &str) -> Result<(), RuleStoreError> {
        let groups = self
            .list_rule_groups_for_user_and_namespace(user, namespace, Options::default())
            .await?;
        if groups.is_empty() {
            return Err(RuleStoreError::NamespaceNotFound);
        }
        for group in groups {
            self.delete_rule_group(user, &group.namespace, &group.name)
                .await?;
        }
        Ok(())
    }
}
