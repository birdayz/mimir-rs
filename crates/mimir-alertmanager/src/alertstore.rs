//! Alertmanager config and state storage backends.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertstore/config.go,
//! github.com/grafana/mimir/pkg/alertmanager/alertstore/store.go,
//! github.com/grafana/mimir/pkg/alertmanager/alertstore/bucketclient/bucket_client.go,
//! github.com/grafana/mimir/pkg/alertmanager/alertstore/local/store.go

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use prost::Message;

use crate::alertspb::{AlertConfigDesc, FullStateDesc, NotFound, ERR_NOT_FOUND};

pub const ERR_READ_ONLY: &str = "local alertmanager config storage is read-only";
pub const ERR_STATE: &str = "local alertmanager storage does not support state persistency";

/// Compatibility alias matching the upstream sentinel error name.
pub fn err_read_only() -> AlertStoreError {
    AlertStoreError::ReadOnly
}

/// Compatibility alias matching the upstream sentinel error name.
pub fn err_state() -> AlertStoreError {
    AlertStoreError::StateUnsupported
}

pub const ALERTS_PREFIX: &str = "alerts";
pub const ALERTMANAGER_PREFIX: &str = "alertmanager";
pub const FULL_STATE_NAME: &str = "fullstate";
pub const LOCAL_NAME: &str = "local";

#[derive(Debug, thiserror::Error)]
pub enum AlertStoreError {
    #[error("{0}")]
    NotFound(#[from] NotFound),
    #[error("{ERR_READ_ONLY}")]
    ReadOnly,
    #[error("{ERR_STATE}")]
    StateUnsupported,
    #[error("{0}")]
    ObjectStore(String),
    #[error("failed to read alertmanager config for user {user}: {source}")]
    Read {
        user: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to deserialize alertmanager config for user {user}: {source}")]
    Decode {
        user: String,
        #[source]
        source: prost::DecodeError,
    },
    #[error("unable to load alertmanager config {path}: {message}")]
    InvalidConfig { path: String, message: String },
    #[error("unable to walk file path at {path}: {source}")]
    Walk {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to fetch alertmanager config for user {user}: {source}")]
    Fetch {
        user: String,
        #[source]
        source: Box<AlertStoreError>,
    },
}

impl From<object_store::Error> for AlertStoreError {
    fn from(e: object_store::Error) -> Self {
        Self::ObjectStore(e.to_string())
    }
}

pub fn is_not_found(err: &AlertStoreError) -> bool {
    matches!(err, AlertStoreError::NotFound(_))
}

#[async_trait]
pub trait AlertStore: Send + Sync {
    async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError>;
    async fn get_alert_configs(
        &self,
        user_ids: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, AlertStoreError>;
    async fn get_alert_config(&self, user: &str) -> Result<AlertConfigDesc, AlertStoreError>;
    async fn set_alert_config(&self, cfg: &AlertConfigDesc) -> Result<(), AlertStoreError>;
    async fn delete_alert_config(&self, user: &str) -> Result<(), AlertStoreError>;
    async fn list_users_with_full_state(&self) -> Result<Vec<String>, AlertStoreError>;
    async fn get_full_state(&self, user: &str) -> Result<FullStateDesc, AlertStoreError>;
    async fn set_full_state(
        &self,
        user: &str,
        state: &FullStateDesc,
    ) -> Result<(), AlertStoreError>;
    async fn delete_full_state(&self, user: &str) -> Result<(), AlertStoreError>;
}

#[derive(Debug, Clone, Default)]
pub struct LocalStoreConfig {
    pub path: String,
}

impl LocalStoreConfig {
    pub fn register_flags_with_prefix(
        &mut self,
        prefix: &str,
        flags: &mut BTreeMap<String, String>,
    ) {
        flags.insert(format!("{prefix}local.path"), self.path.clone());
    }
}

#[derive(Debug, Clone)]
pub struct LocalStore {
    cfg: LocalStoreConfig,
}

impl LocalStore {
    pub fn new(cfg: LocalStoreConfig) -> Result<Self, AlertStoreError> {
        Ok(Self { cfg })
    }

    fn reload_configs(&self) -> Result<BTreeMap<String, AlertConfigDesc>, AlertStoreError> {
        let mut configs = BTreeMap::new();
        let root = PathBuf::from(&self.cfg.path);
        walk_yaml_files(&root, &mut |path, name| {
            let raw = std::fs::read_to_string(path).map_err(|source| AlertStoreError::Read {
                user: name.to_string(),
                source,
            })?;
            crate::config::Config::load(&raw).map_err(|e| AlertStoreError::InvalidConfig {
                path: path.display().to_string(),
                message: e.to_string(),
            })?;
            let ext = Path::new(name)
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or_default();
            let user = name
                .strip_suffix(&format!(".{ext}"))
                .unwrap_or(name)
                .to_string();
            configs.insert(
                user.clone(),
                AlertConfigDesc {
                    user,
                    raw_config: raw,
                    templates: Vec::new(),
                },
            );
            Ok(())
        })?;
        Ok(configs)
    }
}

fn walk_yaml_files(
    dir: &Path,
    f: &mut impl FnMut(&Path, &str) -> Result<(), AlertStoreError>,
) -> Result<(), AlertStoreError> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(source) => {
            return Err(AlertStoreError::Walk {
                path: dir.display().to_string(),
                source,
            })
        }
    };
    for entry in entries {
        let entry = entry.map_err(|source| AlertStoreError::Walk {
            path: dir.display().to_string(),
            source,
        })?;
        let file_type = entry.file_type().map_err(|source| AlertStoreError::Walk {
            path: entry.path().display().to_string(),
            source,
        })?;
        let path = entry.path();
        if file_type.is_dir() {
            walk_yaml_files(&path, f)?;
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or_default();
        if ext != "yml" && ext != "yaml" {
            continue;
        }
        f(&path, name)?;
    }
    Ok(())
}

#[async_trait]
impl AlertStore for LocalStore {
    async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(self.reload_configs()?.into_keys().collect())
    }

    async fn get_alert_configs(
        &self,
        user_ids: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, AlertStoreError> {
        let configs = self.reload_configs()?;
        Ok(user_ids
            .iter()
            .filter_map(|u| configs.get(u).map(|c| (u.clone(), c.clone())))
            .collect())
    }

    async fn get_alert_config(&self, user: &str) -> Result<AlertConfigDesc, AlertStoreError> {
        self.reload_configs()?
            .remove(user)
            .ok_or_else(|| NotFound.into())
    }

    async fn set_alert_config(&self, _cfg: &AlertConfigDesc) -> Result<(), AlertStoreError> {
        Err(AlertStoreError::ReadOnly)
    }

    async fn delete_alert_config(&self, _user: &str) -> Result<(), AlertStoreError> {
        Err(AlertStoreError::ReadOnly)
    }

    async fn list_users_with_full_state(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(Vec::new())
    }

    async fn get_full_state(&self, _user: &str) -> Result<FullStateDesc, AlertStoreError> {
        Err(NotFound.into())
    }

    async fn set_full_state(
        &self,
        _user: &str,
        _state: &FullStateDesc,
    ) -> Result<(), AlertStoreError> {
        Err(AlertStoreError::StateUnsupported)
    }

    async fn delete_full_state(&self, _user: &str) -> Result<(), AlertStoreError> {
        Err(AlertStoreError::StateUnsupported)
    }
}

#[derive(Clone)]
pub struct BucketAlertStore {
    bucket: Arc<dyn ObjectStore>,
    alerts_prefix: String,
    am_prefix: String,
}

impl BucketAlertStore {
    pub fn new(bucket: Arc<dyn ObjectStore>, alerts_prefix: &str, am_prefix: &str) -> Self {
        Self {
            bucket,
            alerts_prefix: alerts_prefix.trim_matches('/').to_string(),
            am_prefix: am_prefix.trim_matches('/').to_string(),
        }
    }

    fn alerts_key(&self, user: &str) -> ObjectPath {
        ObjectPath::from(format!("{}/{user}", self.alerts_prefix))
    }

    fn state_key(&self, user: &str) -> ObjectPath {
        ObjectPath::from(format!("{}/{user}/{FULL_STATE_NAME}", self.am_prefix))
    }

    async fn get_proto<M: Message + Default>(
        &self,
        key: &ObjectPath,
    ) -> Result<M, AlertStoreError> {
        let bytes = match self.bucket.get(key).await {
            Ok(r) => r.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Err(NotFound.into()),
            Err(e) => return Err(e.into()),
        };
        M::decode(bytes).map_err(|source| AlertStoreError::Decode {
            user: key.to_string(),
            source,
        })
    }

    async fn list_direct_children(&self, prefix: &str) -> Result<Vec<String>, AlertStoreError> {
        // BucketAlertStore applies an objstore.PrefixedBucket before Iter(""),
        // so the underlying listing prefix includes a trailing slash.
        let trimmed = prefix.trim_matches('/');
        let full_prefix = if trimmed.is_empty() {
            String::new()
        } else {
            format!("{trimmed}/")
        };
        let prefix_path = ObjectPath::from(full_prefix.clone());
        let result = self.bucket.list_with_delimiter(Some(&prefix_path)).await?;
        let mut out: Vec<String> = result
            .common_prefixes
            .into_iter()
            .filter_map(|p| {
                let s = p.to_string();
                s.strip_prefix(&full_prefix)
                    .map(|x| x.to_string())
                    .filter(|x| !x.is_empty())
            })
            .collect();
        out.extend(result.objects.into_iter().filter_map(|o| {
            let s = o.location.to_string();
            s.strip_prefix(&full_prefix)
                .map(|x| x.to_string())
                .filter(|x| !x.is_empty())
        }));
        out.sort();
        out.dedup();
        Ok(out)
    }
}

#[async_trait]
impl AlertStore for BucketAlertStore {
    async fn list_all_users(&self) -> Result<Vec<String>, AlertStoreError> {
        self.list_direct_children(&self.alerts_prefix).await
    }

    async fn get_alert_configs(
        &self,
        user_ids: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, AlertStoreError> {
        let mut out = BTreeMap::new();
        for user in user_ids {
            match self.get_alert_config(user).await {
                Ok(cfg) => {
                    out.insert(user.clone(), cfg);
                }
                Err(AlertStoreError::NotFound(_)) => {}
                Err(e) => {
                    return Err(AlertStoreError::Fetch {
                        user: user.clone(),
                        source: Box::new(e),
                    })
                }
            }
        }
        Ok(out)
    }

    async fn get_alert_config(&self, user: &str) -> Result<AlertConfigDesc, AlertStoreError> {
        self.get_proto(&self.alerts_key(user)).await
    }

    async fn set_alert_config(&self, cfg: &AlertConfigDesc) -> Result<(), AlertStoreError> {
        let data = cfg.encode_to_vec();
        self.bucket
            .put(&self.alerts_key(&cfg.user), Bytes::from(data).into())
            .await?;
        Ok(())
    }

    async fn delete_alert_config(&self, user: &str) -> Result<(), AlertStoreError> {
        let key = self.alerts_key(user);
        match self.bucket.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    async fn list_users_with_full_state(&self) -> Result<Vec<String>, AlertStoreError> {
        Ok(self
            .list_direct_children(&self.am_prefix)
            .await?
            .into_iter()
            .map(|key| key.trim_end_matches('/').to_string())
            .collect())
    }

    async fn get_full_state(&self, user: &str) -> Result<FullStateDesc, AlertStoreError> {
        self.get_proto(&self.state_key(user)).await
    }

    async fn set_full_state(
        &self,
        user: &str,
        state: &FullStateDesc,
    ) -> Result<(), AlertStoreError> {
        let data = state.encode_to_vec();
        self.bucket
            .put(&self.state_key(user), Bytes::from(data).into())
            .await?;
        Ok(())
    }

    async fn delete_full_state(&self, user: &str) -> Result<(), AlertStoreError> {
        let key = self.state_key(user);
        match self.bucket.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

pub fn local_name() -> &'static str {
    LOCAL_NAME
}

pub fn not_found_error() -> AlertStoreError {
    AlertStoreError::ObjectStore(ERR_NOT_FOUND.to_string())
}

#[cfg(test)]
mod tests;
