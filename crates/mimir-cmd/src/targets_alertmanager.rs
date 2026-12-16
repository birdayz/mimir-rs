//! alertmanager module (pkg/mimir/modules.go initAlertManager,
//! pkg/api/api.go RegisterAlertmanager).

#![allow(clippy::field_reassign_with_default, clippy::result_large_err)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{any, get, post};
use axum::Router;
use mimir_alertmanager::alertmanagerpb::{HttpRequest, HttpResponse};
use mimir_alertmanager::alertspb::{AlertConfigDesc, FullStateDesc};
use mimir_alertmanager::alertstore::{AlertStore, LocalStore, LocalStoreConfig};
use mimir_alertmanager::api::ApiResponse;
use mimir_alertmanager::alertmanager_client::ClientError;
use mimir_alertmanager::alertmanager_ring::{
    RING_AUTO_FORGET_UNHEALTHY_PERIODS, RING_KEY, RING_NAME_FOR_SERVER, RING_NUM_TOKENS,
};
use mimir_alertmanager::distributor::{
    Distributor as AmDistributor, RingInstance as DistRingInstance,
    RingInstanceState as DistRingInstanceState,
};
use mimir_alertmanager::multitenant::{
    MultitenantAlertmanager, MultitenantAlertmanagerConfig, RingInstance as MtRingInstance,
    RingInstanceState as MtRingInstanceState, ShardingRing,
};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::replication_set::has_replication_set_changed;
use mimir_ring::ring::replication_strategy::{
    IgnoreUnhealthyInstancesReplicationStrategy, Operation, REPORTING,
};
use mimir_ring::ring::util::{get_instance_addr, get_instance_port, join_host_port, wait_instance_state};
use mimir_ring::ring::{Ring, RingSettings};
use mimir_common::logging::Logger;
use mimir_common::services::{
    basic_service, BoxFuture, ManagedBasicService, Service, ServiceContext, ServiceError,
};
use mimir_config::MimirConfig;
use mimir_storage::bucket::BucketClient;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    add_module, extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener,
    start_service, stop_service,
};

pub(crate) struct AlertmanagerModule {
    pub alertmanager: Arc<MultitenantAlertmanager>,
    pub service: Arc<ManagedBasicService>,
    pub http_prefix: String,
    pub sharding: Arc<AlertmanagerSharding>,
}

fn alertmanager_http_prefix(cfg: &MimirConfig) -> Result<String> {
    let raw = extra_str(
        cfg,
        &["api", "alertmanager_http_prefix"],
        "http.alertmanager-http-prefix",
        "/alertmanager",
    );
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() {
        return Err(anyhow!(
            "-http.alertmanager-http-prefix={raw:?} is not supported: the Alertmanager prefix must not be empty"
        ));
    }
    Ok(format!("/{trimmed}"))
}

fn extra_csv(cfg: &MimirConfig, path: &[&str], flag: &str) -> Vec<String> {
    let from_yaml = cfg
        .extra_sections
        .get(path[0])
        .and_then(|v| path[1..].iter().try_fold(v, |v, k| v.get(*k)))
        .and_then(|v| match v {
            serde_yaml::Value::Sequence(s) => Some(
                s.iter()
                    .filter_map(|e| e.as_str().map(str::to_string))
                    .collect::<Vec<_>>(),
            ),
            serde_yaml::Value::String(s) => Some(split_csv(s)),
            _ => None,
        });
    match cfg.extra_cli_flag_value(flag) {
        Some(v) => split_csv(v),
        None => from_yaml.unwrap_or_default(),
    }
}

fn split_csv(s: &str) -> Vec<String> {
    s.split([',', '\u{1f}'])
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .map(str::to_string)
        .collect()
}

pub(crate) fn alertmanager_config(cfg: &MimirConfig) -> MultitenantAlertmanagerConfig {
    let mut c = MultitenantAlertmanagerConfig::default();
    c.data_dir = extra_str(cfg, &["alertmanager", "data_dir"], "alertmanager.storage.path", "./data-alertmanager/");
    c.retention = extra_duration(cfg, &["alertmanager", "retention"], "alertmanager.storage.retention", Duration::from_secs(5 * 24 * 3600));
    c.external_url = extra_str(cfg, &["alertmanager", "external_url"], "alertmanager.web.external-url", "http://localhost:8080/alertmanager");
    c.poll_interval = extra_duration(cfg, &["alertmanager", "poll_interval"], "alertmanager.configs.poll-interval", Duration::from_secs(15));
    c.max_recv_msg_size = extra_i64(cfg, &["alertmanager", "max_recv_msg_size"], "alertmanager.max-recv-msg-size", 100 << 20);
    c.state_read_timeout = extra_duration(cfg, &["alertmanager", "state_read_timeout"], "alertmanager.storage.state-read-timeout", Duration::from_secs(15));
    c.fallback_config_file = extra_str(cfg, &["alertmanager", "fallback_config_file"], "alertmanager.configs.fallback", "");
    c.peer_timeout = extra_duration(cfg, &["alertmanager", "peer_timeout"], "alertmanager.peer-timeout", Duration::from_secs(15));
    c.enable_api = extra_bool(cfg, &["alertmanager", "enable_api"], "alertmanager.enable-api", true);
    c.strict_initialization_idle_grace_period = extra_duration(cfg, &["alertmanager", "strict_initialization_idle_grace_period"], "alertmanager.strict-initialization-idle-grace-period", Duration::from_secs(300));
    c.max_concurrent_get_requests_per_tenant = extra_i64(cfg, &["alertmanager", "max_concurrent_get_requests_per_tenant"], "alertmanager.max-concurrent-get-requests-per-tenant", 0) as isize;
    c.persist_interval = extra_duration(cfg, &["alertmanager", "persist_interval"], "alertmanager.persist-interval", Duration::from_secs(15 * 60));
    c.enable_state_cleanup = extra_bool(cfg, &["alertmanager", "enable_state_cleanup"], "alertmanager.enable-state-cleanup", true);
    c.strict_initialization_enabled = extra_bool(cfg, &["alertmanager", "strict_initialization"], "alertmanager.strict-initialization-enabled", false);
    c.utf8_strict_mode = extra_bool(cfg, &["alertmanager", "utf8_strict_mode"], "alertmanager.utf8-strict-mode-enabled", false);
    c.log_parsing_label_matchers = extra_bool(cfg, &["alertmanager", "log_parsing_label_matchers"], "alertmanager.log-parsing-label-matchers", false);
    c.utf8_migration_logging = extra_bool(cfg, &["alertmanager", "utf8_migration_logging"], "alertmanager.utf8-migration-logging-enabled", false);
    c.require_explicit_sns_receiver_credentials = extra_bool(cfg, &["alertmanager", "require_explicit_sns_credentials"], "alertmanager.require-explicit-sns-credentials", true);
    c.tenants_exempt_from_config_validation_for_existing_config = extra_csv(
        cfg,
        &["alertmanager", "tenants_exempt_from_config_validation_for_existing_config"],
        "alertmanager.tenants-exempt-from-config-validation-for-existing-config",
    );
    c.replication_factor = extra_i64(
        cfg,
        &["alertmanager", "sharding_ring", "replication_factor"],
        "alertmanager.sharding-ring.replication-factor",
        3,
    ) as usize;
    c.zone_awareness_enabled = extra_bool(
        cfg,
        &["alertmanager", "sharding_ring", "zone_awareness_enabled"],
        "alertmanager.sharding-ring.zone-awareness-enabled",
        false,
    );
    c.instance_zone = extra_str(
        cfg,
        &["alertmanager", "sharding_ring", "instance_availability_zone"],
        "alertmanager.sharding-ring.instance-availability-zone",
        "",
    );
    c
}

pub(crate) fn alertmanager_bucket_config(cfg: &MimirConfig) -> Result<mimir_config::BucketConfig> {
    let val = cfg
        .effective_section_value_unmasked("alertmanager_storage")
        .map_err(|e| anyhow!("invalid alertmanager_storage config: {e}"))?;
    let mut filtered = serde_yaml::Mapping::new();
    if let Some(map) = val.as_mapping() {
        for (k, v) in map {
            if let Some(ks) = k.as_str() {
                if matches!(
                    ks,
                    "backend" | "storage_prefix" | "s3" | "gcs" | "azure" | "swift" | "filesystem"
                ) {
                    filtered.insert(k.clone(), v.clone());
                }
            }
        }
    }
    serde_yaml::from_value(serde_yaml::Value::Mapping(filtered))
        .map_err(|e| anyhow!("invalid alertmanager_storage config: {e}"))
}

fn alert_store(
    cfg: &MimirConfig,
    registry: &Registry,
    cfg_provider: Arc<dyn mimir_storage::bucket::TenantConfigProvider>,
) -> Result<Arc<dyn AlertStore>> {
    let backend = extra_str(
        cfg,
        &["alertmanager_storage", "backend"],
        "alertmanager-storage.backend",
        "filesystem",
    );
    match backend.as_str() {
        "local" => {
            let path = extra_str(
                cfg,
                &["alertmanager_storage", "local", "path"],
                "alertmanager-storage.local.path",
                "",
            );
            Ok(Arc::new(LocalStore::new(LocalStoreConfig { path })?))
        }
        _ => {
            let bc = alertmanager_bucket_config(cfg)?;
            let bucket = BucketClient::new_client(&bc, "alertmanager", Some(registry))?;
            Ok(Arc::new(BucketBackedAlertStore { bucket, cfg_provider }))
        }
    }
}

struct BucketBackedAlertStore {
    bucket: BucketClient,
    cfg_provider: Arc<dyn mimir_storage::bucket::TenantConfigProvider>,
}

impl BucketBackedAlertStore {
    fn alerts_key(&self, user: &str) -> String {
        format!("alerts/{user}")
    }
    fn state_key(&self, user: &str) -> String {
        format!("alertmanager/{user}/fullstate")
    }
}

#[async_trait::async_trait]
impl AlertStore for BucketBackedAlertStore {
    async fn list_all_users(&self) -> Result<Vec<String>, mimir_alertmanager::alertstore::AlertStoreError> {
        let keys = self
            .bucket
            .list_all("alerts/")
            .await
            .map_err(bucket_store_err)?;
        let mut users: Vec<String> = keys
            .into_iter()
            .filter_map(|k| k.strip_prefix("alerts/").map(str::to_string))
            .filter(|u| !u.is_empty())
            .collect();
        users.sort();
        users.dedup();
        Ok(users)
    }

    async fn get_alert_configs(
        &self,
        user_ids: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, mimir_alertmanager::alertstore::AlertStoreError> {
        let mut out = BTreeMap::new();
        for user in user_ids {
            match self.get_alert_config(user).await {
                Ok(cfg) => {
                    out.insert(user.clone(), cfg);
                }
                Err(mimir_alertmanager::alertstore::AlertStoreError::NotFound(_)) => {}
                Err(e) => {
                    return Err(mimir_alertmanager::alertstore::AlertStoreError::Fetch {
                        user: user.clone(),
                        source: Box::new(e),
                    })
                }
            }
        }
        Ok(out)
    }

    async fn get_alert_config(
        &self,
        user: &str,
    ) -> Result<AlertConfigDesc, mimir_alertmanager::alertstore::AlertStoreError> {
        use prost::Message;
        let data = self
            .bucket
            .download(&self.alerts_key(user))
            .await
            .map_err(|e| match e {
                mimir_storage::bucket::BucketError::NotFound(_) => {
                    mimir_alertmanager::alertstore::AlertStoreError::NotFound(
                        mimir_alertmanager::alertspb::NotFound,
                    )
                }
                other => mimir_alertmanager::alertstore::AlertStoreError::ObjectStore(
                    other.to_string(),
                ),
            })?;
        AlertConfigDesc::decode(data).map_err(|source| {
            mimir_alertmanager::alertstore::AlertStoreError::Decode {
                user: user.to_string(),
                source,
            }
        })
    }

    async fn set_alert_config(
        &self,
        cfg: &AlertConfigDesc,
    ) -> Result<(), mimir_alertmanager::alertstore::AlertStoreError> {
        use prost::Message;
        self.bucket
            .with_tenant_sse(&cfg.user, Arc::clone(&self.cfg_provider))
            .upload(&self.alerts_key(&cfg.user), cfg.encode_to_vec())
            .await
            .map_err(bucket_store_err)?;
        Ok(())
    }

    async fn delete_alert_config(
        &self,
        user: &str,
    ) -> Result<(), mimir_alertmanager::alertstore::AlertStoreError> {
        match self.bucket.delete(&self.alerts_key(user)).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(bucket_store_err(e)),
        }
    }

    async fn list_users_with_full_state(
        &self,
    ) -> Result<Vec<String>, mimir_alertmanager::alertstore::AlertStoreError> {
        let keys = self
            .bucket
            .list_all("alertmanager/")
            .await
            .map_err(bucket_store_err)?;
        let mut users: Vec<String> = keys
            .into_iter()
            .filter_map(|k| k.strip_prefix("alertmanager/").map(str::to_string))
            .filter_map(|k| k.split('/').next().map(str::to_string))
            .filter(|u| !u.is_empty())
            .collect();
        users.sort();
        users.dedup();
        Ok(users)
    }

    async fn get_full_state(
        &self,
        user: &str,
    ) -> Result<FullStateDesc, mimir_alertmanager::alertstore::AlertStoreError> {
        use prost::Message;
        let data = self
            .bucket
            .download(&self.state_key(user))
            .await
            .map_err(|e| match e {
                mimir_storage::bucket::BucketError::NotFound(_) => {
                    mimir_alertmanager::alertstore::AlertStoreError::NotFound(
                        mimir_alertmanager::alertspb::NotFound,
                    )
                }
                other => mimir_alertmanager::alertstore::AlertStoreError::ObjectStore(
                    other.to_string(),
                ),
            })?;
        FullStateDesc::decode(data).map_err(|source| {
            mimir_alertmanager::alertstore::AlertStoreError::Decode {
                user: user.to_string(),
                source,
            }
        })
    }

    async fn set_full_state(
        &self,
        user: &str,
        state: &FullStateDesc,
    ) -> Result<(), mimir_alertmanager::alertstore::AlertStoreError> {
        use prost::Message;
        self.bucket
            .with_tenant_sse(user, Arc::clone(&self.cfg_provider))
            .upload(&self.state_key(user), state.encode_to_vec())
            .await
            .map_err(bucket_store_err)?;
        Ok(())
    }

    async fn delete_full_state(
        &self,
        user: &str,
    ) -> Result<(), mimir_alertmanager::alertstore::AlertStoreError> {
        match self.bucket.delete(&self.state_key(user)).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_not_found() => Ok(()),
            Err(e) => Err(bucket_store_err(e)),
        }
    }
}


/// Go `RingOp`: only ACTIVE alertmanagers serve requests.
const RING_OP: Operation = Operation::new(
    &[InstanceState::Active],
    &[
        InstanceState::Joining,
        InstanceState::Leaving,
        InstanceState::Pending,
        InstanceState::Left,
    ],
);
/// Go `SyncRingOp`: ACTIVE and JOINING alertmanagers own tenants.
const SYNC_RING_OP: Operation = Operation::new(
    &[InstanceState::Active, InstanceState::Joining],
    &[
        InstanceState::Joining,
        InstanceState::Leaving,
        InstanceState::Pending,
        InstanceState::Left,
    ],
);
/// Go `RingCheckPeriod`.
const RING_CHECK_PERIOD: Duration = Duration::from_secs(5);
/// Go `newAlertmanagerClientsPool` pool config.
const POOL_CHECK_INTERVAL: Duration = Duration::from_secs(10);
const POOL_HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(10);

/// Go `alertmanager.RingConfig` (+ `util.CommonRingConfig`).
struct ShardingRingConfig {
    instance_id: String,
    instance_addr: String,
    instance_port: i64,
    instance_interface_names: Vec<String>,
    enable_ipv6: bool,
    heartbeat_period: Duration,
    heartbeat_timeout: Duration,
    replication_factor: usize,
    zone_awareness_enabled: bool,
    instance_zone: String,
}

fn sharding_ring_config(cfg: &MimirConfig) -> ShardingRingConfig {
    let key = |k: &str| ["alertmanager", "sharding_ring", k].map(str::to_string);
    let path = |k: &'static str| -> [&'static str; 3] { ["alertmanager", "sharding_ring", k] };
    let _ = key;
    let interface_names = cfg
        .extra_sections
        .get("alertmanager")
        .and_then(|am| am.get("sharding_ring"))
        .and_then(|ring| ring.get("instance_interface_names"))
        .and_then(|v| serde_yaml::from_value::<Vec<String>>(v.clone()).ok())
        .unwrap_or_else(mimir_common::netutil::default_instance_interface_names);
    ShardingRingConfig {
        instance_id: extra_str(cfg, &path("instance_id"), "alertmanager.sharding-ring.instance-id", &mimir_config::ingester::default_hostname()),
        instance_addr: extra_str(cfg, &path("instance_addr"), "alertmanager.sharding-ring.instance-addr", ""),
        instance_port: extra_i64(cfg, &path("instance_port"), "alertmanager.sharding-ring.instance-port", 0),
        instance_interface_names: interface_names,
        enable_ipv6: extra_bool(cfg, &path("instance_enable_ipv6"), "alertmanager.sharding-ring.instance-enable-ipv6", false),
        heartbeat_period: extra_duration(cfg, &path("heartbeat_period"), "alertmanager.sharding-ring.heartbeat-period", Duration::from_secs(15)),
        heartbeat_timeout: extra_duration(cfg, &path("heartbeat_timeout"), "alertmanager.sharding-ring.heartbeat-timeout", Duration::from_secs(60)),
        replication_factor: extra_i64(cfg, &path("replication_factor"), "alertmanager.sharding-ring.replication-factor", 3).max(0) as usize,
        zone_awareness_enabled: extra_bool(cfg, &path("zone_awareness_enabled"), "alertmanager.sharding-ring.zone-awareness-enabled", false),
        instance_zone: extra_str(cfg, &path("instance_availability_zone"), "alertmanager.sharding-ring.instance-availability-zone", ""),
    }
}

fn alertmanager_ring_store(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<dyn mimir_ring::kv::KvClient>> {
    let kv_cfg = crate::targets::kv_store_config(cfg, "alertmanager", &["sharding_ring"])?;
    mimir_ring::kv::build_kv_client_with_multi_config_provider(
        &kv_cfg,
        mimir_ring::ring::model::ring_desc_codec(),
        memberlist,
        mimir_ring::kv::registerer_with_kv_name(
            Some(&mimir_ring::kv::Registerer::new(registry).wrap_with_prefix("cortex_")),
            "alertmanager",
        )
        .as_ref(),
        runtime_config
            .as_ref()
            .map(mimir_ring::kv::multi::runtime_config_provider),
    )
    .map_err(|e| anyhow!("creating alertmanager ring KV client: {e}"))
}

/// The alertmanager ring as seen by the multitenant alertmanager and the
/// distributor.
pub(crate) struct AlertmanagerRing {
    ring: Arc<Ring>,
    lifecycler: Arc<BasicLifecycler>,
    replication_factor: usize,
}

fn ring_instance_state(state: i32) -> InstanceState {
    InstanceState::try_from(state).unwrap_or(InstanceState::Pending)
}

impl AlertmanagerRing {
    fn instances(&self, token: u32, op: Operation) -> Result<Vec<InstanceDesc>, String> {
        self.ring
            .get(token, op)
            .map(|set| set.instances)
            .map_err(|e| e.to_string())
    }

    fn sharding_instances(&self, token: u32, op: Operation) -> Result<Vec<MtRingInstance>, String> {
        Ok(self
            .instances(token, op)?
            .into_iter()
            .map(|i| MtRingInstance {
                state: match ring_instance_state(i.state) {
                    InstanceState::Active => MtRingInstanceState::Active,
                    InstanceState::Joining => MtRingInstanceState::Joining,
                    InstanceState::Leaving => MtRingInstanceState::Leaving,
                    InstanceState::Left => MtRingInstanceState::Left,
                    _ => MtRingInstanceState::Pending,
                },
                id: i.id,
                addr: i.addr,
                timestamp: i.timestamp,
            })
            .collect())
    }

    fn all_healthy(&self) -> mimir_ring::ring::replication_strategy::ReplicationSet {
        self.ring.get_all_healthy(RING_OP).unwrap_or_default()
    }
}

#[async_trait::async_trait]
impl ShardingRing for AlertmanagerRing {
    fn replication_factor(&self) -> usize {
        self.replication_factor
    }
    fn instance_id(&self) -> String {
        self.lifecycler.instance_id().to_string()
    }
    fn instance_addr(&self) -> String {
        self.lifecycler.instance_addr().to_string()
    }
    fn get(&self, token: u32) -> Result<Vec<MtRingInstance>, String> {
        self.sharding_instances(token, RING_OP)
    }
    fn get_sync(&self, token: u32) -> Result<Vec<MtRingInstance>, String> {
        self.sharding_instances(token, SYNC_RING_OP)
    }
    async fn change_state(&self, state: MtRingInstanceState) -> Result<(), String> {
        let state = match state {
            MtRingInstanceState::Active => InstanceState::Active,
            MtRingInstanceState::Joining => InstanceState::Joining,
            MtRingInstanceState::Leaving => InstanceState::Leaving,
            MtRingInstanceState::Left => InstanceState::Left,
            _ => InstanceState::Pending,
        };
        self.lifecycler.change_state(state).await.map_err(|e| e.to_string())
    }
    async fn all_healthy(&self) -> Result<Vec<MtRingInstance>, String> {
        self.ring
            .get_all_healthy(RING_OP)
            .map_err(|e| e.to_string())
            .map(|set| {
                set.instances
                    .into_iter()
                    .map(|i| MtRingInstance {
                        state: MtRingInstanceState::Active,
                        id: i.id,
                        addr: i.addr,
                        timestamp: i.timestamp,
                    })
                    .collect()
            })
    }
}

#[async_trait::async_trait]
impl mimir_alertmanager::distributor::AlertmanagerRing for AlertmanagerRing {
    async fn get(&self, token: u32) -> Result<Vec<DistRingInstance>, String> {
        Ok(self
            .instances(token, RING_OP)?
            .into_iter()
            .map(|i| DistRingInstance {
                state: match ring_instance_state(i.state) {
                    InstanceState::Active => DistRingInstanceState::Active,
                    InstanceState::Joining => DistRingInstanceState::Joining,
                    InstanceState::Leaving => DistRingInstanceState::Leaving,
                    InstanceState::Left => DistRingInstanceState::Left,
                    _ => DistRingInstanceState::Pending,
                },
                id: i.id,
                addr: i.addr,
                timestamp: i.timestamp,
            })
            .collect())
    }
    async fn replication_factor(&self) -> usize {
        self.replication_factor
    }
    async fn instances_count(&self) -> usize {
        self.ring.instances_count()
    }
}

pub(crate) fn alertmanager_client_settings(
    cfg: &MimirConfig,
) -> Result<(mimir_common::grpc::GrpcClientSettings, String)> {
    let mut val = crate::targets::effective_value(cfg, "alertmanager", &["alertmanager_client"])?;
    if let Some(map) = val.as_mapping_mut() {
        map.remove(serde_yaml::Value::String("remote_timeout".to_string()));
        map.remove(serde_yaml::Value::String(
            "health_check_grace_period".to_string(),
        ));
    }
    let g: mimir_config::ingester::GRPCClientConfig = serde_yaml::from_value(val)
        .map_err(|e| anyhow!("invalid alertmanager.alertmanager_client config: {e}"))?;
    let settings = mimir_common::grpc::GrpcClientSettings {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression,
        initial_stream_window_size: g.initial_stream_window_size.0 as u32,
        initial_connection_window_size: g.initial_connection_window_size.0 as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path,
        tls_key_path: g.tls_key_path,
        tls_ca_path: g.tls_ca_path,
        tls_server_name: g.tls_server_name,
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites,
        tls_min_version: g.tls_min_version,
        connect_timeout: g.connect_timeout.as_std().unwrap_or(Duration::from_secs(5)),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(Duration::from_secs(20)),
        keepalive_timeout: g
            .keepalive_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
    };
    Ok((settings, g.cluster_validation.label))
}

/// Go `dialAlertmanagerClient` with `grpcclient.Instrument(requestDuration)`.
struct GrpcAlertmanagerClient {
    addr: String,
    channel: crate::grpc::CustomCompressionChannel,
    cluster_label: String,
    request_duration: prometheus::HistogramVec,
}

/// dskit `instrumentationLabel.getInstrumentationLabel` with masked HTTP
/// statuses: httpgrpc errors carry their HTTP status as the gRPC code.
fn client_status_label(err: Option<&tonic::Status>) -> String {
    let Some(status) = err else {
        return "2xx".into();
    };
    if let Some(resp) = mimir_proto::grpcutilpb::extract_http_response(status) {
        if (100..600).contains(&resp.code) {
            return format!("{}xx", resp.code / 100);
        }
    }
    match status.code() {
        tonic::Code::Ok => "2xx".into(),
        tonic::Code::Cancelled => "cancel".into(),
        _ => "error".into(),
    }
}

/// Go `status.Error` text as returned by a failed RPC.
fn rpc_error_text(status: &tonic::Status) -> String {
    format!("rpc error: code = {:?} desc = {}", status.code(), status.message())
}

impl GrpcAlertmanagerClient {
    fn observe<T>(&self, method: &str, start: std::time::Instant, result: &Result<T, tonic::Status>) {
        self.request_duration
            .with_label_values(&[method, &client_status_label(result.as_ref().err())])
            .observe(start.elapsed().as_secs_f64());
    }

    fn with_org_id<T>(&self, msg: T, user: &str) -> Result<tonic::Request<T>, String> {
        let mut req = tonic::Request::new(msg);
        let value = tonic::metadata::MetadataValue::try_from(user).map_err(|e| e.to_string())?;
        req.metadata_mut()
            .insert(mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME, value);
        if !self.cluster_label.is_empty() {
            let label = tonic::metadata::MetadataValue::try_from(self.cluster_label.as_str())
                .map_err(|e| e.to_string())?;
            req.metadata_mut().insert(
                crate::ingester_query_client::CLUSTER_VALIDATION_LABEL_MD_KEY,
                label,
            );
        }
        Ok(req)
    }

    fn client(
        &self,
    ) -> mimir_alertmanager::alertmanagerpb::alertmanager_client::AlertmanagerClient<
        crate::grpc::CustomCompressionChannel,
    > {
        mimir_alertmanager::alertmanagerpb::alertmanager_client::AlertmanagerClient::new(
            self.channel.clone(),
        )
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX)
    }
}

#[async_trait::async_trait]
impl mimir_alertmanager::alertmanager_client::AlertmanagerClient for GrpcAlertmanagerClient {
    async fn handle_request(&self, req: &HttpRequest) -> Result<HttpResponse, String> {
        self.handle_request_httpgrpc(req).await.map_err(|e| e.to_string())
    }

    async fn handle_request_httpgrpc(&self, req: &HttpRequest) -> Result<HttpResponse, ClientError> {
        let user = req
            .headers
            .iter()
            .find(|h| h.key.eq_ignore_ascii_case(mimir_common::tenant::ORG_ID_HEADER_NAME))
            .and_then(|h| h.values.first().cloned())
            .unwrap_or_default();
        let request = self.with_org_id(req.clone(), &user).map_err(ClientError::Other)?;
        let start = std::time::Instant::now();
        let result = self.client().handle_request(request).await;
        self.observe("/alertmanagerpb.Alertmanager/HandleRequest", start, &result);
        match result {
            Ok(resp) => Ok(resp.into_inner()),
            Err(status) => Err(match mimir_proto::grpcutilpb::extract_http_response(&status) {
                Some(resp) => ClientError::Http(HttpResponse {
                    code: resp.code,
                    headers: resp
                        .headers
                        .into_iter()
                        .map(|h| mimir_alertmanager::alertmanagerpb::HttpHeader {
                            key: h.key,
                            values: h.values,
                        })
                        .collect(),
                    body: resp.body.to_vec(),
                }),
                None => ClientError::Other(rpc_error_text(&status)),
            }),
        }
    }

    async fn update_state(
        &self,
        user: &str,
        part: &mimir_alertmanager::clusterpb::Part,
    ) -> Result<mimir_alertmanager::alertmanagerpb::UpdateStateResponse, String> {
        let request = self.with_org_id(part.clone(), user)?;
        let start = std::time::Instant::now();
        let result = self.client().update_state(request).await;
        self.observe("/alertmanagerpb.Alertmanager/UpdateState", start, &result);
        result.map(|r| r.into_inner()).map_err(|s| rpc_error_text(&s))
    }

    async fn read_state(
        &self,
        user: &str,
        req: &mimir_alertmanager::alertmanagerpb::ReadStateRequest,
    ) -> Result<mimir_alertmanager::alertmanagerpb::ReadStateResponse, String> {
        let request = self.with_org_id(req.clone(), user)?;
        let start = std::time::Instant::now();
        let result = self.client().read_state(request).await;
        self.observe("/alertmanagerpb.Alertmanager/ReadState", start, &result);
        result.map(|r| r.into_inner()).map_err(|s| rpc_error_text(&s))
    }

    fn remote_address(&self) -> &str {
        &self.addr
    }

    /// dskit pool `healthCheck`: grpc.health.v1 Check as org "0".
    async fn health_check(
        &self,
    ) -> Result<mimir_alertmanager::alertmanager_client::HealthCheckResponse, String> {
        let mut grpc = tonic::client::Grpc::new(self.channel.clone())
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        grpc.ready().await.map_err(|e| e.to_string())?;
        let request = self.with_org_id(crate::grpc::HealthCheckRequest::default(), "0")?;
        let codec = tonic::codec::ProstCodec::<
            crate::grpc::HealthCheckRequest,
            crate::grpc::HealthCheckResponse,
        >::default();
        let start = std::time::Instant::now();
        let result = grpc
            .unary(
                request,
                http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check"),
                codec,
            )
            .await;
        self.observe("/grpc.health.v1.Health/Check", start, &result);
        let resp = result.map_err(|s| rpc_error_text(&s))?.into_inner();
        if resp.status != 1 {
            return Err(format!("failing healthcheck status: {}", resp.status));
        }
        Ok(Default::default())
    }
}

/// Go `newAlertmanagerClientsPool`: a dskit client pool keyed by address,
/// reporting its size in `cortex_alertmanager_distributor_clients` and
/// dropping clients that left the ring or fail health checks.
pub(crate) struct AlertmanagerClientsPool {
    clients: parking_lot::Mutex<BTreeMap<String, Arc<GrpcAlertmanagerClient>>>,
    first_failed_health_check: parking_lot::Mutex<BTreeMap<String, std::time::Instant>>,
    request_duration: prometheus::HistogramVec,
    clients_count: prometheus::Gauge,
    health_check_grace_period: Duration,
    client_settings: mimir_common::grpc::GrpcClientSettings,
    cluster_label: String,
    ring: Arc<Ring>,
}

impl AlertmanagerClientsPool {
    fn new(
        registry: &Registry,
        ring: Arc<Ring>,
        health_check_grace_period: Duration,
        client_settings: mimir_common::grpc::GrpcClientSettings,
        cluster_label: String,
    ) -> Result<Self> {
        let request_duration = prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cortex_alertmanager_distributor_client_request_duration_seconds",
                "Time spent executing requests from an alertmanager to another alertmanager.",
            )
            .buckets(prometheus::exponential_buckets(0.008, 4.0, 7)?),
            &["operation", "status_code"],
        )?;
        let clients_count = prometheus::Gauge::new(
            "cortex_alertmanager_distributor_clients",
            "The current number of alertmanager distributor clients in the pool.",
        )?;
        registry.register(Box::new(request_duration.clone()))?;
        registry.register(Box::new(clients_count.clone()))?;
        Ok(Self {
            clients: parking_lot::Mutex::new(BTreeMap::new()),
            first_failed_health_check: parking_lot::Mutex::new(BTreeMap::new()),
            request_duration,
            clients_count,
            health_check_grace_period,
            client_settings,
            cluster_label,
            ring,
        })
    }

    fn remove_client_for(&self, addr: &str) {
        if self.clients.lock().remove(addr).is_some() {
            self.clients_count.dec();
        }
        self.first_failed_health_check.lock().remove(addr);
    }

    /// dskit `Pool.iteration`: `removeStaleClients` then `cleanUnhealthy`.
    async fn iteration(&self) {
        let discovered = match self.ring.get_all_healthy(REPORTING) {
            Ok(set) => Some(set.instances.into_iter().map(|i| i.addr).collect::<Vec<_>>()),
            Err(mimir_ring::ring::RingError::EmptyRing) => Some(Vec::new()),
            Err(err) => {
                tracing::error!(%err, "error removing stale clients");
                None
            }
        };
        let registered: Vec<String> = self.clients.lock().keys().cloned().collect();
        if let Some(addrs) = discovered {
            for addr in registered.iter().filter(|a| !addrs.contains(a)) {
                tracing::info!(addr = %addr, "removing stale client");
                self.remove_client_for(addr);
            }
        }
        let members: Vec<_> = self
            .clients
            .lock()
            .iter()
            .map(|(addr, c)| (addr.clone(), Arc::clone(c)))
            .collect();
        for (addr, client) in members {
            use mimir_alertmanager::alertmanager_client::AlertmanagerClient as _;
            let result = tokio::time::timeout(POOL_HEALTH_CHECK_TIMEOUT, client.health_check())
                .await
                .unwrap_or_else(|_| Err("context deadline exceeded".into()));
            match result {
                Ok(_) => {
                    self.first_failed_health_check.lock().remove(&addr);
                }
                Err(reason) => {
                    let first = *self
                        .first_failed_health_check
                        .lock()
                        .entry(addr.clone())
                        .or_insert_with(std::time::Instant::now);
                    if first.elapsed() >= self.health_check_grace_period {
                        tracing::warn!(addr = %addr, %reason, "removing alertmanager client failing healthcheck");
                        self.remove_client_for(&addr);
                    }
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl mimir_alertmanager::alertmanager_client::ClientsPool for AlertmanagerClientsPool {
    async fn get_client_for(
        &self,
        addr: &str,
    ) -> Result<Arc<dyn mimir_alertmanager::alertmanager_client::AlertmanagerClient>, String> {
        let mut clients = self.clients.lock();
        if let Some(c) = clients.get(addr) {
            return Ok(Arc::clone(c) as _);
        }
        let channel = self
            .client_settings
            .connect(addr)
            .map_err(|e| format!("failed to dial alertmanager {addr}: {e}"))?
            .connect_lazy();
        let channel = crate::grpc::CustomCompressionChannel::new(
            channel,
            &self.client_settings.grpc_compression,
            self.client_settings.max_recv_msg_size,
            self.client_settings.max_send_msg_size,
        );
        let client = Arc::new(GrpcAlertmanagerClient {
            addr: addr.to_string(),
            channel,
            cluster_label: self.cluster_label.clone(),
            request_duration: self.request_duration.clone(),
        });
        clients.insert(addr.to_string(), Arc::clone(&client));
        self.clients_count.inc();
        Ok(client as _)
    }
}

pub(crate) struct AlertmanagerSharding {
    pub ring: Arc<AlertmanagerRing>,
    pub distributor: Arc<AmDistributor>,
    pool: Arc<AlertmanagerClientsPool>,
    lifecycler_service: Arc<ManagedBasicService>,
    ring_service: Arc<ManagedBasicService>,
    heartbeat_timeout: Duration,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: mimir_config::Overrides,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    grpc_port: u16,
) -> Result<AlertmanagerModule> {
    let am_cfg = alertmanager_config(cfg);
    am_cfg.check_external_url(&extra_str(
        cfg,
        &["api", "alertmanager_http_prefix"],
        "http.alertmanager-http-prefix",
        "/alertmanager",
    ));
    let http_prefix = alertmanager_http_prefix(cfg)?;
    am_cfg.validate().map_err(|e| anyhow!("{e}"))?;
    let store = alert_store(cfg, registry, Arc::new(overrides.clone()))?;
    mimir_alertmanager::config::set_utf8_strict_mode(am_cfg.utf8_strict_mode);
    let fallback = mimir_alertmanager::config::with_utf8_strict_mode(
        am_cfg.utf8_strict_mode,
        || MultitenantAlertmanager::compute_fallback_config(&am_cfg.fallback_config_file),
    )
    .map_err(|e| anyhow!("{e}"))?;
    let am = Arc::new(
        MultitenantAlertmanager::new(am_cfg, store, Some(fallback))
            .map_err(|e| anyhow!("{e}"))?,
    );
    am.set_limits(Arc::new(overrides));
    let poll_interval = am.cfg.poll_interval;
    am.register_metrics(registry);

    let ring_cfg = sharding_ring_config(cfg);
    let ring_store = alertmanager_ring_store(cfg, memberlist, runtime_config, registry)?;
    let instance_addr = get_instance_addr(
        &ring_cfg.instance_addr,
        &ring_cfg.instance_interface_names,
        ring_cfg.enable_ipv6,
    )
    .map_err(|e| anyhow!("failed to initialize Alertmanager's lifecycler config: {e}"))?;
    let instance_port = get_instance_port(ring_cfg.instance_port, i64::from(grpc_port));
    let lifecycler_cfg = BasicLifecyclerConfig {
        id: ring_cfg.instance_id.clone(),
        addr: join_host_port(&instance_addr, &instance_port.to_string()),
        zone: ring_cfg.instance_zone.clone(),
        heartbeat_period: ring_cfg.heartbeat_period,
        heartbeat_timeout: ring_cfg.heartbeat_timeout,
        tokens_observe_period: Duration::ZERO,
        num_tokens: RING_NUM_TOKENS,
        keep_instance_in_the_ring_on_shutdown: false,
        token_generator: None,
        versions: std::collections::HashMap::new(),
    };
    let mut delegate: Arc<dyn BasicLifecyclerDelegate> = Arc::new(InstanceRegisterDelegate::new(
        InstanceState::Joining,
        RING_NUM_TOKENS,
    ));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    delegate = Arc::new(AutoForgetDelegate::new(
        ring_cfg.heartbeat_timeout * RING_AUTO_FORGET_UNHEALTHY_PERIODS,
        delegate,
    ));
    let ring_registerer = mimir_ring::kv::Registerer::new(registry).wrap_with_prefix("cortex_");
    let lifecycler = BasicLifecycler::new(
        lifecycler_cfg,
        RING_NAME_FOR_SERVER,
        RING_KEY,
        Arc::clone(&ring_store),
        delegate,
        Some(&ring_registerer),
    );
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: ring_cfg.heartbeat_timeout,
            replication_factor: ring_cfg.replication_factor,
            zone_awareness_enabled: ring_cfg.zone_awareness_enabled,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        RING_NAME_FOR_SERVER,
        RING_KEY,
        ring_store,
        Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
        Some(&ring_registerer),
    )
    .map_err(|e| anyhow!("failed to initialize Alertmanager's ring: {e}"))?;
    let health_check_grace_period = extra_duration(
        cfg,
        &["alertmanager", "alertmanager_client", "health_check_grace_period"],
        "alertmanager.alertmanager-client.health-check-grace-period",
        Duration::ZERO,
    );
    let remote_timeout = extra_duration(
        cfg,
        &["alertmanager", "alertmanager_client", "remote_timeout"],
        "alertmanager.alertmanager-client.remote-timeout",
        Duration::from_secs(2),
    );
    let (client_settings, cluster_label) = alertmanager_client_settings(cfg)?;
    let pool = Arc::new(AlertmanagerClientsPool::new(
        registry,
        Arc::clone(&ring),
        health_check_grace_period,
        client_settings,
        cluster_label,
    )?);
    let am_ring = Arc::new(AlertmanagerRing {
        ring: Arc::clone(&ring),
        lifecycler: Arc::clone(&lifecycler),
        replication_factor: ring_cfg.replication_factor,
    });
    let distributor = Arc::new(AmDistributor::new(
        mimir_alertmanager::distributor::ClientConfig {
            remote_timeout_ms: remote_timeout.as_millis() as u64,
            health_check_grace_period_ms: health_check_grace_period.as_millis() as u64,
        },
        am.cfg.max_recv_msg_size,
        Arc::clone(&am_ring) as _,
        Arc::clone(&pool) as _,
    ));
    am.set_ring(Arc::clone(&am_ring) as Arc<dyn ShardingRing>);
    am.set_clients_pool(Arc::clone(&pool) as _);
    let sharding = Arc::new(AlertmanagerSharding {
        ring: Arc::clone(&am_ring),
        distributor,
        pool,
        lifecycler_service: Arc::clone(&lifecycler).into_service(),
        ring_service: Arc::clone(&ring).into_service(),
        heartbeat_timeout: ring_cfg.heartbeat_timeout,
    });

    let ring_last_state = Arc::new(parking_lot::Mutex::new(
        mimir_ring::ring::replication_strategy::ReplicationSet::default(),
    ));
    let service = basic_service(
        {
            let am = Arc::clone(&am);
            let sharding = Arc::clone(&sharding);
            let last = Arc::clone(&ring_last_state);
            Some(Box::new(move |ctx: ServiceContext| {
                let am = Arc::clone(&am);
                let sharding = Arc::clone(&sharding);
                let last = Arc::clone(&last);
                Box::pin(async move { starting(&am, &sharding, &last, ctx).await })
                    as BoxFuture<'static, Result<(), ServiceError>>
            }))
        },
        {
            let am = Arc::clone(&am);
            let sharding = Arc::clone(&sharding);
            let last = Arc::clone(&ring_last_state);
            Some(Box::new(move |ctx: ServiceContext| {
                let am = Arc::clone(&am);
                let sharding = Arc::clone(&sharding);
                let last = Arc::clone(&last);
                Box::pin(async move { run(&am, &sharding, &last, poll_interval, ctx).await })
                    as BoxFuture<'static, Result<(), ServiceError>>
            }))
        },
        {
            let am = Arc::clone(&am);
            let sharding = Arc::clone(&sharding);
            Some(Box::new(move |_err| {
                let am = Arc::clone(&am);
                let sharding = Arc::clone(&sharding);
                Box::pin(async move {
                    am.stop();
                    stop_subservices(&sharding).await;
                    Ok(())
                }) as BoxFuture<'static, Result<(), ServiceError>>
            }))
        },
    )
    .with_name("alertmanager");
    let _ = logger;
    Ok(AlertmanagerModule {
        alertmanager: am,
        service,
        http_prefix,
        sharding,
    })
}

async fn stop_subservices(sharding: &AlertmanagerSharding) {
    for svc in [&sharding.lifecycler_service, &sharding.ring_service] {
        let _ = mimir_common::services::stop_and_await_terminated(
            ServiceContext::background(),
            svc.as_ref(),
        )
        .await;
    }
}

/// Go `MultitenantAlertmanager.starting`.
async fn starting(
    am: &Arc<MultitenantAlertmanager>,
    sharding: &AlertmanagerSharding,
    last: &parking_lot::Mutex<mimir_ring::ring::replication_strategy::ReplicationSet>,
    ctx: ServiceContext,
) -> Result<(), ServiceError> {
    am.set_state(mimir_alertmanager::multitenant::ServiceState::Starting);
    let result = starting_inner(am, sharding, last, ctx).await;
    if result.is_err() {
        stop_subservices(sharding).await;
    }
    result
}

async fn starting_inner(
    am: &Arc<MultitenantAlertmanager>,
    sharding: &AlertmanagerSharding,
    last: &parking_lot::Mutex<mimir_ring::ring::replication_strategy::ReplicationSet>,
    ctx: ServiceContext,
) -> Result<(), ServiceError> {
    let fail = |e: String| ServiceError::failure(e);
    for svc in [&sharding.lifecycler_service, &sharding.ring_service] {
        mimir_common::services::start_and_await_running(ctx.clone(), svc.as_ref())
            .await
            .map_err(|e| fail(format!("failed to start alertmanager's subservices: {e}")))?;
    }
    let ring_ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
    let ring = sharding.ring.ring.as_ref();
    let id = sharding.ring.lifecycler.instance_id().to_string();
    tracing::info!("waiting until alertmanager is JOINING in the ring");
    wait_instance_state(&ring_ctx, ring, &id, InstanceState::Joining)
        .await
        .map_err(|e| fail(e.to_string()))?;
    tracing::info!("alertmanager is JOINING in the ring");
    am.load_and_sync_configs(mimir_alertmanager::multitenant::REASON_INITIAL)
        .await
        .map_err(fail)?;
    *last.lock() = sharding.ring.all_healthy();
    tracing::info!("waiting until initial state sync is complete for all users");
    am.wait_initial_state_sync()
        .await
        .map_err(|e| fail(format!("failed to wait for initial state sync: {e}")))?;
    tracing::info!("initial state sync is complete");
    sharding
        .ring
        .lifecycler
        .change_state(InstanceState::Active)
        .await
        .map_err(|e| fail(format!("switch instance to ACTIVE in the ring: {e}")))?;
    tracing::info!("waiting until alertmanager is ACTIVE in the ring");
    wait_instance_state(&ring_ctx, ring, &id, InstanceState::Active)
        .await
        .map_err(|e| fail(e.to_string()))?;
    tracing::info!("alertmanager is ACTIVE in the ring");
    am.set_state(mimir_alertmanager::multitenant::ServiceState::Running);
    Ok(())
}

/// Go `MultitenantAlertmanager.run`: periodic config sync, the ring change
/// check and the client pool's maintenance loop.
async fn run(
    am: &Arc<MultitenantAlertmanager>,
    sharding: &AlertmanagerSharding,
    last: &parking_lot::Mutex<mimir_ring::ring::replication_strategy::ReplicationSet>,
    poll_interval: Duration,
    ctx: ServiceContext,
) -> Result<(), ServiceError> {
    let first = tokio::time::Instant::now();
    let mut tick = tokio::time::interval_at(first + poll_interval, poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let ring_period = mimir_common::time::duration_with_jitter(RING_CHECK_PERIOD, 0.2);
    let mut ring_tick = tokio::time::interval_at(first + ring_period, ring_period);
    ring_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut pool_tick = tokio::time::interval_at(first + POOL_CHECK_INTERVAL, POOL_CHECK_INTERVAL);
    pool_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = ctx.canceled() => return Ok(()),
            _ = tick.tick() => {
                if let Err(err) = am.load_and_sync_configs("periodic").await {
                    tracing::warn!(%err, "error while synchronizing alertmanager configs");
                }
            }
            _ = ring_tick.tick() => {
                let current = sharding.ring.all_healthy();
                let changed = has_replication_set_changed(&last.lock(), &current);
                if changed {
                    *last.lock() = current;
                    if let Err(err) = am.load_and_sync_configs(mimir_alertmanager::multitenant::REASON_RING_CHANGE).await {
                        tracing::warn!(%err, "error while synchronizing alertmanager configs");
                    }
                }
            }
            _ = pool_tick.tick() => sharding.pool.iteration().await,
        }
    }
}

pub(crate) async fn start(
    module: &AlertmanagerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    add_module(modules, "alertmanager", &module.service);
    start_service(
        logger,
        "alertmanager",
        &(module.service.clone() as Arc<dyn Service>),
    )
    .await?;
    module_failure_listener(
        &(module.service.clone() as Arc<dyn Service>),
        "alertmanager".to_string(),
        module_failed_tx,
    );
    Ok(())
}

pub(crate) async fn stop(module: &AlertmanagerModule, logger: &dyn Logger) {
    stop_service(
        logger,
        "alertmanager",
        &(module.service.clone() as Arc<dyn Service>),
    )
    .await;
}

#[allow(dead_code)]
pub(crate) fn index_links(module: &AlertmanagerModule) -> Vec<crate::http::IndexPageLink> {
    let _ = module;
    vec![
        crate::http::IndexPageLink {
            desc: "Status".to_string(),
            path: "/multitenant_alertmanager/status".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Config".to_string(),
            path: "/multitenant_alertmanager/configs".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Ring status".to_string(),
            path: "/multitenant_alertmanager/ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Alertmanager".to_string(),
            path: "/alertmanager".to_string(),
            dangerous: false,
        },
    ]
}

fn bucket_store_err(e: mimir_storage::bucket::BucketError) -> mimir_alertmanager::alertstore::AlertStoreError {
    match e {
        mimir_storage::bucket::BucketError::NotFound(_) => {
            mimir_alertmanager::alertstore::AlertStoreError::NotFound(
                mimir_alertmanager::alertspb::NotFound,
            )
        }
        other => mimir_alertmanager::alertstore::AlertStoreError::ObjectStore(other.to_string()),
    }
}

async fn set_user_config_offthread(
    am: Arc<MultitenantAlertmanager>,
    user: Option<String>,
    payload: Vec<u8>,
) -> ApiResponse {
    tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Handle::current();
        rt.block_on(am.set_user_config_api(user.as_deref(), &payload))
    })
    .await
    .unwrap_or_else(|e| ApiResponse::text(500, format!("alertmanager config task failed: {e}")))
}

fn api_response(resp: ApiResponse) -> Response {
    let mut out = Response::new(Body::from(resp.body));
    *out.status_mut() = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for (k, v) in resp.headers {
        if let (Ok(name), Ok(value)) = (
            axum::http::HeaderName::from_bytes(k.as_bytes()),
            axum::http::HeaderValue::from_str(&v),
        ) {
            out.headers_mut().insert(name, value);
        }
    }
    out
}

pub(crate) fn router(module: &AlertmanagerModule) -> Router {
    router_with_prefix(
        Arc::clone(&module.alertmanager),
        Arc::clone(&module.sharding.distributor),
        Some(RingPage {
            ring: Arc::clone(&module.sharding.ring.ring),
            heartbeat_timeout: module.sharding.heartbeat_timeout,
        }),
        &module.http_prefix,
    )
}

#[derive(Clone)]
struct RingPage {
    ring: Arc<Ring>,
    heartbeat_timeout: Duration,
}

/// Go `RingHandler`: the ring page once the alertmanager is running.
async fn ring_page(
    am: &MultitenantAlertmanager,
    page: Option<&RingPage>,
    req: Request,
) -> Response {
    use axum::response::IntoResponse;
    if am.state() != mimir_alertmanager::multitenant::ServiceState::Running {
        return axum::response::Html(am.ring_handler(String::new).body).into_response();
    }
    let Some(page) = page else {
        return axum::response::Html(
            am.ring_handler(|| "The ring is not configured.".to_string())
                .body,
        )
        .into_response();
    };
    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = page.ring.clone();
    let handler = RingPageHandler::new(access, page.heartbeat_timeout, StatusPageConfig::default());
    if req.method() == axum::http::Method::POST {
        handler.handle_post(req).await
    } else {
        let (parts, _) = req.into_parts();
        handler.handle_get(&parts.headers, parts.uri.query()).await
    }
}

fn router_with_prefix(
    am: Arc<MultitenantAlertmanager>,
    distributor: Arc<AmDistributor>,
    ring: Option<RingPage>,
    prefix: &str,
) -> Router {
    let api_enabled = am.cfg.enable_api;
    let mut r = Router::new()
        .route(
            "/multitenant_alertmanager/status",
            get({
                let am = Arc::clone(&am);
                move || {
                    let am = Arc::clone(&am);
                    async move { axum::response::Html(am.status_handler().body) }
                }
            }),
        )
        .route(
            "/multitenant_alertmanager/configs",
            get({
                let am = Arc::clone(&am);
                move || {
                    let am = Arc::clone(&am);
                    async move { api_response(am.list_all_configs_api().await) }
                }
            }),
        )
        .route(
            "/multitenant_alertmanager/ring",
            get({
                let am = Arc::clone(&am);
                let ring = ring.clone();
                move |req: Request| {
                    let am = Arc::clone(&am);
                    let ring = ring.clone();
                    async move { ring_page(&am, ring.as_ref(), req).await }
                }
            })
            .post({
                let am = Arc::clone(&am);
                let ring = ring.clone();
                move |req: Request| {
                    let am = Arc::clone(&am);
                    let ring = ring.clone();
                    async move { ring_page(&am, ring.as_ref(), req).await }
                }
            }),
        )
        .route(
            "/multitenant_alertmanager/delete_tenant_config",
            post({
                let am = Arc::clone(&am);
                move |req: Request| {
                    let am = Arc::clone(&am);
                    async move {
                        let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                            .ok();
                        api_response(am.delete_user_config_api(tenant.as_deref()).await)
                    }
                }
            }),
        )
        .route(
            &format!("{prefix}/api/v1/status/buildinfo"),
            get(|| async {
                crate::http::buildinfo_response(&mimir_config::MimirConfig::default())
            }),
        );
    if api_enabled {
        r = r.route(
            "/api/v1/alerts",
            get({
                let am = Arc::clone(&am);
                move |req: Request| {
                    let am = Arc::clone(&am);
                    async move {
                        let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                            .ok();
                        api_response(am.get_user_config_api(tenant.as_deref()).await)
                    }
                }
            })
            .post({
                let am = Arc::clone(&am);
                move |req: Request| {
                    let am = Arc::clone(&am);
                    async move {
                        let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                            .ok();
                        let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                            .await
                            .unwrap_or_default();
                        let user = tenant.as_deref().map(str::to_string);
                        api_response(set_user_config_offthread(am, user, body.to_vec()).await)
                    }
                }
            })
            .delete({
                let am = Arc::clone(&am);
                move |req: Request| {
                    let am = Arc::clone(&am);
                    async move {
                        let tenant = mimir_common::tenant::extract_org_id_from_http_headers(req.headers())
                            .ok();
                        api_response(am.delete_user_config_api(tenant.as_deref()).await)
                    }
                }
            }),
        );
    }
    let proxy = any({
        let am = Arc::clone(&am);
        move |req: Request| {
            let am = Arc::clone(&am);
            let distributor = Arc::clone(&distributor);
            async move { alertmanager_proxy(am, distributor, req).await }
        }
    });
    r.route(prefix, proxy.clone())
        .route(&format!("{prefix}/"), proxy.clone())
        .route(&format!("{prefix}/*path"), proxy)
}

/// Go `MultitenantAlertmanager.ServeHTTP`: every request goes through the
/// distributor to the tenant's replicas.
async fn alertmanager_proxy(
    am: Arc<MultitenantAlertmanager>,
    distributor: Arc<AmDistributor>,
    req: Request,
) -> Response {
    if am.state() != mimir_alertmanager::multitenant::ServiceState::Running {
        let mut resp = Response::new(Body::from("Alertmanager not ready\n"));
        *resp.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        resp.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        resp.headers_mut().insert(
            axum::http::header::X_CONTENT_TYPE_OPTIONS,
            axum::http::HeaderValue::from_static("nosniff"),
        );
        return resp;
    }
    let (parts, body) = req.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let tenant = mimir_common::tenant::extract_org_id_from_http_headers(&parts.headers).ok();
    let request = mimir_alertmanager::distributor::Request {
        method: parts.method.clone(),
        path: parts
            .uri
            .path_and_query()
            .map(|p| p.as_str().to_string())
            .unwrap_or_else(|| parts.uri.to_string()),
        headers: parts.headers.clone(),
        body,
    };
    let resp = distributor.distribute_request(tenant.as_deref(), request).await;
    let mut out = Response::new(Body::from(resp.body));
    *out.status_mut() = resp.status;
    *out.headers_mut() = resp.headers;
    out
}

pub(crate) struct AlertmanagerGrpc {
    pub(crate) am: Arc<MultitenantAlertmanager>,
}

pub(crate) fn grpc_service(module: &AlertmanagerModule) -> AlertmanagerGrpc {
    AlertmanagerGrpc {
        am: Arc::clone(&module.alertmanager),
    }
}

const NO_ORG_ID: &str = "no org id";

fn grpc_tenant(metadata: &tonic::metadata::MetadataMap) -> Result<String, tonic::Status> {
    mimir_common::tenant::extract_org_id_from_grpc_metadata(metadata)
        .map_err(|_| tonic::Status::unknown(NO_ORG_ID))
}

impl AlertmanagerGrpc {
    pub(crate) async fn handle_request_grpc(
        &self,
        request: tonic::Request<HttpRequest>,
    ) -> Result<HttpResponse, tonic::Status> {
        let tenant = grpc_tenant(request.metadata()).ok();
        let mut resp = self
            .am
            .handle_request_async(tenant.as_deref(), request.into_inner())
            .await;
        for h in &mut resp.headers {
            h.key = mimir_proto::httpgrpcpb::canonical_header_key(&h.key);
        }
        // Go `server.NewServer(..., server.WithReturn4XXErrors)`: 4xx and 5xx
        // responses are returned as httpgrpc errors.
        if resp.code / 100 == 4 || resp.code / 100 == 5 {
            let httpgrpc = mimir_proto::httpgrpcpb::HttpResponse {
                code: resp.code,
                headers: resp
                    .headers
                    .into_iter()
                    .map(|h| mimir_proto::httpgrpcpb::Header {
                        key: h.key,
                        values: h.values,
                    })
                    .collect(),
                body: resp.body.into(),
            };
            return Err(crate::grpc::httpgrpc_error_from_response(&httpgrpc));
        }
        Ok(resp)
    }

    pub(crate) fn update_state_grpc(
        &self,
        request: tonic::Request<mimir_alertmanager::clusterpb::Part>,
    ) -> Result<mimir_alertmanager::alertmanagerpb::UpdateStateResponse, tonic::Status> {
        let user = grpc_tenant(request.metadata())?;
        Ok(self.am.update_state(Some(&user), request.get_ref()))
    }

    pub(crate) fn read_state_grpc(
        &self,
        request: tonic::Request<mimir_alertmanager::alertmanagerpb::ReadStateRequest>,
    ) -> Result<mimir_alertmanager::alertmanagerpb::ReadStateResponse, tonic::Status> {
        let user = grpc_tenant(request.metadata())?;
        Ok(self.am.read_state(Some(&user)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome.config.unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    #[test]
    fn exempt_tenants_utf8_and_get_concurrency_flags_are_wired() {
        let cfg = cfg_from_args(&[
            "-target=alertmanager",
            "-alertmanager.tenants-exempt-from-config-validation-for-existing-config=tenant-a,tenant-b",
            "-alertmanager.utf8-strict-mode-enabled=true",
            "-alertmanager.max-concurrent-get-requests-per-tenant=3",
        ]);
        let c = alertmanager_config(&cfg);
        assert_eq!(
            c.tenants_exempt_from_config_validation_for_existing_config,
            vec!["tenant-a".to_string(), "tenant-b".to_string()]
        );
        assert!(c.utf8_strict_mode);
        assert_eq!(c.max_concurrent_get_requests_per_tenant, 3);
    }

    #[test]
    fn exempt_tenants_from_yaml_list() {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(
            b"alertmanager:\n  tenants_exempt_from_config_validation_for_existing_config: [tenant-a]\n",
            false,
        )
        .unwrap();
        assert_eq!(
            alertmanager_config(&cfg).tenants_exempt_from_config_validation_for_existing_config,
            vec!["tenant-a".to_string()]
        );
    }

    #[test]
    fn overrides_back_config_limits_live() {
        use mimir_alertmanager::api::ConfigLimits;
        let mut defaults = mimir_config::LimitsConfig::default();
        defaults.alertmanager_receivers_firewall_block_private_addresses = true;
        defaults.alertmanager_max_alerts_count = 5;
        let overrides = mimir_config::Overrides::new(defaults);
        let limits: Arc<dyn ConfigLimits> = Arc::new(overrides);
        assert!(limits.alertmanager_receivers_block_private_addresses("tenant-a"));
        assert_eq!(limits.alertmanager_max_alerts_count("tenant-a"), 5);
    }

    fn test_am(dir: &std::path::Path) -> Arc<MultitenantAlertmanager> {
        let mut cfg = MultitenantAlertmanagerConfig::default();
        cfg.data_dir = dir.join("data").to_string_lossy().into_owned();
        let store_dir = dir.join("store");
        std::fs::create_dir_all(&store_dir).unwrap();
        let store: Arc<dyn AlertStore> = Arc::new(
            LocalStore::new(LocalStoreConfig {
                path: store_dir.to_string_lossy().into_owned(),
            })
            .unwrap(),
        );
        Arc::new(MultitenantAlertmanager::new(cfg, store, None).unwrap())
    }

    struct NoRing;
    #[async_trait::async_trait]
    impl mimir_alertmanager::distributor::AlertmanagerRing for NoRing {
        async fn get(&self, _token: u32) -> Result<Vec<DistRingInstance>, String> {
            Err("empty ring".into())
        }
        async fn replication_factor(&self) -> usize {
            1
        }
        async fn instances_count(&self) -> usize {
            0
        }
    }

    fn test_distributor() -> Arc<AmDistributor> {
        let registry = Registry::new();
        let ring = Ring::with_store_and_strategy(
            RingSettings {
                heartbeat_timeout: Duration::from_secs(60),
                replication_factor: 1,
                zone_awareness_enabled: false,
                excluded_zones: Vec::new(),
                subring_cache_disabled: false,
            },
            RING_NAME_FOR_SERVER,
            RING_KEY,
            mimir_ring::kv::build_kv_client(
                &mimir_config::ingester::KVStoreConfig {
                    store: "inmemory".into(),
                    ..Default::default()
                },
                mimir_ring::ring::model::ring_desc_codec(),
                None,
                None::<&Registry>,
            )
            .unwrap(),
            Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
            None,
        )
        .unwrap();
        let pool = Arc::new(
            AlertmanagerClientsPool::new(
                &registry,
                ring,
                Duration::ZERO,
                mimir_common::grpc::GrpcClientSettings::default(),
                String::new(),
            )
            .unwrap(),
        );
        Arc::new(AmDistributor::new(
            Default::default(),
            1 << 20,
            Arc::new(NoRing),
            pool,
        ))
    }

    fn cfg_with_prefix(prefix: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        let mut api = serde_yaml::Mapping::new();
        api.insert("alertmanager_http_prefix".into(), prefix.into());
        cfg.extra_sections
            .insert("api".to_string(), serde_yaml::Value::Mapping(api));
        cfg
    }

    #[test]
    fn alertmanager_http_prefix_is_configurable() {
        assert_eq!(
            alertmanager_http_prefix(&MimirConfig::default()).unwrap(),
            "/alertmanager"
        );
        assert_eq!(alertmanager_http_prefix(&cfg_with_prefix("/am/")).unwrap(), "/am");
        assert!(alertmanager_http_prefix(&cfg_with_prefix("/")).is_err());
    }

    #[tokio::test]
    async fn alertmanager_routes_honor_http_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let router = router_with_prefix(test_am(dir.path()), test_distributor(), None, "/am");
        for path in ["/am", "/am/", "/am/api/v2/status"] {
            let resp = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header("X-Scope-OrgID", "user-1")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
        }
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/am/api/v1/status/buildinfo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = router
            .oneshot(
                Request::builder()
                    .uri("/alertmanager/api/v2/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn alertmanager_grpc_state_rpcs_use_tenant_from_metadata() {
        use mimir_alertmanager::alertmanagerpb::{
            ReadStateRequest, ReadStateStatus, UpdateStateStatus,
        };
        let dir = tempfile::tempdir().unwrap();
        let grpc = AlertmanagerGrpc {
            am: test_am(dir.path()),
        };

        let err = grpc
            .read_state_grpc(tonic::Request::new(ReadStateRequest {}))
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unknown);
        assert_eq!(err.message(), "no org id");
        let err = grpc
            .update_state_grpc(tonic::Request::new(Default::default()))
            .unwrap_err();
        assert_eq!(err.message(), "no org id");

        let mut req = tonic::Request::new(ReadStateRequest {});
        req.metadata_mut()
            .insert("x-scope-orgid", "user-1".parse().unwrap());
        let resp = grpc.read_state_grpc(req).unwrap();
        assert_eq!(resp.status, ReadStateStatus::ReadUserNotFound as i32);
        assert_eq!(resp.error, "alertmanager for this user does not exists");
        assert!(resp.state.is_none());

        let mut req = tonic::Request::new(Default::default());
        req.metadata_mut()
            .insert("x-scope-orgid", "user-1".parse().unwrap());
        let resp = grpc.update_state_grpc(req).unwrap();
        assert_eq!(resp.status, UpdateStateStatus::UserNotFound as i32);
    }

    fn parse_cfg(args: &[&str], yaml: &str) -> MimirConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        let mut all: Vec<String> = Vec::new();
        if !yaml.is_empty() {
            std::fs::write(&path, yaml).unwrap();
            all.push(format!("-config.file={}", path.display()));
        }
        all.extend(args.iter().map(|a| a.to_string()));
        let outcome = crate::cli::parse_cli_for_run("mimir", &all);
        outcome
            .config
            .unwrap_or_else(|| panic!("parse failed: {}", outcome.stderr))
    }

    #[test]
    fn cli_only_alertmanager_storage_flags_build_s3_bucket_config() {
        let cfg = parse_cfg(
            &[
                "-target=alertmanager",
                "-alertmanager-storage.backend=s3",
                "-alertmanager-storage.s3.bucket-name=test-bucket",
                "-alertmanager-storage.s3.endpoint=127.0.0.1:9000",
                "-alertmanager-storage.s3.access-key-id=test-key",
                "-alertmanager-storage.s3.secret-access-key=test-secret",
                "-alertmanager-storage.s3.insecure=true",
            ],
            "",
        );
        let bc = alertmanager_bucket_config(&cfg).expect("bucket config");
        assert_eq!(bc.backend_cfg.backend, "s3");
        assert_eq!(bc.backend_cfg.s3.bucket_name, "test-bucket");
        assert_eq!(bc.backend_cfg.s3.endpoint, "127.0.0.1:9000");
        assert_eq!(bc.backend_cfg.s3.access_key_id, "test-key");
        assert_eq!(bc.backend_cfg.s3.secret_access_key, "test-secret");
        assert!(bc.backend_cfg.s3.insecure);

        // Building the store must use the S3 config (not fall back to local filesystem).
        let _store = alert_store(
            &cfg,
            &Registry::new(),
            Arc::new(mimir_config::Overrides::new(Default::default())),
        )
        .expect("s3 alert store");
    }

    #[tokio::test]
    async fn alertmanager_peer_client_uses_configured_tls_settings() {
        use mimir_alertmanager::alertmanager_client::ClientsPool as _;
        use mimir_alertmanager::alertmanagerpb::alertmanager_server::{
            Alertmanager as AlertmanagerRpc, AlertmanagerServer,
        };

        let cert_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/testdata/exporter_toolkit_web");
        let server_cert = cert_dir.join("server.crt");
        let server_key = cert_dir.join("server.key");
        let ca_cert = cert_dir.join("tls-ca-chain.pem");

        let cfg = parse_cfg(
            &[
                "-target=alertmanager",
                "-alertmanager.alertmanager-client.tls-enabled=true",
                &format!(
                    "-alertmanager.alertmanager-client.tls-ca-path={}",
                    ca_cert.display()
                ),
                "-alertmanager.alertmanager-client.tls-server-name=localhost",
                "-alertmanager.alertmanager-client.cluster-validation.label=am-cluster",
            ],
            "",
        );
        let (settings, cluster_label) = alertmanager_client_settings(&cfg).expect("client settings");
        assert!(settings.tls_enabled);
        assert_eq!(settings.tls_ca_path, ca_cert.to_string_lossy());
        assert_eq!(settings.tls_server_name, "localhost");
        assert_eq!(cluster_label, "am-cluster");

        #[derive(Clone, Default)]
        struct TlsPeerAm {
            seen_cluster: Arc<parking_lot::Mutex<Vec<Option<String>>>>,
        }

        #[tonic::async_trait]
        impl AlertmanagerRpc for TlsPeerAm {
            async fn handle_request(
                &self,
                request: tonic::Request<HttpRequest>,
            ) -> std::result::Result<tonic::Response<HttpResponse>, tonic::Status> {
                let cluster = request
                    .metadata()
                    .get("x-cluster")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                self.seen_cluster.lock().push(cluster);
                Ok(tonic::Response::new(HttpResponse {
                    code: 200,
                    headers: Vec::new(),
                    body: b"ok".to_vec(),
                }))
            }
            async fn update_state(
                &self,
                _: tonic::Request<mimir_alertmanager::clusterpb::Part>,
            ) -> std::result::Result<
                tonic::Response<mimir_alertmanager::alertmanagerpb::UpdateStateResponse>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(Default::default()))
            }
            async fn read_state(
                &self,
                _: tonic::Request<mimir_alertmanager::alertmanagerpb::ReadStateRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_alertmanager::alertmanagerpb::ReadStateResponse>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(
                    mimir_alertmanager::alertmanagerpb::ReadStateResponse {
                        status: mimir_alertmanager::alertmanagerpb::ReadStateStatus::ReadOk
                            as i32,
                        error: String::new(),
                        state: None,
                    },
                ))
            }
        }

        let _ = rustls::crypto::ring::default_provider().install_default();
        let identity = tonic::transport::Identity::from_pem(
            std::fs::read(&server_cert).unwrap(),
            std::fs::read(&server_key).unwrap(),
        );
        let tls_cfg = tonic::transport::ServerTlsConfig::new().identity(identity);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let peer = TlsPeerAm::default();
        let seen_cluster = Arc::clone(&peer.seen_cluster);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .tls_config(tls_cfg)
                .unwrap()
                .add_service(AlertmanagerServer::new(peer))
                .serve_with_incoming(incoming)
                .await;
        });

        let ring_kv = mimir_ring::kv::build_kv_client::<Registry>(
            &mimir_config::ingester::KVStoreConfig {
                store: "inmemory".to_string(),
                ..Default::default()
            },
            mimir_ring::ring::model::ring_desc_codec(),
            None,
            None,
        )
        .unwrap();
        let ring = Ring::with_store_and_strategy(
            RingSettings {
                heartbeat_timeout: Duration::from_secs(60),
                replication_factor: 1,
                zone_awareness_enabled: false,
                excluded_zones: Vec::new(),
                subring_cache_disabled: false,
            },
            RING_NAME_FOR_SERVER,
            RING_KEY,
            ring_kv,
            Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
            None,
        )
        .unwrap();

        let tls_pool = AlertmanagerClientsPool::new(
            &Registry::new(),
            Arc::clone(&ring),
            Duration::ZERO,
            settings,
            cluster_label,
        )
        .unwrap();
        let client = tls_pool.get_client_for(&addr.to_string()).await.unwrap();
        let read_resp = client
            .read_state("tenant-a", &Default::default())
            .await
            .expect("TLS peer read_state must succeed");
        assert_eq!(
            read_resp.status,
            mimir_alertmanager::alertmanagerpb::ReadStateStatus::ReadOk as i32
        );
        let req = HttpRequest {
            method: "GET".to_string(),
            url: "/alertmanager/api/v2/status".to_string(),
            headers: vec![mimir_alertmanager::alertmanagerpb::HttpHeader {
                key: "X-Scope-OrgID".to_string(),
                values: vec!["tenant-a".to_string()],
            }],
            body: Vec::new(),
        };
        let fwd_resp = client
            .handle_request(&req)
            .await
            .expect("TLS peer handle_request must succeed");
        assert_eq!(fwd_resp.code, 200);
        assert_eq!(fwd_resp.body, b"ok");
        assert_eq!(*seen_cluster.lock(), vec![Some("am-cluster".to_string())]);

        // Plaintext pool must fail against the TLS-only peer.
        let plain_pool = AlertmanagerClientsPool::new(
            &Registry::new(),
            ring,
            Duration::ZERO,
            mimir_common::grpc::GrpcClientSettings::default(),
            String::new(),
        )
        .unwrap();
        let plain_client = plain_pool.get_client_for(&addr.to_string()).await.unwrap();
        assert!(
            plain_client
                .read_state("tenant-a", &Default::default())
                .await
                .is_err(),
            "plaintext client must fail against TLS-only alertmanager peer"
        );
        srv.abort();
    }

    struct SseProvider;

    impl mimir_storage::bucket::TenantConfigProvider for SseProvider {
        fn s3_sse_type(&self, user_id: &str) -> String {
            match user_id {
                "user-a" => "SSE-KMS".to_string(),
                "user-bad" => "INVALID-SSE-TYPE".to_string(),
                _ => String::new(),
            }
        }
        fn s3_sse_kms_key_id(&self, user_id: &str) -> String {
            if user_id == "user-a" { "kms-key-123".to_string() } else { String::new() }
        }
        fn s3_sse_kms_encryption_context(&self, user_id: &str) -> String {
            if user_id == "user-a" {
                r#"{"tenant":"user-a"}"#.to_string()
            } else {
                String::new()
            }
        }
    }

    type PutRequest = (String, BTreeMap<String, String>);

    async fn spawn_mock_s3() -> (String, Arc<parking_lot::Mutex<Vec<PutRequest>>>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let puts: Arc<parking_lot::Mutex<Vec<PutRequest>>> = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&puts);
        let app = Router::new().fallback(any(move |req: Request| {
            let recorded = Arc::clone(&recorded);
            async move {
                let (parts, body) = req.into_parts();
                let _ = axum::body::to_bytes(body, usize::MAX).await;
                if parts.method == axum::http::Method::PUT {
                    let headers: BTreeMap<String, String> = parts
                        .headers
                        .iter()
                        .filter_map(|(k, v)| {
                            v.to_str()
                                .ok()
                                .map(|val| (k.as_str().to_ascii_lowercase(), val.to_string()))
                        })
                        .collect();
                    let line = format!("PUT {}", parts.uri);
                    recorded.lock().push((line, headers));
                }
                let mut resp = Response::new(Body::empty());
                *resp.status_mut() = StatusCode::OK;
                resp.headers_mut().insert(
                    axum::http::header::ETAG,
                    axum::http::HeaderValue::from_static("\"abc\""),
                );
                resp
            }
        }));
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr.to_string(), puts, handle)
    }

    #[tokio::test]
    async fn bucket_alert_store_applies_per_tenant_sse_on_writes() {
        let (endpoint, puts, server) = spawn_mock_s3().await;
        let mut bc = mimir_config::BucketConfig::default();
        bc.backend_cfg.backend = "s3".to_string();
        bc.backend_cfg.s3.bucket_name = "am-bucket".to_string();
        bc.backend_cfg.s3.region = "us-east-1".to_string();
        bc.backend_cfg.s3.endpoint = endpoint;
        bc.backend_cfg.s3.access_key_id = "test-key".to_string();
        bc.backend_cfg.s3.secret_access_key = "test-secret".to_string();
        bc.backend_cfg.s3.insecure = true;
        bc.backend_cfg.s3.bucket_lookup_type = mimir_config::S3BucketLookupType::Path;
        let registry = Registry::new();
        let bucket = tokio::task::spawn_blocking(move || {
            BucketClient::new_client(&bc, "alertmanager", Some(&registry))
        })
        .await
        .unwrap()
        .expect("s3 bucket client");
        let store = BucketBackedAlertStore {
            bucket,
            cfg_provider: Arc::new(SseProvider),
        };

        for user in ["user-a", "user-b"] {
            store
                .set_alert_config(&AlertConfigDesc {
                    user: user.to_string(),
                    raw_config: "route: {}".to_string(),
                    templates: Vec::new(),
                })
                .await
                .unwrap();
            store
                .set_full_state(user, &FullStateDesc::default())
                .await
                .unwrap();
        }

        let recorded = puts.lock().clone();
        server.abort();
        assert_eq!(recorded.len(), 4, "{recorded:?}");
        let expected_context = "eyJ0ZW5hbnQiOiJ1c2VyLWEifQ==";
        let mut paths: Vec<&str> = recorded.iter().map(|(line, _)| line.as_str()).collect();
        paths.sort_unstable();
        assert_eq!(
            paths,
            [
                "PUT /am-bucket/alertmanager/user-a/fullstate",
                "PUT /am-bucket/alertmanager/user-b/fullstate",
                "PUT /am-bucket/alerts/user-a",
                "PUT /am-bucket/alerts/user-b",
            ]
        );
        let mut seen = 0;
        for (line, headers) in &recorded {
            let for_a = line.contains("user-a");
            let for_b = line.contains("user-b");
            assert!(for_a ^ for_b, "{line}");
            if for_a {
                seen += 1;
                assert_eq!(headers.get("x-amz-server-side-encryption").map(String::as_str), Some("aws:kms"), "{line}");
                assert_eq!(
                    headers.get("x-amz-server-side-encryption-aws-kms-key-id").map(String::as_str),
                    Some("kms-key-123"),
                    "{line}"
                );
                assert_eq!(
                    headers.get("x-amz-server-side-encryption-context").map(String::as_str),
                    Some(expected_context),
                    "{line}"
                );
            } else {
                assert!(
                    !headers.keys().any(|k| k.starts_with("x-amz-server-side-encryption")),
                    "{line}: {headers:?}"
                );
            }
        }
        assert_eq!(seen, 2);
    }

    #[tokio::test]
    async fn bucket_alert_store_invalid_tenant_sse_fails_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut bc = mimir_config::BucketConfig::default();
        bc.backend_cfg.backend = "filesystem".to_string();
        bc.backend_cfg.filesystem.dir = dir.path().to_string_lossy().into_owned();
        let bucket = BucketClient::new_client(&bc, "alertmanager", Some(&Registry::new()))
            .expect("filesystem bucket client");
        let store = BucketBackedAlertStore {
            bucket,
            cfg_provider: Arc::new(SseProvider),
        };
        let cfg = AlertConfigDesc {
            user: "user-bad".to_string(),
            raw_config: "route: {}".to_string(),
            templates: Vec::new(),
        };
        assert!(store.set_alert_config(&cfg).await.is_err());
        assert!(store
            .set_full_state("user-bad", &FullStateDesc::default())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn alertmanager_grpc_handle_request_canonicalizes_success_and_error_headers() {
        let dir = tempfile::tempdir().unwrap();
        let am = test_am(dir.path());
        am.start().unwrap();
        let mut configs = BTreeMap::new();
        configs.insert(
            "tenant-a".to_string(),
            AlertConfigDesc {
                user: "tenant-a".to_string(),
                raw_config: "route:
  receiver: default
receivers:
  - name: default
"
                    .to_string(),
                templates: Vec::new(),
            },
        );
        am.sync_configs(&configs);
        let grpc = AlertmanagerGrpc { am };

        // Success (200 OK) response from /api/v2/status must carry literal canonical "Content-Type".
        let mut ok_req = tonic::Request::new(HttpRequest {
            method: "GET".to_string(),
            url: "/alertmanager/api/v2/status".to_string(),
            headers: Vec::new(),
            body: Vec::new(),
        });
        ok_req
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let ok_resp = grpc
            .handle_request_grpc(ok_req)
            .await
            .expect("200 OK status response");
        assert_eq!(ok_resp.code, 200);
        assert!(
            ok_resp.headers.iter().any(|h| h.key == "Content-Type"),
            "expected literal Content-Type header in 200 OK gRPC response, got {:?}",
            ok_resp.headers
        );
        assert!(
            !ok_resp.headers.iter().any(|h| h.key == "content-type"),
            "unexpected lowercase content-type header in 200 OK gRPC response: {:?}",
            ok_resp.headers
        );

        // Error (400 Bad Request on malformed JSON to /api/v2/silences) must decode with literal canonical "Content-Type".
        let mut err_req = tonic::Request::new(HttpRequest {
            method: "POST".to_string(),
            url: "/alertmanager/api/v2/silences".to_string(),
            headers: vec![mimir_alertmanager::alertmanagerpb::HttpHeader {
                key: "Content-Type".to_string(),
                values: vec!["application/json".to_string()],
            }],
            body: b"{not valid json".to_vec(),
        });
        err_req
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let status = grpc
            .handle_request_grpc(err_req)
            .await
            .expect_err("malformed POST /api/v2/silences must return httpgrpc error");
        let decoded = crate::grpc::httpgrpc_response_from_error(&status)
            .expect("status details must decode as httpgrpc HttpResponse");
        assert_eq!(decoded.code, 400);
        assert!(
            decoded.headers.iter().any(|h| h.key == "Content-Type"),
            "expected literal Content-Type header in decoded error details, got {:?}",
            decoded.headers
        );
        assert!(
            !decoded.headers.iter().any(|h| h.key == "content-type"),
            "unexpected lowercase content-type header in decoded error details: {:?}",
            decoded.headers
        );

        // Repeated response header values must group under a single canonical key in order.
        let mut hmap = axum::http::HeaderMap::new();
        hmap.append("x-custom-multi", "alpha".parse().unwrap());
        hmap.append("x-custom-multi", "beta".parse().unwrap());
        hmap.append("content-type", "application/json".parse().unwrap());
        let grouped = mimir_alertmanager::multitenant::response_headers_to_httpgrpc(&hmap);
        let multi: Vec<_> = grouped.iter().filter(|h| h.key == "X-Custom-Multi").collect();
        assert_eq!(multi.len(), 1);
        assert_eq!(multi[0].values, vec!["alpha", "beta"]);
        assert!(!grouped.iter().any(|h| h.key == "x-custom-multi"));
    }

    #[tokio::test]
    async fn status_html_content_type_and_unauth_alertmanager_ring_401_content_type() {
        let dir = tempfile::tempdir().unwrap();
        let am = test_am(dir.path());
        let app = router_with_prefix(Arc::clone(&am), test_distributor(), None, "/alertmanager");

        // F54: /multitenant_alertmanager/ring before startup returns text/html; charset=utf-8.
        let pre_ring = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/multitenant_alertmanager/ring")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pre_ring.status(), StatusCode::OK);
        assert_eq!(
            pre_ring
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );

        am.start().unwrap();

        // F54: /multitenant_alertmanager/ring while running with no ring returns text/html; charset=utf-8.
        let no_ring = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/multitenant_alertmanager/ring")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(no_ring.status(), StatusCode::OK);
        assert_eq!(
            no_ring
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/multitenant_alertmanager/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );

        // F42: unauthenticated 401 returns both text/plain; charset=utf-8 and nosniff.
        let unauth = app
            .oneshot(
                Request::builder()
                    .uri("/alertmanager/ring")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            unauth
                .headers()
                .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
    }

    #[tokio::test]
    async fn handle_request_grpc_emits_httpgrpc_status_codes_on_wire() {
        use mimir_alertmanager::alertmanagerpb::alertmanager_server::{
            Alertmanager as AlertmanagerRpc, AlertmanagerServer,
        };
        use prost::Message as _;

        struct TestAdapter(AlertmanagerGrpc);
        #[tonic::async_trait]
        impl AlertmanagerRpc for TestAdapter {
            async fn handle_request(
                &self,
                request: tonic::Request<HttpRequest>,
            ) -> std::result::Result<tonic::Response<HttpResponse>, tonic::Status> {
                self.0
                    .handle_request_grpc(request)
                    .await
                    .map(tonic::Response::new)
            }
            async fn update_state(
                &self,
                request: tonic::Request<mimir_alertmanager::clusterpb::Part>,
            ) -> std::result::Result<
                tonic::Response<mimir_alertmanager::alertmanagerpb::UpdateStateResponse>,
                tonic::Status,
            > {
                self.0.update_state_grpc(request).map(tonic::Response::new)
            }
            async fn read_state(
                &self,
                request: tonic::Request<mimir_alertmanager::alertmanagerpb::ReadStateRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_alertmanager::alertmanagerpb::ReadStateResponse>,
                tonic::Status,
            > {
                self.0.read_state_grpc(request).map(tonic::Response::new)
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let am = test_am(dir.path());
        am.start().unwrap();
        let mut configs = BTreeMap::new();
        configs.insert(
            "tenant-a".to_string(),
            AlertConfigDesc {
                user: "tenant-a".into(),
                raw_config: "route:\n  receiver: r\nreceivers:\n- name: r\n".into(),
                templates: vec![],
            },
        );
        am.sync_configs(&configs);

        let svc = AlertmanagerServer::new(TestAdapter(AlertmanagerGrpc { am }));
        let cases = [
            (
                "POST",
                "/alertmanager/api/v2/alerts",
                b"{not json".as_slice(),
                "400",
            ),
            (
                "GET",
                "/alertmanager/api/v2/silence/00000000-0000-0000-0000-000000000000",
                b"".as_slice(),
                "404",
            ),
            (
                "POST",
                "/alertmanager/api/v1/alerts",
                b"[]".as_slice(),
                "410",
            ),
            (
                "GET",
                "/alertmanager/api/v2/silence/not-a-uuid",
                b"".as_slice(),
                "422",
            ),
        ];

        for (method, url, body, expected_grpc_status) in cases {
            let rpc_req = HttpRequest {
                method: method.into(),
                url: url.into(),
                headers: vec![mimir_alertmanager::alertmanagerpb::HttpHeader {
                    key: "Content-Type".into(),
                    values: vec!["application/json".into()],
                }],
                body: body.to_vec(),
            };
            let encoded = rpc_req.encode_to_vec();
            let mut framed = Vec::with_capacity(5 + encoded.len());
            framed.push(0);
            framed.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
            framed.extend_from_slice(&encoded);

            let req = http::Request::builder()
                .method("POST")
                .uri("/alertmanagerpb.Alertmanager/HandleRequest")
                .header("content-type", "application/grpc")
                .header("x-scope-orgid", "tenant-a")
                .body(axum::body::Body::from(framed))
                .unwrap();
            let resp = svc.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok()),
                Some(expected_grpc_status),
                "expected grpc-status={expected_grpc_status} for {method} {url}"
            );
        }
    }

    #[test]
    fn init_validates_fallback_config_with_configured_utf8_strict_mode() {
        struct NopLogger;
        impl Logger for NopLogger {
            fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let fallback_path = dir.path().join("fallback.yaml");
        let store_path = dir.path().join("store");
        std::fs::create_dir_all(&store_path).unwrap();
        std::fs::write(
            &fallback_path,
            "route:
  receiver: default-receiver
  routes:
    - receiver: default-receiver
      matchers:
        - service.name=prod
receivers:
  - name: default-receiver
",
        )
        .unwrap();

        let make_cfg = |utf8_strict: bool, data_subdir: &str| {
            let mut cfg = MimirConfig::default();
            let yaml = format!(
                "target: alertmanager
alertmanager:
  data_dir: {data_dir:?}
  fallback_config_file: {fallback:?}
  utf8_strict_mode: {utf8_strict}
  sharding_ring:
    instance_addr: 127.0.0.1
    kvstore:
      store: inmemory
alertmanager_storage:
  backend: local
  local:
    path: {store:?}
",
                data_dir = dir.path().join(data_subdir).to_string_lossy(),
                fallback = fallback_path.to_string_lossy(),
                store = store_path.to_string_lossy(),
            );
            cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
            cfg
        };

        // Classic mode MUST reject dotted matcher service.name=prod in the fallback config.
        let classic_cfg = make_cfg(false, "data-classic");
        let classic_err = match init(
            &classic_cfg,
            mimir_config::Overrides::new(mimir_config::LimitsConfig::default()),
            Arc::new(NopLogger),
            &Registry::new(),
            None,
            None,
            9095,
        ) {
            Ok(_) => panic!("classic mode must reject service.name=prod in fallback config"),
            Err(err) => err,
        };
        assert!(
            classic_err.to_string().contains("fallback config"),
            "expected fallback config validation error in classic mode, got: {classic_err}"
        );

        // UTF-8 strict mode MUST accept service.name=prod in the fallback config cleanly.
        let strict_cfg = make_cfg(true, "data-strict");
        let strict_mod = init(
            &strict_cfg,
            mimir_config::Overrides::new(mimir_config::LimitsConfig::default()),
            Arc::new(NopLogger),
            &Registry::new(),
            None,
            None,
            9095,
        )
        .expect("utf8 strict mode must accept service.name=prod in fallback config");
        assert!(strict_mod.alertmanager.cfg.utf8_strict_mode);

        // Re-check classic mode AFTER strict mode has initialized to ensure startup
        // explicitly configures classic mode before validating the fallback file.
        let classic_again_cfg = make_cfg(false, "data-classic-again");
        let classic_again_err = match init(
            &classic_again_cfg,
            mimir_config::Overrides::new(mimir_config::LimitsConfig::default()),
            Arc::new(NopLogger),
            &Registry::new(),
            None,
            None,
            9095,
        ) {
            Ok(_) => panic!("classic mode must still reject service.name=prod after strict init"),
            Err(err) => err,
        };
        assert!(
            classic_again_err.to_string().contains("fallback config"),
            "expected fallback config validation error on second classic init, got: {classic_again_err}"
        );
    }
}
