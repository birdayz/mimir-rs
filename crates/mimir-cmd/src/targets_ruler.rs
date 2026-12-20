//! Ruler module (pkg/mimir/modules.go initRuler, pkg/api/api.go RegisterRuler).

#![allow(clippy::field_reassign_with_default, clippy::too_many_arguments)]

pub use mimir_querier;
pub use mimir_ruler;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use axum::body::Body;
use axum::extract::{Path as AxumPath, RawQuery, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{any, get, post};
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{BoxFuture, Service, ServiceContext, ServiceError};
use mimir_config::{MimirConfig, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_proto::rulespb::RuleGroupDesc;
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ruler::api::API;
use mimir_ruler::config::Config as RulerConfig;
use mimir_ruler::manager::{DefaultMultiTenantManager, RulesLimits};
use mimir_ruler::query::{
    DistributorRulePusher, RulePusher, RuleQueryable, RuleWrite, RuleWriteResponse,
};
use mimir_ruler::ring::RulerRing;
use mimir_ruler::ruler::Ruler;
use mimir_ruler::rulestore::{LocalClient, Options, RuleStore, RuleStoreError};
use mimir_storage::BucketClient;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
    stop_service,
};

pub(crate) const MODULE_NAME: &str = "ruler";

pub(crate) struct RulerModule {
    pub ruler: Arc<Ruler>,
    pub store: Arc<dyn RuleStore>,
    pub api: Arc<API>,
    pub service: Arc<dyn Service>,
    pub ring: Option<Arc<RulerRing>>,
    pub extra_services: Vec<(String, Arc<dyn Service>)>,
    pub prometheus_http_prefix: String,
    pub config: Arc<MimirConfig>,
}

fn split_csv(value: String) -> Vec<String> {
    value
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}
fn extra_f64(cfg: &MimirConfig, path: &[&str], flag: &str, default: f64) -> Result<f64> {
    if let Some(v) = cfg.extra_cli_flag_value(flag) {
        return mimir_config::flags::go_parse_float(v)
            .map_err(|_| anyhow!("invalid value {v:?} for flag -{flag}: parse error"));
    }
    let mut cur = match cfg.extra_sections.get(path[0]) {
        Some(v) => v,
        None => return Ok(default),
    };
    for key in &path[1..] {
        cur = match cur.get(*key) {
            Some(v) => v,
            None => return Ok(default),
        };
    }
    cur.as_f64()
        .ok_or_else(|| anyhow!("{}: cannot unmarshal {cur:?} into float64", path.join(".")))
}

fn ruler_client_pool(
    rc: &RulerConfig,
    request_duration: Option<prometheus::HistogramVec>,
) -> mimir_ruler::ruler::GrpcRulerClientPool {
    mimir_ruler::ruler::GrpcRulerClientPool::with_config(rc.ruler_client.clone(), request_duration)
}

fn install_ruler_client_pool(ruler: &Ruler, rc: &RulerConfig) {
    ruler.set_client_pool(Arc::new(ruler_client_pool(
        rc,
        Some(ruler.metrics.prom.client_request_duration.clone()),
    )));
}

fn ruler_config(cfg: &MimirConfig, grpc_port: u16) -> Result<RulerConfig> {
    let mut c = RulerConfig::default();
    c.external_url = extra_str(cfg, &["ruler", "external_url"], "ruler.external.url", "");
    c.evaluation_interval = extra_duration(
        cfg,
        &["ruler", "evaluation_interval"],
        "ruler.evaluation-interval",
        Duration::from_secs(60),
    );
    c.poll_interval = extra_duration(
        cfg,
        &["ruler", "poll_interval"],
        "ruler.poll-interval",
        Duration::from_secs(600),
    );
    c.rule_path = extra_str(
        cfg,
        &["ruler", "rule_path"],
        "ruler.rule-path",
        "./data-ruler/",
    );
    c.alertmanager_refresh_interval = extra_duration(
        cfg,
        &["ruler", "alertmanager_refresh_interval"],
        "ruler.alertmanager-refresh-interval",
        Duration::from_secs(60),
    );
    c.notification_queue_capacity = extra_i64(
        cfg,
        &["ruler", "notification_queue_capacity"],
        "ruler.notification-queue-capacity",
        10_000,
    )
    .max(0) as usize;
    c.max_notification_batch_size = extra_i64(
        cfg,
        &["ruler", "max_notification_batch_size"],
        "ruler.max-notification-batch-size",
        256,
    )
    .max(0) as usize;
    c.notification_timeout = extra_duration(
        cfg,
        &["ruler", "notification_timeout"],
        "ruler.notification-timeout",
        Duration::from_secs(10),
    );
    c.outage_tolerance = extra_duration(
        cfg,
        &["ruler", "for_outage_tolerance"],
        "ruler.for-outage-tolerance",
        Duration::from_secs(3600),
    );
    c.for_grace_period = extra_duration(
        cfg,
        &["ruler", "for_grace_period"],
        "ruler.for-grace-period",
        Duration::from_secs(120),
    );
    c.resend_delay = extra_duration(
        cfg,
        &["ruler", "resend_delay"],
        "ruler.resend-delay",
        Duration::from_secs(300),
    );
    c.enable_api = extra_bool(cfg, &["ruler", "enable_api"], "ruler.enable-api", true);
    c.enabled_tenants = split_csv(extra_str(
        cfg,
        &["ruler", "enabled_tenants"],
        "ruler.enabled-tenants",
        "",
    ));
    c.disabled_tenants = split_csv(extra_str(
        cfg,
        &["ruler", "disabled_tenants"],
        "ruler.disabled-tenants",
        "",
    ));
    c.enable_query_stats = extra_bool(
        cfg,
        &["ruler", "query_stats_enabled"],
        "ruler.query-stats-enabled",
        false,
    );
    c.rule_evaluation_write_enabled = extra_bool(
        cfg,
        &["ruler", "rule_evaluation_write_enabled"],
        "ruler.rule-evaluation-write-enabled",
        true,
    );
    c.tenant_federation.enabled = extra_bool(
        cfg,
        &["ruler", "tenant_federation", "enabled"],
        "ruler.tenant-federation.enabled",
        false,
    );
    c.outbound_sync_queue_poll_interval = extra_duration(
        cfg,
        &["ruler", "outbound_sync_queue_poll_interval"],
        "ruler.outbound-sync-queue-poll-interval",
        Duration::from_secs(10),
    );
    c.inbound_sync_queue_poll_interval = extra_duration(
        cfg,
        &["ruler", "inbound_sync_queue_poll_interval"],
        "ruler.inbound-sync-queue-poll-interval",
        Duration::from_secs(10),
    );
    c.ring_change_debounce = extra_duration(
        cfg,
        &["ruler", "ring_change_debounce"],
        "ruler.ring-change-debounce",
        Duration::ZERO,
    );
    c.ring_change_max_debounce = extra_duration(
        cfg,
        &["ruler", "ring_change_max_debounce"],
        "ruler.ring-change-max-debounce",
        Duration::from_secs(15),
    );
    c.max_independent_rule_evaluation_concurrency = extra_i64(
        cfg,
        &["ruler", "max_independent_rule_evaluation_concurrency"],
        "ruler.max-independent-rule-evaluation-concurrency",
        0,
    );
    c.independent_rule_evaluation_concurrency_min_duration_percentage = extra_f64(
        cfg,
        &[
            "ruler",
            "independent_rule_evaluation_concurrency_min_duration_percentage",
        ],
        "ruler.independent-rule-evaluation-concurrency-min-duration-percentage",
        50.0,
    )?;
    c.ring.instance_id = extra_str(
        cfg,
        &["ruler", "ring", "instance_id"],
        "ruler.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.ring.instance_addr = extra_str(
        cfg,
        &["ruler", "ring", "instance_addr"],
        "ruler.ring.instance-addr",
        "",
    );
    c.ring.instance_port = extra_i64(
        cfg,
        &["ruler", "ring", "instance_port"],
        "ruler.ring.instance-port",
        i64::from(grpc_port),
    )
    .clamp(0, u16::MAX as i64) as u16;
    {
        let ring_val = crate::targets::effective_value(cfg, "ruler", &["ring"])?;
        if let Some(names) = ring_val
            .get("instance_interface_names")
            .and_then(|v| serde_yaml::from_value::<Vec<String>>(v.clone()).ok())
        {
            c.ring.instance_interface_names = names;
        }
        c.ring.instance_enable_ipv6 = extra_bool(
            cfg,
            &["ruler", "ring", "instance_enable_ipv6"],
            "ruler.ring.instance-enable-ipv6",
            ring_val
                .get("instance_enable_ipv6")
                .and_then(serde_yaml::Value::as_bool)
                .unwrap_or(false),
        );
    }
    c.ring.num_tokens = extra_i64(
        cfg,
        &["ruler", "ring", "num_tokens"],
        "ruler.ring.num-tokens",
        128,
    )
    .max(0) as usize;
    c.ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &["ruler", "ring", "auto_forget_unhealthy_periods"],
        "ruler.ring.auto-forget-unhealthy-periods",
        2,
    )
    .max(0) as usize;
    // ruler_ring.go toRingConfig: the ruler ring always uses RF=1.
    c.ring.replication_factor = 1;
    c.ring.heartbeat_period = extra_duration(
        cfg,
        &["ruler", "ring", "heartbeat_period"],
        "ruler.ring.heartbeat-period",
        Duration::from_secs(15),
    );
    c.ring.heartbeat_timeout = extra_duration(
        cfg,
        &["ruler", "ring", "heartbeat_timeout"],
        "ruler.ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    c.query_frontend.address = extra_str(
        cfg,
        &["ruler", "query_frontend", "address"],
        "ruler.query-frontend.address",
        "",
    );
    c.query_frontend.query_result_response_format = extra_str(
        cfg,
        &["ruler", "query_frontend", "query_result_response_format"],
        "ruler.query-frontend.query-result-response-format",
        "protobuf",
    );
    c.query_frontend.max_retries_rate = extra_f64(
        cfg,
        &["ruler", "query_frontend", "max_retries_rate"],
        "ruler.query-frontend.max-retries-rate",
        170.0,
    )?;
    c.query_frontend.enable_rule_detail_headers = extra_bool(
        cfg,
        &["ruler", "query_frontend", "enable_rule_detail_headers"],
        "ruler.query-frontend.enable-rule-detail-headers",
        false,
    );
    c.distributor.address = extra_str(
        cfg,
        &["ruler", "distributor", "address"],
        "ruler.distributor.address",
        "",
    );
    c.distributor.remote_timeout = extra_duration(
        cfg,
        &["ruler", "distributor", "remote_timeout"],
        "ruler.distributor.remote-timeout",
        Duration::from_secs(10),
    );
    let (distributor_grpc, backoff) =
        grpc_client_config(cfg, &["distributor", "grpc_client_config"])?;
    c.distributor.grpc_client_config = distributor_grpc;
    c.distributor.backoff_min_period = backoff.0;
    c.distributor.backoff_max_period = backoff.1;
    c.distributor.backoff_max_retries = backoff.2;
    c.query_frontend.grpc_client_config =
        grpc_client_config(cfg, &["query_frontend", "grpc_client_config"])?.0;
    c.ruler_client = grpc_client_config(cfg, &["ruler_client"])?.0;
    Ok(c)
}

type GrpcBackoff = (Duration, Duration, usize);

/// dskit `grpcclient.Config` at `ruler.<path>` (schema defaults < YAML < CLI flags).
fn grpc_client_config(
    cfg: &MimirConfig,
    path: &[&str],
) -> Result<(mimir_ruler::config::GrpcClientConfig, GrpcBackoff)> {
    let mut val = crate::targets::effective_value(cfg, "ruler", path)?;
    if let Some(map) = val.as_mapping_mut() {
        for k in ["remote_timeout", "health_check_grace_period"] {
            map.remove(serde_yaml::Value::String(k.to_string()));
        }
    }
    let g: mimir_config::ingester::GRPCClientConfig = serde_yaml::from_value(val)
        .map_err(|e| anyhow!("invalid ruler.{} config: {e}", path.join(".")))?;
    let config = mimir_ruler::config::GrpcClientConfig {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression,
        initial_stream_window_size: g.initial_stream_window_size.0 as u32,
        initial_connection_window_size: g.initial_connection_window_size.0 as u32,
        connect_timeout: g.connect_timeout.as_std().unwrap_or(Duration::from_secs(5)),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(Duration::from_secs(20)),
        keepalive_timeout: g
            .keepalive_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
        cluster_validation_label: g.cluster_validation.label,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path,
        tls_key_path: g.tls_key_path,
        tls_ca_path: g.tls_ca_path,
        tls_server_name: g.tls_server_name,
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites,
        tls_min_version: g.tls_min_version,
    };
    let backoff = (
        g.backoff_config
            .min_period
            .as_std()
            .unwrap_or(Duration::from_millis(100)),
        g.backoff_config
            .max_period
            .as_std()
            .unwrap_or(Duration::from_secs(10)),
        g.backoff_config.max_retries.max(0) as usize,
    );
    Ok((config, backoff))
}

fn ruler_ring_store(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<dyn mimir_ring::kv::KvClient>> {
    let kv_cfg = crate::targets::kv_store_config(cfg, "ruler", &["ring"])?;
    mimir_ring::kv::build_kv_client_with_multi_config_provider(
        &kv_cfg,
        mimir_ring::ring::model::ring_desc_codec(),
        memberlist,
        mimir_ring::kv::registerer_with_kv_name(
            Some(&mimir_ring::kv::Registerer::new(registry).wrap_with_prefix("cortex_")),
            "ruler",
        )
        .as_ref(),
        runtime_config
            .as_ref()
            .map(mimir_ring::kv::multi::runtime_config_provider),
    )
    .map_err(|e| anyhow!("creating ruler ring KV client: {e}"))
}

fn ruler_storage_config(cfg: &MimirConfig) -> Result<mimir_ruler::rulestore::Config> {
    let val = cfg
        .effective_section_value_unmasked("ruler_storage")
        .map_err(|e| anyhow!("invalid ruler_storage config: {e}"))?;
    let mut filtered = serde_yaml::Mapping::new();
    if let Some(map) = val.as_mapping() {
        for (k, v) in map {
            if let Some(ks) = k.as_str() {
                if matches!(
                    ks,
                    "backend"
                        | "storage_prefix"
                        | "s3"
                        | "gcs"
                        | "azure"
                        | "swift"
                        | "filesystem"
                        | "local"
                        | "cache"
                ) {
                    filtered.insert(k.clone(), v.clone());
                }
            }
        }
    }
    serde_yaml::from_value(serde_yaml::Value::Mapping(filtered))
        .map_err(|e| anyhow!("invalid ruler_storage config: {e}"))
}

/// Go `!Config.RulerStorage.IsDefaults()`.
pub(crate) fn has_explicit_ruler_storage(cfg: &MimirConfig) -> bool {
    ruler_storage_config(cfg).map_or(true, |c| !c.is_defaults())
}

/// Go `Config.rulerLocalWritesEnabled`.
fn ruler_local_writes_enabled(cfg: &MimirConfig) -> bool {
    extra_bool(
        cfg,
        &["ruler", "rule_evaluation_write_enabled"],
        "ruler.rule-evaluation-write-enabled",
        true,
    ) && extra_str(
        cfg,
        &["ruler", "distributor", "address"],
        "ruler.distributor.address",
        "",
    )
    .is_empty()
}

/// True when the ruler queries through a remote query-frontend (`ruler.query_frontend.address`)
/// instead of the in-process querier (Go skips `StoreQueryable` and the query planner then).
pub(crate) fn ruler_uses_remote_querier(cfg: &MimirConfig) -> bool {
    !extra_str(
        cfg,
        &["ruler", "query_frontend", "address"],
        "ruler.query-frontend.address",
        "",
    )
    .is_empty()
}

/// Go `rulerDeps` (modules.go): the ruler pulls in `DistributorService` (and with it the ingester
/// rings) only for local queries or local rule-evaluation writes.
pub(crate) fn ruler_needs_distributor_service(cfg: &MimirConfig) -> bool {
    cfg.is_ruler_enabled() && (!ruler_uses_remote_querier(cfg) || ruler_local_writes_enabled(cfg))
}

/// Go `rulerDeps`: `StoreQueryable` (store-gateway ring client) only without a remote query-frontend.
pub(crate) fn ruler_needs_store_queryable(cfg: &MimirConfig) -> bool {
    cfg.is_ruler_enabled() && !ruler_uses_remote_querier(cfg)
}

fn should_init_ruler_storage(cfg: &MimirConfig) -> bool {
    if cfg.is_module_explicitly_targeted("all") {
        has_explicit_ruler_storage(cfg)
    } else {
        true
    }
}

fn rule_store(cfg: &MimirConfig, registry: &Registry) -> Result<Arc<dyn RuleStore>> {
    let mut store_cfg = ruler_storage_config(cfg)?;
    if store_cfg.bucket.backend_cfg.backend == mimir_ruler::rulestore::config::BACKEND_LOCAL {
        if store_cfg.local.directory.is_empty() {
            store_cfg.local.directory = ".".to_string();
        }
        let client = LocalClient::new(mimir_ruler::rulestore::local::LocalStoreConfig::new(
            store_cfg.local.directory,
        ))
        .map_err(|e| anyhow!("ruler storage: {e}"))?;
        return Ok(Arc::new(client));
    }
    store_cfg
        .validate()
        .map_err(|e| anyhow!("ruler storage: {e}"))?;
    let bucket = BucketClient::new_client(&store_cfg.bucket, "ruler-storage", Some(registry))
        .map_err(|e| anyhow!("ruler storage bucket: {e}"))?;
    let store: Arc<dyn RuleStore> = Arc::new(BucketBackedRuleStore { bucket });
    Ok(store)
}

struct BucketBackedRuleStore {
    bucket: BucketClient,
}

impl BucketBackedRuleStore {
    fn object_key(user: &str, namespace: &str, group: &str) -> String {
        format!(
            "{}/{user}/{}",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX,
            mimir_ruler::rulestore::bucketclient::get_rule_group_object_key(namespace, group)
        )
    }

    fn namespace_prefix(user: &str, namespace: &str) -> String {
        format!(
            "{}/{user}/{}",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX,
            mimir_ruler::rulestore::bucketclient::get_namespace_prefix(namespace)
        )
    }

    fn user_prefix(user: &str) -> String {
        format!(
            "{}/{user}/",
            mimir_ruler::rulestore::bucketclient::RULES_PREFIX
        )
    }
}

#[async_trait::async_trait]
impl RuleStore for BucketBackedRuleStore {
    async fn list_all_users(&self, _opts: Options) -> Result<Vec<String>, RuleStoreError> {
        let prefix = format!("{}/", mimir_ruler::rulestore::bucketclient::RULES_PREFIX);
        let entries = self
            .bucket
            .iter_dir(&prefix)
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        let mut users: Vec<String> = entries
            .iter()
            .filter_map(|key| key.strip_prefix(&prefix))
            .map(|key| key.trim_end_matches('/').to_string())
            .filter(|key| !key.is_empty())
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
        let prefix = if namespace.is_empty() {
            Self::user_prefix(user)
        } else {
            Self::namespace_prefix(user, namespace)
        };
        let keys = self
            .bucket
            .list_all(&prefix)
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
        let mut groups = Vec::new();
        let user_prefix = Self::user_prefix(user);
        for key in keys {
            let Some(rest) = key.strip_prefix(&user_prefix) else {
                continue;
            };
            let Ok((ns, name)) =
                mimir_ruler::rulestore::bucketclient::parse_rule_group_object_key(rest)
            else {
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
                match self.bucket.download(&key).await {
                    Ok(bytes) => {
                        let decoded = <RuleGroupDesc as prost::Message>::decode(bytes)
                            .map_err(|e| RuleStoreError::Other(e.to_string()))?;
                        if decoded.user != group.user
                            || decoded.namespace != group.namespace
                            || decoded.name != group.name
                        {
                            return Err(RuleStoreError::Other(
                                "mismatch between requested rule group and loaded rule group"
                                    .into(),
                            ));
                        }
                        *group = decoded;
                    }
                    Err(e) if e.is_not_found() => missing.push(group.clone()),
                    Err(e) => return Err(RuleStoreError::Other(e.to_string())),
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
        let bytes = self.bucket.download(&key).await.map_err(|e| match e {
            mimir_storage::bucket::BucketError::NotFound(_) => RuleStoreError::GroupNotFound,
            other => RuleStoreError::Other(other.to_string()),
        })?;
        <RuleGroupDesc as prost::Message>::decode(bytes)
            .map_err(|e| RuleStoreError::Other(e.to_string()))
    }

    async fn set_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &RuleGroupDesc,
    ) -> Result<(), RuleStoreError> {
        let key = Self::object_key(user, namespace, &group.name);
        self.bucket
            .upload(&key, prost::Message::encode_to_vec(group))
            .await
            .map_err(|e| RuleStoreError::Other(e.to_string()))
    }

    async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
    ) -> Result<(), RuleStoreError> {
        let key = Self::object_key(user, namespace, group);
        match self.bucket.delete(&key).await {
            Ok(()) => Ok(()),
            Err(e) if e.is_not_found() => Err(RuleStoreError::GroupNotFound),
            Err(e) => Err(RuleStoreError::Other(e.to_string())),
        }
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

struct RulerLimits {
    overrides: Overrides,
}

impl RulesLimits for RulerLimits {
    fn ruler_evaluation_delay(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_evaluation_delay_duration
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_evaluation_consistency_max_delay(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_evaluation_consistency_max_delay
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_tenant_shard_size(&self, user: &str) -> i64 {
        self.overrides.for_tenant(user).ruler_tenant_shard_size
    }
    fn ruler_max_rule_groups_per_tenant(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.overrides.for_tenant(user);
        limits
            .ruler_max_rule_groups_per_tenant_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rule_groups_per_tenant)
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        user: &str,
        namespace: &str,
    ) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_max_rule_groups_per_tenant_by_namespace
            .contains_key(namespace)
    }
    fn ruler_max_rules_per_rule_group(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.overrides.for_tenant(user);
        limits
            .ruler_max_rules_per_rule_group_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rules_per_rule_group)
    }
    fn ruler_recording_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_recording_rules_evaluation_enabled
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_alerting_rules_evaluation_enabled
    }
    fn ruler_sync_rules_on_changes_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .ruler_sync_rules_on_changes_enabled
    }
    fn ruler_protected_namespaces(&self, user: &str) -> Vec<String> {
        self.overrides
            .for_tenant(user)
            .ruler_protected_namespaces
            .0
            .clone()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, user: &str) -> i64 {
        self.overrides
            .for_tenant(user)
            .ruler_max_independent_rule_evaluation_concurrency_per_tenant
    }
    fn ruler_min_rule_evaluation_interval(&self, user: &str) -> Duration {
        self.overrides
            .for_tenant(user)
            .ruler_min_rule_evaluation_interval
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
    fn ruler_max_rule_evaluation_results(&self, user: &str) -> i64 {
        self.overrides
            .for_tenant(user)
            .ruler_max_rule_evaluation_results
    }
    fn name_validation_scheme(&self, user: &str) -> mimir_tsdb::labels::ValidationScheme {
        match self.overrides.name_validation_scheme(user) {
            mimir_config::NameValidationScheme::Utf8 => mimir_tsdb::labels::ValidationScheme::Utf8,
            _ => mimir_tsdb::labels::ValidationScheme::Legacy,
        }
    }
}

/// Go `DistributorGRPCClient`: pushes rule results to remote distributors.
struct RemoteDistributor {
    channel: mimir_common::grpc_compression::GrpcCompressionChannel,
    max_recv: usize,
    max_send: usize,
    cluster_label: String,
    remote_timeout: Duration,
    backoff: mimir_common::backoff::BackoffConfig,
    max_write_request_size: usize,
    requests_per_write_request: prometheus::Histogram,
}

const COMPRESSED_PAYLOAD_FIXED_OVERHEAD: usize = 23;
const COMPRESSED_PAYLOAD_BLOCK_SIZE: usize = 1 << 14;
const COMPRESSED_PAYLOAD_MAX_BLOCK_OVERHEAD: usize = 8;

fn compressed_payload_size_upper_bound(uncompressed: usize) -> Option<usize> {
    if uncompressed > usize::MAX - COMPRESSED_PAYLOAD_FIXED_OVERHEAD {
        return None;
    }
    let blocks = uncompressed.div_ceil(COMPRESSED_PAYLOAD_BLOCK_SIZE);
    let remaining = usize::MAX - uncompressed - COMPRESSED_PAYLOAD_FIXED_OVERHEAD;
    if blocks > remaining / COMPRESSED_PAYLOAD_MAX_BLOCK_OVERHEAD {
        return None;
    }
    Some(
        uncompressed
            + COMPRESSED_PAYLOAD_FIXED_OVERHEAD
            + blocks * COMPRESSED_PAYLOAD_MAX_BLOCK_OVERHEAD,
    )
}

/// Go `maxUncompressedPayloadSize`.
fn max_uncompressed_payload_size(max_send_msg_size: usize, compression: &str) -> Result<usize> {
    match compression {
        "" | "gzip" | "snappy" | "s2" => {}
        other => {
            return Err(anyhow!(
                "compression type {other:?} has no payload-size bound"
            ))
        }
    }
    if max_send_msg_size == 0 {
        return Ok(0);
    }
    if compression.is_empty() {
        return Ok(max_send_msg_size);
    }
    let (mut lo, mut hi) = (0usize, max_send_msg_size);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let exceeds = compressed_payload_size_upper_bound(mid + 1)
            .is_none_or(|upper| upper > max_send_msg_size);
        if exceeds {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    Ok(lo)
}

fn is_retryable_distributor_push_error(status: &tonic::Status) -> bool {
    if mimir_proto::cortexpb::is_client_error(status) {
        return false;
    }
    matches!(
        status.code(),
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Internal
    )
}

impl RemoteDistributor {
    fn new(dc: &mimir_ruler::config::DistributorConfig, registry: &Registry) -> Result<Self> {
        dc.validate()
            .map_err(|e| anyhow!("invalid ruler distributor config: {e}"))?;
        let settings = dc.grpc_client_config.to_grpc_client_settings();
        let target = dc.address.strip_prefix("dns:///").unwrap_or(&dc.address);
        let endpoint = settings
            .connect(target)
            .map_err(|e| anyhow!("ruler distributor address {:?}: {e}", dc.address))?;
        let requests_per_write_request = prometheus::Histogram::with_opts(
            prometheus::HistogramOpts::new(
                "cortex_ruler_remote_distributor_requests_per_write_request",
                "The number of remote distributor requests a single ruler write request has been split into.",
            )
            .buckets(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 16.0, 32.0, 64.0, 128.0]),
        )?;
        registry.register(Box::new(requests_per_write_request.clone()))?;
        Ok(Self {
            channel: settings.compression_channel(endpoint.connect_lazy()),
            max_recv: settings.max_recv_msg_size,
            max_send: settings.max_send_msg_size,
            cluster_label: dc.grpc_client_config.cluster_validation_label.clone(),
            remote_timeout: dc.remote_timeout,
            backoff: mimir_common::backoff::BackoffConfig {
                min_backoff: dc.backoff_min_period,
                max_backoff: dc.backoff_max_period,
                max_retries: dc.backoff_max_retries,
            },
            max_write_request_size: max_uncompressed_payload_size(
                settings.max_send_msg_size,
                &settings.grpc_compression,
            )?,
            requests_per_write_request,
        })
    }

    async fn push(
        &self,
        user: &str,
        req: mimir_proto::cortexpb::WriteRequest,
    ) -> Result<(), (String, bool)> {
        use prost::Message;
        let requests = if self.max_write_request_size == 0 || !req.timeseries_rw2.is_empty() {
            vec![req]
        } else {
            let size = req.encoded_len();
            if size <= self.max_write_request_size {
                vec![req]
            } else {
                let split = mimir_proto::split::split_write_request_by_max_marshal_size(
                    &req,
                    size,
                    self.max_write_request_size as isize,
                );
                if split.is_empty() {
                    vec![req]
                } else {
                    split
                }
            }
        };
        self.requests_per_write_request
            .observe(requests.len() as f64);
        for request in requests {
            self.push_with_retries(user, request).await?;
        }
        Ok(())
    }

    async fn push_with_retries(
        &self,
        user: &str,
        request: mimir_proto::cortexpb::WriteRequest,
    ) -> Result<(), (String, bool)> {
        let mut backoff = mimir_common::backoff::Backoff::new(self.backoff);
        let mut last: Option<tonic::Status> = None;
        while backoff.ongoing() {
            let mut req = tonic::Request::new(request.clone());
            req.set_timeout(self.remote_timeout);
            let org = tonic::metadata::MetadataValue::try_from(user)
                .map_err(|e| (format!("invalid org id {user:?}: {e}"), false))?;
            req.metadata_mut().insert("x-scope-orgid", org);
            req.metadata_mut().insert(
                "client-id",
                tonic::metadata::MetadataValue::from_static("ruler"),
            );
            if !self.cluster_label.is_empty() {
                let label =
                    tonic::metadata::MetadataValue::try_from(self.cluster_label.as_str())
                        .map_err(|e| (format!("invalid cluster validation label: {e}"), false))?;
                req.metadata_mut().insert("x-cluster", label);
            }
            let mut client =
                mimir_proto::distributorpb::distributor_client::DistributorClient::new(
                    self.channel.clone(),
                )
                .max_decoding_message_size(self.max_recv)
                .max_encoding_message_size(self.max_send);
            match client.push(req).await {
                Ok(_) => return Ok(()),
                Err(status) => {
                    let client_error = mimir_proto::cortexpb::is_client_error(&status);
                    if !is_retryable_distributor_push_error(&status) {
                        return Err((status_text(&status), client_error));
                    }
                    last = Some(status);
                    backoff.wait().await;
                }
            }
        }
        match last {
            Some(status) => Err((status_text(&status), false)),
            None => Err(("ruler distributor push canceled".to_string(), false)),
        }
    }
}

fn status_text(status: &tonic::Status) -> String {
    format!(
        "rpc error: code = {:?} desc = {}",
        status.code(),
        status.message()
    )
}

#[derive(Clone)]
enum WriteBackend {
    Local(Arc<Distributor>),
    Remote(Arc<RemoteDistributor>),
}

impl WriteBackend {
    async fn push(
        &self,
        user: &str,
        request: mimir_proto::cortexpb::WriteRequest,
    ) -> Result<(), (String, bool)> {
        match self {
            WriteBackend::Local(distributor) => distributor
                .push_request(user, request)
                .await
                .map(|_| ())
                .map_err(|e| {
                    let status = mimir_distributor::push::to_http_status(&e);
                    (e.to_string(), (400..500).contains(&status))
                }),
            WriteBackend::Remote(remote) => remote.push(user, request).await,
        }
    }
}

struct RulerPusher {
    user: String,
    backend: WriteBackend,
}

#[async_trait::async_trait]
impl RulePusher for RulerPusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        let tenant = crate::targets_querier::current_rule_tenant();
        let tenant = if tenant.is_empty() {
            self.user.clone()
        } else {
            tenant
        };
        let pusher = DistributorRulePusher::new(tenant.clone(), {
            let backend = self.backend.clone();
            move |user, request| {
                let backend = backend.clone();
                async move { backend.push(&user, request).await.map_err(|(e, _)| e) }
            }
        });
        pusher.push(write).await
    }

    async fn push_for_tenant(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String> {
        crate::targets_querier::in_rule_tenant(tenant.to_string(), self.push(write)).await
    }

    async fn push_for_tenant_classified(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, (String, bool)> {
        let client_error = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pusher = DistributorRulePusher::new(tenant.to_string(), {
            let backend = self.backend.clone();
            let client_error = Arc::clone(&client_error);
            move |user, request| {
                let backend = backend.clone();
                let client_error = Arc::clone(&client_error);
                async move {
                    backend
                        .push(&user, request)
                        .await
                        .map_err(|(e, is_client)| {
                            client_error.store(is_client, std::sync::atomic::Ordering::Relaxed);
                            e
                        })
                }
            }
        });
        crate::targets_querier::in_rule_tenant(tenant.to_string(), pusher.push(write))
            .await
            .map_err(|err| (err, client_error.load(std::sync::atomic::Ordering::Relaxed)))
    }
}

/// Go `initRuntimeConfig`: the deprecated `ruler.alertmanager_url` and
/// `ruler.alertmanager_client` populate the defaults of the per-tenant config.
fn alertmanager_client_config_with_deprecated(
    mut tenant: mimir_config::limits::RulerAlertmanagerClientConfig,
    deprecated_url: &str,
    deprecated_notifier: Option<&mimir_config::limits::RulerAlertmanagerClientConfig>,
) -> mimir_ruler::notifier::AlertmanagerClientConfig {
    if let Some(dep) = deprecated_notifier {
        let mut without_url = tenant.clone();
        without_url.alertmanager_url = String::new();
        if without_url == mimir_config::limits::RulerAlertmanagerClientConfig::default() {
            let url = std::mem::take(&mut tenant.alertmanager_url);
            tenant = dep.clone();
            tenant.alertmanager_url = url;
        }
    }
    if tenant.alertmanager_url.is_empty() {
        tenant.alertmanager_url = deprecated_url.to_string();
    }
    alertmanager_client_config(tenant)
}

/// Go `DeprecatedNotifier.IsDefault()`: the deprecated block only applies when it differs from
/// `DefaultNotifierConfig`, whose `TLSEnabled` is false (unlike the per-tenant limits default).
fn deprecated_notifier_config(
    cfg: &MimirConfig,
) -> Result<Option<mimir_config::limits::RulerAlertmanagerClientConfig>> {
    let val = crate::targets::effective_value(cfg, "ruler", &["alertmanager_client"])?;
    let parsed: mimir_config::limits::RulerAlertmanagerClientConfig =
        serde_yaml::from_value(val)
            .map_err(|e| anyhow!("invalid ruler.alertmanager_client config: {e}"))?;
    let default_notifier = mimir_config::limits::RulerAlertmanagerClientConfig {
        tls_enabled: false,
        ..Default::default()
    };
    Ok((parsed != default_notifier).then_some(parsed))
}

fn alertmanager_client_config(
    cfg: mimir_config::limits::RulerAlertmanagerClientConfig,
) -> mimir_ruler::notifier::AlertmanagerClientConfig {
    mimir_ruler::notifier::AlertmanagerClientConfig {
        alertmanager_url: cfg.alertmanager_url,
        notifier: mimir_ruler::notifier::Config {
            tls_enabled: cfg.tls_enabled,
            tls: mimir_ruler::notifier::TlsClientConfig {
                cert_path: cfg.tls_cert_path,
                key_path: cfg.tls_key_path,
                ca_path: cfg.tls_ca_path,
                server_name: cfg.tls_server_name,
                insecure_skip_verify: cfg.tls_insecure_skip_verify,
            },
            basic_auth: mimir_ruler::notifier::BasicAuth {
                username: cfg.basic_auth_username,
                password: cfg.basic_auth_password,
            },
            oauth2: mimir_ruler::notifier::OAuth2Config {
                client_id: cfg.oauth2.client_id,
                client_secret: cfg.oauth2.client_secret,
                token_url: cfg.oauth2.token_url,
                scopes: cfg.oauth2.scopes.0.clone(),
                endpoint_params: mimir_ruler::notifier::LimitsMap(
                    cfg.oauth2.endpoint_params.clone(),
                ),
            },
            proxy_url: cfg.proxy_url,
        },
    }
}

pub(crate) async fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    distributor: Option<Arc<Distributor>>,
    queryable: Option<Arc<dyn mimir_storage::lazyquery::Queryable>>,
    classic_engine: Option<Arc<mimir_promql::engine::Engine>>,
    streaming_engine: Option<Arc<mimir_streamingpromql::Engine>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    grpc_port: u16,
) -> Result<Option<RulerModule>> {
    if !should_init_ruler_storage(cfg) {
        return Ok(None);
    }
    let rc = ruler_config(cfg, grpc_port)?;
    rc.validate(overrides.defaults().ruler_tenant_shard_size)
        .map_err(|e| anyhow!("ruler config: {e}"))?;
    let store = rule_store(cfg, registry)?;
    let limits = Arc::new(RulerLimits {
        overrides: overrides.clone(),
    });
    let queryable: Arc<dyn RuleQueryable> = if !rc.query_frontend.address.is_empty() {
        Arc::new(RemoteRuleQueryable::new(cfg, &rc.query_frontend)?)
    } else {
        if rc.tenant_federation.enabled && !cfg.tenant_federation_config().0 {
            return Err(anyhow!(
                "-ruler.tenant-federation.enabled=true requires -tenant-federation.enabled=true"
            ));
        }
        match (queryable, classic_engine.as_ref(), streaming_engine.as_ref()) {
            (Some(queryable), Some(classic), Some(streaming)) => {
                crate::targets_querier::rule_queryable(
                    &crate::targets_querier::query_engine_name(cfg),
                    Arc::clone(classic),
                    Arc::clone(streaming),
                    queryable,
                    crate::targets_querier::fallback_enabled(cfg),
                    crate::targets_querier::tenant_federation_max_concurrent(cfg),
                )
            }
            _ => {
                return Err(anyhow!(
                    "ruler init: no query path: -ruler.query-frontend.address is empty and no local querier engine is available"
                ))
            }
        }
    };
    let pusher = if rc.rule_evaluation_write_enabled {
        let backend = if !rc.distributor.address.is_empty() {
            Some(WriteBackend::Remote(Arc::new(RemoteDistributor::new(
                &rc.distributor,
                registry,
            )?)))
        } else {
            distributor
                .as_ref()
                .map(|d| WriteBackend::Local(Arc::clone(d)))
        };
        backend.map(|backend| {
            Arc::new(RulerPusher {
                user: String::new(),
                backend,
            }) as Arc<dyn RulePusher>
        })
    } else {
        None
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        rc.clone(),
        limits.clone(),
        queryable,
        pusher,
        Arc::new(mimir_ruler::query::NoopRuleQueryStats),
        Some(registry),
    ));
    let ruler = Arc::new(Ruler::new(
        rc.clone(),
        manager,
        store.clone(),
        limits.clone(),
    ));
    ruler.metrics.register(registry);
    let api = Arc::new(API::new(Arc::clone(&ruler), store.clone(), limits));
    let mut services: Vec<(String, Arc<dyn Service>)> = Vec::new();
    let mut ring: Option<Arc<RulerRing>> = None;
    if !rc.ring.instance_addr.is_empty() || !rc.ring.instance_id.is_empty() {
        let store = ruler_ring_store(cfg, memberlist.clone(), runtime_config.clone(), registry)?;
        let mut rr = RulerRing::new(&rc.ring, Some(store), Some(registry))
            .await
            .map_err(|e| anyhow!("creating ruler ring: {e}"))?;
        if let Some(svc) = rr.lifecycler_service() {
            services.push(("ruler-lifecycler".to_string(), svc));
        }
        services.push(("ruler-ring".to_string(), rr.ring.clone().into_service()));
        let rr = Arc::new(rr);
        if let Some(lifecycler) = &rr.lifecycler {
            ruler.set_ring(mimir_ruler::ruler::RulerRingMembership {
                ring: Arc::clone(&rr),
                instance_id: lifecycler.instance_id().to_string(),
                instance_addr: lifecycler.instance_addr().to_string(),
            });
        }
        install_ruler_client_pool(&ruler, &rc);
        ring = Some(rr);
    }
    let _ = cfg;
    let _ = registry;
    let _ = logger;
    let notifier_overrides = overrides.clone();
    let deprecated_alertmanager_url = extra_str(cfg, &["ruler", "alertmanager_url"], "", "");
    let deprecated_notifier = deprecated_notifier_config(cfg)?;
    let notifier = mimir_ruler::notifier::AlertmanagerNotifier::new(
        mimir_ruler::notifier::NotifierOptions {
            queue_capacity: rc.notification_queue_capacity,
            max_batch_size: rc.max_notification_batch_size,
            timeout: rc.notification_timeout,
            refresh_interval: rc.alertmanager_refresh_interval,
            ..Default::default()
        },
        rc.external_url.clone(),
        Arc::new(move |user: &str| {
            alertmanager_client_config_with_deprecated(
                notifier_overrides.ruler_alertmanager_client_config(user),
                &deprecated_alertmanager_url,
                deprecated_notifier.as_ref(),
            )
        }),
        Some(registry),
    )
    .map_err(|e| anyhow!("ruler notifier: {e}"))?;
    let notifier = Arc::new(notifier);
    ruler.set_notifier(Some(Arc::new(mimir_ruler::notifier::SharedNotifier(
        Arc::clone(&notifier),
    ))));
    let service: Arc<dyn Service> = Arc::new(RulerServiceHandle {
        ruler: Arc::clone(&ruler),
        notifier,
        task: parking_lot::Mutex::new(None),
    });
    let prometheus_http_prefix = extra_str(
        cfg,
        &["api", "prometheus_http_prefix"],
        "http.prometheus-http-prefix",
        "/prometheus",
    );
    Ok(Some(RulerModule {
        ruler,
        store,
        api,
        service,
        ring,
        extra_services: services,
        prometheus_http_prefix,
        config: Arc::new(cfg.clone()),
    }))
}

use mimir_ruler::config::QueryFrontendConfig;
use mimir_ruler::query_utils::remote_querier::{
    HttpRequest as RemoteHttpRequest, HttpResponse as RemoteHttpResponse, HttpRoundTripper,
    RemoteQuerier,
};

enum FrontendTransport {
    Grpc(
        Box<
            mimir_proto::httpgrpcpb::http_client::HttpClient<
                mimir_common::grpc_compression::GrpcCompressionChannel,
            >,
        >,
        String,
    ),
    Http(reqwest::Client),
}

fn canonical_header_key(key: &str) -> String {
    mimir_proto::httpgrpcpb::canonical_header_key(key)
}

fn go_grpc_code_name(code: tonic::Code) -> String {
    match code {
        tonic::Code::Ok => "OK".to_string(),
        tonic::Code::Cancelled => "Canceled".to_string(),
        other => format!("{other:?}"),
    }
}

impl FrontendTransport {
    async fn round_trip(
        &self,
        tenant: &str,
        request: RemoteHttpRequest,
        timeout: Option<Duration>,
    ) -> Result<RemoteHttpResponse, String> {
        match self {
            FrontendTransport::Grpc(client, cluster_label) => {
                let headers = request
                    .headers
                    .iter()
                    .map(|(k, v)| mimir_proto::httpgrpcpb::Header {
                        key: canonical_header_key(k),
                        values: vec![v.clone()],
                    })
                    .collect();
                let mut req = tonic::Request::new(mimir_proto::httpgrpcpb::HttpRequest {
                    method: request.method,
                    url: request.url,
                    headers,
                    body: request.body.into(),
                });
                if let Some(timeout) = timeout.filter(|d| !d.is_zero()) {
                    req.set_timeout(timeout);
                }
                let org = tonic::metadata::MetadataValue::try_from(tenant)
                    .map_err(|e| format!("invalid org id {tenant:?}: {e}"))?;
                req.metadata_mut().insert("x-scope-orgid", org);
                if !cluster_label.is_empty() {
                    let label = tonic::metadata::MetadataValue::try_from(cluster_label.as_str())
                        .map_err(|e| format!("invalid cluster validation label: {e}"))?;
                    req.metadata_mut().insert("x-cluster", label);
                }
                let resp = client
                    .as_ref()
                    .clone()
                    .handle(req)
                    .await
                    .map_err(|status| {
                        format!(
                            "rpc error: code = {} desc = {}",
                            go_grpc_code_name(status.code()),
                            status.message()
                        )
                    })?;
                let resp = resp.into_inner();
                let mut headers = BTreeMap::new();
                for h in resp.headers {
                    if let Some(v) = h.values.into_iter().next() {
                        headers.entry(canonical_header_key(&h.key)).or_insert(v);
                    }
                }
                Ok(RemoteHttpResponse {
                    status: u16::try_from(resp.code).unwrap_or(500),
                    headers,
                    body: resp.body.to_vec(),
                })
            }
            FrontendTransport::Http(client) => {
                let method = reqwest::Method::from_bytes(request.method.as_bytes())
                    .map_err(|e| e.to_string())?;
                let mut builder = client.request(method, &request.url);
                if let Some(timeout) = timeout.filter(|d| !d.is_zero()) {
                    builder = builder.timeout(timeout);
                }
                for (k, v) in &request.headers {
                    builder = builder.header(k.as_str(), v.as_str());
                }
                let resp = builder
                    .body(request.body)
                    .send()
                    .await
                    .map_err(|e| e.to_string())?;
                let status = resp.status().as_u16();
                let mut headers = BTreeMap::new();
                for (k, v) in resp.headers() {
                    headers
                        .entry(canonical_header_key(k.as_str()))
                        .or_insert_with(|| String::from_utf8_lossy(v.as_bytes()).into_owned());
                }
                let body = resp.bytes().await.map_err(|e| e.to_string())?.to_vec();
                Ok(RemoteHttpResponse {
                    status,
                    headers,
                    body,
                })
            }
        }
    }
}

struct FrontendRoundTripper {
    transport: Arc<FrontendTransport>,
    tenant: String,
    timeout: Duration,
    handle: tokio::runtime::Handle,
}

impl HttpRoundTripper for FrontendRoundTripper {
    fn round_trip(&self, request: RemoteHttpRequest) -> Result<RemoteHttpResponse, String> {
        self.round_trip_with_timeout(request, self.timeout)
    }

    fn round_trip_with_timeout(
        &self,
        request: RemoteHttpRequest,
        timeout: Duration,
    ) -> Result<RemoteHttpResponse, String> {
        let effective = if timeout.is_zero() {
            self.timeout
        } else {
            timeout
        };
        let timeout_opt = (!effective.is_zero()).then_some(effective);
        let fut = self
            .transport
            .round_trip(&self.tenant, request, timeout_opt);
        match timeout_opt {
            None => self.handle.block_on(fut),
            Some(limit) => self.handle.block_on(async {
                tokio::time::timeout(limit, fut)
                    .await
                    .map_err(|_| "context deadline exceeded".to_string())?
            }),
        }
    }
}

/// `-ruler.query-frontend.address` evaluation path (pkg/ruler/remotequerier.go,
/// grpc_roundtripper.go, http_roundtripper.go; pkg/mimir/modules.go initRuler).
struct RemoteRuleQueryable {
    transport: Arc<FrontendTransport>,
    prometheus_http_url: String,
    timeout: Duration,
    max_retries_rate: f64,
    preferred_format: String,
    enable_rule_detail_headers: bool,
}

impl RemoteRuleQueryable {
    fn new(cfg: &MimirConfig, qf: &QueryFrontendConfig) -> Result<Self> {
        let timeout = extra_duration(
            cfg,
            &["querier", "timeout"],
            "querier.timeout",
            Duration::from_secs(120),
        );
        let (transport, prometheus_http_url) =
            if qf.address.starts_with("http://") || qf.address.starts_with("https://") {
                let mut base = qf.address.clone();
                if reqwest::Url::parse(&base)
                    .map_err(|e| anyhow!("ruler query-frontend address: {e}"))?
                    .path()
                    .is_empty()
                {
                    base.push('/');
                }
                let connect_timeout = extra_duration(
                    cfg,
                    &[
                        "ruler",
                        "query_frontend",
                        "http_client_config",
                        "connect_timeout",
                    ],
                    "ruler.query-frontend.http-client-config.connect-timeout",
                    Duration::from_secs(30),
                );
                let http = reqwest::Client::builder()
                    .connect_timeout(connect_timeout)
                    .build()
                    .map_err(|e| anyhow!("ruler query-frontend HTTP client: {e}"))?;
                (FrontendTransport::Http(http), base)
            } else {
                let target = qf.address.strip_prefix("dns:///").unwrap_or(&qf.address);
                let settings = qf.grpc_client_config.to_grpc_client_settings();
                let endpoint = settings
                    .connect(target)
                    .map_err(|e| anyhow!("ruler query-frontend address {:?}: {e}", qf.address))?;
                let client = mimir_proto::httpgrpcpb::http_client::HttpClient::new(
                    settings.compression_channel(endpoint.connect_lazy()),
                )
                .max_decoding_message_size(settings.max_recv_msg_size)
                .max_encoding_message_size(settings.max_send_msg_size);
                let prefix = extra_str(
                    cfg,
                    &["api", "prometheus_http_prefix"],
                    "http.prometheus-http-prefix",
                    "/prometheus",
                );
                (
                    FrontendTransport::Grpc(
                        Box::new(client),
                        qf.grpc_client_config.cluster_validation_label.clone(),
                    ),
                    prefix,
                )
            };
        Ok(Self {
            transport: Arc::new(transport),
            prometheus_http_url,
            timeout,
            max_retries_rate: qf.max_retries_rate,
            preferred_format: qf.query_result_response_format.clone(),
            enable_rule_detail_headers: qf.enable_rule_detail_headers,
        })
    }

    fn build_querier(&self, tenant: String) -> Result<RemoteQuerier<FrontendRoundTripper>, String> {
        if tenant.is_empty() {
            return Err("no org id".to_string());
        }
        let org = tenant.clone();
        Ok(RemoteQuerier::new(
            FrontendRoundTripper {
                transport: Arc::clone(&self.transport),
                tenant,
                timeout: self.timeout,
                handle: tokio::runtime::Handle::current(),
            },
            self.timeout,
            self.max_retries_rate,
            self.preferred_format.clone(),
            self.prometheus_http_url.clone(),
        )
        .with_rule_detail_headers(self.enable_rule_detail_headers)
        .with_middleware(Box::new(move |req: &mut RemoteHttpRequest| {
            req.headers.insert("X-Scope-OrgID".to_string(), org.clone());
            Ok(())
        })))
    }

    async fn query(
        &self,
        tenant: String,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.query_with_context(
            tenant,
            &mimir_ruler::query_utils::QueryContext::default(),
            query,
            timestamp_ms,
        )
        .await
    }

    async fn query_with_context(
        &self,
        tenant: String,
        ctx: &mimir_ruler::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let querier = self.build_querier(tenant)?;
        let query = query.to_string();
        let ctx = ctx.clone();
        let samples = tokio::task::spawn_blocking(move || {
            querier.query_with_context(&query, timestamp_ms, None, Some(&ctx))
        })
        .await
        .map_err(|e| format!("remote rule query task failed: {e}"))??;
        Ok(mimir_ruler::query::QueryResult {
            samples,
            ..Default::default()
        })
    }
}

#[async_trait::async_trait]
impl RuleQueryable for RemoteRuleQueryable {
    async fn instant_query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.query(
            crate::targets_querier::current_rule_tenant(),
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let query_tenant =
            crate::targets_querier::normalize_rule_query_tenant(tenant, source_tenants);
        self.query(query_tenant, query, timestamp_ms).await
    }

    async fn instant_query_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.query_with_context(
            crate::targets_querier::current_rule_tenant(),
            ctx,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_for_tenant_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let query_tenant =
            crate::targets_querier::normalize_rule_query_tenant(tenant, source_tenants);
        self.query_with_context(query_tenant, ctx, query, timestamp_ms)
            .await
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let tenant = crate::targets_querier::current_rule_tenant();
        self.select_series_for_tenant(&tenant, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        self.select_series_for_tenant_with_context(
            &mimir_ruler::query_utils::QueryContext::default(),
            tenant,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn select_series_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let tenant = crate::targets_querier::current_rule_tenant();
        self.select_series_for_tenant_with_context(ctx, &tenant, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let querier = self.build_querier(tenant.to_string())?;
        let delegate = mimir_ruler::query_utils::remote_querier::RemoteRuleQueryable {
            querier: Arc::new(querier),
        };
        delegate
            .select_series_for_tenant_with_context(ctx, tenant, query, timestamp_ms)
            .await
    }

    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        if mimir_ruler::query_utils::remote_querier::error_status_code(err) / 100 == 4 {
            Some(mimir_ruler::query::FAILURE_REASON_CLIENT_ERROR)
        } else {
            Some(mimir_ruler::query::FAILURE_REASON_SERVER_ERROR)
        }
    }
}

struct RulerServiceHandle {
    ruler: Arc<Ruler>,
    notifier: Arc<mimir_ruler::notifier::AlertmanagerNotifier>,
    task: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl RulerServiceHandle {
    fn start_task(&self) -> tokio::task::JoinHandle<()> {
        self.ruler
            .start_evaluations(Some(Arc::new(mimir_ruler::notifier::SharedNotifier(
                Arc::clone(&self.notifier),
            ))));
        tokio::spawn(Arc::clone(&self.ruler).run_loop())
    }
}

impl Service for RulerServiceHandle {
    fn service_name(&self) -> String {
        "ruler".to_string()
    }
    fn start_async(&self, _parent: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        let ruler = Arc::clone(&self.ruler);
        Box::pin(async move {
            ruler.start();
            let lifecycle = ruler.ring_membership().and_then(|membership| {
                membership
                    .ring
                    .lifecycler
                    .clone()
                    .map(|lifecycler| (membership, lifecycler))
            });
            match lifecycle {
                Some((membership, lifecycler)) => {
                    use mimir_proto::ringpb::InstanceState;
                    use mimir_ring::ring::util::wait_instance_state;
                    let ctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
                    let ring = membership.ring.ring.as_ref();
                    let id = membership.instance_id.as_str();
                    tracing::info!("waiting until ruler is JOINING in the ring");
                    wait_instance_state(&ctx, ring, id, InstanceState::Joining)
                        .await
                        .map_err(|err| ServiceError::failure(err.to_string()))?;
                    tracing::info!("ruler is JOINING in the ring");
                    ruler
                        .sync_rules(&[], mimir_ruler::ruler::RuleSyncReason::Initial, true)
                        .await
                        .map_err(|err| {
                            ServiceError::failure(format!("unable to do initial sync: {err}"))
                        })?;
                    lifecycler
                        .change_state(InstanceState::Active)
                        .await
                        .map_err(|err| {
                            ServiceError::failure(format!(
                                "switch instance to ACTIVE in the ring: {err}"
                            ))
                        })?;
                    tracing::info!("waiting until ruler is ACTIVE in the ring");
                    wait_instance_state(&ctx, ring, id, InstanceState::Active)
                        .await
                        .map_err(|err| ServiceError::failure(err.to_string()))?;
                    tracing::info!("ruler is ACTIVE in the ring");
                }
                None => {
                    if let Err(err) = ruler
                        .sync_rules(&[], mimir_ruler::ruler::RuleSyncReason::Initial, true)
                        .await
                    {
                        tracing::warn!(%err, "unable to do initial sync");
                    }
                }
            }
            let task = self.start_task();
            *self.task.lock() = Some(task);
            Ok(())
        })
    }
    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        Box::pin(async move { Ok(()) })
    }
    fn await_running_ctx(&self, _ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.await_running()
    }
    fn stop_async(&self) {
        if let Some(task) = self.task.lock().take() {
            task.abort();
        }
        self.ruler.stop();
    }
    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        Box::pin(async move { Ok(()) })
    }
    fn await_terminated_ctx(
        &self,
        _ctx: ServiceContext,
    ) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.await_terminated()
    }
    fn failure_case(&self) -> Option<ServiceError> {
        None
    }
    fn state(&self) -> mimir_common::services::State {
        if *self.ruler.running.lock() {
            mimir_common::services::State::Running
        } else {
            mimir_common::services::State::Terminated
        }
    }
    fn add_listener(
        &self,
        _listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        mimir_common::services::ListenerHandle::noop()
    }
}

fn is_ruler_subservice(name: &str) -> bool {
    matches!(name, "ruler-lifecycler" | "ruler-ring")
}

pub(crate) fn register_modules(module: &RulerModule, modules: &Arc<ModuleStates>) {
    modules.add(MODULE_NAME, {
        let service = Arc::clone(&module.service);
        Arc::new(move || service.state())
    });
    for (name, service) in &module.extra_services {
        if is_ruler_subservice(name) {
            continue;
        }
        let service = Arc::clone(service);
        modules.add(name, Arc::new(move || service.state()));
    }
}

pub(crate) async fn start(
    module: &RulerModule,
    logger: &dyn Logger,
    _modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    for (name, service) in &module.extra_services {
        start_service(logger, name, service).await?;
        module_failure_listener(service, name.clone(), module_failed_tx.clone());
    }
    start_service(logger, MODULE_NAME, &module.service).await?;
    module_failure_listener(
        &module.service,
        MODULE_NAME.to_string(),
        module_failed_tx.clone(),
    );
    Ok(())
}

pub(crate) async fn stop(module: &RulerModule, logger: &dyn Logger) {
    stop_service(logger, MODULE_NAME, &module.service).await;
    for (name, service) in module.extra_services.iter().rev() {
        stop_service(logger, name, service).await;
    }
}

pub(crate) fn router(module: &RulerModule, serve_buildinfo: bool) -> Router {
    let mut router = Router::new();
    if let Some(ring) = &module.ring {
        let ring = Arc::clone(ring);
        let ring_post = Arc::clone(&ring);
        router = router.route(
            "/ruler/ring",
            get(move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let ring = Arc::clone(&ring);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring.ring.clone();
                    RingPageHandler::new(
                        access,
                        Duration::from_secs(60),
                        StatusPageConfig::default(),
                    )
                    .handle_get(&headers, query.as_deref())
                    .await
                }
            })
            .post(move |req: Request| {
                let ring = Arc::clone(&ring_post);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring.ring.clone();
                    RingPageHandler::new(
                        access,
                        Duration::from_secs(60),
                        StatusPageConfig::default(),
                    )
                    .handle_post(req)
                    .await
                }
            }),
        );
    }
    let normalized_prefix = normalize_http_prefix(&module.prometheus_http_prefix);
    let api = Arc::clone(&module.api);
    let api_rules = Arc::clone(&api);
    let api_alerts = Arc::clone(&api);
    router = router
        .route(
            &join_http_route(&normalized_prefix, "/api/v1/rules"),
            get(move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let api = Arc::clone(&api_rules);
                async move {
                    if let Some(rejection) = mimir_ruler::api::missing_org_id_response(&headers) {
                        return rejection;
                    }
                    let user = mimir_ruler::api::request_user(&headers).unwrap_or_default();
                    let query = mimir_ruler::api::query_map(query.as_deref());
                    api.prometheus_rules(&user, &query).await
                }
            }),
        )
        .route(
            &join_http_route(&normalized_prefix, "/api/v1/alerts"),
            get(move |headers: HeaderMap| {
                let api = Arc::clone(&api_alerts);
                async move {
                    if let Some(rejection) = mimir_ruler::api::missing_org_id_response(&headers) {
                        return rejection;
                    }
                    let user = mimir_ruler::api::request_user(&headers).unwrap_or_default();
                    api.prometheus_alerts(&user).await
                }
            }),
        );
    if serve_buildinfo {
        let cfg = Arc::clone(&module.config);
        router = router.route(
            &join_http_route(&normalized_prefix, "/api/v1/status/buildinfo"),
            get(move || {
                let cfg = Arc::clone(&cfg);
                async move { crate::http::buildinfo_response(&cfg) }
            }),
        );
    }
    if module.ruler.cfg.enable_api {
        let prefix_for_config = Arc::new(normalized_prefix.clone());
        for path in [
            join_http_route(&normalized_prefix, "/config/v1/rules"),
            join_http_route(&normalized_prefix, "/config/v1/rules/*path"),
        ] {
            let api = Arc::clone(&api);
            let prefix_for_config = Arc::clone(&prefix_for_config);
            router = router.route(
                &path,
                any(move |req: Request| {
                    let api = Arc::clone(&api);
                    let prefix_for_config = Arc::clone(&prefix_for_config);
                    async move { route_ruler_config(api, &prefix_for_config, req).await }
                }),
            );
        }
    }
    router
        .route(
            "/ruler/delete_tenant_config",
            post({
                let api = Arc::clone(&module.api);
                move |headers: HeaderMap| {
                    let api = Arc::clone(&api);
                    async move {
                        let user = mimir_ruler::api::request_user(&headers);
                        api.delete_tenant_configuration(user.as_deref()).await
                    }
                }
            }),
        )
        .route(
            "/ruler/rule_groups",
            get({
                let api = Arc::clone(&module.api);
                move || {
                    let api = Arc::clone(&api);
                    async move { api.list_all_rules().await }
                }
            }),
        )
        .route(
            "/ruler/tenants",
            get({
                let store = Arc::clone(&module.store);
                move |headers: HeaderMap| {
                    let store = Arc::clone(&store);
                    async move { handle_ruler_tenants(store, &headers).await }
                }
            }),
        )
        .route(
            "/ruler/tenant/:tenant/rule_groups",
            get({
                let store = Arc::clone(&module.store);
                move |headers: HeaderMap, AxumPath(tenant): AxumPath<String>| {
                    let store = Arc::clone(&store);
                    async move { handle_ruler_tenant_rule_groups(store, &headers, &tenant).await }
                }
            }),
        )
        // pkg/api/api.go newRoute: every ruler route is registered with gzip enabled.
        .route_layer(axum::middleware::from_fn_with_state(
            crate::server::gzip::GzipConfig {
                level: module.config.api_response_compression_level().unwrap_or(-1),
                cost_attribution_path: None,
            },
            crate::server::gzip::gzip_handler,
        ))
}

fn ruler_html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&#34;")
        .replace('\'', "&#39;")
}

fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|accept| accept.contains("application/json"))
}

fn format_ruler_time_json(now: &chrono::DateTime<chrono::FixedOffset>) -> String {
    mimir_ring::kv::memberlist::gofmt::format_rfc3339_nano(now)
}

fn format_ruler_time_html(now: &chrono::DateTime<chrono::FixedOffset>) -> String {
    use std::sync::OnceLock;
    static START: OnceLock<std::time::Instant> = OnceLock::new();
    let start = *START.get_or_init(std::time::Instant::now);
    let elapsed = start.elapsed().as_secs_f64();
    format!(
        "{} m=+{elapsed:.9}",
        mimir_ring::kv::memberlist::gofmt::format_go_time_string(now)
    )
}

fn plain_text_response(status: StatusCode, body: String) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

fn go_http_error_response(status: StatusCode, body: String) -> Response<Body> {
    let mut response = plain_text_response(status, body);
    response.headers_mut().insert(
        axum::http::header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
    response
}

fn html_response(body: String) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("text/html; charset=utf-8"),
    );
    response
}

fn json_ok_response(value: &serde_json::Value) -> Response<Body> {
    let body = serde_json::to_vec(value).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/json"),
    );
    response
}

async fn handle_ruler_tenants(store: Arc<dyn RuleStore>, headers: &HeaderMap) -> Response<Body> {
    let now = chrono::Local::now().fixed_offset();
    handle_ruler_tenants_at(store, headers, &now).await
}

async fn handle_ruler_tenants_at(
    store: Arc<dyn RuleStore>,
    headers: &HeaderMap,
    now: &chrono::DateTime<chrono::FixedOffset>,
) -> Response<Body> {
    let users = match store
        .list_all_users(Options {
            disable_cache: true,
        })
        .await
    {
        Ok(users) => users,
        Err(err) => {
            return go_http_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to list ruler users: {err}\n"),
            );
        }
    };
    if accepts_json(headers) {
        let mut obj = serde_json::Map::new();
        obj.insert(
            "now".to_string(),
            serde_json::Value::String(format_ruler_time_json(now)),
        );
        if !users.is_empty() {
            obj.insert(
                "tenants".to_string(),
                serde_json::Value::Array(
                    users.into_iter().map(serde_json::Value::String).collect(),
                ),
            );
        }
        return json_ok_response(&serde_json::Value::Object(obj));
    }
    let now_html = format_ruler_time_html(now);
    let mut out = format!(
        "<!DOCTYPE html>\n<html>\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ruler: bucket tenants</title>\n</head>\n<body>\n<h1>Ruler: bucket tenants</h1>\n<p>Current time: {}</p>\n<table border=\"1\" cellpadding=\"5\" style=\"border-collapse: collapse\">\n    <thead>\n    <tr>\n        <th>Tenant</th>\n    </tr>\n    </thead>\n    <tbody style=\"font-family: monospace;\">\n",
        ruler_html_escape(&now_html)
    );
    for tenant in &users {
        let escaped = ruler_html_escape(tenant);
        out.push_str(&format!(
            "        <tr>\n            <td><a href=\"tenant/{escaped}/rule_groups\">{escaped}</a></td>\n        </tr>\n"
        ));
    }
    out.push_str("    </tbody>\n</table>\n</body>\n</html>\n");
    html_response(out)
}

async fn handle_ruler_tenant_rule_groups(
    store: Arc<dyn RuleStore>,
    headers: &HeaderMap,
    tenant: &str,
) -> Response<Body> {
    let now = chrono::Local::now().fixed_offset();
    handle_ruler_tenant_rule_groups_at(store, headers, tenant, &now).await
}

async fn handle_ruler_tenant_rule_groups_at(
    store: Arc<dyn RuleStore>,
    headers: &HeaderMap,
    tenant: &str,
    now: &chrono::DateTime<chrono::FixedOffset>,
) -> Response<Body> {
    if tenant.is_empty() {
        return plain_text_response(StatusCode::OK, "Tenant ID can't be empty".to_string());
    }
    let groups = match store
        .list_rule_groups_for_user_and_namespace(
            tenant,
            "",
            Options {
                disable_cache: true,
            },
        )
        .await
    {
        Ok(groups) => groups,
        Err(err) => {
            return go_http_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to list user rule groups: {err}\n"),
            );
        }
    };
    if accepts_json(headers) {
        let payload = serde_json::json!({
            "now": format_ruler_time_json(now),
            "tenant": tenant,
        });
        return json_ok_response(&payload);
    }
    let now_html = format_ruler_time_html(now);
    let escaped_tenant = ruler_html_escape(tenant);
    let mut out = format!(
        "<!DOCTYPE html>\n<html xmlns=\"http://www.w3.org/1999/html\">\n<head>\n    <meta charset=\"UTF-8\">\n    <title>Ruler: bucket tenant rule groups</title>\n</head>\n<body>\n<h1>Ruler: bucket tenant rule groups</h1>\n<p>Current time: {}</p>\n<p>Showing rule groups for tenant: <strong>{escaped_tenant}</strong></p>\n<table border=\"1\" cellpadding=\"5\" style=\"border-collapse: collapse\">\n    <thead>\n    <tr>\n        <th>Namespace</th>\n        <th>Name</th>\n    </tr>\n    </thead>\n    <tbody style=\"font-family: monospace;\">\n",
        ruler_html_escape(&now_html)
    );
    for group in &groups {
        let ns = ruler_html_escape(&group.namespace);
        let name = ruler_html_escape(&group.name);
        out.push_str(&format!(
            "        <tr>\n            <td>{ns}</td>\n            <td>{name}</td>\n        </tr>\n"
        ));
    }
    out.push_str("    </tbody>\n</table>\n</body>\n</html>\n");
    html_response(out)
}

fn normalize_http_prefix(prefix: &str) -> String {
    let trimmed = prefix.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        String::new()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn join_http_route(prefix: &str, suffix: &str) -> String {
    if prefix.is_empty() {
        suffix.to_string()
    } else {
        format!("{prefix}{suffix}")
    }
}

async fn route_ruler_config(api: Arc<API>, prometheus_http_prefix: &str, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let raw_path = parts.uri.path();
    let path = if !prometheus_http_prefix.is_empty() {
        raw_path
            .strip_prefix(prometheus_http_prefix)
            .filter(|rest| rest.starts_with('/'))
            .unwrap_or(raw_path)
    } else {
        raw_path
    };
    // dskit authentication runs once a route and method matched; unmatched requests keep their
    // 404/405.
    // The 404/405 outcome never consumes the body, so it is dropped unread.
    if !mimir_ruler::api::config_route_matches(&parts.method, path) {
        drop(body);
        return mimir_ruler::api::handle_request(api, &parts.method, path, &parts.headers, "")
            .await;
    }
    if let Some(rejection) = mimir_ruler::api::missing_org_id_response(&parts.headers) {
        return rejection;
    }
    let body = axum::body::to_bytes(body, usize::MAX)
        .await
        .unwrap_or_default();
    let body = String::from_utf8_lossy(&body).into_owned();
    mimir_ruler::api::handle_request(api, &parts.method, path, &parts.headers, &body).await
}

pub(crate) struct RulerGrpc {
    pub ruler: Arc<Ruler>,
}

#[async_trait::async_trait]
impl mimir_proto::rulerpb::ruler_server::Ruler for RulerGrpc {
    async fn rules(
        &self,
        request: tonic::Request<mimir_proto::rulerpb::RulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::RulesResponse>, tonic::Status> {
        let user = mimir_common::tenant::extract_org_id_from_grpc_metadata(request.metadata())
            .unwrap_or_default();
        match self.ruler.rules(&user, &request.into_inner()).await {
            Ok(response) => Ok(tonic::Response::new(response)),
            Err(error) => Err(tonic::Status::internal(error)),
        }
    }

    async fn sync_rules(
        &self,
        request: tonic::Request<mimir_proto::rulerpb::SyncRulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::SyncRulesResponse>, tonic::Status> {
        let request = request.into_inner();
        Ok(tonic::Response::new(self.ruler.sync_rules_rpc(&request)))
    }
}

pub(crate) fn add_grpc_services(
    module: &RulerModule,
    routes: tonic::service::Routes,
) -> tonic::service::Routes {
    routes.add_service(
        mimir_proto::rulerpb::ruler_server::RulerServer::new(RulerGrpc {
            ruler: Arc::clone(&module.ruler),
        })
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX),
    )
}

#[cfg(test)]
#[path = "targets_ruler_wiring_tests.rs"]
mod wiring_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    fn cfg_from_yaml(yaml: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
        cfg
    }

    #[test]
    fn cli_only_ring_store_reaches_kv_config() {
        let cfg = cfg_from_args(&["-target=ruler", "-ruler.ring.store=consul"]);
        let kv = crate::targets::kv_store_config(&cfg, "ruler", &["ring"]).unwrap();
        assert_eq!(kv.store, "consul");
        assert_eq!(kv.prefix, "rulers/");
    }

    #[test]
    fn cli_only_ruler_storage_reaches_rule_store_config() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler-storage.backend=s3",
            "-ruler-storage.s3.bucket-name=b",
        ]);
        let sc = ruler_storage_config(&cfg).unwrap();
        assert_eq!(sc.bucket.backend_cfg.backend, "s3");
        assert_eq!(sc.bucket.backend_cfg.s3.bucket_name, "b");
        assert!(has_explicit_ruler_storage(&cfg));
    }

    #[test]
    fn ruler_with_local_query_and_writes_needs_ingester_side_modules() {
        let cfg = cfg_from_args(&["-target=ruler"]);
        assert!(ruler_needs_distributor_service(&cfg));
        assert!(ruler_needs_store_queryable(&cfg));
    }

    // Go `rulerDeps` (pkg/mimir/modules.go): DistributorService and StoreQueryable are only
    // dependencies of the ruler when it does not use a remote query-frontend / distributor.
    #[test]
    fn ruler_with_remote_query_frontend_and_distributor_skips_ingester_side_modules() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.query-frontend.address=query-frontend:9095",
            "-ruler.distributor.address=distributor:9095",
        ]);
        assert!(!ruler_needs_distributor_service(&cfg));
        assert!(!ruler_needs_store_queryable(&cfg));
    }

    #[test]
    fn ruler_with_remote_query_frontend_but_local_writes_still_needs_distributor_service() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.query-frontend.address=query-frontend:9095",
        ]);
        assert!(ruler_needs_distributor_service(&cfg));
        assert!(!ruler_needs_store_queryable(&cfg));

        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.query-frontend.address=query-frontend:9095",
            "-ruler.rule-evaluation-write-enabled=false",
        ]);
        assert!(!ruler_needs_distributor_service(&cfg));
    }

    #[test]
    fn ruler_modules_are_not_needed_for_other_targets() {
        let cfg = cfg_from_args(&["-target=querier"]);
        assert!(!ruler_needs_distributor_service(&cfg));
        assert!(!ruler_needs_store_queryable(&cfg));
    }

    #[test]
    fn ruler_limits_default_to_legacy_name_validation() {
        use mimir_ruler::manager::RulesLimits;
        let limits = RulerLimits {
            overrides: Overrides::new(mimir_config::LimitsConfig::default()),
        };
        assert_eq!(
            limits.name_validation_scheme("tenant"),
            mimir_tsdb::labels::ValidationScheme::Legacy
        );
    }

    #[tokio::test]
    async fn bucket_rule_store_lists_tenants_from_top_level_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        for (user, namespace, group) in [
            ("user-b", "ns", "g1"),
            ("user-a", "ns", "g1"),
            ("user-a", "other", "g2"),
        ] {
            let key =
                mimir_ruler::rulestore::bucketclient::get_rule_group_object_key(namespace, group);
            let path = dir.path().join("rules").join(user).join(key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"x").unwrap();
        }
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler-storage.backend=filesystem",
            &format!("-ruler-storage.filesystem.dir={}", dir.path().display()),
        ]);
        let store = rule_store(&cfg, &Registry::new()).unwrap();
        let users = store
            .list_all_users(Options {
                disable_cache: true,
            })
            .await
            .unwrap();
        assert_eq!(users, vec!["user-a".to_string(), "user-b".to_string()]);
    }

    #[test]
    fn common_storage_reaches_ruler_storage() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-common.storage.backend=s3",
            "-common.storage.s3.bucket-name=common-bucket",
            "-ruler-storage.storage-prefix=rules",
        ]);
        let sc = ruler_storage_config(&cfg).unwrap();
        assert_eq!(sc.bucket.backend_cfg.backend, "s3");
        assert_eq!(sc.bucket.backend_cfg.s3.bucket_name, "common-bucket");
        assert!(has_explicit_ruler_storage(&cfg));
    }

    #[test]
    fn empty_ruler_storage_is_not_explicit() {
        assert!(!has_explicit_ruler_storage(&cfg_from_yaml(
            "ruler_storage: {}\n"
        )));
        assert!(!has_explicit_ruler_storage(&cfg_from_args(&[
            "-target=all"
        ])));
        assert!(has_explicit_ruler_storage(&cfg_from_args(&[
            "-target=all",
            "-ruler-storage.backend=local",
            "-ruler-storage.local.directory=/rules",
        ])));
    }

    #[test]
    fn distributor_grpc_flags_and_defaults() {
        let rc = ruler_config(&MimirConfig::default(), 9095).unwrap();
        assert_eq!(
            rc.distributor.grpc_client_config.max_send_msg_size,
            100 << 20
        );
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.distributor.address=distributor:9095",
            "-ruler.distributor.grpc-client-config.grpc-max-send-msg-size=1024",
            "-ruler.distributor.grpc-client-config.grpc-compression=snappy",
            "-ruler.distributor.grpc-client-config.tls-enabled=true",
            "-ruler.distributor.grpc-client-config.cluster-validation.label=cluster-a",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.distributor.address, "distributor:9095");
        let g = &rc.distributor.grpc_client_config;
        assert_eq!(g.max_send_msg_size, 1024);
        assert_eq!(g.grpc_compression, "snappy");
        assert!(g.tls_enabled);
        assert_eq!(g.cluster_validation_label, "cluster-a");
    }

    #[test]
    fn query_frontend_and_ruler_client_grpc_flags() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.query-frontend.grpc-client-config.tls-enabled=true",
            "-ruler.query-frontend.grpc-client-config.cluster-validation.label=qf-cluster",
            "-ruler.query-frontend.grpc-client-config.grpc-max-recv-msg-size=2048",
            "-ruler.client.tls-enabled=true",
            "-ruler.client.cluster-validation.label=ruler-cluster",
            "-ruler.client.grpc-compression=gzip",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        let qf = &rc.query_frontend.grpc_client_config;
        assert!(qf.tls_enabled);
        assert_eq!(qf.cluster_validation_label, "qf-cluster");
        assert_eq!(qf.max_recv_msg_size, 2048);
        assert!(rc.ruler_client.tls_enabled);
        assert_eq!(rc.ruler_client.cluster_validation_label, "ruler-cluster");
        assert_eq!(rc.ruler_client.grpc_compression, "gzip");
    }

    #[test]
    fn ruler_client_pool_uses_ruler_client_config() {
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.client.tls-enabled=true",
            "-ruler.client.grpc-max-recv-msg-size=4096",
            "-ruler.client.grpc-compression=gzip",
            "-ruler.client.cluster-validation.label=ruler-cluster",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert!(rc.ruler_client.tls_enabled);
        assert_eq!(rc.ruler_client.max_recv_msg_size, 4096);
        assert_eq!(rc.ruler_client.grpc_compression, "gzip");
        assert_eq!(rc.ruler_client.cluster_validation_label, "ruler-cluster");

        let configured = ruler_client_pool(&rc, None);
        assert!(configured.grpc_config().tls_enabled);
        assert_eq!(configured.grpc_config().max_recv_msg_size, 4096);
        assert_eq!(configured.grpc_config().grpc_compression, "gzip");
        assert_eq!(
            configured.grpc_config().cluster_validation_label,
            "ruler-cluster"
        );
        assert!(configured.endpoint("ruler-1:9095").unwrap().tls_enabled());

        let defaults =
            ruler_client_pool(&ruler_config(&MimirConfig::default(), 9095).unwrap(), None);
        assert!(!defaults.endpoint("ruler-1:9095").unwrap().tls_enabled());
    }

    struct SizedRulerService {
        response_bytes: usize,
        synced: Arc<parking_lot::Mutex<Vec<usize>>>,
    }

    #[tonic::async_trait]
    impl mimir_proto::rulerpb::ruler_server::Ruler for SizedRulerService {
        async fn rules(
            &self,
            _request: tonic::Request<mimir_proto::rulerpb::RulesRequest>,
        ) -> Result<tonic::Response<mimir_proto::rulerpb::RulesResponse>, tonic::Status> {
            Ok(tonic::Response::new(mimir_proto::rulerpb::RulesResponse {
                groups: vec![mimir_proto::rulerpb::GroupStateDesc {
                    group: Some(RuleGroupDesc {
                        name: "g".repeat(self.response_bytes),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                warnings: Vec::new(),
            }))
        }

        async fn sync_rules(
            &self,
            request: tonic::Request<mimir_proto::rulerpb::SyncRulesRequest>,
        ) -> Result<tonic::Response<mimir_proto::rulerpb::SyncRulesResponse>, tonic::Status>
        {
            self.synced.lock().push(request.into_inner().user_ids.len());
            Ok(tonic::Response::new(
                mimir_proto::rulerpb::SyncRulesResponse::default(),
            ))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn installed_ruler_client_pool_enforces_configured_message_limits() {
        use mimir_proto::rulerpb::ruler_server::RulerServer;
        use mimir_ruler::ruler::{GrpcRulerClientPool, RulerClientPool};
        use mimir_ruler::test_support::{MemoryRuleStore, ScriptedQueryable, TestLimits};

        let synced = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        let service = SizedRulerService {
            response_bytes: 8192,
            synced: Arc::clone(&synced),
        };
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(RulerServer::new(service))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.client.grpc-max-recv-msg-size=2048",
            "-ruler.client.grpc-max-send-msg-size=2048",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        let limits = Arc::new(TestLimits::new());
        let manager = Arc::new(DefaultMultiTenantManager::new(
            rc.clone(),
            limits.clone(),
            Arc::new(ScriptedQueryable::new(Vec::new())),
            None,
            Arc::new(mimir_ruler::query::NoopRuleQueryStats),
            None,
        ));
        let ruler = Ruler::new(
            rc.clone(),
            manager,
            Arc::new(MemoryRuleStore::new()),
            limits,
        );
        ruler.set_client_pool(Arc::new(GrpcRulerClientPool::default()));
        install_ruler_client_pool(&ruler, &rc);
        let installed = ruler.client_pool().expect("a pool is installed");

        installed
            .sync_rules(&addr, vec!["tenant-1".into()])
            .await
            .unwrap();
        assert_eq!(*synced.lock(), vec![1]);

        let users: Vec<String> = (0..600).map(|i| format!("tenant-{i:05}")).collect();
        assert!(
            installed.sync_rules(&addr, users.clone()).await.is_err(),
            "send limit"
        );
        assert_eq!(
            synced.lock().len(),
            1,
            "the oversized request never reached the server"
        );
        let err = installed
            .rules(
                &addr,
                "tenant-1",
                mimir_proto::rulerpb::RulesRequest::default(),
            )
            .await
            .expect_err("recv limit");
        assert!(!err.is_empty());

        let unconfigured = GrpcRulerClientPool::default();
        unconfigured.sync_rules(&addr, users).await.unwrap();
        unconfigured
            .rules(
                &addr,
                "tenant-1",
                mimir_proto::rulerpb::RulesRequest::default(),
            )
            .await
            .unwrap();
        server.abort();
    }

    #[test]
    fn ring_interface_names_and_ipv6() {
        let cfg = cfg_from_yaml(
            "ruler:\n  ring:\n    instance_interface_names: [eth9]\n    instance_enable_ipv6: true\n",
        );
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.ring.instance_interface_names, vec!["eth9".to_string()]);
        assert!(rc.ring.instance_enable_ipv6);
    }

    #[test]
    fn deprecated_alertmanager_url_is_default_for_tenants() {
        use mimir_config::limits::RulerAlertmanagerClientConfig as C;
        let c =
            alertmanager_client_config_with_deprecated(C::default(), "http://am.example.com", None);
        assert_eq!(c.alertmanager_url, "http://am.example.com");
        let mut tenant = C::default();
        tenant.alertmanager_url = "http://tenant-am.example.com".into();
        let c = alertmanager_client_config_with_deprecated(tenant, "http://am.example.com", None);
        assert_eq!(c.alertmanager_url, "http://tenant-am.example.com");
        let mut dep = C::default();
        dep.basic_auth_username = "user".into();
        let c = alertmanager_client_config_with_deprecated(
            C::default(),
            "http://am.example.com",
            Some(&dep),
        );
        assert_eq!(c.notifier.basic_auth.username, "user");
    }

    #[test]
    fn unset_deprecated_alertmanager_client_keeps_tenant_tls_enabled() {
        use mimir_config::limits::RulerAlertmanagerClientConfig as C;
        let cfg = cfg_from_yaml("ruler:\n  alertmanager_url: http://am.example.com\n");
        let dep = deprecated_notifier_config(&cfg).unwrap();
        assert!(
            dep.is_none(),
            "unset deprecated block must not override tenants: {dep:?}"
        );
        assert!(C::default().tls_enabled);
        let c = alertmanager_client_config_with_deprecated(
            C::default(),
            "http://am.example.com",
            dep.as_ref(),
        );
        assert!(c.notifier.tls_enabled);
    }

    #[test]
    fn explicit_deprecated_alertmanager_client_tls_enabled_is_honored() {
        use mimir_config::limits::RulerAlertmanagerClientConfig as C;
        let cfg = cfg_from_yaml("ruler:\n  alertmanager_client:\n    tls_enabled: true\n");
        let dep = deprecated_notifier_config(&cfg).unwrap();
        let dep = dep.expect("explicit tls_enabled: true differs from the Go default notifier");
        assert!(dep.tls_enabled);
        let c = alertmanager_client_config_with_deprecated(C::default(), "", Some(&dep));
        assert!(c.notifier.tls_enabled);

        let cfg = cfg_from_yaml("ruler:\n  alertmanager_client:\n    basic_auth_username: user\n");
        let dep = deprecated_notifier_config(&cfg)
            .unwrap()
            .expect("non-default block");
        assert!(!dep.tls_enabled);
        let c = alertmanager_client_config_with_deprecated(C::default(), "", Some(&dep));
        assert_eq!(c.notifier.basic_auth.username, "user");
        assert!(!c.notifier.tls_enabled);
    }

    #[test]
    fn max_uncompressed_payload_size_matches_go() {
        assert_eq!(max_uncompressed_payload_size(1000, "").unwrap(), 1000);
        assert_eq!(max_uncompressed_payload_size(0, "gzip").unwrap(), 0);
        assert!(max_uncompressed_payload_size(1000, "zstd").is_err());
        let n = max_uncompressed_payload_size(100_000, "gzip").unwrap();
        assert!(compressed_payload_size_upper_bound(n).unwrap() <= 100_000);
        assert!(compressed_payload_size_upper_bound(n + 1).unwrap() > 100_000);
    }

    #[test]
    fn ruler_tenant_federation_requires_global_federation() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let cfg = cfg_from_args(&[
            "-target=ruler",
            "-ruler.tenant-federation.enabled=true",
            "-ruler-storage.backend=local",
            "-ruler-storage.local.directory=/tmp/rules-tenant-a",
        ]);
        let registry = Registry::new();
        let err = rt
            .block_on(init(
                &cfg,
                Overrides::new(Default::default()),
                None,
                None,
                None,
                None,
                None,
                None,
                Arc::new(NopTestLogger),
                &registry,
                9095,
            ))
            .err()
            .expect("must fail");
        assert!(
            err.to_string()
                .contains("requires -tenant-federation.enabled=true"),
            "{err}"
        );
    }

    #[test]
    fn ruler_config_uses_upstream_flag_names_and_defaults() {
        let rc = ruler_config(&MimirConfig::default(), 9095).unwrap();
        assert_eq!(rc.ring.heartbeat_period, Duration::from_secs(15));
        assert_eq!(rc.ring.replication_factor, 1);
        assert_eq!(rc.query_frontend.max_retries_rate, 170.0);
        assert_eq!(
            rc.independent_rule_evaluation_concurrency_min_duration_percentage,
            50.0
        );

        let cfg = cfg_from_args(&[
            "-ruler.external.url=http://ruler.example/",
            "-ruler.query-stats-enabled=true",
            "-ruler.for-outage-tolerance=2h",
            "-ruler.query-frontend.max-retries-rate=0.5",
            "-ruler.independent-rule-evaluation-concurrency-min-duration-percentage=12.5",
            "-ruler.rule-evaluation-write-enabled=false",
        ]);
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.external_url, "http://ruler.example/");
        assert!(rc.enable_query_stats);
        assert_eq!(rc.outage_tolerance, Duration::from_secs(7200));
        assert_eq!(rc.query_frontend.max_retries_rate, 0.5);
        assert_eq!(
            rc.independent_rule_evaluation_concurrency_min_duration_percentage,
            12.5
        );
        assert!(!rc.rule_evaluation_write_enabled);

        let cfg = cfg_from_yaml(
            "ruler:\n  for_outage_tolerance: 3h\n  query_stats_enabled: true\n  query_frontend:\n    max_retries_rate: 1.5\n",
        );
        let rc = ruler_config(&cfg, 9095).unwrap();
        assert_eq!(rc.outage_tolerance, Duration::from_secs(3 * 3600));
        assert!(rc.enable_query_stats);
        assert_eq!(rc.query_frontend.max_retries_rate, 1.5);
    }

    #[test]
    fn ruler_ring_is_not_a_top_level_service() {
        assert!(is_ruler_subservice("ruler-ring"));
        assert!(is_ruler_subservice("ruler-lifecycler"));
        assert!(!is_ruler_subservice("store-queryable"));
    }

    fn parse_grpc_timeout(raw: &str) -> Duration {
        let (digits, unit) = raw.split_at(raw.len() - 1);
        let n: u64 = digits.parse().expect("valid grpc-timeout integer");
        match unit {
            "H" => Duration::from_secs(n * 3600),
            "M" => Duration::from_secs(n * 60),
            "S" => Duration::from_secs(n),
            "m" => Duration::from_millis(n),
            "u" => Duration::from_micros(n),
            "n" => Duration::from_nanos(n),
            other => panic!("unexpected grpc-timeout unit {other:?} in {raw:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_sends_rule_detail_headers_content_length_and_grpc_timeout_over_httpgrpc() {
        use mimir_proto::httpgrpcpb::http_server::{Http, HttpServer};
        use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpRequest, HttpResponse};
        use mimir_proto::prost::Message as _;

        #[derive(Clone, Debug)]
        struct CapturedCall {
            url: String,
            headers: BTreeMap<String, String>,
            body_len: usize,
            grpc_timeout: Option<String>,
        }

        type CapturedHttpGrpc = Arc<parking_lot::Mutex<Vec<CapturedCall>>>;

        #[derive(Clone, Default)]
        struct CaptureHttpGrpc {
            captured: CapturedHttpGrpc,
        }

        #[tonic::async_trait]
        impl Http for CaptureHttpGrpc {
            async fn handle(
                &self,
                request: tonic::Request<HttpRequest>,
            ) -> Result<tonic::Response<HttpResponse>, tonic::Status> {
                let grpc_timeout = request
                    .metadata()
                    .get("grpc-timeout")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let inner = request.into_inner();
                let url = inner.url.clone();
                let body_len = inner.body.len();
                let headers: BTreeMap<String, String> = inner
                    .headers
                    .into_iter()
                    .filter_map(|h| h.values.into_iter().next().map(|v| (h.key, v)))
                    .collect();
                self.captured.lock().push(CapturedCall {
                    url: url.clone(),
                    headers,
                    body_len,
                    grpc_timeout,
                });
                if url.ends_with("/api/v1/read") {
                    let read_resp = mimir_ruler::query_utils::remote_querier::prompb::ReadResponse {
                        results: vec![mimir_ruler::query_utils::remote_querier::prompb::QueryResult::default()],
                    };
                    let compressed = snap::raw::Encoder::new()
                        .compress_vec(&read_resp.encode_to_vec())
                        .unwrap();
                    return Ok(tonic::Response::new(HttpResponse {
                        code: 200,
                        headers: vec![HttpGrpcHeader {
                            key: "Content-Type".to_string(),
                            values: vec!["application/x-protobuf".to_string()],
                        }],
                        body: compressed.into(),
                    }));
                }
                Ok(tonic::Response::new(HttpResponse {
                    code: 200,
                    headers: vec![HttpGrpcHeader {
                        key: "Content-Type".to_string(),
                        values: vec!["application/json".to_string()],
                    }],
                    body: br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"1"]}]}}"#
                        .to_vec()
                        .into(),
                }))
            }
        }

        let capture = CaptureHttpGrpc::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn({
            let capture = capture.clone();
            async move {
                let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
                let _ = tonic::transport::Server::builder()
                    .add_service(HttpServer::new(capture))
                    .serve_with_incoming(incoming)
                    .await;
            }
        });

        // Distinct non-default querier timeout (37s vs default 120s) to verify grpc-timeout propagation.
        let cfg_37s = cfg_from_yaml(
            "querier:
  timeout: 37s
",
        );
        let qf_enabled = QueryFrontendConfig {
            address: addr.to_string(),
            query_result_response_format: "json".to_string(),
            enable_rule_detail_headers: true,
            ..Default::default()
        };
        let queryable = RemoteRuleQueryable::new(&cfg_37s, &qf_enabled).unwrap();

        // 1. Instant query with UTF-8 rule name, UTF-8 group name, and escaped UTF-8 namespace.
        let utf8_ctx = mimir_ruler::query_utils::QueryContext::default()
            .with_rule_group(mimir_ruler::query_utils::RuleGroupOrigin {
                file: "/rules/tenant-a/%E5%90%8D%E5%89%8D%E7%A9%BA%E9%96%93".to_string(),
                name: "グループ-β".to_string(),
            })
            .with_rule_detail(mimir_ruler::query_utils::RuleDetail::new(
                "日本語ルール",
                "alerting",
            ));
        let res = queryable
            .instant_query_for_tenant_with_context(
                &utf8_ctx,
                "tenant-a",
                &[],
                "up",
                1_700_000_000_000,
            )
            .await
            .unwrap();
        assert_eq!(res.samples.len(), 1);

        // 2. Instant query with overlength UTF-8 rule name (must truncate cleanly to 127 bytes).
        let overlong_name = format!("a{}", "ü".repeat(200));
        let expected_truncated = format!("a{}", "ü".repeat(63));
        assert_eq!(expected_truncated.len(), 127);
        let overlong_ctx = mimir_ruler::query_utils::QueryContext::default().with_rule_detail(
            mimir_ruler::query_utils::RuleDetail::new(overlong_name, "recording"),
        );
        queryable
            .instant_query_for_tenant_with_context(
                &overlong_ctx,
                "tenant-a",
                &[],
                "up",
                1_700_000_000_000,
            )
            .await
            .unwrap();

        // 3. Remote read (/api/v1/read) with rule-detail headers ENABLED: must NOT send inner Content-Length.
        let querier_enabled = queryable.build_querier("tenant-a".to_string()).unwrap();
        let read_ctx_enabled = utf8_ctx.clone();
        tokio::task::spawn_blocking(move || {
            querier_enabled
                .read_with_context(
                    &mimir_ruler::query_utils::remote_querier::prompb::Query::default(),
                    false,
                    None,
                    Some(&read_ctx_enabled),
                )
                .unwrap()
        })
        .await
        .unwrap();

        // 4. Remote read (/api/v1/read) with rule-detail headers DISABLED: must NOT send rule headers or Content-Length.
        let qf_disabled = QueryFrontendConfig {
            address: addr.to_string(),
            query_result_response_format: "json".to_string(),
            enable_rule_detail_headers: false,
            ..Default::default()
        };
        let queryable_disabled = RemoteRuleQueryable::new(&cfg_37s, &qf_disabled).unwrap();
        let querier_disabled = queryable_disabled
            .build_querier("tenant-a".to_string())
            .unwrap();
        let read_ctx_disabled = utf8_ctx.clone();
        tokio::task::spawn_blocking(move || {
            querier_disabled
                .read_with_context(
                    &mimir_ruler::query_utils::remote_querier::prompb::Query::default(),
                    false,
                    None,
                    Some(&read_ctx_disabled),
                )
                .unwrap()
        })
        .await
        .unwrap();

        let calls = capture.captured.lock();
        assert_eq!(calls.len(), 4);

        // Verify call 0: UTF-8 instant query headers, exact Content-Length, and 37s grpc-timeout budget.
        let c0 = &calls[0];
        assert!(
            c0.url.ends_with("/api/v1/query"),
            "unexpected url {}",
            c0.url
        );
        assert_eq!(
            c0.headers.get("X-Rule-Source").map(String::as_str),
            Some("mimir-ruler")
        );
        assert_eq!(
            c0.headers.get("X-Rule-Namespace").map(String::as_str),
            Some("名前空間")
        );
        assert_eq!(
            c0.headers.get("X-Rule-Group").map(String::as_str),
            Some("グループ-β")
        );
        assert_eq!(
            c0.headers.get("X-Rule-Name").map(String::as_str),
            Some("日本語ルール")
        );
        assert_eq!(
            c0.headers.get("X-Rule-Type").map(String::as_str),
            Some("alerting")
        );
        assert_eq!(
            c0.headers.get("Content-Length").map(String::as_str),
            Some(c0.body_len.to_string().as_str()),
            "inner Content-Length must equal exact form body length"
        );
        let timeout_dur = parse_grpc_timeout(
            c0.grpc_timeout
                .as_deref()
                .expect("expected grpc-timeout metadata header"),
        );
        assert!(
            timeout_dur >= Duration::from_secs(34) && timeout_dur <= Duration::from_secs(38),
            "expected grpc-timeout close to configured 37s budget, got {timeout_dur:?} ({:?})",
            c0.grpc_timeout
        );

        // Verify call 1: overlength UTF-8 rule name truncated cleanly.
        let c1 = &calls[1];
        assert_eq!(
            c1.headers.get("X-Rule-Name").map(String::as_str),
            Some(expected_truncated.as_str())
        );
        assert_eq!(
            c1.headers.get("Content-Length").map(String::as_str),
            Some(c1.body_len.to_string().as_str())
        );

        // Verify call 2: /api/v1/read enabled — NO inner Content-Length, UTF-8 rule headers present.
        let c2 = &calls[2];
        assert!(
            c2.url.ends_with("/api/v1/read"),
            "unexpected url {}",
            c2.url
        );
        assert!(
            !c2.headers.contains_key("Content-Length"),
            "remote read must not include explicit inner Content-Length header: {:?}",
            c2.headers
        );
        assert_eq!(
            c2.headers.get("X-Rule-Name").map(String::as_str),
            Some("日本語ルール")
        );
        assert_eq!(
            c2.headers.get("X-Rule-Namespace").map(String::as_str),
            Some("名前空間")
        );
        assert_eq!(
            c2.headers.get("X-Rule-Group").map(String::as_str),
            Some("グループ-β")
        );
        assert_eq!(
            c2.headers.get("X-Rule-Source").map(String::as_str),
            Some("mimir-ruler")
        );
        assert_eq!(
            c2.headers.get("X-Rule-Type").map(String::as_str),
            Some("alerting")
        );

        // Verify call 3: /api/v1/read disabled — NO inner Content-Length, NO rule headers.
        let c3 = &calls[3];
        assert!(
            c3.url.ends_with("/api/v1/read"),
            "unexpected url {}",
            c3.url
        );
        assert!(!c3.headers.contains_key("Content-Length"));
        for forbidden in [
            "X-Rule-Name",
            "X-Rule-Type",
            "X-Rule-Source",
            "X-Rule-Namespace",
            "X-Rule-Group",
        ] {
            assert!(
                !c3.headers.contains_key(forbidden),
                "disabled rule-detail headers must omit {forbidden}: {:?}",
                c3.headers
            );
        }

        srv.abort();
    }

    type Captured = Arc<parking_lot::Mutex<Vec<(String, String, String)>>>;

    fn frontend_router(captured: Captured) -> Router {
        Router::new().route(
            "/prometheus/api/v1/query",
            post(move |headers: HeaderMap, body: String| {
                let captured = Arc::clone(&captured);
                async move {
                    let org = headers
                        .get("x-scope-orgid")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let accept = headers
                        .get("accept")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    captured.lock().push((org, accept, body));
                    let mut resp = Response::new(Body::from(
                        r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","job":"a"},"value":[1700000000,"1"]}]}}"#,
                    ));
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        "application/json".parse().unwrap(),
                    );
                    resp
                }
            }),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_remote_querier_over_http() {
        let captured: Captured = Default::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = frontend_router(Arc::clone(&captured));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let qf = QueryFrontendConfig {
            address: format!("http://{addr}/prometheus"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();
        let result = q
            .query("tenant-a".to_string(), "up", 1_700_000_000_000)
            .await
            .unwrap();
        assert_eq!(result.samples.len(), 1);
        assert_eq!(result.samples[0].value, 1.0);
        let captured = captured.lock().clone();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, "tenant-a");
        assert_eq!(captured[0].1, "application/json");
        assert!(
            captured[0].2.starts_with("query=up&time="),
            "{}",
            captured[0].2
        );

        assert_eq!(
            q.query(String::new(), "up", 0).await.unwrap_err(),
            "no org id"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_remote_querier_over_httpgrpc() {
        let captured: Captured = Default::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = mimir_proto::httpgrpcpb::http_server::HttpServer::new(
            crate::grpc::HttpGrpcBridge::new(frontend_router(Arc::clone(&captured))),
        );
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap()
        });

        let qf = QueryFrontendConfig {
            address: format!("dns:///{addr}"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();
        let result = q
            .query("tenant-b".to_string(), "up", 1_700_000_000_000)
            .await
            .unwrap();
        assert_eq!(result.samples.len(), 1);
        let captured = captured.lock().clone();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].0, "tenant-b");
    }

    // Regression test for Finding #2 (remote): RemoteRuleQueryable normalizes source_tenants and restores ALERTS_FOR_STATE.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn remote_rule_queryable_source_tenants_and_select_series_for_tenant() {
        use prost::Message as _;

        let captured_query_orgs = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let captured_read_orgs = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
        let q_orgs = Arc::clone(&captured_query_orgs);
        let r_orgs = Arc::clone(&captured_read_orgs);

        let app = Router::new()
            .route(
                "/prometheus/api/v1/query",
                post(move |headers: HeaderMap| {
                    let q_orgs = Arc::clone(&q_orgs);
                    async move {
                        let org = headers
                            .get("X-Scope-OrgID")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        q_orgs.lock().push(org);
                        let body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","__tenant_id__":"tenant-a"},"value":[1700000000,"1"]}]}}"#;
                        axum::http::Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "application/json")
                            .body(Body::from(body))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/prometheus/api/v1/read",
                post(move |headers: HeaderMap| {
                    let r_orgs = Arc::clone(&r_orgs);
                    async move {
                        let org = headers
                            .get("X-Scope-OrgID")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        r_orgs.lock().push(org);
                        let resp = mimir_ruler::query_utils::remote_querier::prompb::ReadResponse {
                            results: vec![mimir_ruler::query_utils::remote_querier::prompb::QueryResult {
                                timeseries: vec![mimir_ruler::query_utils::remote_querier::prompb::TimeSeries {
                                    labels: vec![
                                        mimir_ruler::query_utils::remote_querier::prompb::Label {
                                            name: "__name__".to_string(),
                                            value: "ALERTS_FOR_STATE".to_string(),
                                        },
                                        mimir_ruler::query_utils::remote_querier::prompb::Label {
                                            name: "alertname".to_string(),
                                            value: "HighLoad".to_string(),
                                        },
                                    ],
                                    samples: vec![mimir_ruler::query_utils::remote_querier::prompb::Sample {
                                        value: 1_699_999_940.0,
                                        timestamp: 1_699_999_990_000,
                                    }],
                                }],
                            }],
                        };
                        let compressed = snap::raw::Encoder::new()
                            .compress_vec(&resp.encode_to_vec())
                            .unwrap();
                        axum::http::Response::builder()
                            .status(StatusCode::OK)
                            .header("Content-Type", "application/x-protobuf")
                            .header("Content-Encoding", "snappy")
                            .body(Body::from(compressed))
                            .unwrap()
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let qf = QueryFrontendConfig {
            address: format!("http://{addr}/prometheus"),
            query_result_response_format: "json".to_string(),
            ..Default::default()
        };
        let q = RemoteRuleQueryable::new(&MimirConfig::default(), &qf).unwrap();

        let eval = q
            .instant_query_for_tenant(
                "owner",
                &[
                    "tenant-b".to_string(),
                    "tenant-a".to_string(),
                    "tenant-a".to_string(),
                ],
                "up",
                1_700_000_000_000,
            )
            .await
            .unwrap();
        assert_eq!(eval.samples.len(), 1);
        assert_eq!(
            *captured_query_orgs.lock(),
            vec!["tenant-a|tenant-b".to_string()]
        );

        let restored = q
            .select_series_for_tenant(
                "owner",
                r#"ALERTS_FOR_STATE{alertname="HighLoad"}[5m]"#,
                1_700_000_000_000,
            )
            .await
            .unwrap();
        assert_eq!(restored.len(), 1);
        assert_eq!(restored[0].labels.get("alertname"), "HighLoad");
        assert_eq!(
            restored[0].samples,
            vec![(1_699_999_990_000, 1_699_999_940.0)]
        );
        assert_eq!(*captured_read_orgs.lock(), vec!["owner".to_string()]);

        srv.abort();
    }

    // Regression test for Finding #7: Axum 0.7 :tenant route and configured prometheus_http_prefix.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_router_respects_prometheus_http_prefix_and_tenant_rule_groups_route() {
        use tower::ServiceExt as _;

        let dir = tempfile::tempdir().unwrap();
        let storage_dir = dir.path().join("storage");
        let rule_dir = dir.path().join("mapped");
        std::fs::create_dir_all(&storage_dir).unwrap();
        let cfg = cfg_from_yaml(&format!(
            "api:
  prometheus_http_prefix: /prom
ruler:
  enable_api: true
  rule_path: {}
  ring:
    instance_id: \"\"
    instance_addr: \"\"
    kvstore:
      store: inmemory
ruler_storage:
  backend: filesystem
  filesystem:
    dir: {}
",
            rule_dir.display(),
            storage_dir.display()
        ));
        let overrides = Overrides::new(mimir_config::LimitsConfig::default());
        let registry = Registry::new();
        let logger: Arc<dyn Logger> = Arc::new(NopTestLogger);

        let dummy_queryable: Arc<dyn mimir_storage::lazyquery::Queryable> = Arc::new(
            mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::new(
                EmptyTestQueryable,
            )),
        );
        let classic = Arc::new(mimir_promql::engine::Engine::new(
            mimir_promql::engine::EngineOpts {
                enable_experimental_functions: true,
                enable_binop_fill_modifiers: true,
                ..mimir_promql::engine::EngineOpts::default()
            },
        ));
        let streaming = Arc::new(
            mimir_streamingpromql::Engine::new(
                mimir_streamingpromql::EngineOptions::default(),
                mimir_streamingpromql::QueryLimits::default(),
            )
            .unwrap(),
        );
        let module = init(
            &cfg,
            overrides,
            None,
            None,
            None,
            Some(dummy_queryable),
            Some(classic),
            Some(streaming),
            logger,
            &registry,
            9095,
        )
        .await
        .unwrap()
        .unwrap();

        module.ruler.start();
        let group_yaml = "name: grp1
rules:
  - record: job:up:sum
    expr: sum(up)
";
        let app = router(&module, true);

        // Create rule group under configured /prom prefix.
        let create_req = Request::builder()
            .method("POST")
            .uri("/prom/config/v1/rules/ns1")
            .header("X-Scope-OrgID", "tenant-a")
            .body(Body::from(group_yaml))
            .unwrap();
        let create_resp = app.clone().oneshot(create_req).await.unwrap();
        assert_eq!(create_resp.status(), StatusCode::ACCEPTED);

        // /prom/api/v1/rules, /prom/api/v1/alerts, /prom/api/v1/status/buildinfo, /prom/config/v1/rules all resolve.
        for (uri, org) in [
            ("/prom/api/v1/rules", Some("tenant-a")),
            ("/prom/api/v1/alerts", Some("tenant-a")),
            ("/prom/api/v1/status/buildinfo", None),
            ("/prom/config/v1/rules", Some("tenant-a")),
        ] {
            let mut req = Request::builder().method("GET").uri(uri);
            if let Some(o) = org {
                req = req.header("X-Scope-OrgID", o);
            }
            let resp = app
                .clone()
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "uri={uri}");
        }

        // Old hardcoded /prometheus prefix must NOT be registered when /prom is configured.
        let old_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/prometheus/api/v1/rules")
                    .header("X-Scope-OrgID", "tenant-a")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(old_resp.status(), StatusCode::NOT_FOUND);

        // Axum 0.7 :tenant path parameter must match /ruler/tenant/tenant-a/rule_groups (not 404).
        let tenant_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenant/tenant-a/rule_groups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tenant_resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(tenant_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("grp1"), "expected grp1 in response: {text}");
    }

    struct NopTestLogger;
    impl Logger for NopTestLogger {
        fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
    }

    struct EmptyTestQueryable;
    struct EmptyTestQuerier;
    impl mimir_storage::lazyquery::Queryable for EmptyTestQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
        {
            Ok(Box::new(EmptyTestQuerier))
        }
    }
    impl mimir_storage::lazyquery::Querier for EmptyTestQuerier {
        fn select(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _sort: bool,
            _hints: Option<&mimir_storage::lazyquery::SelectHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Box<dyn mimir_storage::series::SeriesSet> {
            Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _name: &str,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn label_names(
            &self,
            _ctx: &mimir_storage::lazyquery::Context,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ruler_buildinfo_reflects_loaded_config_and_admin_pages_render_html_and_json() {
        use tower::ServiceExt as _;

        let dir = tempfile::tempdir().unwrap();
        let storage_dir = dir.path().join("storage");
        let rule_dir = dir.path().join("mapped");
        std::fs::create_dir_all(&storage_dir).unwrap();
        let cfg = cfg_from_yaml(&format!(
            "tenant_federation:
  enabled: true
ruler:
  enable_api: true
  rule_path: {}
  tenant_federation:
    enabled: true
  ring:
    instance_id: \"\"
    instance_addr: \"\"
    kvstore:
      store: inmemory
ruler_storage:
  backend: filesystem
  filesystem:
    dir: {}
",
            rule_dir.display(),
            storage_dir.display()
        ));
        let overrides = Overrides::new(mimir_config::LimitsConfig::default());
        let registry = Registry::new();
        let logger: Arc<dyn Logger> = Arc::new(NopTestLogger);
        let dummy_queryable: Arc<dyn mimir_storage::lazyquery::Queryable> = Arc::new(
            mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::new(
                EmptyTestQueryable,
            )),
        );
        let classic = Arc::new(mimir_promql::engine::Engine::new(
            mimir_promql::engine::EngineOpts {
                enable_experimental_functions: true,
                enable_binop_fill_modifiers: true,
                ..mimir_promql::engine::EngineOpts::default()
            },
        ));
        let streaming = Arc::new(
            mimir_streamingpromql::Engine::new(
                mimir_streamingpromql::EngineOptions::default(),
                mimir_streamingpromql::QueryLimits::default(),
            )
            .unwrap(),
        );
        let module = init(
            &cfg,
            overrides,
            None,
            None,
            None,
            Some(dummy_queryable),
            Some(classic),
            Some(streaming),
            logger,
            &registry,
            9095,
        )
        .await
        .unwrap()
        .unwrap();
        module.ruler.start();
        let app = router(&module, true);

        // Item 4: /prometheus/api/v1/status/buildinfo must reflect live config (federated_rules="true").
        let bi_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/prometheus/api/v1/status/buildinfo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bi_resp.status(), StatusCode::OK);
        let bi_bytes = axum::body::to_bytes(bi_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let bi_json: serde_json::Value = serde_json::from_slice(&bi_bytes).unwrap();
        assert_eq!(
            bi_json["data"]["features"]["federated_rules"].as_str(),
            Some("true"),
            "buildinfo must reflect loaded config: {bi_json}"
        );

        // Create a rule group so /ruler/tenants and /ruler/tenant/tenant-a/rule_groups have data.
        let create_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/prometheus/config/v1/rules/ns-a")
                    .header("X-Scope-OrgID", "tenant-a")
                    .body(Body::from(
                        "name: grp-a
rules:
  - record: foo
    expr: vector(1)
",
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::ACCEPTED);

        // Item 5: GET /ruler/tenants HTML
        let tenants_html = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenants")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tenants_html.status(), StatusCode::OK);
        assert_eq!(
            tenants_html
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );
        let html_body = String::from_utf8(
            axum::body::to_bytes(tenants_html.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(html_body.contains("<title>Ruler: bucket tenants</title>"));
        assert!(html_body.contains("tenant/tenant-a/rule_groups"));

        // Item 5: GET /ruler/tenants JSON
        let tenants_json_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenants")
                    .header("Accept", "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tenants_json_resp.status(), StatusCode::OK);
        assert_eq!(
            tenants_json_resp
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let tenants_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(tenants_json_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(tenants_json["now"].is_string());
        assert_eq!(tenants_json["tenants"], serde_json::json!(["tenant-a"]));

        // Item 5: GET /ruler/tenant/tenant-a/rule_groups HTML
        let rg_html = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenant/tenant-a/rule_groups")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rg_html.status(), StatusCode::OK);
        assert_eq!(
            rg_html
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );
        let rg_html_body = String::from_utf8(
            axum::body::to_bytes(rg_html.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(rg_html_body.contains("<title>Ruler: bucket tenant rule groups</title>"));
        assert!(rg_html_body.contains("<td>ns-a</td>"));
        assert!(rg_html_body.contains("<td>grp-a</td>"));

        // Item 5: GET /ruler/tenant/tenant-a/rule_groups JSON
        let rg_json_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/ruler/tenant/tenant-a/rule_groups")
                    .header("Accept", "application/json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rg_json_resp.status(), StatusCode::OK);
        assert_eq!(
            rg_json_resp
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let rg_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(rg_json_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert!(rg_json["now"].is_string());
        assert_eq!(rg_json["tenant"].as_str(), Some("tenant-a"));
        assert!(rg_json.get("groups").is_none());
    }

    #[tokio::test]
    async fn ruler_admin_handlers_bypass_cache_format_times_escape_html_and_propagate_errors() {
        use mimir_proto::rulespb::RuleGroupDesc;
        use mimir_ruler::rulestore::RuleStoreError;

        #[derive(Clone)]
        struct RecordingStore {
            users: Result<Vec<String>, String>,
            groups: Result<Vec<RuleGroupDesc>, String>,
            recorded_user_opts: Arc<parking_lot::Mutex<Vec<Options>>>,
            recorded_group_opts: Arc<parking_lot::Mutex<Vec<(String, String, Options)>>>,
        }

        #[async_trait::async_trait]
        impl RuleStore for RecordingStore {
            async fn list_all_users(&self, opts: Options) -> Result<Vec<String>, RuleStoreError> {
                self.recorded_user_opts.lock().push(opts);
                self.users.clone().map_err(RuleStoreError::Other)
            }
            async fn list_rule_groups_for_user_and_namespace(
                &self,
                user: &str,
                namespace: &str,
                opts: Options,
            ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
                self.recorded_group_opts.lock().push((
                    user.to_string(),
                    namespace.to_string(),
                    opts,
                ));
                self.groups.clone().map_err(RuleStoreError::Other)
            }
            async fn load_rule_groups(
                &self,
                _groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
                _opts: Options,
            ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
                Ok(Vec::new())
            }
            async fn get_rule_group(
                &self,
                _user: &str,
                _namespace: &str,
                _group: &str,
                _opts: Options,
            ) -> Result<RuleGroupDesc, RuleStoreError> {
                Err(RuleStoreError::GroupNotFound)
            }
            async fn set_rule_group(
                &self,
                _user: &str,
                _namespace: &str,
                _group: &RuleGroupDesc,
            ) -> Result<(), RuleStoreError> {
                Ok(())
            }
            async fn delete_rule_group(
                &self,
                _user: &str,
                _namespace: &str,
                _group: &str,
            ) -> Result<(), RuleStoreError> {
                Ok(())
            }
            async fn delete_namespace(
                &self,
                _user: &str,
                _namespace: &str,
            ) -> Result<(), RuleStoreError> {
                Ok(())
            }
        }

        // Fixed-offset timestamp with trailing fractional zeros to pin Go JSON vs HTML time format.
        let fixed_now =
            chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05.120000000+02:00").unwrap();
        let json_headers = {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::header::ACCEPT,
                axum::http::HeaderValue::from_static("application/json"),
            );
            h
        };
        let html_headers = HeaderMap::new();

        // 1. Empty store: tenants omitted in JSON (omitempty), disable_cache=true recorded.
        let empty_store = Arc::new(RecordingStore {
            users: Ok(Vec::new()),
            groups: Ok(Vec::new()),
            recorded_user_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
            recorded_group_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let resp = handle_ruler_tenants_at(empty_store.clone(), &json_headers, &fixed_now).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            body,
            serde_json::json!({ "now": "2026-01-02T03:04:05.12+02:00" })
        );
        assert_eq!(
            empty_store.recorded_user_opts.lock().as_slice(),
            &[Options {
                disable_cache: true
            }]
        );

        // 2. HTML escaping + Go time.Time.String() format vs JSON RFC3339Nano format.
        let special_store = Arc::new(RecordingStore {
            users: Ok(vec![r#"tenant<1>&"x""#.to_string()]),
            groups: Ok(vec![RuleGroupDesc {
                name: r#"grp"b&c'"#.to_string(),
                namespace: "ns<a>".to_string(),
                ..Default::default()
            }]),
            recorded_user_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
            recorded_group_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let tenants_html =
            handle_ruler_tenants_at(special_store.clone(), &html_headers, &fixed_now).await;
        assert_eq!(tenants_html.status(), StatusCode::OK);
        let tenants_html_body = String::from_utf8(
            axum::body::to_bytes(tenants_html.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            tenants_html_body.contains("<p>Current time: 2026-01-02 03:04:05.12 +0200 +0200 m=+"),
            "HTML must use Go time.Time.String() format, got: {tenants_html_body}"
        );
        assert!(tenants_html_body.contains(
            r#"<td><a href="tenant/tenant&lt;1&gt;&amp;&#34;x&#34;/rule_groups">tenant&lt;1&gt;&amp;&#34;x&#34;</a></td>"#
        ));

        let rg_html = handle_ruler_tenant_rule_groups_at(
            special_store.clone(),
            &html_headers,
            r#"tenant<1>&"x""#,
            &fixed_now,
        )
        .await;
        assert_eq!(rg_html.status(), StatusCode::OK);
        let rg_html_body = String::from_utf8(
            axum::body::to_bytes(rg_html.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(rg_html_body.contains("<p>Current time: 2026-01-02 03:04:05.12 +0200 +0200 m=+"));
        assert!(rg_html_body.contains("<strong>tenant&lt;1&gt;&amp;&#34;x&#34;</strong>"));
        assert!(rg_html_body.contains("<td>ns&lt;a&gt;</td>"));
        assert!(rg_html_body.contains("<td>grp&#34;b&amp;c&#39;</td>"));
        assert_eq!(
            special_store.recorded_group_opts.lock().as_slice(),
            &[(
                r#"tenant<1>&"x""#.to_string(),
                String::new(),
                Options {
                    disable_cache: true
                }
            )]
        );

        let rg_json_resp = handle_ruler_tenant_rule_groups_at(
            special_store.clone(),
            &json_headers,
            "tenant-a",
            &fixed_now,
        )
        .await;
        let rg_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(rg_json_resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            rg_json,
            serde_json::json!({
                "now": "2026-01-02T03:04:05.12+02:00",
                "tenant": "tenant-a",
            })
        );

        // 3. Store errors return 500 text/plain with X-Content-Type-Options: nosniff (Go http.Error).
        let err_store = Arc::new(RecordingStore {
            users: Err("boom-users".to_string()),
            groups: Err("boom-groups".to_string()),
            recorded_user_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
            recorded_group_opts: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let err_users = handle_ruler_tenants_at(err_store.clone(), &html_headers, &fixed_now).await;
        assert_eq!(err_users.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            err_users
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            err_users
                .headers()
                .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        let err_users_body = String::from_utf8(
            axum::body::to_bytes(err_users.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            err_users_body,
            "failed to list ruler users: boom-users
"
        );

        let err_groups =
            handle_ruler_tenant_rule_groups_at(err_store, &html_headers, "tenant-a", &fixed_now)
                .await;
        assert_eq!(err_groups.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            err_groups
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            err_groups
                .headers()
                .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        let err_groups_body = String::from_utf8(
            axum::body::to_bytes(err_groups.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            err_groups_body,
            "failed to list user rule groups: boom-groups
"
        );
    }
}
