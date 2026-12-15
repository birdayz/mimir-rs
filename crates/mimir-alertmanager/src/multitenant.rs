//! Multitenant Alertmanager service.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/multitenant.go

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::{Mutex, RwLock};

use crate::alertmanager::Alertmanager;
use crate::alertmanagerpb::{HttpRequest, HttpResponse, ReadStateResponse, UpdateStateResponse};
use crate::alertspb::AlertConfigDesc;
use crate::alertstore::AlertStore;
use crate::api::{
    delete_user_config, get_user_config, list_all_configs, set_user_config, AlertmanagerApiConfig,
    ApiResponse, ConfigLimits,
};
use crate::clusterpb::{FullState, Part};
use crate::config::Config as AmConfig;
use crate::state_replication::{AllReplicasUserNotFound, ReplicateError, Replicator};

pub const REASON_PERIODIC: &str = "periodic";
pub const REASON_INITIAL: &str = "initial";
pub const REASON_RING_CHANGE: &str = "ring-change";
pub const RING_AUTO_FORGET_UNHEALTHY_PERIODS: u32 = 5;

pub const ERR_EMPTY_EXTERNAL_URL: &str = "-alertmanager.web.external-url cannot be empty";
pub const ERR_INVALID_EXTERNAL_URL_ENDING_SLASH: &str =
    "the configured external URL is invalid: should not end with /";
pub const ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME: &str =
    "the configured external URL is invalid because it's missing the scheme (e.g. https://)";
pub const ERR_INVALID_EXTERNAL_URL_MISSING_HOSTNAME: &str =
    "the configured external URL is invalid because it's missing the hostname";
pub const ERR_ZONE_AWARENESS_ENABLED_WITHOUT_ZONE_INFO: &str =
    "the configured alertmanager has zone awareness enabled but zone is not set";
pub const ERR_NOT_UPLOADING_FALLBACK: &str = "not uploading fallback configuration";
pub const ERR_CONFIG_NOT_FOUND: &str = "configuration not found";
pub const ERR_ALL_REPLICAS_USER_NOT_FOUND: &str = "all replicas returned user not found";

#[derive(Debug, Clone)]
pub struct MultitenantAlertmanagerConfig {
    pub data_dir: String,
    pub retention: Duration,
    pub state_read_timeout: Duration,
    pub max_recv_msg_size: i64,
    pub external_url: String,
    pub fallback_config_file: String,
    pub poll_interval: Duration,
    pub enable_api: bool,
    pub strict_initialization_enabled: bool,
    pub strict_initialization_idle_grace_period: Duration,
    pub max_concurrent_get_requests_per_tenant: isize,
    pub enable_state_cleanup: bool,
    pub peer_timeout: Duration,
    pub utf8_strict_mode: bool,
    pub log_parsing_label_matchers: bool,
    pub utf8_migration_logging: bool,
    pub require_explicit_sns_receiver_credentials: bool,
    pub tenants_exempt_from_config_validation_for_existing_config: Vec<String>,
    pub persist_interval: Duration,
    pub replication_factor: usize,
    pub zone_awareness_enabled: bool,
    pub instance_zone: String,
}

impl Default for MultitenantAlertmanagerConfig {
    fn default() -> Self {
        Self {
            data_dir: "./data-alertmanager/".into(),
            retention: Duration::from_secs(5 * 24 * 3600),
            state_read_timeout: Duration::from_secs(15),
            max_recv_msg_size: 100 << 20,
            external_url: "http://localhost:8080/alertmanager".into(),
            fallback_config_file: String::new(),
            poll_interval: Duration::from_secs(15),
            enable_api: true,
            strict_initialization_enabled: false,
            strict_initialization_idle_grace_period: Duration::from_secs(300),
            max_concurrent_get_requests_per_tenant: 0,
            enable_state_cleanup: true,
            peer_timeout: Duration::from_secs(15),
            utf8_strict_mode: false,
            log_parsing_label_matchers: false,
            utf8_migration_logging: false,
            require_explicit_sns_receiver_credentials: true,
            tenants_exempt_from_config_validation_for_existing_config: Vec::new(),
            persist_interval: Duration::from_secs(15 * 60),
            replication_factor: 3,
            zone_awareness_enabled: false,
            instance_zone: String::new(),
        }
    }
}

impl MultitenantAlertmanagerConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.external_url.is_empty() {
            return Err(ERR_EMPTY_EXTERNAL_URL.into());
        }
        if !self.external_url.starts_with('/') {
            if let Some((scheme, rest)) = self.external_url.split_once("://") {
                if scheme.is_empty() || rest.split('/').next().unwrap_or("").is_empty() {
                    return Err(ERR_INVALID_EXTERNAL_URL_MISSING_HOSTNAME.into());
                }
                let url = url::Url::parse(&self.external_url)
                    .map_err(|_| ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME.to_string())?;
                if url.scheme().is_empty() {
                    return Err(ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME.into());
                }
                if url.host_str().unwrap_or("").is_empty() {
                    return Err(ERR_INVALID_EXTERNAL_URL_MISSING_HOSTNAME.into());
                }
            } else {
                return Err(ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME.into());
            }
        }
        if self.external_url.ends_with('/') {
            return Err(ERR_INVALID_EXTERNAL_URL_ENDING_SLASH.into());
        }
        if self.persist_interval.is_zero() {
            return Err(crate::state_persister::ERR_INVALID_PERSIST_INTERVAL.into());
        }
        if self.zone_awareness_enabled && self.instance_zone.is_empty() {
            return Err(ERR_ZONE_AWARENESS_ENABLED_WITHOUT_ZONE_INFO.into());
        }
        Ok(())
    }

    pub fn relative_data_dir(&self, user: &str) -> String {
        format!("{}/{user}", self.data_dir.trim_end_matches('/'))
    }

    pub fn check_external_url(&self, prefix: &str) -> bool {
        self.external_url == prefix
            || url::Url::parse(&self.external_url)
                .map(|u| u.path() == prefix)
                .unwrap_or(false)
    }

    pub fn external_url_path(&self) -> String {
        if self.external_url.starts_with('/') {
            return self.external_url.clone();
        }
        url::Url::parse(&self.external_url)
            .map(|u| u.path().to_string())
            .unwrap_or_else(|_| self.external_url.clone())
    }
}

impl AlertmanagerApiConfig for MultitenantAlertmanagerConfig {
    fn utf8_migration_logging(&self) -> bool {
        self.utf8_migration_logging
    }

    fn require_explicit_sns_receiver_credentials(&self) -> bool {
        self.require_explicit_sns_receiver_credentials
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceState {
    New,
    Starting,
    Running,
    Stopping,
    Terminated,
    Failed,
}

impl ServiceState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::New => "New",
            Self::Starting => "Starting",
            Self::Running => "Running",
            Self::Stopping => "Stopping",
            Self::Terminated => "Terminated",
            Self::Failed => "Failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingInstance {
    pub id: String,
    pub addr: String,
    pub state: RingInstanceState,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingInstanceState {
    Active,
    Joining,
    Leaving,
    Pending,
    Left,
    Unhealthy,
}

#[async_trait::async_trait]
pub trait ShardingRing: Send + Sync {
    fn replication_factor(&self) -> usize;
    fn instance_id(&self) -> String;
    fn instance_addr(&self) -> String;
    /// `Get(token, RingOp)`: ACTIVE replicas.
    fn get(&self, token: u32) -> Result<Vec<RingInstance>, String>;
    /// `Get(token, SyncRingOp)`: ACTIVE and JOINING replicas, used to decide
    /// tenant ownership.
    fn get_sync(&self, token: u32) -> Result<Vec<RingInstance>, String> {
        self.get(token)
    }
    async fn change_state(&self, state: RingInstanceState) -> Result<(), String>;
    async fn all_healthy(&self) -> Result<Vec<RingInstance>, String> {
        self.get(0)
    }
}

/// Go: newMultitenantAlertmanagerMetrics plus the per-tenant config reload gauges.
pub struct MultitenantMetrics {
    pub sync_configs_total: prometheus::CounterVec,
    pub sync_configs_failed_total: prometheus::CounterVec,
    pub tenants_discovered: prometheus::Gauge,
    pub tenants_owned: prometheus::Gauge,
    pub tenants_skipped: prometheus::Gauge,
    pub ring_check_errors: prometheus::Counter,
    pub last_reload_successful: prometheus::GaugeVec,
    pub last_reload_successful_timestamp: prometheus::GaugeVec,
}

impl MultitenantMetrics {
    fn new() -> Self {
        use prometheus::{Counter, CounterVec, Gauge, GaugeVec, Opts};
        let must = |name: &str| -> ! { panic!("invalid alertmanager metric {name}") };
        let sync_configs_total = CounterVec::new(
            Opts::new(
                "cortex_alertmanager_sync_configs_total",
                "Total number of times the alertmanager sync operation triggered.",
            ),
            &["reason"],
        )
        .unwrap_or_else(|_| must("sync_configs_total"));
        let sync_configs_failed_total = CounterVec::new(
            Opts::new(
                "cortex_alertmanager_sync_configs_failed_total",
                "Total number of times the alertmanager sync operation failed.",
            ),
            &["reason"],
        )
        .unwrap_or_else(|_| must("sync_configs_failed_total"));
        for reason in [REASON_INITIAL, "periodic", REASON_RING_CHANGE] {
            sync_configs_total.with_label_values(&[reason]);
            sync_configs_failed_total.with_label_values(&[reason]);
        }
        Self {
            sync_configs_total,
            sync_configs_failed_total,
            tenants_discovered: Gauge::new(
                "cortex_alertmanager_tenants_discovered",
                "Number of tenants with an Alertmanager configuration discovered.",
            )
            .unwrap_or_else(|_| must("tenants_discovered")),
            tenants_owned: Gauge::new(
                "cortex_alertmanager_tenants_owned",
                "Current number of tenants owned by the Alertmanager instance.",
            )
            .unwrap_or_else(|_| must("tenants_owned")),
            tenants_skipped: Gauge::new(
                "cortex_alertmanager_tenants_skipped",
                "Number of per-tenant alertmanagers that were skipped during the last configuration sync.",
            )
            .unwrap_or_else(|_| must("tenants_skipped")),
            ring_check_errors: Counter::new(
                "cortex_alertmanager_ring_check_errors_total",
                "Number of errors that have occurred when checking the ring for ownership.",
            )
            .unwrap_or_else(|_| must("ring_check_errors")),
            last_reload_successful: GaugeVec::new(
                Opts::new(
                    "cortex_alertmanager_config_last_reload_successful",
                    "Boolean set to 1 whenever the last configuration reload attempt was successful.",
                ),
                &["user"],
            )
            .unwrap_or_else(|_| must("last_reload_successful")),
            last_reload_successful_timestamp: GaugeVec::new(
                Opts::new(
                    "cortex_alertmanager_config_last_reload_successful_seconds",
                    "Timestamp of the last successful configuration reload.",
                ),
                &["user"],
            )
            .unwrap_or_else(|_| must("last_reload_successful_timestamp")),
        }
    }

    fn register(&self, registry: &prometheus::Registry) {
        let _ = registry.register(Box::new(self.sync_configs_total.clone()));
        let _ = registry.register(Box::new(self.sync_configs_failed_total.clone()));
        let _ = registry.register(Box::new(self.tenants_discovered.clone()));
        let _ = registry.register(Box::new(self.tenants_owned.clone()));
        let _ = registry.register(Box::new(self.tenants_skipped.clone()));
        let _ = registry.register(Box::new(self.ring_check_errors.clone()));
        let _ = registry.register(Box::new(self.last_reload_successful.clone()));
        let _ = registry.register(Box::new(self.last_reload_successful_timestamp.clone()));
    }
}

struct SharedAlertmanagerMetrics(Arc<crate::alertmanager_metrics::AlertmanagerMetrics>);

impl prometheus::core::Collector for SharedAlertmanagerMetrics {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.0.collect()
    }
}

pub struct MultitenantAlertmanager {
    pub cfg: MultitenantAlertmanagerConfig,
    pub store: Arc<dyn AlertStore>,
    alertmanagers: RwLock<BTreeMap<String, Arc<Alertmanager>>>,
    configs: RwLock<BTreeMap<String, u64>>,
    fallback_config: RwLock<Option<Vec<u8>>>,
    last_request_time: Mutex<BTreeMap<String, i64>>,
    configs_cache: RwLock<BTreeMap<String, AlertConfigDesc>>,
    state: RwLock<ServiceState>,
    ring: Arc<RwLock<Option<Arc<dyn ShardingRing>>>>,
    clients_pool: Arc<RwLock<Option<Arc<dyn crate::alertmanager_client::ClientsPool>>>>,
    runtime: std::sync::OnceLock<Arc<crate::dispatch::ServiceRuntime>>,
    limits: Arc<RwLock<Option<Arc<dyn ConfigLimits>>>>,
    sync_total: Mutex<BTreeMap<String, u64>>,
    sync_failures: Mutex<BTreeMap<String, u64>>,
    ring_check_errors: Mutex<u64>,
    tenants_discovered: Mutex<usize>,
    tenants_owned: Mutex<usize>,
    /// Guards the Stopping check against publishing a tenant. Held briefly,
    /// never across a tenant's start or stop.
    tenants_mu: Mutex<()>,
    /// Per-tenant fence: creating, reconfiguring and removing one tenant are
    /// serialised, and a removed tenant cannot be recreated before its
    /// `stop_and_wait` returned. Other tenants are not blocked.
    tenant_fences: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    /// Orders tenant creations against store listings: a reconciliation that
    /// listed the store at sequence `n` never removes a tenant created after.
    creation_seq: std::sync::atomic::AtomicU64,
    shared_replicator: std::sync::OnceLock<Arc<MultitenantReplicator>>,
    tenant_created: Mutex<BTreeMap<String, u64>>,
    metrics: Arc<MultitenantMetrics>,
    alertmanager_metrics: Arc<crate::alertmanager_metrics::AlertmanagerMetrics>,
}

pub const ERR_SERVICE_STOPPING: &str = "alertmanager service is stopping";

impl MultitenantAlertmanager {
    pub fn new(
        cfg: MultitenantAlertmanagerConfig,
        store: Arc<dyn AlertStore>,
        fallback_config: Option<Vec<u8>>,
    ) -> Result<Self, String> {
        cfg.validate()?;
        std::fs::create_dir_all(&cfg.data_dir).map_err(|e| e.to_string())?;
        if cfg.utf8_strict_mode {
            crate::config::set_utf8_strict_mode(true);
        }
        Ok(Self {
            cfg,
            store,
            alertmanagers: RwLock::new(BTreeMap::new()),
            configs: RwLock::new(BTreeMap::new()),
            fallback_config: RwLock::new(fallback_config),
            last_request_time: Mutex::new(BTreeMap::new()),
            configs_cache: RwLock::new(BTreeMap::new()),
            state: RwLock::new(ServiceState::New),
            ring: Arc::new(RwLock::new(None)),
            clients_pool: Arc::new(RwLock::new(None)),
            runtime: std::sync::OnceLock::new(),
            limits: Arc::new(RwLock::new(None)),
            sync_total: Mutex::new(BTreeMap::new()),
            sync_failures: Mutex::new(BTreeMap::new()),
            ring_check_errors: Mutex::new(0),
            tenants_discovered: Mutex::new(0),
            tenants_owned: Mutex::new(0),
            tenants_mu: Mutex::new(()),
            tenant_fences: Mutex::new(BTreeMap::new()),
            creation_seq: std::sync::atomic::AtomicU64::new(0),
            shared_replicator: std::sync::OnceLock::new(),
            tenant_created: Mutex::new(BTreeMap::new()),
            metrics: Arc::new(MultitenantMetrics::new()),
            alertmanager_metrics: Arc::new(crate::alertmanager_metrics::AlertmanagerMetrics::new()),
        })
    }

    pub fn register_metrics(&self, registry: &prometheus::Registry) {
        self.metrics.register(registry);
        let _ = registry.register(Box::new(SharedAlertmanagerMetrics(Arc::clone(
            &self.alertmanager_metrics,
        ))));
    }

    pub fn alertmanager_metrics(&self) -> Arc<crate::alertmanager_metrics::AlertmanagerMetrics> {
        Arc::clone(&self.alertmanager_metrics)
    }

    fn track_config_reload(&self, user: &str) {
        self.metrics
            .last_reload_successful
            .with_label_values(&[user])
            .set(1.0);
        self.metrics
            .last_reload_successful_timestamp
            .with_label_values(&[user])
            .set(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64(),
            );
    }

    fn untrack_tenant_metrics(&self, user: &str) {
        let _ = self.metrics.last_reload_successful.remove_label_values(&[user]);
        let _ = self
            .metrics
            .last_reload_successful_timestamp
            .remove_label_values(&[user]);
        self.alertmanager_metrics.remove_user_registry(user);
    }

    /// Go `waitInitialStateSync`: every tenant fetched its state from the
    /// replicas or storage.
    pub async fn wait_initial_state_sync(&self) -> Result<(), String> {
        let ams: Vec<_> = self.alertmanagers.read().values().cloned().collect();
        for am in ams {
            if let Some(state) = am.replicated_state() {
                mimir_common::services::Service::await_running(state.as_ref())
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }

    pub fn start(&self) -> Result<(), String> {
        self.set_state(ServiceState::Starting);
        self.set_state(ServiceState::Running);
        Ok(())
    }

    pub fn stop(&self) {
        let tenants: Vec<_> = {
            let _tenants = self.tenants_mu.lock();
            self.set_state(ServiceState::Stopping);
            std::mem::take(&mut *self.alertmanagers.write())
                .into_values()
                .collect()
        };
        for am in &tenants {
            am.stop();
        }
        for am in tenants {
            am.stop_and_wait();
        }
        let fences: Vec<_> = self.tenant_fences.lock().values().cloned().collect();
        for fence in fences {
            drop(fence.lock());
        }
        self.configs.write().clear();
        self.set_state(ServiceState::Terminated);
    }

    /// Runtime owned by this service on which every tenant's dispatcher and
    /// state replication run.
    pub fn service_runtime(&self) -> Arc<crate::dispatch::ServiceRuntime> {
        self.runtime
            .get_or_init(crate::dispatch::ServiceRuntime::new)
            .clone()
    }

    pub fn set_clients_pool(&self, pool: Arc<dyn crate::alertmanager_client::ClientsPool>) {
        *self.clients_pool.write() = Some(pool);
    }

    fn replicator(&self) -> Arc<MultitenantReplicator> {
        Arc::new(MultitenantReplicator {
            ring: self.ring.clone(),
            clients_pool: self.clients_pool.clone(),
            in_flight: Mutex::new(tokio::task::JoinSet::new()),
        })
    }

    pub fn running(&self) -> bool {
        *self.state.read() == ServiceState::Running
    }

    pub fn tenant_id_from_headers(headers: &BTreeMap<String, String>) -> Option<String> {
        headers
            .get("X-Scope-OrgID")
            .or_else(|| headers.get("x-scope-orgid"))
            .cloned()
    }

    pub fn sync_reason_total(&self, reason: &str) -> u64 {
        self.sync_total
            .lock()
            .get(reason)
            .copied()
            .unwrap_or_default()
    }

    pub fn sync_reason_failures(&self, reason: &str) -> u64 {
        self.sync_failures
            .lock()
            .get(reason)
            .copied()
            .unwrap_or_default()
    }

    pub fn tenants_discovered(&self) -> usize {
        *self.tenants_discovered.lock()
    }

    pub fn tenants_owned(&self) -> usize {
        *self.tenants_owned.lock()
    }

    pub fn ring_check_errors(&self) -> u64 {
        *self.ring_check_errors.lock()
    }

    pub fn set_ring(&self, ring: Arc<dyn ShardingRing>) {
        *self.ring.write() = Some(ring);
    }

    pub fn set_limits(&self, limits: Arc<dyn ConfigLimits>) {
        *self.limits.write() = Some(limits);
    }

    /// Go `newFirewallDialerConfigProvider(userID, limits)`: the tenant's
    /// limits are re-read on every dial, so overrides apply to live notifiers.
    fn receiver_firewall_for(&self, user: &str) -> crate::firewall::FirewallPolicyProvider {
        let limits = self.limits.clone();
        let user = user.to_string();
        Arc::new(move || {
            let Some(limits) = limits.read().clone() else {
                return crate::firewall::ReceiverFirewallPolicy::default();
            };
            crate::firewall::ReceiverFirewallPolicy {
                block_cidr_networks: limits.alertmanager_receivers_block_cidr_networks(&user),
                block_private_addresses: limits
                    .alertmanager_receivers_block_private_addresses(&user),
            }
        })
    }

    pub fn state(&self) -> ServiceState {
        self.state.read().clone()
    }

    pub fn set_state(&self, state: ServiceState) {
        *self.state.write() = state;
    }

    pub fn get(&self, user: &str) -> Option<Arc<Alertmanager>> {
        self.alertmanagers.read().get(user).cloned()
    }

    pub fn config_fingerprint(&self, user: &str) -> Option<u64> {
        self.configs.read().get(user).copied()
    }

    pub fn set_fallback_config(&self, cfg: Option<Vec<u8>>) {
        *self.fallback_config.write() = cfg;
    }

    pub fn fallback_config(&self) -> Option<Vec<u8>> {
        self.fallback_config.read().clone()
    }

    pub fn fallback_config_string(&self) -> String {
        self.fallback_config()
            .and_then(|v| String::from_utf8(v).ok())
            .unwrap_or_default()
    }

    pub fn insert_alertmanager(&self, user: String, am: Arc<Alertmanager>) {
        let snapshot = am.config_snapshot();
        let templates = snapshot
            .templates
            .iter()
            .map(|(filename, body)| crate::alertspb::TemplateDesc {
                filename: filename.clone(),
                body: body.clone(),
            })
            .collect();
        self.configs.write().entry(user.clone()).or_insert_with(|| {
            fingerprint(&AlertConfigDesc {
                user: user.clone(),
                raw_config: snapshot.raw_config,
                templates,
            })
        });
        let seq = self
            .creation_seq
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.tenant_created.lock().insert(user.clone(), seq);
        self.alertmanagers.write().insert(user, am);
    }

    pub fn remove_alertmanager(&self, user: &str) -> Option<Arc<Alertmanager>> {
        self.remove_alertmanager_listed_at(user, None)
    }

    /// Remove `user` unless it was created after the store listing taken at
    /// `listing_seq`, which cannot know about it.
    fn remove_alertmanager_listed_at(
        &self,
        user: &str,
        listing_seq: Option<u64>,
    ) -> Option<Arc<Alertmanager>> {
        self.with_tenant_fence(user, || {
            let removed = {
                let _tenants = self.tenants_mu.lock();
                if let Some(seq) = listing_seq {
                    if self.tenant_created.lock().get(user).is_some_and(|c| *c > seq) {
                        return None;
                    }
                }
                self.configs.write().remove(user);
                self.tenant_created.lock().remove(user);
                self.alertmanagers.write().remove(user)
            };
            if let Some(am) = &removed {
                // Go `syncConfigs`: the tenant's metrics are dropped before the
                // alertmanager is stopped, so its shutdown maintenance is not
                // archived.
                self.untrack_tenant_metrics(user);
                am.stop_and_wait();
            }
            removed
        })
    }

    fn with_tenant_fence<R>(&self, user: &str, f: impl FnOnce() -> R) -> R {
        let fence = self
            .tenant_fences
            .lock()
            .entry(user.to_string())
            .or_default()
            .clone();
        let result = {
            let _fenced = fence.lock();
            f()
        };
        let mut fences = self.tenant_fences.lock();
        if Arc::strong_count(&fence) == 2 {
            fences.remove(user);
        }
        result
    }

    pub fn users(&self) -> Vec<String> {
        self.alertmanagers.read().keys().cloned().collect()
    }

    pub fn get_tenant_directory(&self, user: &str) -> PathBuf {
        Path::new(&self.cfg.data_dir).join(user)
    }

    pub fn status_page(&self) -> String {
        crate::alertmanager_http::status_handler(self.state.read().as_str()).body
    }

    pub fn serve_http_response(
        &self,
        user: Option<&str>,
        request: HttpRequest,
    ) -> crate::api::ApiResponse {
        let response = self.serve_http(user, request);
        crate::api::ApiResponse {
            status: response.code as u16,
            headers: response
                .headers
                .into_iter()
                .map(|h| (h.key, h.values.join(",")))
                .collect(),
            body: response.body,
        }
    }

    pub fn ring_status_message(&self, message: &str) -> String {
        crate::alertmanager_http::write_ring_status_message(message).body
    }

    pub fn compute_fallback_config(path: &str) -> Result<Vec<u8>, String> {
        if path.is_empty() {
            let yaml = "route:\n  receiver: empty-receiver\nreceivers:\n  - name: empty-receiver\n";
            AmConfig::load(yaml)?;
            return Ok(yaml.as_bytes().to_vec());
        }
        let raw = std::fs::read(path)
            .map_err(|e| format!("unable to read fallback config {path:?}: {e}"))?;
        AmConfig::load_file(path)
            .map_err(|e| format!("unable to load fallback config {path:?}: {e}"))?;
        Ok(raw)
    }

    pub fn verify_rate_limited_email_config(&self, user: &str) -> Result<(), String> {
        let Some(am) = self.get(user) else {
            return Err(ERR_CONFIG_NOT_FOUND.into());
        };
        let config = am.config_snapshot();
        if config.config.receivers.iter().any(|r| {
            r.email_configs
                .iter()
                .any(|email| email.to.contains('@') && !email.from.contains('@'))
        }) {
            return Err("invalid email configuration".into());
        }
        Ok(())
    }

    pub fn delete_unused_local_user_state(&self, users: &[String]) -> Result<(), String> {
        let keep: BTreeSet<&str> = users.iter().map(String::as_str).collect();
        let dir = Path::new(&self.cfg.data_dir);
        if !dir.exists() {
            return Ok(());
        }
        for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            if entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                let name = entry.file_name();
                if let Some(name) = name.to_str() {
                    if !keep.contains(name) && self.get(name).is_none() {
                        std::fs::remove_dir_all(entry.path()).map_err(|e| e.to_string())?;
                    }
                }
            }
        }
        Ok(())
    }

    pub fn get_per_user_directories(&self) -> BTreeMap<String, PathBuf> {
        let mut result = BTreeMap::new();
        let Ok(entries) = std::fs::read_dir(&self.cfg.data_dir) else {
            return result;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(name) = entry.file_name().to_str() {
                    result.insert(name.to_string(), path);
                }
            }
        }
        result
    }

    pub fn should_start_am(&self, cfg: &AlertConfigDesc) -> bool {
        if !self.cfg.strict_initialization_enabled {
            return true;
        }
        let fallback = self.fallback_config_string();
        if cfg.raw_config != fallback && !cfg.raw_config.is_empty() {
            self.last_request_time.lock().remove(&cfg.user);
            return true;
        }
        let mut requests = self.last_request_time.lock();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let last = *requests.entry(cfg.user.clone()).or_insert(0);
        if last == 0 {
            return false;
        }
        let expired = now.saturating_sub(last) as u64
            >= self.cfg.strict_initialization_idle_grace_period.as_secs();
        if expired {
            requests.insert(cfg.user.clone(), 0);
            return false;
        }
        true
    }

    pub async fn load_alertmanager_configs(
        &self,
    ) -> Result<(Vec<String>, BTreeMap<String, AlertConfigDesc>), String> {
        let all =
            self.store.list_all_users().await.map_err(|e| {
                format!("failed to list users with alertmanager configuration: {e}")
            })?;
        let owned: Vec<String> = all
            .iter()
            .filter(|user| self.is_user_owned(user))
            .cloned()
            .collect();
        *self.tenants_discovered.lock() = all.len();
        *self.tenants_owned.lock() = owned.len();
        self.metrics.tenants_discovered.set(all.len() as f64);
        self.metrics.tenants_owned.set(owned.len() as f64);
        let configs = self.store.get_alert_configs(&owned).await.map_err(|e| {
            format!("failed to load alertmanager configurations for owned users: {e}")
        })?;
        Ok((all, configs))
    }

    pub fn is_user_owned(&self, user: &str) -> bool {
        let Some(ring) = self.ring.read().clone() else {
            return true;
        };
        match ring.get_sync(shard_by_user(user)) {
            Ok(instances) => instances.iter().any(|instance| {
                (instance.state == RingInstanceState::Active
                    || instance.state == RingInstanceState::Joining)
                    && instance.addr == ring.instance_addr()
            }),
            Err(_) => {
                *self.ring_check_errors.lock() += 1;
                self.metrics.ring_check_errors.inc();
                false
            }
        }
    }

    /// Go `setConfig`: creating, initialising and publishing a tenant is
    /// serialised per tenant, so concurrent first requests for one tenant
    /// start exactly one Alertmanager, and no tenant is published once the
    /// service is stopping.
    pub fn set_config(&self, cfg: &AlertConfigDesc) -> Result<Arc<Alertmanager>, String> {
        self.with_tenant_fence(&cfg.user, || self.set_config_fenced(cfg))
    }

    fn stopping(&self) -> bool {
        matches!(
            self.state(),
            ServiceState::Stopping | ServiceState::Terminated | ServiceState::Failed
        )
    }

    fn set_config_fenced(&self, cfg: &AlertConfigDesc) -> Result<Arc<Alertmanager>, String> {
        if self.stopping() {
            return Err(ERR_SERVICE_STOPPING.into());
        }
        crate::alertmanager_template::load_templates(&cfg.templates)?;
        let mut raw = cfg.raw_config.clone();
        let parsed = if raw.is_empty() {
            let fallback = self.fallback_config_string();
            if fallback.is_empty() {
                return Err(format!("blank Alertmanager configuration for {}", cfg.user));
            }
            raw = fallback.clone();
            crate::config::with_utf8_strict_mode(self.cfg.utf8_strict_mode, || {
                AmConfig::load(&fallback)
            })
            .map_err(|e| {
                format!(
                    "unable to load fallback configuration for {}: {e}",
                    cfg.user
                )
            })?
        } else {
            match crate::config::with_utf8_strict_mode(self.cfg.utf8_strict_mode, || {
                AmConfig::load(&raw)
            }) {
                Ok(parsed) => parsed,
                Err(e) => {
                    if self.get(&cfg.user).is_some() {
                        return Err(format!(
                            "invalid Alertmanager configuration for {}: {e}",
                            cfg.user
                        ));
                    }
                    return Err(format!(
                        "no usable Alertmanager configuration for {}: {e}",
                        cfg.user
                    ));
                }
            }
        };

        if !self
            .cfg
            .tenants_exempt_from_config_validation_for_existing_config
            .iter()
            .any(|u| u == &cfg.user)
        {
            crate::api::validate_alertmanager_config(&parsed, &self.cfg)?;
        }

        let fp = fingerprint(cfg);
        let templates = crate::alertspb::parse_templates(cfg);
        let firewall = self.receiver_firewall_for(&cfg.user);
        if let Some(existing) = self.get(&cfg.user) {
            if self.config_fingerprint(&cfg.user) != Some(fp) {
                if let Err(e) = existing.apply_config_with_templates(&parsed, &raw, templates) {
                    return Err(format!(
                        "unable to apply Alertmanager config for user {}: {e}",
                        cfg.user
                    ));
                }
                self.configs.write().insert(cfg.user.clone(), fp);
            }
            return Ok(existing);
        }

        let config = crate::alertmanager::Config {
            user: cfg.user.clone(),
            raw_config: raw.clone(),
            config: parsed.clone(),
            templates: templates.clone(),
        };
        let mut new_am = Alertmanager::with_retention(config, self.cfg.retention);
        new_am.set_tenant_data_dir(self.get_tenant_directory(&cfg.user))?;
        new_am.external_url = self.cfg.external_url.clone();
        new_am.set_receiver_firewall_provider(firewall);
        new_am.set_runtime(self.service_runtime());
        let limits = self.limits.clone();
        let limits_user = cfg.user.clone();
        new_am.set_alert_limits(Arc::new(move || {
            limits.read().as_ref().map_or((0, 0), |l| {
                (
                    l.alertmanager_max_alerts_count(&limits_user),
                    l.alertmanager_max_alerts_size_bytes(&limits_user),
                )
            })
        }));
        new_am.set_max_concurrent_get_requests(self.cfg.max_concurrent_get_requests_per_tenant);
        new_am.set_tenant_limits(crate::alertmanager::TenantLimits {
            limits: self.limits.clone(),
            user: cfg.user.clone(),
        });
        let new_am = Arc::new(new_am);
        let state = crate::state_replication::ReplicatedState::new(
            cfg.user.clone(),
            self.cfg.replication_factor,
            self.replicator(),
            self.store.clone(),
            self.cfg.state_read_timeout,
            Some(&new_am.registry()),
        );
        new_am.enable_state_replication(state, self.cfg.peer_timeout);
        if let Err(e) = new_am.enable_state_persister(
            crate::state_persister::PersisterConfig {
                interval: self.cfg.persist_interval,
            },
            self.store.clone(),
        ) {
            new_am.stop_and_wait();
            return Err(format!("failed to start state persister service: {e}"));
        }
        if let Err(e) = std::fs::create_dir_all(self.get_tenant_directory(&cfg.user)) {
            new_am.stop_and_wait();
            return Err(format!("failed to create per-tenant directory: {e}"));
        }
        if let Err(e) = new_am.apply_config_with_templates(&parsed, &raw, templates) {
            new_am.stop_and_wait();
            return Err(format!(
                "unable to apply initial config for user {}: {e}",
                cfg.user
            ));
        }
        self.alertmanager_metrics
            .add_user_registry(&cfg.user, new_am.registry());
        new_am.start_maintenance(crate::alertmanager::MAINTENANCE_PERIOD);
        {
            let _tenants = self.tenants_mu.lock();
            if !self.stopping() {
                self.insert_alertmanager(cfg.user.clone(), new_am.clone());
                self.configs.write().insert(cfg.user.clone(), fp);
                return Ok(new_am);
            }
        }
        new_am.stop_and_wait();
        Err(ERR_SERVICE_STOPPING.into())
    }

    pub fn sync_configs(&self, configs: &BTreeMap<String, AlertConfigDesc>) {
        self.sync_configs_listed_at(
            configs,
            self.creation_seq.load(std::sync::atomic::Ordering::SeqCst),
        );
    }

    fn sync_configs_listed_at(&self, configs: &BTreeMap<String, AlertConfigDesc>, listing_seq: u64) {
        let mut skipped = BTreeSet::new();
        for (user, cfg) in configs {
            if !self.should_start_am(cfg) {
                skipped.insert(user.clone());
                continue;
            }
            if self.set_config(cfg).is_err() {
                self.metrics
                    .last_reload_successful
                    .with_label_values(&[user.as_str()])
                    .set(0.0);
                continue;
            }
            self.track_config_reload(user);
        }
        let to_stop: Vec<String> = self
            .alertmanagers
            .read()
            .keys()
            .filter(|user| !configs.contains_key(*user) || skipped.contains(*user))
            .cloned()
            .collect();
        for user in to_stop {
            self.remove_alertmanager_listed_at(&user, Some(listing_seq));
        }
        self.metrics.tenants_skipped.set(skipped.len() as f64);
    }

    pub async fn load_and_sync_configs(&self, reason: &str) -> Result<(), String> {
        *self
            .sync_total
            .lock()
            .entry(reason.to_string())
            .or_insert(0) += 1;
        self.metrics.sync_configs_total.with_label_values(&[reason]).inc();
        let listing_seq = self.creation_seq.load(std::sync::atomic::Ordering::SeqCst);
        let (all_users, configs) = match self.load_alertmanager_configs().await {
            Ok(v) => v,
            Err(e) => {
                *self
                    .sync_failures
                    .lock()
                    .entry(reason.to_string())
                    .or_insert(0) += 1;
                self.metrics
                    .sync_configs_failed_total
                    .with_label_values(&[reason])
                    .inc();
                return Err(e);
            }
        };
        self.replace_configs_cache(&configs, listing_seq);
        self.sync_configs_listed_at(&configs, listing_seq);
        self.delete_unused_local_user_state(&all_users)?;
        if self.cfg.enable_state_cleanup {
            self.delete_unused_remote_user_state(&all_users).await;
        }
        Ok(())
    }

    fn replace_configs_cache(
        &self,
        configs: &BTreeMap<String, AlertConfigDesc>,
        listing_seq: u64,
    ) {
        let created = self.tenant_created.lock().clone();
        let mut cache = self.configs_cache.write();
        let kept: Vec<_> = cache
            .iter()
            .filter(|(user, _)| {
                !configs.contains_key(*user) && created.get(*user).is_some_and(|c| *c > listing_seq)
            })
            .map(|(user, desc)| (user.clone(), desc.clone()))
            .collect();
        cache.clone_from(configs);
        cache.extend(kept);
    }

    pub async fn delete_unused_remote_user_state(&self, all_users: &[String]) {
        let keep: BTreeSet<&str> = all_users.iter().map(String::as_str).collect();
        let Ok(users) = self.store.list_users_with_full_state().await else {
            return;
        };
        for user in users {
            if !keep.contains(user.as_str()) && self.get(&user).is_none() {
                let _ = self.store.delete_full_state(&user).await;
            }
        }
    }

    pub fn get_position_for_user(&self, user: &str) -> usize {
        let Some(ring) = self.ring.read().clone() else {
            return 0;
        };
        if ring.replication_factor() <= 1 {
            return 0;
        }
        match ring.get(shard_by_user(user)) {
            Ok(instances) => instances
                .iter()
                .position(|i| i.addr == ring.instance_addr())
                .unwrap_or(0),
            Err(_) => 0,
        }
    }

    pub fn handle_request(&self, user: Option<&str>, request: HttpRequest) -> HttpResponse {
        self.serve_http(user, request)
    }

    pub fn serve_http(&self, user: Option<&str>, request: HttpRequest) -> HttpResponse {
        if *self.state.read() != ServiceState::Running {
            return text_http_response(503, "Alertmanager not ready");
        }
        let Some(user) = user else {
            return text_http_response(401, "no org id");
        };
        if let Some(am) = self.get(user) {
            if self.last_request_time.lock().contains_key(user) {
                self.touch_user(user);
            }
            return serve_alertmanager(&am, &request);
        }
        if self
            .last_request_time
            .lock()
            .get(user)
            .is_some_and(|ts| *ts == 0)
        {
            self.touch_user(user);
            return match self.start_alertmanager(user) {
                Ok(am) => serve_alertmanager(&am, &request),
                Err(e) if e == ERR_CONFIG_NOT_FOUND || e.contains(ERR_NOT_UPLOADING_FALLBACK) => {
                    text_http_response(406, "Not initializing the Alertmanager")
                }
                Err(_) => text_http_response(500, "Failed to initialize the Alertmanager"),
            };
        }
        let fallback_active = self.fallback_config().is_some_and(|cfg| !cfg.is_empty());
        if fallback_active {
            return match self.alertmanager_from_fallback_config_sync(user) {
                Ok(am) => serve_alertmanager(&am, &request),
                Err(e) if e.contains(ERR_NOT_UPLOADING_FALLBACK) => {
                    text_http_response(406, "Not initializing the Alertmanager")
                }
                Err(_) => text_http_response(500, "Failed to initialize the Alertmanager"),
            };
        }
        text_http_response(412, "the Alertmanager is not configured")
    }

    pub async fn handle_request_async(
        &self,
        user: Option<&str>,
        request: HttpRequest,
    ) -> HttpResponse {
        self.serve_http_async(user, request).await
    }

    pub async fn serve_http_async(&self, user: Option<&str>, request: HttpRequest) -> HttpResponse {
        if *self.state.read() != ServiceState::Running {
            return text_http_response(503, "Alertmanager not ready");
        }
        let Some(user) = user else {
            return text_http_response(401, "no org id");
        };
        if let Some(am) = self.get(user) {
            if self.last_request_time.lock().contains_key(user) {
                self.touch_user(user);
            }
            return serve_alertmanager_async(&am, &request).await;
        }
        if self
            .last_request_time
            .lock()
            .get(user)
            .is_some_and(|ts| *ts == 0)
        {
            self.touch_user(user);
            return match self.start_alertmanager_from_store(user).await {
                Ok(am) => serve_alertmanager_async(&am, &request).await,
                Err(e) if e == ERR_CONFIG_NOT_FOUND || e.contains(ERR_NOT_UPLOADING_FALLBACK) => {
                    text_http_response(406, "Not initializing the Alertmanager")
                }
                Err(_) => text_http_response(500, "Failed to initialize the Alertmanager"),
            };
        }
        if self.fallback_config().is_some_and(|cfg| !cfg.is_empty()) {
            return match self.alertmanager_from_fallback_config_async(user).await {
                Ok(am) => serve_alertmanager_async(&am, &request).await,
                Err(e) if e.contains(ERR_NOT_UPLOADING_FALLBACK) => {
                    text_http_response(406, "Not initializing the Alertmanager")
                }
                Err(_) => text_http_response(500, "Failed to initialize the Alertmanager"),
            };
        }
        text_http_response(412, "the Alertmanager is not configured")
    }

    fn touch_user(&self, user: &str) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        self.last_request_time.lock().insert(user.to_string(), now);
    }

    pub fn start_alertmanager(&self, user: &str) -> Result<Arc<Alertmanager>, String> {
        if !self.is_user_owned(user) {
            self.last_request_time.lock().remove(user);
            return Err(format!(
                "user not owned by this instance: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        let cfg = self
            .store_get_config_sync(user)
            .ok_or_else(|| ERR_CONFIG_NOT_FOUND.to_string())?;
        self.set_config(&cfg)
    }

    fn store_get_config_sync(&self, user: &str) -> Option<AlertConfigDesc> {
        self.configs_cache.read().get(user).cloned()
    }

    fn alertmanager_from_fallback_config_sync(
        &self,
        user: &str,
    ) -> Result<Arc<Alertmanager>, String> {
        if !self.is_user_owned(user) {
            return Err(format!(
                "user not owned by this instance: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        if self.store_get_config_sync(user).is_some() {
            return Err(format!(
                "user has a configuration: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        let desc = AlertConfigDesc {
            user: user.to_string(),
            raw_config: String::new(),
            templates: Vec::new(),
        };
        futures::executor::block_on(self.store.set_alert_config(&desc))
            .map_err(|e| e.to_string())?;
        self.configs_cache
            .write()
            .insert(user.to_string(), desc.clone());
        self.set_config(&desc)
    }

    async fn alertmanager_from_fallback_config_async(
        &self,
        user: &str,
    ) -> Result<Arc<Alertmanager>, String> {
        if !self.is_user_owned(user) {
            return Err(format!(
                "user not owned by this instance: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        match self.store.get_alert_config(user).await {
            Ok(_) => {
                return Err(format!(
                    "user has a configuration: {ERR_NOT_UPLOADING_FALLBACK}"
                ))
            }
            Err(e) if crate::alertstore::is_not_found(&e) => {}
            Err(e) => return Err(format!("failed to check for existing configuration: {e}")),
        }
        let desc = AlertConfigDesc {
            user: user.to_string(),
            raw_config: String::new(),
            templates: Vec::new(),
        };
        self.store
            .set_alert_config(&desc)
            .await
            .map_err(|e| e.to_string())?;
        self.configs_cache
            .write()
            .insert(user.to_string(), desc.clone());
        self.set_config(&desc)
    }

    pub fn remove_cached_config(&self, user: &str) {
        self.configs_cache.write().remove(user);
    }

    pub fn clear_last_request_time(&self) {
        self.last_request_time.lock().clear();
    }

    pub async fn start_alertmanager_from_store(
        &self,
        user: &str,
    ) -> Result<Arc<Alertmanager>, String> {
        if !self.is_user_owned(user) {
            self.last_request_time.lock().remove(user);
            return Err(format!(
                "user not owned by this instance: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        let cfg = self
            .store
            .get_alert_config(user)
            .await
            .map_err(|e| e.to_string())?;
        self.set_config(&cfg)
    }

    pub async fn alertmanager_from_fallback_config(
        &self,
        user: &str,
    ) -> Result<Arc<Alertmanager>, String> {
        if !self.is_user_owned(user) {
            return Err(format!(
                "user not owned by this instance: {ERR_NOT_UPLOADING_FALLBACK}"
            ));
        }
        match self.store.get_alert_config(user).await {
            Ok(_) => {
                return Err(format!(
                    "user has a configuration: {ERR_NOT_UPLOADING_FALLBACK}"
                ))
            }
            Err(e) if crate::alertstore::is_not_found(&e) => {}
            Err(e) => return Err(format!("failed to check for existing configuration: {e}")),
        }
        let desc = AlertConfigDesc {
            user: user.to_string(),
            raw_config: String::new(),
            templates: Vec::new(),
        };
        self.store
            .set_alert_config(&desc)
            .await
            .map_err(|e| e.to_string())?;
        self.set_config(&desc)
    }

    pub fn update_state(&self, user: Option<&str>, part: &Part) -> UpdateStateResponse {
        let Some(user) = user else {
            return UpdateStateResponse {
                status: crate::alertmanagerpb::UpdateStateStatus::MergeError as i32,
                error: "no org id".into(),
            };
        };
        let Some(am) = self.get(user) else {
            return UpdateStateResponse {
                status: crate::alertmanagerpb::UpdateStateStatus::UserNotFound as i32,
                error: "alertmanager for this user does not exists".into(),
            };
        };
        if let Err(e) = am.merge_partial_external_state(part) {
            return UpdateStateResponse {
                status: crate::alertmanagerpb::UpdateStateStatus::MergeError as i32,
                error: e,
            };
        }
        UpdateStateResponse {
            status: crate::alertmanagerpb::UpdateStateStatus::Ok as i32,
            error: String::new(),
        }
    }

    pub fn read_state(&self, user: Option<&str>) -> ReadStateResponse {
        let Some(user) = user else {
            return ReadStateResponse {
                status: crate::alertmanagerpb::ReadStateStatus::ReadError as i32,
                error: "no org id".into(),
                state: None,
            };
        };
        let Some(am) = self.get(user) else {
            return ReadStateResponse {
                status: crate::alertmanagerpb::ReadStateStatus::ReadUserNotFound as i32,
                error: "alertmanager for this user does not exists".into(),
                state: None,
            };
        };
        // A replica that has not recovered its state (still settling, or its
        // initial restore failed) would hand out empty state: peers would
        // bootstrap empty from it instead of falling back to storage.
        if am
            .replicated_state()
            .is_some_and(|s| !s.ready() || !s.is_restored())
        {
            return ReadStateResponse {
                status: crate::alertmanagerpb::ReadStateStatus::ReadError as i32,
                error: "alertmanager state for this user has not settled yet".into(),
                state: None,
            };
        }
        match am.get_full_state() {
            Ok(state) => ReadStateResponse {
                status: crate::alertmanagerpb::ReadStateStatus::ReadOk as i32,
                error: String::new(),
                state: Some(state),
            },
            Err(e) => ReadStateResponse {
                status: crate::alertmanagerpb::ReadStateStatus::ReadError as i32,
                error: e,
                state: None,
            },
        }
    }

    pub fn status_handler(&self) -> crate::alertmanager_http::HttpResponse {
        crate::alertmanager_http::status_handler(self.state.read().as_str())
    }

    pub fn ring_handler(
        &self,
        ring_page: impl FnOnce() -> String,
    ) -> crate::alertmanager_http::HttpResponse {
        if *self.state.read() != ServiceState::Running {
            return crate::alertmanager_http::write_ring_status_message(
                crate::alertmanager_http::STATUS_NOT_RUNNING,
            );
        }
        crate::alertmanager_http::write_ring_status_message(&ring_page())
    }

    pub async fn get_user_config_api(&self, user: Option<&str>) -> ApiResponse {
        get_user_config(self.store.as_ref(), user).await
    }

    pub async fn set_user_config_api(&self, user: Option<&str>, payload: &[u8]) -> ApiResponse {
        let limits = self.limits.read().clone();
        let limits = limits.as_deref().unwrap_or(&());
        set_user_config(self.store.as_ref(), user, payload, limits, &self.cfg).await
    }

    pub async fn delete_user_config_api(&self, user: Option<&str>) -> ApiResponse {
        delete_user_config(self.store.as_ref(), user).await
    }

    pub async fn list_all_configs_api(&self) -> ApiResponse {
        list_all_configs(self.store.as_ref()).await
    }
}

fn tenant_http_request(
    am: &Alertmanager,
    request: &HttpRequest,
) -> Result<axum::http::Request<axum::body::Body>, HttpResponse> {
    let mut path = if request.url.is_empty() {
        "/".to_string()
    } else {
        url::Url::parse(&request.url)
            .map(|u| {
                let mut p = u.path().to_string();
                if let Some(q) = u.query() {
                    p.push('?');
                    p.push_str(q);
                }
                p
            })
            .unwrap_or_else(|_| request.url.clone())
    };
    let prefix = am_external_path(am);
    if !prefix.is_empty() && prefix != "/" {
        if let Some(rest) = path.strip_prefix(&prefix) {
            path = if rest.is_empty() { "/".into() } else { rest.to_string() };
        }
    }
    let method = if request.method.is_empty() {
        "GET"
    } else {
        request.method.as_str()
    };
    let mut builder = axum::http::Request::builder()
        .method(method)
        .uri(path);
    for h in &request.headers {
        for value in &h.values {
            builder = builder.header(h.key.as_str(), value);
        }
    }
    builder
        .body(axum::body::Body::from(request.body.clone()))
        .map_err(|e| text_http_response(400, &e.to_string()))
}

fn am_external_path(am: &Alertmanager) -> String {
    url::Url::parse(&am.external_url)
        .map(|u| u.path().to_string())
        .unwrap_or_else(|_| am.external_url.clone())
}

/// Converts HTTP response headers into Alertmanager httpgrpc headers, canonicalizing
/// keys and grouping repeated values in order while stripping Content-Length.
pub fn response_headers_to_httpgrpc(
    header_map: &axum::http::HeaderMap,
) -> Vec<crate::alertmanagerpb::HttpHeader> {
    let mut headers: Vec<crate::alertmanagerpb::HttpHeader> = Vec::new();
    for (k, v) in header_map {
        if k == axum::http::header::CONTENT_LENGTH {
            continue;
        }
        let key = mimir_proto::httpgrpcpb::canonical_header_key(k.as_str());
        let value = v.to_str().unwrap_or_default().to_string();
        match headers.iter_mut().find(|h| h.key == key) {
            Some(h) => h.values.push(value),
            None => headers.push(crate::alertmanagerpb::HttpHeader {
                key,
                values: vec![value],
            }),
        }
    }
    headers
}

async fn route_tenant_request(
    engine: Arc<crate::api::v2::engine::AlertmanagerEngine>,
    request: axum::http::Request<axum::body::Body>,
) -> HttpResponse {
    use tower::ServiceExt;
    let Ok(response) = crate::api::v2::router(engine).oneshot(request).await;
    let code = response.status().as_u16() as i32;
    let headers = response_headers_to_httpgrpc(response.headers());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .map(|b| b.to_vec())
        .unwrap_or_default();
    HttpResponse { code, headers, body }
}

async fn serve_alertmanager_async(am: &Alertmanager, request: &HttpRequest) -> HttpResponse {
    let Some(engine) = am.api_engine() else {
        return text_http_response(500, "Alertmanager is not initialized");
    };
    let _permit = match get_permit(am, request) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    match tenant_http_request(am, request) {
        Ok(req) => route_tenant_request(engine, req).await,
        Err(resp) => resp,
    }
}

fn get_permit(
    am: &Alertmanager,
    request: &HttpRequest,
) -> Result<Option<crate::alertmanager::GetPermit>, HttpResponse> {
    if !request.method.eq_ignore_ascii_case("GET") {
        return Ok(None);
    }
    am.try_acquire_get()
        .map(Some)
        .map_err(|msg| text_http_response(503, &msg))
}

fn serve_alertmanager(am: &Alertmanager, request: &HttpRequest) -> HttpResponse {
    let Some(engine) = am.api_engine() else {
        return text_http_response(500, "Alertmanager is not initialized");
    };
    let _permit = match get_permit(am, request) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let request = match tenant_http_request(am, request) {
        Ok(req) => req,
        Err(resp) => return resp,
    };
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build tenant HTTP runtime");
        let _ = tx.send(rt.block_on(route_tenant_request(engine, request)));
    });
    rx.recv()
        .unwrap_or_else(|_| text_http_response(500, "Alertmanager HTTP router failed"))
}

fn text_http_response(code: i32, message: &str) -> HttpResponse {
    HttpResponse {
        code,
        headers: Vec::new(),
        body: format!("{message}\n").into_bytes(),
    }
}

pub fn shard_by_user(user_id: &str) -> u32 {
    let mut h: u32 = 0x811c9dc5;
    for b in user_id.as_bytes() {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x01000193);
    }
    h
}

pub fn fingerprint(desc: &AlertConfigDesc) -> u64 {
    fn fnv64a(bytes: &[u8]) -> u64 {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        hash
    }
    fn write_bytes(hash: &mut Vec<u8>, bytes: &[u8]) {
        hash.extend_from_slice(bytes);
        hash.push(0xff);
    }
    let mut main = Vec::new();
    write_bytes(&mut main, desc.user.as_bytes());
    write_bytes(&mut main, desc.raw_config.as_bytes());
    let result = fnv64a(&main);
    let mut templates_fp = 0u64;
    for template in &desc.templates {
        let mut bytes = Vec::new();
        write_bytes(&mut bytes, template.filename.as_bytes());
        write_bytes(&mut bytes, template.body.as_bytes());
        templates_fp ^= fnv64a(&bytes);
    }
    let mut combined = Vec::new();
    write_bytes(&mut combined, &result.to_le_bytes());
    write_bytes(&mut combined, &templates_fp.to_le_bytes());
    fnv64a(&combined)
}

pub fn validate_template_filename(filename: &str) -> Result<(), String> {
    crate::api::validate_template_filename(filename)
}

pub fn safe_template_filepath(dir: &Path, template_name: &str) -> Result<PathBuf, String> {
    crate::api::safe_template_filepath(dir, template_name)
}

pub fn store_template_file(path: &Path, content: &str) -> Result<bool, String> {
    crate::api::store_template_file(path, content)
}

/// Ring-based replicator for one tenant's replicated state (Go
/// `MultitenantAlertmanager.ReplicateStateForUser` /
/// `ReadFullStateForUser`).
async fn send_to_peer(
    pool: Arc<dyn crate::alertmanager_client::ClientsPool>,
    addr: &str,
    user_id: &str,
    part: &Part,
) -> Result<(), ReplicateError> {
    let send = async {
        let client = pool
            .get_client_for(addr)
            .await
            .map_err(ReplicateError::Message)?;
        client
            .update_state(user_id, part)
            .await
            .map_err(ReplicateError::Message)
    };
    let resp = tokio::time::timeout(crate::state_replication::DEFAULT_PEER_SEND_TIMEOUT, send)
        .await
        .map_err(|_| ReplicateError::Message("context deadline exceeded".into()))??;
    if resp.status != crate::alertmanagerpb::UpdateStateStatus::Ok as i32 {
        let status = resp
            .status_enum()
            .map_or_else(|| resp.status.to_string(), |s| format!("{s:?}"));
        return Err(ReplicateError::Rejected(format!(
            "peer {addr} rejected state for key {}: {status}: {}",
            part.key, resp.error
        )));
    }
    Ok(())
}

pub struct MultitenantReplicator {
    ring: Arc<RwLock<Option<Arc<dyn ShardingRing>>>>,
    clients_pool: Arc<RwLock<Option<Arc<dyn crate::alertmanager_client::ClientsPool>>>>,
    /// Peer sends that outlive the foreground call once it has its quorum, as
    /// dskit's `DoBatch` callbacks do. Owned by the tenant: aborted on
    /// `shutdown` or when the replicator is dropped.
    in_flight: Mutex<tokio::task::JoinSet<()>>,
}

impl MultitenantReplicator {
    fn replicas(&self, user_id: &str) -> Result<(Vec<RingInstance>, String), ReplicateError> {
        let Some(ring) = self.ring.read().clone() else {
            return Ok((Vec::new(), String::new()));
        };
        let instances = ring
            .get(shard_by_user(user_id))
            .map_err(ReplicateError::Message)?;
        Ok((instances, ring.instance_addr()))
    }

    fn pool(&self) -> Result<Arc<dyn crate::alertmanager_client::ClientsPool>, ReplicateError> {
        self.clients_pool
            .read()
            .clone()
            .ok_or_else(|| ReplicateError::Message("alertmanager clients pool not configured".into()))
    }

    fn peers_of(&self, user_id: &str) -> Result<(Vec<RingInstance>, bool), ReplicateError> {
        let (instances, self_addr) = self.replicas(user_id)?;
        let instances_len = instances.len();
        let peers: Vec<_> = instances
            .into_iter()
            .filter(|i| i.addr != self_addr)
            .collect();
        let self_in_set = peers.len() < instances_len;
        Ok((peers, self_in_set))
    }
}

fn log_peer_outcome(user_id: &str, peer: &str, key: &str, result: &Result<(), ReplicateError>) {
    match result {
        Err(ReplicateError::Rejected(e)) => {
            tracing::error!(user = %user_id, peer = %peer, key = %key, err = %e, "state replication failed");
        }
        Err(e) => {
            tracing::warn!(user = %user_id, peer = %peer, key = %key, err = ?e, "failed to replicate state to peer");
        }
        Ok(()) => {}
    }
}

#[async_trait::async_trait]
impl Replicator for MultitenantReplicator {
    /// Go `ReplicateStateForUser`: `DoBatch` with the ignore-unhealthy
    /// strategy needs one success; this instance counts as one, and a peer
    /// answering with a non-OK status counts as one too.
    async fn replicate_state_for_user(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        let (peers, self_in_set) = self.peers_of(user_id)?;
        if peers.is_empty() {
            return Ok(());
        }
        let pool = self.pool()?;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Result<(), ReplicateError>>();
        {
            let mut in_flight = self.in_flight.lock();
            while in_flight.try_join_next().is_some() {}
            for peer in peers {
                let pool = pool.clone();
                let tx = tx.clone();
                let user_id = user_id.to_string();
                let part = part.clone();
                in_flight.spawn(async move {
                    let result = send_to_peer(pool, &peer.addr, &user_id, &part).await;
                    log_peer_outcome(&user_id, &peer.addr, &part.key, &result);
                    let _ = tx.send(result);
                });
            }
        }
        drop(tx);
        if self_in_set {
            return Ok(());
        }
        let mut last_err = None;
        while let Some(result) = rx.recv().await {
            match result {
                Ok(()) | Err(ReplicateError::Rejected(_)) => return Ok(()),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| ReplicateError::Message("no peers to replicate to".into())))
    }

    async fn replicate_state_for_user_to_all(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        use futures::StreamExt;
        let (peers, _) = self.peers_of(user_id)?;
        if peers.is_empty() {
            return Ok(());
        }
        let pool = self.pool()?;
        let mut sends: futures::stream::FuturesUnordered<_> = peers
            .iter()
            .map(|peer| {
                let pool = pool.clone();
                async move {
                    let result = send_to_peer(pool, &peer.addr, user_id, part).await;
                    log_peer_outcome(user_id, &peer.addr, &part.key, &result);
                    result
                }
            })
            .collect();
        let mut failure = None;
        while let Some(result) = sends.next().await {
            if let Err(e) = result {
                failure.get_or_insert(e);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn shutdown(&self) {
        self.in_flight.lock().abort_all();
    }

    fn position_for_user(&self, user_id: &str) -> usize {
        let Some(ring) = self.ring.read().clone() else {
            return 0;
        };
        if ring.replication_factor() <= 1 {
            return 0;
        }
        match ring.get(shard_by_user(user_id)) {
            Ok(instances) => instances
                .iter()
                .position(|i| i.addr == ring.instance_addr())
                .unwrap_or(0),
            Err(_) => 0,
        }
    }

    fn confirmed_position_for_user(&self, user_id: &str) -> Option<usize> {
        let Some(ring) = self.ring.read().clone() else {
            return Some(0);
        };
        let instances = ring.get(shard_by_user(user_id)).ok()?;
        let addr = ring.instance_addr();
        instances.iter().position(|i| i.addr == addr)
    }

    async fn read_full_state_for_user(
        &self,
        user_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<FullState>, ReplicateError> {
        let (instances, self_addr) = self.replicas(user_id)?;
        let addrs: Vec<String> = instances
            .into_iter()
            .map(|i| i.addr)
            .filter(|addr| *addr != self_addr)
            .collect();
        let pool = if addrs.is_empty() {
            None
        } else {
            Some(self.pool()?)
        };
        let mut reads: futures::stream::FuturesUnordered<_> = addrs
            .iter()
            .map(|addr| {
                let pool = pool.clone();
                async move {
                    let pool = pool?;
                    let client = pool.get_client_for(addr).await.ok()?;
                    client
                        .read_state(user_id, &crate::alertmanagerpb::ReadStateRequest {})
                        .await
                        .ok()
                }
            })
            .collect();
        let mut responses = Vec::with_capacity(addrs.len());
        // Replicas still pending at the deadline count as failed reads; the
        // ones that already answered are kept.
        while let Ok(Some(resp)) =
            tokio::time::timeout_at(deadline, futures::StreamExt::next(&mut reads)).await
        {
            responses.extend(resp);
        }
        let mut results = Vec::new();
        let mut not_found = 0usize;
        for resp in responses {
            if resp.status == crate::alertmanagerpb::ReadStateStatus::ReadOk as i32 {
                results.extend(resp.state);
            } else if resp.status == crate::alertmanagerpb::ReadStateStatus::ReadUserNotFound as i32
            {
                not_found += 1;
            }
        }
        if not_found == addrs.len() {
            return Err(ReplicateError::AllReplicasUserNotFound);
        }
        if results.is_empty() {
            return Err(ReplicateError::Message(
                "failed to read state from any replica".into(),
            ));
        }
        Ok(results)
    }
}

#[async_trait::async_trait]
impl Replicator for MultitenantAlertmanager {
    async fn replicate_state_for_user(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        self.shared_replicator
            .get_or_init(|| self.replicator())
            .replicate_state_for_user(user_id, part)
            .await
    }

    async fn replicate_state_for_user_to_all(
        &self,
        user_id: &str,
        part: &Part,
    ) -> Result<(), ReplicateError> {
        self.shared_replicator
            .get_or_init(|| self.replicator())
            .replicate_state_for_user_to_all(user_id, part)
            .await
    }

    fn position_for_user(&self, user_id: &str) -> usize {
        self.get_position_for_user(user_id)
    }

    fn confirmed_position_for_user(&self, user_id: &str) -> Option<usize> {
        self.replicator().confirmed_position_for_user(user_id)
    }

    async fn read_full_state_for_user(
        &self,
        user_id: &str,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<FullState>, ReplicateError> {
        self.replicator()
            .read_full_state_for_user(user_id, deadline)
            .await
    }
}

impl From<AllReplicasUserNotFound> for ReplicateError {
    fn from(_: AllReplicasUserNotFound) -> Self {
        Self::AllReplicasUserNotFound
    }
}

#[cfg(test)]
mod multitenant_test_store {
    include!("test_store.rs");
}

#[cfg(test)]
mod tests;
