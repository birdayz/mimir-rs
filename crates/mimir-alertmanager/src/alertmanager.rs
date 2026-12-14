//! Per-tenant Alertmanager instance.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager.go

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::alertspb::AlertConfigDesc;
use crate::api::v2::engine::AlertmanagerEngine;
use crate::config::Config as AmConfig;
use crate::dispatch::{Dispatcher, Route};
use crate::firewall::{FirewallPolicyProvider, ReceiverFirewallPolicy};
use crate::inhibit::{Inhibitor, Marker};
use crate::provider::mem::MemAlerts;
use crate::provider::GcResult;
use crate::silence::{Silencer, Silences};
use crate::util::config_fingerprint;

#[derive(Debug, Clone)]
pub struct Config {
    pub user: String,
    pub raw_config: String,
    pub config: AmConfig,
    pub templates: BTreeMap<String, String>,
}

impl Config {
    pub fn from_desc(desc: &AlertConfigDesc) -> Result<Self, String> {
        let config = AmConfig::load(&desc.raw_config)?;
        Ok(Self {
            user: desc.user.clone(),
            raw_config: desc.raw_config.clone(),
            config,
            templates: crate::alertspb::parse_templates(desc),
        })
    }

    pub fn fingerprint(&self) -> u64 {
        config_fingerprint(&AlertConfigDesc {
            user: self.user.clone(),
            raw_config: self.raw_config.clone(),
            templates: self
                .templates
                .iter()
                .map(|(filename, body)| crate::alertspb::TemplateDesc {
                    filename: filename.clone(),
                    body: body.clone(),
                })
                .collect(),
        })
    }
}

pub struct Alertmanager {
    pub config: Arc<parking_lot::RwLock<Config>>,
    pub external_url: String,
    pub marker: Arc<Marker>,
    pub alerts: Arc<MemAlerts>,
    pub silences: Arc<Silences>,
    pub silencer: Arc<Silencer>,
    pub dispatcher: Arc<parking_lot::RwLock<Option<Arc<Dispatcher>>>>,
    pub inhibitor: parking_lot::RwLock<Option<Arc<Inhibitor>>>,
    pub api_engine: parking_lot::RwLock<Option<Arc<AlertmanagerEngine>>>,
    pub dispatch_worker: parking_lot::RwLock<Option<Arc<crate::dispatch::DispatchWorker>>>,
    pub notification_log: Arc<parking_lot::RwLock<crate::nflog::Log>>,
    pub receiver_firewall: parking_lot::RwLock<Option<FirewallPolicyProvider>>,
    runtime: parking_lot::Mutex<Option<Arc<crate::dispatch::ServiceRuntime>>>,
    state: parking_lot::RwLock<Option<Arc<crate::state_replication::ReplicatedState>>>,
    persister: parking_lot::RwLock<Option<Arc<crate::state_persister::StatePersister>>>,
    peer_timeout: parking_lot::RwLock<Duration>,
    reload_mu: parking_lot::Mutex<()>,
    stop_mu: parking_lot::Mutex<()>,
    stopped: AtomicBool,
    tenant_data_dir: Option<std::path::PathBuf>,
    maintenance: parking_lot::Mutex<Option<Maintenance>>,
    alerts_gc: parking_lot::Mutex<Option<Maintenance>>,
    pub metrics: Arc<crate::tenant_metrics::TenantMetrics>,
    alerts_limiter: Arc<TenantAlertsLimiter>,
    tenant_limits: parking_lot::RwLock<Option<TenantLimits>>,
    max_concurrent_gets: std::sync::atomic::AtomicUsize,
    gets_in_flight: Arc<std::sync::atomic::AtomicUsize>,
}

/// Releases one slot of the per-tenant concurrent GET limit on drop.
pub struct GetPermit(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for GetPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Live per-tenant view of the multitenant limits; re-read on every use.
#[derive(Clone)]
pub struct TenantLimits {
    pub limits: Arc<parking_lot::RwLock<Option<Arc<dyn crate::api::ConfigLimits>>>>,
    pub user: String,
}

impl TenantLimits {
    fn read<T>(&self, default: T, f: impl FnOnce(&dyn crate::api::ConfigLimits, &str) -> T) -> T {
        match self.limits.read().as_ref() {
            Some(l) => f(l.as_ref(), &self.user),
            None => default,
        }
    }
}

struct TenantRateLimits {
    limits: TenantLimits,
    integration: String,
}

impl crate::rate_limited_notifier::RateLimits for TenantRateLimits {
    fn rate_limit(&self) -> f64 {
        self.limits
            .read(f64::INFINITY, |l, u| l.notification_rate_limit(u, &self.integration))
    }
    fn burst(&self) -> i32 {
        self.limits
            .read(i32::MAX, |l, u| l.notification_burst_size(u, &self.integration))
    }
}

fn default_get_concurrency() -> usize {
    std::thread::available_parallelism().map_or(8, |n| n.get()).max(8)
}

struct Maintenance {
    stop: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

/// Go `maintenancePeriod`.
pub const MAINTENANCE_PERIOD: Duration = Duration::from_secs(15 * 60);
/// Go `mem.NewAlerts(ctx, 30*time.Minute, ...)`.
pub const DEFAULT_ALERTS_GC_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// Go `notificationLogSnapshot`.
pub const NOTIFICATION_LOG_SNAPSHOT: &str = "notifications";
/// Go `silencesSnapshot`.
pub const SILENCES_SNAPSHOT: &str = "silences";

/// Go `openReplace` + `replaceFile.Close`: write `<file>.<rand hex>`, then
/// rename it over `file`.
fn replace_file(
    path: &std::path::Path,
    write: impl FnOnce(&mut std::fs::File) -> Result<u64, String>,
) -> Result<u64, String> {
    let tmp = std::path::PathBuf::from(format!(
        "{}.{:x}",
        path.display(),
        rand::random::<u64>() >> 1
    ));
    let mut file = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
    let size = write(&mut file)?;
    file.sync_all().map_err(|e| e.to_string())?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
    Ok(size)
}

impl Alertmanager {
    pub fn new(config: Config) -> Self {
        Self::with_retention(config, Duration::ZERO)
    }

    pub fn with_retention(config: Config, retention: Duration) -> Self {
        Self::with_silence_limits(config, retention, crate::silence::Limits::default())
    }

    pub fn with_silence_limits(
        config: Config,
        retention: Duration,
        limits: crate::silence::Limits,
    ) -> Self {
        let metrics = Arc::new(crate::tenant_metrics::TenantMetrics::new());
        let alerts = Arc::new(MemAlerts::new());
        let silences = Arc::new(Silences::with_limits(retention, limits));
        silences.set_metrics(Arc::clone(&metrics));
        let silencer = Arc::new(Silencer::new(silences.clone()));
        let notification_log = crate::nflog::Log::new(retention);
        notification_log.set_metrics(Arc::clone(&metrics));
        let marker = Arc::new(Marker::new());
        let dispatcher: Arc<parking_lot::RwLock<Option<Arc<Dispatcher>>>> =
            Arc::new(parking_lot::RwLock::new(None));
        let alerts_limiter = Arc::new(TenantAlertsLimiter::new(metrics.insert_limited.clone()));
        alerts.set_callback(alerts_limiter.clone());
        register_tenant_collectors(&metrics, &dispatcher, &marker, &silences, &alerts_limiter);
        Self {
            config: Arc::new(parking_lot::RwLock::new(config)),
            external_url: String::new(),
            marker,
            alerts,
            silences,
            silencer,
            dispatcher,
            inhibitor: parking_lot::RwLock::new(None),
            api_engine: parking_lot::RwLock::new(None),
            dispatch_worker: parking_lot::RwLock::new(None),
            notification_log: Arc::new(parking_lot::RwLock::new(notification_log)),
            receiver_firewall: parking_lot::RwLock::new(None),
            runtime: parking_lot::Mutex::new(None),
            state: parking_lot::RwLock::new(None),
            persister: parking_lot::RwLock::new(None),
            peer_timeout: parking_lot::RwLock::new(Duration::ZERO),
            reload_mu: parking_lot::Mutex::new(()),
            stop_mu: parking_lot::Mutex::new(()),
            stopped: AtomicBool::new(false),
            tenant_data_dir: None,
            maintenance: parking_lot::Mutex::new(None),
            alerts_gc: parking_lot::Mutex::new(None),
            metrics,
            alerts_limiter,
            tenant_limits: parking_lot::RwLock::new(None),
            max_concurrent_gets: std::sync::atomic::AtomicUsize::new(default_get_concurrency()),
            gets_in_flight: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Alertmanager `api.New` `Concurrency`: values below 1 mean max(GOMAXPROCS, 8).
    pub fn set_max_concurrent_get_requests(&self, n: isize) {
        let n = if n < 1 { default_get_concurrency() } else { n as usize };
        self.max_concurrent_gets.store(n, Ordering::SeqCst);
    }

    /// Alertmanager `limitHandler`: `Err` carries the 503 body when the limit is hit.
    pub fn try_acquire_get(&self) -> Result<GetPermit, String> {
        let max = self.max_concurrent_gets.load(Ordering::SeqCst);
        let prev = self.gets_in_flight.fetch_add(1, Ordering::SeqCst);
        if prev >= max {
            self.gets_in_flight.fetch_sub(1, Ordering::SeqCst);
            self.metrics.get_concurrency_exceeded.inc();
            return Err(format!(
                "Limit of concurrent GET requests reached ({max}), try again later."
            ));
        }
        Ok(GetPermit(Arc::clone(&self.gets_in_flight)))
    }

    /// Go `New`: silences, dispatcher and notifier limits are read live from
    /// the tenant limits.
    pub fn set_tenant_limits(&self, limits: TenantLimits) {
        let l = limits.clone();
        let max_silences: Arc<dyn Fn() -> i32 + Send + Sync> =
            Arc::new(move || l.read(0, |l, u| l.alertmanager_max_silences_count(u)));
        let l = limits.clone();
        let max_size: Arc<dyn Fn() -> i32 + Send + Sync> =
            Arc::new(move || l.read(0, |l, u| l.alertmanager_max_silence_size_bytes(u)));
        self.silences.set_limits(crate::silence::Limits {
            max_silences: Some(max_silences),
            max_silence_size_bytes: Some(max_size),
        });
        *self.tenant_limits.write() = Some(limits);
    }

    /// The per-tenant registry Go `alertmanager.New` receives.
    pub fn registry(&self) -> Arc<prometheus::Registry> {
        Arc::clone(&self.metrics.registry)
    }

    /// Go `newAlertsLimiter(tenant, limits, reg)`: limits are read on every
    /// store.
    pub fn set_alert_limits(&self, limits: AlertLimitsFn) {
        *self.alerts_limiter.limits.write() = Some(limits);
    }

    /// Go `nflog.New` / `silence.New` with `SnapshotFile` under the tenant data
    /// directory: load an existing snapshot; a missing file is not an error.
    pub fn set_tenant_data_dir(&mut self, dir: std::path::PathBuf) -> Result<(), String> {
        let nflog_file = dir.join(NOTIFICATION_LOG_SNAPSHOT);
        match std::fs::File::open(&nflog_file) {
            Ok(f) => self
                .notification_log
                .write()
                .load_snapshot(std::io::BufReader::new(f))
                .map_err(|e| format!("failed to create notification log: {e}"))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("failed to create notification log: {e}")),
        }
        let silences_file = dir.join(SILENCES_SNAPSHOT);
        match std::fs::File::open(&silences_file) {
            Ok(f) => self
                .silences
                .load_snapshot(std::io::BufReader::new(f))
                .map_err(|e| format!("failed to create silences: {e}"))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("failed to create silences: {e}")),
        }
        self.tenant_data_dir = Some(dir);
        Ok(())
    }

    /// One Go `Log.Maintenance` / `Silences.Maintenance` pass for both: GC,
    /// then snapshot to the tenant data directory. Returns the snapshot sizes.
    pub fn run_maintenance(&self) -> (Result<u64, String>, Result<u64, String>) {
        let (nflog, silences) = self.run_maintenance_inner();
        self.metrics.nflog.observe_maintenance(&nflog);
        self.metrics.silences.observe_maintenance(&silences);
        (nflog, silences)
    }

    fn run_maintenance_inner(&self) -> (Result<u64, String>, Result<u64, String>) {
        let dir = self.tenant_data_dir.clone();
        let nflog = (|| {
            let log = self.notification_log.read();
            log.gc().map_err(|e| e.to_string())?;
            match &dir {
                Some(dir) => replace_file(&dir.join(NOTIFICATION_LOG_SNAPSHOT), |f| {
                    log.snapshot(f).map_err(|e| e.to_string())
                }),
                None => Ok(0),
            }
        })();
        let silences = (|| {
            self.silences.gc().map_err(|e| e.to_string())?;
            match &dir {
                Some(dir) => replace_file(&dir.join(SILENCES_SNAPSHOT), |f| {
                    self.silences.snapshot(f).map_err(|e| e.to_string())
                }),
                None => Ok(0),
            }
        })();
        (nflog, silences)
    }

    /// Run maintenance every `period` and once more on stop (Go runs the
    /// shutdown snapshot when a snapshot file is configured).
    pub fn start_maintenance(self: &Arc<Self>, period: Duration) {
        self.start_maintenance_with_gc_interval(period, DEFAULT_ALERTS_GC_INTERVAL);
    }

    fn start_maintenance_with_gc_interval(
        self: &Arc<Self>,
        period: Duration,
        alerts_gc_interval: Duration,
    ) {
        self.start_alerts_gc(alerts_gc_interval);
        if period.is_zero() {
            return;
        }
        let mut slot = self.maintenance.lock();
        if slot.is_some() || self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let stop = Arc::new(tokio::sync::Notify::new());
        let weak = Arc::downgrade(self);
        let stopped = stop.clone();
        let task = self.runtime().handle().spawn(async move {
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = stopped.notified() => break,
                }
                let Some(am) = weak.upgrade() else { return };
                let (nflog, silences) = am.run_maintenance();
                if let Err(e) = nflog {
                    tracing::error!(user = %am.user(), component = "nflog", err = %e, "Running maintenance failed");
                }
                if let Err(e) = silences {
                    tracing::error!(user = %am.user(), component = "silences", err = %e, "Running maintenance failed");
                }
            }
            let Some(am) = weak.upgrade() else { return };
            if am.tenant_data_dir.is_none() {
                return;
            }
            let (nflog, silences) = am.run_maintenance();
            if let Err(e) = nflog {
                tracing::error!(user = %am.user(), component = "nflog", err = %e, "Creating shutdown snapshot failed");
            }
            if let Err(e) = silences {
                tracing::error!(user = %am.user(), component = "silences", err = %e, "Creating shutdown snapshot failed");
            }
        });
        *slot = Some(Maintenance { stop, task });
    }

    /// Go `Alerts.gc` plus the `PostGC` hooks: delete resolved alerts and
    /// forget their marker and silencer state.
    pub fn gc_alerts(&self) -> GcResult {
        let res = self.alerts.gc_sync(Duration::ZERO);
        if !res.deleted.is_empty() {
            self.marker.delete(&res.deleted);
            self.silencer.gc(&res.deleted);
        }
        res
    }

    /// Run `gc_alerts` every `period` until the Alertmanager stops.
    pub fn start_alerts_gc(self: &Arc<Self>, period: Duration) {
        if period.is_zero() {
            return;
        }
        let mut slot = self.alerts_gc.lock();
        if slot.is_some() || self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let stop = Arc::new(tokio::sync::Notify::new());
        let weak = Arc::downgrade(self);
        let stopped = stop.clone();
        let task = self.runtime().handle().spawn(async move {
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {}
                    _ = stopped.notified() => break,
                }
                let Some(am) = weak.upgrade() else { return };
                let res = am.gc_alerts();
                tracing::debug!(user = %am.user(), deleted = res.count, "Garbage collected alerts");
            }
        });
        *slot = Some(Maintenance { stop, task });
    }

    pub fn user(&self) -> String {
        self.config.read().user.clone()
    }

    pub fn raw_config(&self) -> String {
        self.config.read().raw_config.clone()
    }

    pub fn config_snapshot(&self) -> Config {
        self.config.read().clone()
    }

    pub fn apply_config(&self, conf: &AmConfig, raw_cfg: &str) -> Result<(), String> {
        let templates = self.config.read().templates.clone();
        self.apply_config_with_templates(conf, raw_cfg, templates)
    }

    pub fn set_receiver_firewall(&self, firewall: ReceiverFirewallPolicy) {
        self.set_receiver_firewall_provider(crate::firewall::static_policy(firewall));
    }

    pub fn set_receiver_firewall_provider(&self, provider: FirewallPolicyProvider) {
        *self.receiver_firewall.write() = Some(provider);
    }

    pub fn set_runtime(&self, runtime: Arc<crate::dispatch::ServiceRuntime>) {
        *self.runtime.lock() = Some(runtime);
    }

    /// The service-owned runtime the dispatcher and replication run on.
    pub fn runtime(&self) -> Arc<crate::dispatch::ServiceRuntime> {
        self.runtime
            .lock()
            .get_or_insert_with(crate::dispatch::ServiceRuntime::new)
            .clone()
    }

    /// Register the notification log and silences with the replicated state
    /// (Go `AddState(nflogStateKeyPrefix+user)` / `silencesStateKeyPrefix`),
    /// route their broadcasts through it and start the replication service.
    pub fn enable_state_replication(
        &self,
        state: Arc<crate::state_replication::ReplicatedState>,
        peer_timeout: Duration,
    ) {
        let user = self.user();
        let nflog = state.add_state(
            format!("{NFLOG_STATE_KEY_PREFIX}{user}"),
            Arc::new(NflogClusterState(self.notification_log.clone())),
        );
        self.notification_log
            .read()
            .set_broadcast(Arc::new(move |b: &[u8]| nflog.broadcast(b.to_vec())));
        let silences = state.add_state(
            format!("{SILENCES_STATE_KEY_PREFIX}{user}"),
            self.silences.clone(),
        );
        self.silences
            .set_broadcast(Arc::new(move |b: &[u8]| silences.broadcast(b.to_vec())));
        *self.peer_timeout.write() = peer_timeout;
        *self.state.write() = Some(state.clone());
        self.runtime().handle().spawn(async move {
            let _ = mimir_common::services::start_and_await_running(
                mimir_common::services::ServiceContext::background(),
                state.as_ref(),
            )
            .await;
        });
    }

    pub fn replicated_state(&self) -> Option<Arc<crate::state_replication::ReplicatedState>> {
        self.state.read().clone()
    }

    /// Go `newStatePersister` + `persister.StartAsync`: periodically write
    /// the replicated silences/nflog snapshot to storage. Requires state
    /// replication to be enabled; stopped and joined with the tenant.
    pub fn enable_state_persister(
        &self,
        cfg: crate::state_persister::PersisterConfig,
        store: Arc<dyn crate::alertstore::AlertStore>,
    ) -> Result<(), String> {
        let state = self
            .replicated_state()
            .ok_or("state replication is not enabled")?;
        let persister = Arc::new(crate::state_persister::StatePersister::new(
            cfg,
            self.user(),
            state,
            store,
            Some(&self.metrics.registry),
        ));
        let service = persister.service();
        let _guard = self.stop_mu.lock();
        if self.stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        *self.persister.write() = Some(persister);
        self.runtime().handle().spawn(async move {
            let _ = mimir_common::services::start_and_await_running(
                mimir_common::services::ServiceContext::background(),
                service.as_ref(),
            )
            .await;
        });
        Ok(())
    }

    pub fn state_persister(&self) -> Option<Arc<crate::state_persister::StatePersister>> {
        self.persister.read().clone()
    }

    /// Go `mergePartialExternalState`.
    pub fn merge_partial_external_state(
        &self,
        part: &crate::clusterpb::Part,
    ) -> Result<(), String> {
        match self.replicated_state() {
            Some(state) => state.merge_partial_state(part),
            None => Err("key not found while merging".into()),
        }
    }

    /// Go `getFullState`.
    pub fn get_full_state(&self) -> Result<crate::clusterpb::FullState, String> {
        match self.replicated_state() {
            Some(state) => state.get_full_state(),
            None => Err("state replication is not enabled".into()),
        }
    }

    pub fn apply_config_with_templates(
        &self,
        conf: &AmConfig,
        raw_cfg: &str,
        templates: BTreeMap<String, String>,
    ) -> Result<(), String> {
        let user = self.config.read().user.clone();
        let route = conf.route.clone().ok_or("no route provided in config")?;
        let tenant_limits = self.tenant_limits.read().clone();
        let mut dispatcher = Dispatcher::new(Route::new(&route), conf.intervener())
            .with_metrics(&self.metrics.dispatcher);
        if let Some(tl) = tenant_limits.clone() {
            dispatcher = dispatcher.with_limit(Arc::new(move || {
                tl.read(0, |l, u| l.alertmanager_max_dispatcher_aggregation_groups(u))
            }));
        }
        let dispatcher = Arc::new(dispatcher);
        let inhibitor = Arc::new(Inhibitor::new(&conf.inhibit_rules));
        let silencer = self.silencer.clone();
        let mut engine = AlertmanagerEngine::new(
            self.alerts.clone(),
            self.silences.clone(),
            dispatcher.clone(),
            Arc::new(parking_lot::RwLock::new(conf.clone())),
        );
        engine.silencer = Some(silencer.clone());
        engine.inhibitor = Some(inhibitor.clone());
        engine.metrics = Some(Arc::clone(&self.metrics));
        let engine = Arc::new(engine);

        let template_engine = self.load_templates(&templates)?;
        let firewall = self.receiver_firewall.read().clone();
        let integrations = conf
            .receivers
            .iter()
            .map(|r| {
                crate::notify::build_integrations_with_firewall(r, firewall.clone())
                    .map(|integrations| {
                        let integrations = match &tenant_limits {
                            Some(tl) => integrations
                                .into_iter()
                                .map(|i| self.wrap_rate_limited(i, tl))
                                .collect(),
                            None => integrations,
                        };
                        (r.name.clone(), integrations)
                    })
                    .map_err(|e| format!("failed to build integrations for {}: {e}", r.name))
            })
            .collect::<Result<_, _>>()?;
        let mut worker = crate::dispatch::DispatchWorker::new(
            dispatcher.clone(),
            self.alerts.clone(),
            integrations,
            template_engine,
            self.external_url.clone(),
            self.marker.clone(),
            silencer.clone(),
            inhibitor.clone(),
            conf.intervener(),
            self.notification_log.clone(),
        )
        .with_metrics(Arc::clone(&self.metrics));
        if let Some(state) = self.replicated_state() {
            worker = worker.with_peer(state, *self.peer_timeout.read());
        }
        let worker = Arc::new(worker);
        let runtime = self.runtime();

        // Go `ApplyConfig`: the old dispatcher is stopped (and its in-flight
        // flushes joined) before the replacement starts, so two dispatchers
        // never flush the same due group.
        let _reload = self.reload_mu.lock();
        let old_worker = {
            let _guard = self.stop_mu.lock();
            if self.stopped.load(Ordering::SeqCst) {
                return Ok(());
            }
            self.dispatch_worker.read().clone()
        };
        if let Some(old) = old_worker {
            old.stop();
            old.wait_stopped();
        }
        let _guard = self.stop_mu.lock();
        if self.stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        *self.config.write() = Config {
            user,
            raw_config: raw_cfg.to_string(),
            config: conf.clone(),
            templates,
        };
        *self.dispatcher.write() = Some(dispatcher);
        *self.inhibitor.write() = Some(inhibitor);
        *self.api_engine.write() = Some(engine);
        *self.dispatch_worker.write() = Some(worker.clone());
        worker.start_on(runtime.handle());
        self.metrics
            .config_hash
            .set(crate::tenant_metrics::md5_hash_as_metric_value(raw_cfg.as_bytes()));
        Ok(())
    }

    fn wrap_rate_limited(
        &self,
        integration: crate::notify::Integration,
        tl: &TenantLimits,
    ) -> crate::notify::Integration {
        let name = integration.name.clone();
        let counter = Arc::new(
            self.metrics
                .rate_limited_notifications
                .with_label_values(&[name.as_str()]),
        );
        let limits = Arc::new(TenantRateLimits {
            limits: tl.clone(),
            integration: name,
        });
        integration.wrap_notifier(|n| {
            Arc::new(crate::rate_limited_notifier::RateLimitedNotifier::new(
                n,
                limits,
                Duration::from_secs(10),
                counter,
            ))
        })
    }

    fn load_templates(
        &self,
        templates: &BTreeMap<String, String>,
    ) -> Result<crate::template::Template, String> {
        let mut template =
            crate::template::Template::new(&self.config.read().user).map_err(|e| e.to_string())?;
        for body in templates.values() {
            template.parse(body).map_err(|e| e.to_string())?;
        }
        template.external_url = self.external_url.clone();
        Ok(template)
    }

    pub fn stop(&self) {
        {
            let _guard = self.stop_mu.lock();
            self.stopped.store(true, Ordering::SeqCst);
        }
        if let Some(dispatcher) = self.dispatcher.read().clone() {
            dispatcher.stop();
        }
        if let Some(worker) = self.dispatch_worker.read().clone() {
            worker.stop();
        }
        if let Some(m) = self.maintenance.lock().as_ref() {
            m.stop.notify_one();
        }
        if let Some(m) = self.alerts_gc.lock().as_ref() {
            m.stop.notify_one();
        }
        let persister = self.state_persister();
        let state = self.replicated_state();
        if persister.is_none() && state.is_none() {
            return;
        }
        let rt = self.runtime();
        let _guard = rt.handle().enter();
        if let Some(persister) = persister {
            persister.service().stop_async();
        }
        if let Some(state) = state {
            mimir_common::services::Service::stop_async(state.as_ref());
        }
    }

    /// Stop and join the dispatch worker, including in-flight group flushes,
    /// and the state persister. Stopping cancels a persist up to its PUT and
    /// joins a PUT already issued, so once this returns no PUT of this
    /// tenant's state is still running.
    pub fn stop_and_wait(&self) {
        self.stop();
        if let Some(worker) = self.dispatch_worker.read().clone() {
            worker.wait_stopped();
        }
        if let Some(m) = self.alerts_gc.lock().take() {
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            self.runtime().handle().spawn(async move {
                let _ = m.task.await;
                let _ = done_tx.send(());
            });
            let _ = done_rx.recv();
        }
        if let Some(m) = self.maintenance.lock().take() {
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            self.runtime().handle().spawn(async move {
                let _ = m.task.await;
                let _ = done_tx.send(());
            });
            let _ = done_rx.recv();
        }
        if let Some(persister) = self.state_persister() {
            let service = persister.service();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            self.runtime().handle().spawn(async move {
                let _ = service.await_terminated().await;
                let _ = done_tx.send(());
            });
            let _ = done_rx.recv();
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    pub fn api_engine(&self) -> Option<Arc<AlertmanagerEngine>> {
        self.api_engine.read().clone()
    }
}

pub const NFLOG_STATE_KEY_PREFIX: &str = "nfl:";
pub const SILENCES_STATE_KEY_PREFIX: &str = "sil:";

/// Replicated-state adapter for the notification log.
pub struct NflogClusterState(pub Arc<parking_lot::RwLock<crate::nflog::Log>>);

impl crate::state_replication::ClusterState for NflogClusterState {
    fn marshal_binary(&self) -> Result<Vec<u8>, String> {
        self.0.read().marshal_binary().map_err(|e| e.to_string())
    }
    fn merge(&self, data: &[u8]) -> Result<(), String> {
        self.0.read().merge(data).map_err(|e| e.to_string())
    }
}

impl crate::state_replication::ClusterState for crate::silence::Silences {
    fn marshal_binary(&self) -> Result<Vec<u8>, String> {
        crate::silence::Silences::marshal_binary(self).map_err(|e| e.to_string())
    }
    fn merge(&self, data: &[u8]) -> Result<(), String> {
        crate::silence::Silences::merge(self, data).map_err(|e| e.to_string())
    }
    /// Under retention 0, GC drops an expired silence before a snapshot can
    /// carry it, so a queued expiry is always delivered.
    fn covered_by_snapshot(&self, part: &[u8]) -> bool {
        !crate::silence::only_expiries(part)
    }
}

/// Alert limits used by the per-tenant alerts limiter.
pub trait AlertLimits: Send + Sync {
    fn max_alerts_count(&self) -> i32;
    fn max_alerts_size_bytes(&self) -> i64;
}

impl AlertLimits for () {
    fn max_alerts_count(&self) -> i32 {
        0
    }
    fn max_alerts_size_bytes(&self) -> i64 {
        0
    }
}

/// Per-tenant (max alerts count, max alerts size bytes), read on every store.
pub type AlertLimitsFn = Arc<dyn Fn() -> (i32, i64) + Send + Sync>;

/// Go `alertsLimiter` as the in-memory store's callback: counts insert
/// failures and exposes the tracked count and size.
pub struct TenantAlertsLimiter {
    limiter: parking_lot::Mutex<AlertsLimiter>,
    limits: parking_lot::RwLock<Option<AlertLimitsFn>>,
    failures: prometheus::IntCounter,
}

impl TenantAlertsLimiter {
    fn new(failures: prometheus::IntCounter) -> Self {
        Self {
            limiter: parking_lot::Mutex::new(AlertsLimiter::new(0, 0)),
            limits: parking_lot::RwLock::new(None),
            failures,
        }
    }

    pub fn current_stats(&self) -> (i64, i64) {
        self.limiter.lock().current_stats()
    }
}

impl crate::provider::mem::AlertStoreCallback for TenantAlertsLimiter {
    fn pre_store(&self, alert: &crate::provider::Alert, existing: bool) -> Result<(), String> {
        let (max_count, max_size) = self.limits.read().as_ref().map_or((0, 0), |f| f());
        let mut limiter = self.limiter.lock();
        limiter.set_limits(max_count, max_size);
        limiter.pre_store(alert, existing).inspect_err(|_| self.failures.inc())
    }
    fn post_store(&self, alert: &crate::provider::Alert, existing: bool) {
        self.limiter.lock().post_store(alert, existing);
    }
    fn post_delete(&self, alert: &crate::provider::Alert) {
        self.limiter.lock().post_delete(alert);
    }
}

/// The gather-time collectors Go registers in the tenant registry: the
/// dispatcher's alerts-by-state collector and aggregation group gauge, the
/// silences-by-state gauges and the alerts limiter gauges.
fn register_tenant_collectors(
    metrics: &crate::tenant_metrics::TenantMetrics,
    dispatcher: &Arc<parking_lot::RwLock<Option<Arc<Dispatcher>>>>,
    marker: &Arc<Marker>,
    silences: &Arc<Silences>,
    limiter: &Arc<TenantAlertsLimiter>,
) {
    use crate::tenant_metrics::GaugeFunc;
    let (d, m) = (Arc::clone(dispatcher), Arc::clone(marker));
    metrics.register(GaugeFunc::new(
        "alertmanager_alerts",
        "How many alerts by state.",
        &["state"],
        move || {
            let Some(d) = d.read().clone().filter(|d| !d.is_stopped()) else {
                return Vec::new();
            };
            let (active, suppressed, unprocessed) = d.alert_states(&m);
            [("active", active), ("suppressed", suppressed), ("unprocessed", unprocessed)]
                .into_iter()
                .map(|(state, n)| (vec![("state".to_string(), state.to_string())], n as f64))
                .collect()
        },
    ));
    let d = Arc::clone(dispatcher);
    metrics.register(GaugeFunc::single(
        "alertmanager_dispatcher_aggregation_groups",
        "Number of active aggregation groups",
        move || d.read().as_ref().map_or(0.0, |d| d.aggr_groups_count() as f64),
    ));
    let s = Arc::clone(silences);
    metrics.register(GaugeFunc::new(
        "alertmanager_silences",
        "How many silences by state.",
        &["state"],
        move || {
            [
                crate::silence::SilenceState::Active,
                crate::silence::SilenceState::Pending,
                crate::silence::SilenceState::Expired,
            ]
            .into_iter()
            .map(|state| {
                (
                    vec![(
                        "state".to_string(),
                        match state {
                            crate::silence::SilenceState::Active => "active",
                            crate::silence::SilenceState::Pending => "pending",
                            crate::silence::SilenceState::Expired => "expired",
                        }
                        .to_string(),
                    )],
                    s.count_state(state) as f64,
                )
            })
            .collect()
        },
    ));
    let l = Arc::clone(limiter);
    metrics.register(GaugeFunc::single(
        "alertmanager_alerts_limiter_current_alerts",
        "Number of alerts tracked by alerts limiter.",
        move || l.current_stats().0 as f64,
    ));
    let l = Arc::clone(limiter);
    metrics.register(GaugeFunc::single(
        "alertmanager_alerts_limiter_current_alerts_size_bytes",
        "Total size of alerts tracked by alerts limiter.",
        move || l.current_stats().1 as f64,
    ));
}

/// Limits the number and total size of alerts held by a tenant.
///
/// Ported from the alertsLimiter in alertmanager.go. An alert is unique by
/// its fingerprint; its size is the sum of label names/values, annotation
/// names/values and generator URL bytes.
pub struct AlertsLimiter {
    sizes: BTreeMap<u64, i64>,
    count: i64,
    total_size: i64,
    max_count: i32,
    max_size: i64,
}

impl AlertsLimiter {
    pub fn new(max_count: i32, max_size: i64) -> Self {
        Self {
            sizes: BTreeMap::new(),
            count: 0,
            total_size: 0,
            max_count,
            max_size,
        }
    }

    pub fn pre_store(&self, alert: &crate::provider::Alert, existing: bool) -> Result<(), String> {
        let fp = crate::util::fingerprint(&alert.labels);
        let size = alert_size(alert);
        if !existing && self.max_count > 0 && self.count + 1 > i64::from(self.max_count) {
            return Err(format!("too many alerts, limit: {}", self.max_count));
        }
        let size_diff = if existing {
            size - self.sizes.get(&fp).copied().unwrap_or(0)
        } else {
            size
        };
        if self.max_size > 0 && self.total_size + size_diff > self.max_size {
            return Err(format!(
                "alerts too big, total size limit: {} bytes",
                self.max_size
            ));
        }
        Ok(())
    }

    pub fn post_store(&mut self, alert: &crate::provider::Alert, existing: bool) {
        let fp = crate::util::fingerprint(&alert.labels);
        let new_size = alert_size(alert);
        if existing {
            self.total_size -= self.sizes.get(&fp).copied().unwrap_or(0);
        } else {
            self.count += 1;
        }
        self.sizes.insert(fp, new_size);
        self.total_size += new_size;
    }

    pub fn post_delete(&mut self, alert: &crate::provider::Alert) {
        let fp = crate::util::fingerprint(&alert.labels);
        self.total_size -= self.sizes.get(&fp).copied().unwrap_or(0);
        self.sizes.remove(&fp);
        self.count -= 1;
    }

    pub fn current_stats(&self) -> (i64, i64) {
        (self.count, self.total_size)
    }

    pub fn set_limits(&mut self, max_count: i32, max_size: i64) {
        self.max_count = max_count;
        self.max_size = max_size;
    }
}

pub fn alert_size(alert: &crate::provider::Alert) -> i64 {
    let mut size = 0i64;
    for (name, value) in &alert.labels {
        size += name.len() as i64 + value.len() as i64;
    }
    for (name, value) in &alert.annotations {
        size += name.len() as i64 + value.len() as i64;
    }
    size + alert.generator_url.len() as i64
}

#[cfg(test)]
mod runtime_tests {
    use std::sync::Arc;

    use chrono::{Duration, Utc};
    use prost::Message;

    use super::*;
    use crate::api::v2::models::GettableAlert;
    use crate::api::v2::router;
    use crate::config::Config as AmConfig;
    use crate::provider::AlertProvider;
    use crate::silence::{Limits, Matcher, MatcherType, Silence};
    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    pub(super) fn raw_config() -> &'static str {
        "receivers:\n- name: 'prod'\n\nroute:\n  receiver: 'prod'"
    }

    pub(super) fn alertmanager() -> Alertmanager {
        let raw = raw_config();
        Alertmanager::new(Config {
            user: "test".into(),
            raw_config: raw.into(),
            config: AmConfig::load(raw).unwrap(),
            templates: Default::default(),
        })
    }

    fn timestamp(t: chrono::DateTime<Utc>) -> prost_types::Timestamp {
        prost_types::Timestamp {
            seconds: t.timestamp(),
            nanos: t.timestamp_subsec_nanos() as i32,
        }
    }

    fn silence(
        matchers: Vec<Matcher>,
        start: chrono::DateTime<Utc>,
        end: chrono::DateTime<Utc>,
    ) -> Silence {
        Silence {
            matchers,
            starts_at: Some(timestamp(start)),
            ends_at: Some(timestamp(end)),
            ..Default::default()
        }
    }

    fn matcher(name: &str, pattern: &str) -> Matcher {
        Matcher {
            r#type: MatcherType::Equal as i32,
            name: name.into(),
            pattern: pattern.into(),
        }
    }

    fn mesh_size(silence: &Silence) -> usize {
        let mut silence = silence.clone();
        crate::silence::postprocess(&mut silence);
        crate::silence::MeshSilence {
            expires_at: silence.ends_at,
            silence: Some(silence),
        }
        .encoded_len()
    }

    #[tokio::test]
    async fn webhook_dispatch_end_to_end_renders_template() {
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<(String, serde_json::Value)>();
        let app = axum::Router::new().route(
            "/:receiver/:alertname",
            axum::routing::post(
                move |axum::extract::Path((receiver, alertname)): axum::extract::Path<(
                    String,
                    String,
                )>,
                      body: axum::body::Bytes| {
                    let tx = tx.clone();
                    async move {
                        let json = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                        let _ = tx.send((format!("/{receiver}/{alertname}"), json));
                        axum::http::StatusCode::OK
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let raw = format!(
            "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 10ms\n  group_interval: 20ms\nreceivers:\n- name: web\n  webhook_configs:\n  - url: 'http://{addr}/{{{{ .Receiver }}}}/{{{{ .GroupLabels.alertname }}}}'\n"
        );
        let config = AmConfig::load(&raw).unwrap();
        let mut am = Alertmanager::new(Config {
            user: "tenant-a".into(),
            raw_config: raw,
            config: config.clone(),
            templates: Default::default(),
        });
        am.external_url = "http://alertmanager.example".into();
        am.apply_config(&config, "").unwrap();
        let engine = am.api_engine().unwrap();
        let response = router(engine)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v2/alerts")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"[{"labels":{"alertname":"E2E","severity":"critical"},"annotations":{"summary":"rendered"}}]"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let (path, payload) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(path, "/web/E2E");
        assert_eq!(payload["receiver"], "web");
        assert_eq!(payload["groupLabels"]["alertname"], "E2E");
        assert_eq!(payload["commonAnnotations"]["summary"], "rendered");
        assert!(payload["groupKey"].as_str().is_some_and(|k| !k.is_empty()));
        am.stop();
    }

    async fn capture_webhook() -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<serde_json::Value>();
        let app = axum::Router::new().route(
            "/hook",
            axum::routing::post(move |body: axum::body::Bytes| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(serde_json::from_slice(&body).unwrap_or_default());
                    StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, rx)
    }

    fn drain(rx: &mut tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        while let Ok(v) = rx.try_recv() {
            out.push(v);
        }
        out
    }

    async fn api_call(
        engine: Arc<AlertmanagerEngine>,
        method: &str,
        uri: &str,
        body: &str,
    ) -> (StatusCode, String) {
        let response = router(engine)
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    // Live twin R8: an unchanged firing alert is delivered once per
    // repeat_interval (Go DedupStage), and never while a silence mutes it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unchanged_alert_is_delivered_once_and_not_while_silenced() {
        let (addr, mut rx) = capture_webhook().await;
        let raw = format!(
            "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 50ms\n  group_interval: 100ms\n  repeat_interval: 1h\nreceivers:\n- name: web\n  webhook_configs:\n  - url: 'http://{addr}/hook'\n"
        );
        let config = AmConfig::load(&raw).unwrap();
        let am = Alertmanager::with_retention(
            Config {
                user: "rules-demo".into(),
                raw_config: raw.clone(),
                config: config.clone(),
                templates: Default::default(),
            },
            std::time::Duration::from_secs(120 * 3600),
        );
        am.apply_config(&config, &raw).unwrap();
        let engine = am.api_engine().unwrap();
        let alert = r#"[{"labels":{"alertname":"DemoDirectCz","team":"demo"},"annotations":{"summary":"direct"}}]"#;
        let (status, _) = api_call(engine.clone(), "POST", "/api/v2/alerts", alert).await;
        assert_eq!(status, StatusCode::OK);
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        let first = drain(&mut rx);
        assert_eq!(first.len(), 1, "unchanged alert must be delivered exactly once: {first:?}");
        assert_eq!(first[0]["alerts"][0]["status"], "firing");
        assert_eq!(first[0]["groupKey"], "{}:{alertname=\"DemoDirectCz\"}");
        assert_eq!(first[0]["alerts"][0]["fingerprint"], "67fbb9c47cafc21f");
        assert_eq!(first[0]["alerts"][0]["endsAt"], "0001-01-01T00:00:00Z");
        assert_eq!(first[0]["notification_reason"], "first notification");

        let (status, _) = api_call(engine.clone(), "POST", "/api/v2/alerts", alert).await;
        assert_eq!(status, StatusCode::OK);
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert!(drain(&mut rx).is_empty(), "re-posting an unchanged alert must not notify");

        let now = Utc::now();
        let silence = serde_json::json!({
            "matchers": [{"name": "team", "value": "demo", "isRegex": false, "isEqual": true}],
            "startsAt": now.to_rfc3339(),
            "endsAt": (now + Duration::hours(1)).to_rfc3339(),
            "createdBy": "test",
            "comment": "mute",
        });
        let (status, body) =
            api_call(engine.clone(), "POST", "/api/v2/silences", &silence.to_string()).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let changed = r#"[{"labels":{"alertname":"DemoDirectCz","team":"demo","instance":"b"}}]"#;
        let (status, _) = api_call(engine.clone(), "POST", "/api/v2/alerts", changed).await;
        assert_eq!(status, StatusCode::OK);
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
        let during = drain(&mut rx);
        assert!(during.is_empty(), "no delivery while silenced: {during:?}");

        let id: serde_json::Value = serde_json::from_str(&body).unwrap();
        let id = id["silenceID"].as_str().unwrap().to_string();
        let (status, _) =
            api_call(engine.clone(), "DELETE", &format!("/api/v2/silence/{id}"), "").await;
        assert_eq!(status, StatusCode::OK);
        tokio::time::sleep(std::time::Duration::from_millis(800)).await;
        let after = drain(&mut rx);
        assert_eq!(after.len(), 1, "new alert notified once after the silence expired: {after:?}");
        assert_eq!(after[0]["alerts"].as_array().unwrap().len(), 2);
        am.stop();
    }

    // P0-7 / R11 / P1-14 / R12: go-swagger "multi" query binding, upstream
    // 400 payloads and separate silencedBy / mutedBy.
    #[tokio::test]
    async fn v2_api_filters_bind_repeated_params_and_reject_invalid_ones() {
        let raw = "route:\n  receiver: web\n  group_by: [alertname]\nreceivers:\n- name: web\n- name: other\n";
        let config = AmConfig::load(raw).unwrap();
        let am = Alertmanager::new(Config {
            user: "rules-demo".into(),
            raw_config: raw.into(),
            config: config.clone(),
            templates: Default::default(),
        });
        am.apply_config(&config, raw).unwrap();
        let engine = am.api_engine().unwrap();
        let (status, _) = api_call(
            engine.clone(),
            "POST",
            "/api/v2/alerts",
            r#"[{"labels":{"alertname":"DemoDirectCz","team":"demo"}},{"labels":{"alertname":"Other","team":"x"}}]"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let count = |body: &str| serde_json::from_str::<Vec<serde_json::Value>>(body).unwrap().len();

        let (status, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/alerts?filter=alertname%3DDemoDirectCz&filter=team%3Ddemo",
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(count(&body), 1);
        let (_, body) = api_call(engine.clone(), "GET", "/api/v2/alerts?filter=team%3Ddemo", "").await;
        assert_eq!(count(&body), 1);
        let (_, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/alerts?filter=alertname%3DDemoDirectCz&filter=team%3Dx",
            "",
        )
        .await;
        assert_eq!(count(&body), 0);
        let (_, body) = api_call(engine.clone(), "GET", "/api/v2/alerts?active=bogus", "").await;
        assert_eq!(count(&body), 0, "swag.ConvertBool maps unknown strings to false");
        let (_, body) = api_call(engine.clone(), "GET", "/api/v2/alerts?active=", "").await;
        assert_eq!(count(&body), 2);

        let (status, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/alerts/groups?filter=team%3Ddemo&filter=alertname%3DDemoDirectCz",
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let groups: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0]["alerts"].as_array().unwrap().len(), 1);

        for (uri, prefix) in [
            ("/api/v2/alerts?filter=%7B", ""),
            ("/api/v2/alerts/groups?filter=%7B", ""),
            ("/api/v2/silences?filter=%7B", ""),
            ("/api/v2/alerts?receiver=%28", "failed to parse receiver param: "),
            ("/api/v2/alerts/groups?receiver=%28", "failed to parse receiver param: "),
            (
                "/api/v2/alerts?receiver_matchers=%7B",
                "failed to parse receiver_matchers param: ",
            ),
            (
                "/api/v2/receivers?receiver_matchers=%7B",
                "failed to parse receiver_matchers param: ",
            ),
        ] {
            let (status, body) = api_call(engine.clone(), "GET", uri, "").await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert!(body.ends_with('\n'), "{uri}: {body:?}");
            let payload: String = serde_json::from_str(body.trim_end()).unwrap();
            assert!(payload.starts_with(prefix), "{uri}: {payload}");
            assert!(!payload.is_empty());
        }

        let (status, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/receivers?receiver_matchers=a%3Db&receiver_matchers=c%3Dd",
            "",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(count(&body), 0);

        let now = Utc::now();
        let silence = serde_json::json!({
            "matchers": [{"name": "team", "value": "demo", "isRegex": false, "isEqual": true}],
            "startsAt": now.to_rfc3339(),
            "endsAt": (now + Duration::hours(1)).to_rfc3339(),
            "createdBy": "test",
            "comment": "mute",
        });
        let (_, body) =
            api_call(engine.clone(), "POST", "/api/v2/silences", &silence.to_string()).await;
        let id = serde_json::from_str::<serde_json::Value>(&body).unwrap()["silenceID"]
            .as_str()
            .unwrap()
            .to_string();
        let (_, body) = api_call(engine.clone(), "GET", "/api/v2/alerts?filter=team%3Ddemo", "").await;
        let alerts: Vec<serde_json::Value> = serde_json::from_str(&body).unwrap();
        assert_eq!(alerts[0]["status"]["state"], "suppressed");
        assert_eq!(alerts[0]["status"]["silencedBy"], serde_json::json!([id]));
        assert_eq!(alerts[0]["status"]["mutedBy"], serde_json::json!([]));
        let (_, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/silences?filter=team%3Ddemo&filter=team%3Ddemo",
            "",
        )
        .await;
        assert_eq!(count(&body), 1);

        let (status, body) = api_call(
            engine.clone(),
            "GET",
            "/api/v2/silence/00000000-0000-0000-0000-000000000000",
            "",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.is_empty());
        am.stop();
    }

    // Live twin S7: Mimir's NilPeer cluster status and upstream key order.
    #[tokio::test]
    async fn v2_status_reports_nil_peer_cluster() {
        let am = alertmanager();
        let config = am.config_snapshot();
        am.apply_config(&config.config, &config.raw_config).unwrap();
        let (status, body) = api_call(am.api_engine().unwrap(), "GET", "/api/v2/status", "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.starts_with(r#"{"cluster":{"peers":[],"status":"ready"},"config":{"original":"#),
            "{body}"
        );
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let keys: Vec<_> = v.as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["cluster", "config", "uptime", "versionInfo"]);
        assert!(body.contains(&format!(r#""versionInfo":{{"branch":"","buildDate":"","buildUser":"","goVersion":"{}","revision":"","version":""}}"#, mimir_config::go_version_str())), "{body}");
        am.stop();
    }

    #[test]
    fn v2_query_pairs_follow_go_url_parse_query() {
        use crate::api::v2::query_pairs;
        assert_eq!(
            query_pairs(Some("filter=a%3D%22b+c%22&filter=x&bad=%zz&semi=a;b&&k")),
            vec![
                ("filter".to_string(), "a=\"b c\"".to_string()),
                ("filter".to_string(), "x".to_string()),
                ("k".to_string(), String::new()),
            ]
        );
        assert!(query_pairs(None).is_empty());
    }

    // Upstream: alertmanager pkg/labels/parse_test.go::TestMatchers (single
    // matcher cases) and matcher/compat fallback semantics.
    #[test]
    fn classic_and_fallback_matcher_parsing() {
        use crate::config::{parse_matcher_classic, parse_matcher_fallback, MatchType};
        let m = parse_matcher_classic("foo=bar").unwrap();
        assert_eq!((m.name.as_str(), m.value.as_str(), m.match_type), ("foo", "bar", MatchType::Equal));
        let m = parse_matcher_classic(" foo =~ \"ba\\\"r\" ").unwrap();
        assert_eq!((m.value.as_str(), m.match_type), ("ba\"r", MatchType::Regex));
        let m = parse_matcher_classic(r#"foo="\n\x""#).unwrap();
        assert_eq!(m.value, "\n\\x");
        assert_eq!(
            parse_matcher_classic("foo=\"bar").unwrap_err(),
            "matcher value contains unescaped double quote: \"bar"
        );
        assert_eq!(parse_matcher_classic("1foo=bar").unwrap_err(), "bad matcher format: 1foo=bar");
        assert_eq!(parse_matcher_fallback("alertname=DemoDirectCz").unwrap().value, "DemoDirectCz");
        assert_eq!(parse_matcher_fallback("team=\"demo\"").unwrap().value, "demo");
        assert_eq!(
            parse_matcher_fallback("{a=\"b\"}").unwrap_err(),
            "unexpected open or close brace: {a=\"b\"}"
        );
    }

    // Go nflog/silences Maintenance: GC plus snapshot files under the tenant
    // data dir, loaded again by the next instance.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn maintenance_snapshots_and_reloads_local_state() {
        let dir = tempfile::tempdir().unwrap();
        let now = Utc::now();
        let retained = || {
            Alertmanager::with_retention(
                alertmanager().config_snapshot(),
                std::time::Duration::from_secs(3600),
            )
        };
        let mut am = retained();
        am.set_tenant_data_dir(dir.path().to_path_buf()).unwrap();
        let mut active = silence(
            vec![matcher("alertname", "A")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        am.silences.set_mut(&mut active).unwrap();
        let receiver = crate::nflog::Receiver {
            group_name: "prod".into(),
            integration: "webhook".into(),
            idx: 0,
        };
        am.notification_log
            .read()
            .log_at(
                receiver.clone(),
                "{}:{}",
                vec![1],
                vec![],
                None,
                std::time::Duration::from_secs(3600),
                now,
            )
            .unwrap();
        let (nflog, silences) = am.run_maintenance();
        assert!(nflog.unwrap() > 0);
        assert!(silences.unwrap() > 0);
        assert!(dir.path().join("notifications").exists());
        assert!(dir.path().join("silences").exists());
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "notifications" && n != "silences")
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        let mut reloaded = retained();
        reloaded.set_tenant_data_dir(dir.path().to_path_buf()).unwrap();
        assert!(reloaded.silences.get(&active.id).is_some());
        assert!(reloaded
            .notification_log
            .read()
            .query(&receiver, "{}:{}")
            .is_ok());

        std::fs::write(dir.path().join("silences"), b"\xff\xff\xff").unwrap();
        let mut corrupt = alertmanager();
        assert!(corrupt
            .set_tenant_data_dir(dir.path().to_path_buf())
            .unwrap_err()
            .starts_with("failed to create silences: "));

        let am = Arc::new(am);
        am.start_maintenance(MAINTENANCE_PERIOD);
        std::fs::remove_file(dir.path().join("silences")).unwrap();
        let stopper = am.clone();
        tokio::task::spawn_blocking(move || stopper.stop_and_wait())
            .await
            .unwrap();
        assert!(
            dir.path().join("silences").exists(),
            "stop runs the shutdown snapshot"
        );
    }

    // Regression: a snapshot holding a valid `team!="dev"` silence aborted tenant startup.
    #[test]
    fn tenant_starts_from_snapshot_with_not_equal_silence() {
        let dir = tempfile::tempdir().unwrap();
        let now = Utc::now();
        let mut s = silence(
            vec![
                matcher("alertname", "A"),
                Matcher {
                    r#type: MatcherType::NotEqual as i32,
                    name: "team".into(),
                    pattern: "dev".into(),
                },
            ],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        let source = alertmanager();
        source.silences.set_mut(&mut s).unwrap();
        std::fs::write(
            dir.path().join(SILENCES_SNAPSHOT),
            source.silences.marshal_binary().unwrap(),
        )
        .unwrap();

        let mut am = alertmanager();
        am.set_tenant_data_dir(dir.path().to_path_buf()).unwrap();
        assert!(am.silences.get(&s.id).is_some());
        let labels = |team: &str| {
            [("alertname".to_string(), "A".to_string()), ("team".into(), team.into())].into()
        };
        assert_eq!(am.silencer.mutes(&labels("ops")), vec![s.id.clone()]);
        assert!(am.silencer.mutes(&labels("dev")).is_empty());
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestSilenceLimits
    #[test]
    fn test_silence_limits() {
        let now = Utc::now();
        let limits = Limits {
            max_silences: Some(Arc::new(|| 1)),
            max_silence_size_bytes: Some(Arc::new(|| 4096)),
        };
        let am = Alertmanager::with_silence_limits(
            Config {
                user: "test".into(),
                raw_config: raw_config().into(),
                config: AmConfig::load(raw_config()).unwrap(),
                templates: Default::default(),
            },
            std::time::Duration::ZERO,
            limits.clone(),
        );
        am.silences.set_broadcast(Arc::new(|_| {}));

        let mut sil1 = silence(vec![matcher("a", "b")], now, now + Duration::minutes(5));
        am.silences.set_mut(&mut sil1).unwrap();

        let mut sil2 = silence(vec![matcher("c", "d")], now, now + Duration::minutes(5));
        assert_eq!(
            am.silences.set_mut(&mut sil2).unwrap_err().to_string(),
            "exceeded maximum number of silences: 1 (limit: 1)"
        );

        am.silences.expire(&sil1.id).unwrap();
        assert_eq!(am.silences.gc().unwrap(), 1);
        am.silences.set_mut(&mut sil2).unwrap();
        am.silences.expire(&sil2.id).unwrap();
        assert_eq!(am.silences.gc().unwrap(), 1);

        let mut sil3 = silence(
            vec![
                matcher(&"e".repeat(2 << 9), &"f".repeat(2 << 9)),
                matcher(&"g".repeat(2 << 9), &"h".repeat(2 << 9)),
            ],
            now,
            now + Duration::minutes(5),
        );
        sil3.created_by = "i".repeat(2 << 9);
        sil3.comment = "j".repeat(2 << 9);
        let err = am.silences.set_mut(&mut sil3).unwrap_err().to_string();
        let expected = format!(
            "silence exceeded maximum size: {} bytes (limit: 4096 bytes)",
            mesh_size(&sil3)
        );
        assert_eq!(err, expected);

        let mut sil4 = silence(vec![matcher("k", "l")], now, now + Duration::minutes(5));
        am.silences.set_mut(&mut sil4).unwrap();

        let mut sil5 = sil4.clone();
        am.silences.set_mut(&mut sil5).unwrap();
        assert_eq!(sil4.id, sil5.id);

        let mut sil6 = sil5.clone();
        sil6.comment = "m".into();
        am.silences.set_mut(&mut sil6).unwrap();
        assert_eq!(sil5.id, sil6.id);

        let mut sil7 = sil6.clone();
        sil7.starts_at = Some(timestamp(now + Duration::minutes(5)));
        sil7.ends_at = Some(timestamp(now + Duration::minutes(10)));
        assert_eq!(
            am.silences.set_mut(&mut sil7).unwrap_err().to_string(),
            "exceeded maximum number of silences: 1 (limit: 1)"
        );
        assert!(am
            .silences
            .query(&crate::silence::Query::default().state(crate::silence::SilenceState::Expired))
            .0
            .is_empty());

        am.silences.set_limits(Limits {
            max_silences: Some(Arc::new(|| 2)),
            ..limits
        });
        let mut sil8 = sil6.clone();
        sil8.comment = "m".repeat(2 << 11);
        let err = am.silences.set_mut(&mut sil8).unwrap_err().to_string();
        let expected = format!(
            "silence exceeded maximum size: {} bytes (limit: 4096 bytes)",
            mesh_size(&sil8)
        );
        assert_eq!(err, expected);
        assert!(am
            .silences
            .query(&crate::silence::Query::default().state(crate::silence::SilenceState::Expired))
            .0
            .is_empty());

        let mut sil9 = sil8.clone();
        sil9.matchers = vec![matcher("n", "o")];
        let err = am.silences.set_mut(&mut sil9).unwrap_err().to_string();
        let expected = format!(
            "silence exceeded maximum size: {} bytes (limit: 4096 bytes)",
            mesh_size(&sil9)
        );
        assert_eq!(err, expected);
        assert!(am
            .silences
            .query(&crate::silence::Query::default().state(crate::silence::SilenceState::Expired))
            .0
            .is_empty());
    }

    #[tokio::test]
    async fn test_silence_delete_and_replacement_broadcast_unmutes_peer_replica() {
        let replica = |user: &str| {
            let raw = raw_config();
            Alertmanager::with_retention(
                Config {
                    user: user.into(),
                    raw_config: raw.into(),
                    config: AmConfig::load(raw).unwrap(),
                    templates: Default::default(),
                },
                std::time::Duration::from_secs(3600),
            )
        };
        let a = replica("tenant");
        let b = replica("tenant");
        let peer = b.silences.clone();
        a.silences
            .set_broadcast(Arc::new(move |bytes: &[u8]| peer.merge(bytes).unwrap()));
        {
            let config = a.config_snapshot();
            a.apply_config_with_templates(&config.config, &config.raw_config, config.templates)
                .unwrap();
        }
        let labels: std::collections::BTreeMap<String, String> =
            [("alertname".to_string(), "Paging".to_string())].into();
        let now = Utc::now();
        let mut sil = silence(
            vec![matcher("alertname", "Paging")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        a.silences.set_mut(&mut sil).unwrap();
        assert_eq!(b.silencer.mutes(&labels), vec![sil.id.clone()]);

        let response = router(a.api_engine().unwrap())
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/v2/silence/{}", sil.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            b.silencer.mutes(&labels).is_empty(),
            "DELETE on replica A must unmute replica B"
        );
        assert!(b.silences.get(&sil.id).unwrap().ends_at.is_some_and(|t| t.seconds <= Utc::now().timestamp()));

        let mut original = silence(
            vec![matcher("alertname", "Paging")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        a.silences.set_mut(&mut original).unwrap();
        assert_eq!(b.silencer.mutes(&labels), vec![original.id.clone()]);
        let mut replacement = a.silences.get(&original.id).unwrap();
        replacement.matchers = vec![matcher("alertname", "Other")];
        replacement.matcher_sets.clear();
        a.silences.set_mut(&mut replacement).unwrap();
        assert_ne!(replacement.id, original.id);
        assert!(
            b.silencer.mutes(&labels).is_empty(),
            "replacing a silence must expire the old ID on replica B"
        );
        let other: std::collections::BTreeMap<String, String> =
            [("alertname".to_string(), "Other".to_string())].into();
        assert_eq!(b.silencer.mutes(&other), vec![replacement.id.clone()]);
        a.stop_and_wait();
    }

    #[tokio::test]
    async fn test_silence_delete_and_replacement_unmute_peer_with_zero_retention() {
        let replica = || {
            let raw = raw_config();
            Alertmanager::with_retention(
                Config {
                    user: "tenant".into(),
                    raw_config: raw.into(),
                    config: AmConfig::load(raw).unwrap(),
                    templates: Default::default(),
                },
                std::time::Duration::ZERO,
            )
        };
        let a = replica();
        let b = replica();
        let peer = b.silences.clone();
        a.silences
            .set_broadcast(Arc::new(move |bytes: &[u8]| peer.merge(bytes).unwrap()));
        {
            let config = a.config_snapshot();
            a.apply_config_with_templates(&config.config, &config.raw_config, config.templates)
                .unwrap();
        }
        let labels: std::collections::BTreeMap<String, String> =
            [("alertname".to_string(), "Paging".to_string())].into();
        let now = Utc::now();
        let mut sil = silence(
            vec![matcher("alertname", "Paging")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        a.silences.set_mut(&mut sil).unwrap();
        assert_eq!(b.silencer.mutes(&labels), vec![sil.id.clone()]);

        let response = router(a.api_engine().unwrap())
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/v2/silence/{}", sil.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            b.silencer.mutes(&labels).is_empty(),
            "DELETE with retention 0 must still unmute replica B"
        );

        let mut original = silence(
            vec![matcher("alertname", "Paging")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        a.silences.set_mut(&mut original).unwrap();
        assert_eq!(b.silencer.mutes(&labels), vec![original.id.clone()]);
        let mut replacement = a.silences.get(&original.id).unwrap();
        replacement.matchers = vec![matcher("alertname", "Other")];
        replacement.matcher_sets.clear();
        a.silences.set_mut(&mut replacement).unwrap();
        assert_ne!(replacement.id, original.id);
        assert!(
            b.silencer.mutes(&labels).is_empty(),
            "replacement with retention 0 must expire the old ID on replica B"
        );
        let other: std::collections::BTreeMap<String, String> =
            [("alertname".to_string(), "Other".to_string())].into();
        assert_eq!(b.silencer.mutes(&other), vec![replacement.id.clone()]);

        let stale = crate::silence::Silences::new(std::time::Duration::ZERO);
        stale.merge(&b.silences.marshal_binary().unwrap()).unwrap();
        assert!(
            stale.get(&original.id).is_none(),
            "an already-expired entry unknown locally is still discarded"
        );
        a.stop_and_wait();
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestAlertmanagerAPIReportsSilencedAlerts
    #[tokio::test]
    async fn test_alertmanager_api_reports_silenced_alerts() {
        let am = alertmanager();
        let now = Utc::now();
        {
            let config = am.config_snapshot();
            am.apply_config_with_templates(&config.config, &config.raw_config, config.templates)
                .unwrap();
        }
        am.alerts
            .put(vec![crate::provider::Alert {
                labels: [("alertname".to_string(), "SilencedAlert".to_string())].into(),
                starts_at: now - Duration::minutes(1),
                ends_at: now + Duration::hours(1),
                updated_at: now,
                ..Default::default()
            }])
            .await
            .unwrap();
        let mut sil = silence(
            vec![matcher("alertname", "SilencedAlert")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        am.silences.set_mut(&mut sil).unwrap();

        let engine = am.api_engine().unwrap();
        let router = router(engine);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v2/alerts")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let alerts: Vec<GettableAlert> = serde_json::from_slice(&body).unwrap();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].status.state, "suppressed");
        assert_eq!(alerts[0].status.silenced_by, vec![sil.id.clone()]);

        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/v2/alerts?silenced=false")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let alerts: Vec<GettableAlert> = serde_json::from_slice(&body).unwrap();
        assert!(alerts.is_empty());
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestApplyConfigStopRace_NoInhibitorLeak
    #[test]
    fn test_apply_config_stop_race_no_inhibitor_leak() {
        let cfg = AmConfig::load(
            "receivers:\n- name: 'prod'\n\nroute:\n  group_by: ['alertname']\n  group_wait: 10ms\n  group_interval: 10ms\n  receiver: 'prod'",
        )
        .unwrap();
        for _ in 0..50 {
            let am = Arc::new(alertmanager());
            let apply = {
                let am = am.clone();
                let cfg = cfg.clone();
                std::thread::spawn(move || {
                    let _ = am.apply_config(&cfg, "");
                })
            };
            let stop = {
                let am = am.clone();
                std::thread::spawn(move || am.stop_and_wait())
            };
            apply.join().unwrap();
            stop.join().unwrap();
            assert!(am.api_engine().is_none() || am.is_stopped());
        }
    }

    #[test]
    fn test_reload_joins_old_dispatcher_before_starting_replacement() {
        let cfg = AmConfig::load(
            "receivers:\n- name: 'prod'\n\nroute:\n  group_by: ['alertname']\n  group_wait: 10ms\n  group_interval: 10ms\n  receiver: 'prod'",
        )
        .unwrap();
        let am = alertmanager();
        am.apply_config(&cfg, "").unwrap();
        for _ in 0..20 {
            let old = am.dispatch_worker.read().clone().unwrap();
            am.apply_config(&cfg, "").unwrap();
            let new = am.dispatch_worker.read().clone().unwrap();
            assert!(!Arc::ptr_eq(&old, &new));
            assert!(!old.is_running());
            let finished = old.finished_at().expect("old dispatcher was joined");
            let started = new.started_at().expect("replacement dispatcher started");
            assert!(
                finished <= started,
                "replacement started {:?} before the old dispatcher finished",
                finished - started
            );
        }
        am.stop_and_wait();
    }

    fn gc_alert(name: &str, resolved: bool) -> crate::provider::Alert {
        let now = Utc::now();
        crate::provider::Alert {
            labels: [("alertname".to_string(), name.to_string())].into(),
            starts_at: now - Duration::hours(1),
            ends_at: if resolved { now - Duration::seconds(1) } else { now + Duration::hours(1) },
            updated_at: now,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn gc_alerts_deletes_resolved_and_prunes_marker_and_silencer() {
        let am = alertmanager();
        let gone = gc_alert("gone", true);
        let live = gc_alert("live", false);
        am.alerts.put(vec![gone.clone(), live.clone()]).await.unwrap();
        for a in [&gone, &live] {
            am.marker.set_silenced(a.fingerprint(), vec!["s".into()]);
            am.marker.set_inhibited(a.fingerprint(), vec!["i".into()]);
        }
        let now = Utc::now();
        let mut sil = silence(
            vec![matcher("alertname", "live")],
            now - Duration::minutes(1),
            now + Duration::hours(1),
        );
        am.silences.set_mut(&mut sil).unwrap();
        am.silencer.mutes(&gone.labels);
        am.silencer.mutes(&live.labels);
        assert_eq!(am.silencer.cache_len(), 2);

        let res = am.gc_alerts();
        assert_eq!(res.deleted, vec![gone.fingerprint()]);
        assert_eq!(am.marker.len(), (1, 1));
        assert_eq!(am.silencer.cache_len(), 1);
        assert_eq!(am.alerts.list().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn gc_alerts_releases_alerts_limiter_slots() {
        let am = alertmanager();
        am.set_alert_limits(Arc::new(|| (1, 0)));
        am.alerts.put(vec![gc_alert("one", true)]).await.unwrap();
        am.alerts.put(vec![gc_alert("two", false)]).await.unwrap();
        assert_eq!(am.alerts.list().await.unwrap().len(), 1);
        am.gc_alerts();
        am.alerts.put(vec![gc_alert("two", false)]).await.unwrap();
        let left = am.alerts.list().await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].name(), "two");
    }

    #[tokio::test]
    async fn apply_config_shares_the_silencer() {
        let am = alertmanager();
        let config = am.config_snapshot();
        am.apply_config(&config.config, &config.raw_config).unwrap();
        let engine = am.api_engine().unwrap();
        assert!(Arc::ptr_eq(engine.silencer.as_ref().unwrap(), &am.silencer));
        am.stop();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn maintenance_collects_resolved_alerts_on_every_interval_until_stopped() {
        let am = Arc::new(alertmanager());
        am.alerts.put(vec![gc_alert("gone", true)]).await.unwrap();
        am.start_maintenance_with_gc_interval(MAINTENANCE_PERIOD, std::time::Duration::from_millis(300));
        assert!(
            !am.alerts.list().await.unwrap().is_empty(),
            "collection waits for the first interval"
        );
        let wait_empty = || async {
            for _ in 0..250 {
                if am.alerts.list().await.unwrap().is_empty() {
                    return true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            false
        };
        assert!(wait_empty().await, "resolved alert was never garbage collected");
        am.alerts.put(vec![gc_alert("gone-too", true)]).await.unwrap();
        assert!(wait_empty().await, "successive interval did not collect");
        let stopper = am.clone();
        tokio::task::spawn_blocking(move || stopper.stop_and_wait())
            .await
            .unwrap();
        assert!(am.alerts_gc.lock().is_none());
        am.alerts.put(vec![gc_alert("late", true)]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(700)).await;
        assert_eq!(am.alerts.list().await.unwrap().len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_maintenance_starts_the_alerts_gc_at_the_default_interval() {
        let am = Arc::new(alertmanager());
        am.alerts.put(vec![gc_alert("gone", true)]).await.unwrap();
        am.start_maintenance(MAINTENANCE_PERIOD);
        assert!(am.alerts_gc.lock().is_some());
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(am.alerts.list().await.unwrap().len(), 1);
        let stopper = am.clone();
        tokio::task::spawn_blocking(move || stopper.stop_and_wait())
            .await
            .unwrap();
        assert!(am.alerts_gc.lock().is_none());
    }
}

#[cfg(test)]
mod limiter_tests {
    use super::*;
    use crate::provider::Alert;
    use chrono::{Duration, Utc};

    fn alert(labels: &[(&str, &str)], annotations: &[(&str, &str)], generator: &str) -> Alert {
        Alert {
            labels: labels
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            annotations: annotations
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            starts_at: Utc::now(),
            ends_at: Utc::now() + Duration::hours(1),
            generator_url: generator.into(),
            updated_at: Utc::now(),
            timeout: false,
        }
    }

    fn a1() -> Alert {
        alert(&[("alert", "first")], &[("job", "test")], "some URL")
    }

    fn a2() -> Alert {
        alert(
            &[("alert", "second")],
            &[("job", "test"), ("cluster", "prod")],
            "some URL",
        )
    }

    fn a2_more_annotations() -> Alert {
        let mut a = a2();
        a.annotations
            .insert("new".into(), "super-long-annotation".into());
        a
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestAlertsLimiterWithNoLimits
    #[test]
    fn test_alerts_limiter_with_no_limits() {
        let mut limiter = AlertsLimiter::new(0, 0);
        limiter.pre_store(&a1(), false).unwrap();
        limiter.post_store(&a1(), false);
        limiter.pre_store(&a2(), false).unwrap();
        limiter.post_store(&a2(), false);
        assert_eq!(
            limiter.current_stats(),
            (2, alert_size(&a1()) + alert_size(&a2()))
        );
        limiter.post_delete(&a2());
        assert_eq!(limiter.current_stats(), (1, alert_size(&a1())));
        limiter.post_delete(&a1());
        assert_eq!(limiter.current_stats(), (0, 0));
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestAlertsLimiterWithCountLimit
    #[test]
    fn test_alerts_limiter_with_count_limit() {
        let mut limiter = AlertsLimiter::new(1, 0);
        limiter.pre_store(&a1(), false).unwrap();
        limiter.post_store(&a1(), false);
        assert_eq!(
            limiter.pre_store(&a2(), false).unwrap_err(),
            "too many alerts, limit: 1"
        );
        limiter.post_delete(&a1());
        assert_eq!(limiter.current_stats(), (0, 0));

        limiter.pre_store(&a2(), false).unwrap();
        limiter.post_store(&a2(), false);
        let bigger = a2_more_annotations();
        limiter.pre_store(&bigger, true).unwrap();
        limiter.post_store(&bigger, true);
        assert_eq!(limiter.current_stats(), (1, alert_size(&bigger)));
        limiter.post_delete(&a2());
        assert_eq!(limiter.current_stats(), (0, 0));
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestAlertsLimiterWithSizeLimit
    #[test]
    fn test_alerts_limiter_with_size_limit() {
        let a1 = a1();
        let a2 = a2();
        let bigger = a2_more_annotations();
        assert!(alert_size(&a2) > alert_size(&a1));

        let mut limiter = AlertsLimiter::new(0, alert_size(&a2));
        limiter.pre_store(&a1, false).unwrap();
        limiter.post_store(&a1, false);
        assert_eq!(
            limiter.pre_store(&a2, false).unwrap_err(),
            format!(
                "alerts too big, total size limit: {} bytes",
                alert_size(&a2)
            )
        );
        assert_eq!(
            limiter.pre_store(&bigger, false).unwrap_err(),
            format!(
                "alerts too big, total size limit: {} bytes",
                alert_size(&a2)
            )
        );
        limiter.post_delete(&a1);
        limiter.pre_store(&a2, false).unwrap();
        limiter.post_store(&a2, false);
        limiter.post_delete(&a2);
        assert_eq!(limiter.current_stats(), (0, 0));
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestAlertsLimiterWithSizeLimitAndAnnotationUpdate
    #[test]
    fn test_alerts_limiter_with_size_limit_and_annotation_update() {
        let a2 = a2();
        let bigger = a2_more_annotations();
        let mut limiter = AlertsLimiter::new(0, alert_size(&a2));
        limiter.pre_store(&a2, false).unwrap();
        limiter.post_store(&a2, false);
        assert_eq!(
            limiter.pre_store(&bigger, true).unwrap_err(),
            format!(
                "alerts too big, total size limit: {} bytes",
                alert_size(&a2)
            )
        );
        assert_eq!(limiter.current_stats(), (1, alert_size(&a2)));

        let mut limiter = AlertsLimiter::new(0, alert_size(&bigger));
        limiter.pre_store(&a2, false).unwrap();
        limiter.post_store(&a2, false);
        limiter.pre_store(&bigger, true).unwrap();
        limiter.post_store(&bigger, true);
        assert_eq!(limiter.current_stats(), (1, alert_size(&bigger)));
        limiter.pre_store(&a2, true).unwrap();
        limiter.post_store(&a2, true);
        assert_eq!(limiter.current_stats(), (1, alert_size(&a2)));
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tenant_limits_tests {
    use super::*;
    use crate::api::ConfigLimits;

    fn limits_cfg() -> mimir_config::LimitsConfig {
        let mut l = mimir_config::LimitsConfig::default();
        l.alertmanager_receivers_firewall_block_private_addresses = true;
        l.alertmanager_receivers_firewall_block_cidr_networks =
            mimir_config::types::CIDRSliceCSV(vec!["203.0.113.0/24".into()]);
        l.alertmanager_max_silences_count = 7;
        l.alertmanager_max_silence_size_bytes = 99;
        l.alertmanager_max_dispatcher_aggregation_groups = 3;
        l.alertmanager_notification_rate_limit = 5.0;
        l
    }

    #[test]
    fn limits_config_exposes_all_alertmanager_limits() {
        let l = limits_cfg();
        assert!(l.alertmanager_receivers_block_private_addresses("tenant-a"));
        assert_eq!(
            l.alertmanager_receivers_block_cidr_networks("tenant-a"),
            vec!["203.0.113.0/24".to_string()]
        );
        assert_eq!(l.alertmanager_max_silences_count("tenant-a"), 7);
        assert_eq!(l.alertmanager_max_silence_size_bytes("tenant-a"), 99);
        assert_eq!(l.alertmanager_max_dispatcher_aggregation_groups("tenant-a"), 3);
        assert_eq!(l.notification_rate_limit("tenant-a", "email"), 5.0);
        assert_eq!(l.notification_burst_size("tenant-a", "email"), 5);
    }

    #[test]
    fn notification_limit_normalisation_matches_go() {
        let mut l = mimir_config::LimitsConfig::default();
        l.alertmanager_notification_rate_limit = 0.0;
        assert!(l.notification_rate_limit("u", "email").is_infinite());
        l.alertmanager_notification_rate_limit = -1.0;
        assert_eq!(l.notification_rate_limit("u", "email"), 0.0);
        assert_eq!(l.notification_burst_size("u", "email"), 0);
        l.alertmanager_notification_rate_limit = 0.5;
        assert_eq!(l.notification_burst_size("u", "email"), 1);
        l.alertmanager_notification_rate_limit_per_integration
            .insert("webhook".into(), 100.0);
        assert_eq!(l.notification_rate_limit("u", "webhook"), 100.0);
        assert_eq!(l.notification_rate_limit("u", "email"), 0.5);
    }

    #[test]
    fn firewall_policy_from_limits_blocks_private_and_cidr() {
        let l = limits_cfg();
        let policy = ReceiverFirewallPolicy {
            block_cidr_networks: l.alertmanager_receivers_block_cidr_networks("tenant-a"),
            block_private_addresses: l.alertmanager_receivers_block_private_addresses("tenant-a"),
        };
        for ip in ["127.0.0.1", "169.254.169.254", "10.0.0.1", "203.0.113.7"] {
            assert!(policy.check_ip(ip.parse().unwrap()).is_err(), "{ip}");
        }
        assert!(policy.check_ip("93.184.216.34".parse().unwrap()).is_ok());
    }

    #[test]
    fn set_tenant_limits_enforces_silence_limit_live() {
        let shared: Arc<parking_lot::RwLock<Option<Arc<dyn ConfigLimits>>>> =
            Arc::new(parking_lot::RwLock::new(Some(Arc::new({
                let mut l = mimir_config::LimitsConfig::default();
                l.alertmanager_max_silences_count = 1;
                l
            }))));
        let raw = "route:\n  receiver: r\nreceivers:\n  - name: r\n";
        let am = Alertmanager::new(Config {
            user: "tenant-a".into(),
            raw_config: raw.into(),
            config: AmConfig::load(raw).unwrap(),
            templates: Default::default(),
        });
        am.silences.set_broadcast(Arc::new(|_| {}));
        am.set_tenant_limits(TenantLimits {
            limits: shared.clone(),
            user: "tenant-a".into(),
        });
        let now = chrono::Utc::now();
        let mk = |k: &str| {
            use crate::silence::silencepb::{Matcher, MatcherType, Silence};
            let ts = |t: chrono::DateTime<chrono::Utc>| prost_types::Timestamp {
                seconds: t.timestamp(),
                nanos: t.timestamp_subsec_nanos() as i32,
            };
            Silence {
                matchers: vec![Matcher {
                    r#type: MatcherType::Equal as i32,
                    name: k.into(),
                    pattern: "v".into(),
                }],
                starts_at: Some(ts(now)),
                ends_at: Some(ts(now + chrono::Duration::minutes(5))),
                ..Default::default()
            }
        };
        let mut s1 = mk("a");
        am.silences.set_mut(&mut s1).unwrap();
        let mut s2 = mk("b");
        assert!(am
            .silences
            .set_mut(&mut s2)
            .unwrap_err()
            .to_string()
            .contains("exceeded maximum number of silences"));
        *shared.write() = Some(Arc::new(mimir_config::LimitsConfig::default()));
        am.silences.set_mut(&mut s2).unwrap();
    }

    #[test]
    fn get_concurrency_limit_returns_error_when_exhausted() {
        let raw = "route:\n  receiver: r\nreceivers:\n  - name: r\n";
        let am = Alertmanager::new(Config {
            user: "tenant-a".into(),
            raw_config: raw.into(),
            config: AmConfig::load(raw).unwrap(),
            templates: Default::default(),
        });
        am.set_max_concurrent_get_requests(2);
        let p1 = am.try_acquire_get().unwrap();
        let _p2 = am.try_acquire_get().unwrap();
        let err = am.try_acquire_get().err().unwrap();
        assert!(err.contains("Limit of concurrent GET requests reached (2)"));
        drop(p1);
        assert!(am.try_acquire_get().is_ok());
    }
}
