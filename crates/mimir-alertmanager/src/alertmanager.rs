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
    pub dispatcher: parking_lot::RwLock<Option<Arc<Dispatcher>>>,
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
        let alerts = Arc::new(MemAlerts::new());
        let silences = Arc::new(Silences::with_limits(retention, limits));
        let silencer = Arc::new(Silencer::new(silences.clone()));
        Self {
            config: Arc::new(parking_lot::RwLock::new(config)),
            external_url: String::new(),
            marker: Arc::new(Marker::new()),
            alerts,
            silences,
            silencer,
            dispatcher: parking_lot::RwLock::new(None),
            inhibitor: parking_lot::RwLock::new(None),
            api_engine: parking_lot::RwLock::new(None),
            dispatch_worker: parking_lot::RwLock::new(None),
            notification_log: Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(retention))),
            receiver_firewall: parking_lot::RwLock::new(None),
            runtime: parking_lot::Mutex::new(None),
            state: parking_lot::RwLock::new(None),
            persister: parking_lot::RwLock::new(None),
            peer_timeout: parking_lot::RwLock::new(Duration::ZERO),
            reload_mu: parking_lot::Mutex::new(()),
            stop_mu: parking_lot::Mutex::new(()),
            stopped: AtomicBool::new(false),
        }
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
            None,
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
        let dispatcher = Arc::new(Dispatcher::new(Route::new(&route), conf.intervener()));
        let inhibitor = Arc::new(Inhibitor::new(&conf.inhibit_rules));
        let silencer = Arc::new(Silencer::new(self.silences.clone()));
        let mut engine = AlertmanagerEngine::new(
            self.alerts.clone(),
            self.silences.clone(),
            dispatcher.clone(),
            Arc::new(parking_lot::RwLock::new(conf.clone())),
        );
        engine.silencer = Some(silencer.clone());
        engine.inhibitor = Some(inhibitor.clone());
        let engine = Arc::new(engine);

        let template_engine = self.load_templates(&templates)?;
        let firewall = self.receiver_firewall.read().clone();
        let integrations = conf
            .receivers
            .iter()
            .map(|r| {
                crate::notify::build_integrations_with_firewall(r, firewall.clone())
                    .map(|integrations| (r.name.clone(), integrations))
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
        );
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
        Ok(())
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
