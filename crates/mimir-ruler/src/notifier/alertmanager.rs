//! Per-tenant Alertmanager notifier.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/notifier.go
//! (buildNotifierConfig, amConfigWithSD), pkg/ruler/service_discovery.go,
//! pkg/ruler/manager.go (getOrCreateNotifier) and
//! github.com/prometheus/prometheus/notifier (Manager, sendLoop, alertsToOpenAPIAlerts)
//! plus rules.SendAlerts.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
#[cfg(test)]
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
#[cfg(test)]
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::{watch, Notify};
use tokio::task::{AbortHandle, JoinHandle};

use super::notifier_config::{AlertmanagerClientConfig, Config as NotifierConfig, OAuth2Config};
use crate::engine::{table_link_for_expression, Alert};

pub const ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH: &str =
    "cannot use both Basic Auth and OAuth2 at the same time";

/// rules.NotifyFunc.
#[async_trait]
pub trait AlertNotifier: Send + Sync {
    async fn send(&self, user: &str, expr: &str, alerts: &[Alert]);

    /// Ensures the tenant's notifier and service-discovery metrics are initialized
    /// when rule groups are loaded for the tenant (Go: getOrCreateNotifier).
    fn ensure_tenant(&self, _user: &str) -> Result<(), String> {
        Ok(())
    }

    /// Versioned variant of `ensure_tenant` returning the committed notifier generation
    /// when tracked, so a superseded sync can roll back only its own entry without
    /// cancelling a replacement tenant's live notifier.
    fn ensure_tenant_versioned(&self, user: &str) -> Result<Option<u64>, String> {
        self.ensure_tenant(user).map(|()| None)
    }

    /// Drops per-tenant notifier state and cancels its background send loops.
    fn remove_tenant(&self, _user: &str) {}

    /// Drops per-tenant notifier state only if the current entry still matches `expected_version`.
    fn remove_tenant_if_version(&self, _user: &str, _expected_version: u64) {}

    /// Monotonic-sequence-fenced variant of `ensure_tenant_versioned` used by the ruler manager
    /// so an older sync or removal can never supersede or tear down a newer tenant installation.
    fn ensure_tenant_for_seq(&self, user: &str, _seq: u64) -> Result<Option<u64>, String> {
        self.ensure_tenant_versioned(user)
    }

    /// Drops per-tenant notifier state only if no newer manager sequence (> `seq`) owns it.
    fn remove_tenant_for_seq(&self, user: &str, _seq: u64) {
        self.remove_tenant(user);
    }

    /// Drains queued alert notifications and joins background sender tasks
    /// bounded by `timeout`.
    async fn shutdown(&self, _timeout: Duration) {}
}

/// notifier.Alert as built by rules.SendAlerts.
#[derive(Clone, Debug, PartialEq)]
pub struct NotifierAlert {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at_ms: i64,
    pub ends_at_ms: i64,
    pub generator_url: String,
}

impl NotifierAlert {
    /// rules.SendAlerts: StartsAt is FiredAt, EndsAt is ResolvedAt when set
    /// and ValidUntil otherwise.
    pub fn from_rule_alert(alert: &Alert, external_url: &str, expr: &str) -> Self {
        let to_map = |l: &mimir_tsdb::labels::Labels| {
            let mut m = BTreeMap::new();
            l.range(|k, v| {
                m.insert(k.to_string(), v.to_string());
            });
            m
        };
        Self {
            labels: to_map(&alert.labels),
            annotations: to_map(&alert.annotations),
            starts_at_ms: alert.fired_at_ms,
            ends_at_ms: if alert.resolved_at_ms != 0 {
                alert.resolved_at_ms
            } else {
                alert.valid_until_ms
            },
            generator_url: format!("{external_url}{}", table_link_for_expression(expr)),
        }
    }
}

/// strfmt.DateTime JSON: RFC3339 with milliseconds; 0 is Go's zero time.
pub fn format_strfmt_datetime(ms: i64) -> String {
    if ms == 0 {
        return "0001-01-01T00:00:00.000Z".into();
    }
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .map(|t| t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
        .unwrap_or_else(|| "0001-01-01T00:00:00.000Z".into())
}

/// models.PostableAlerts as serialized by go-openapi: annotations (omitempty),
/// endsAt, startsAt, generatorURL (omitempty), labels.
pub fn encode_postable_alerts(alerts: &[NotifierAlert]) -> Vec<u8> {
    let mut out = String::from("[");
    for (i, a) in alerts.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('{');
        if !a.annotations.is_empty() {
            out.push_str("\"annotations\":");
            out.push_str(&serde_json::to_string(&a.annotations).unwrap_or_else(|_| "{}".into()));
            out.push(',');
        }
        out.push_str(&format!(
            "\"endsAt\":\"{}\",\"startsAt\":\"{}\"",
            format_strfmt_datetime(a.ends_at_ms),
            format_strfmt_datetime(a.starts_at_ms)
        ));
        if !a.generator_url.is_empty() {
            out.push_str(",\"generatorURL\":");
            out.push_str(&serde_json::to_string(&a.generator_url).unwrap_or_default());
        }
        out.push_str(",\"labels\":");
        out.push_str(&serde_json::to_string(&a.labels).unwrap_or_else(|_| "{}".into()));
        out.push('}');
    }
    out.push(']');
    out.into_bytes()
}

/// One configured Alertmanager entry of the comma separated URL list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlertmanagerTarget {
    /// Empty for a static target, otherwise "dns", "dnssrv" or "dnssrvnoa".
    pub qtype: String,
    pub scheme: String,
    pub host: String,
    pub path_prefix: String,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl AlertmanagerTarget {
    /// notifier postPath: path.Join("/", prefix, "/api/v2/alerts").
    pub fn post_path(&self) -> String {
        clean_path(&format!("/{}/api/v2/alerts", self.path_prefix))
    }

    pub fn url_for(&self, host: &str) -> String {
        format!("{}://{}{}", self.scheme, host, self.post_path())
    }
}

fn clean_path(p: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            s => parts.push(s),
        }
    }
    format!("/{}", parts.join("/"))
}

/// sanitizedAlertmanagerURL for every entry of `alertmanager_url`.
/// Diagnostics never interpolate raw URLs, unvalidated fragments, or prefixes so
/// malformed URLs containing credentials or tokens can never leak into logs or errors.
pub fn parse_alertmanager_urls(am_url: &str) -> Result<Vec<AlertmanagerTarget>, String> {
    if am_url.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for raw in am_url.split(',') {
        // Only split a DNS qtype prefix before a `://` scheme delimiter so `+` inside
        // scheme-less URLs, credentials, or paths is never treated as a DNS prefix.
        let (qtype, rest) = match raw.find("://") {
            Some(scheme_pos) => match raw[..scheme_pos].split_once('+') {
                Some((q, _)) => (q, &raw[q.len() + 1..]),
                None => ("", raw),
            },
            None => ("", raw),
        };
        if !matches!(qtype, "" | "dns" | "dnssrv" | "dnssrvnoa") {
            return Err("invalid DNS service discovery prefix".to_string());
        }
        let parsed =
            url::Url::parse(rest).map_err(|e| format!("invalid alertmanager_url: {e}"))?;
        let host = match (parsed.host_str(), parsed.port()) {
            (Some(h), Some(p)) => format!("{h}:{p}"),
            (Some(h), None) => h.to_string(),
            _ => String::new(),
        };
        if host.is_empty() {
            return Err(
                "improperly formatted alertmanager URL (maybe the scheme is missing?); see DNS Service Discovery docs"
                    .to_string(),
            );
        }
        let path = if parsed.path() == "/" && !rest.trim_end_matches(['?', '#']).ends_with('/') {
            String::new()
        } else {
            percent_encoding::percent_decode_str(parsed.path())
                .decode_utf8_lossy()
                .into_owned()
        };
        out.push(AlertmanagerTarget {
            qtype: qtype.to_string(),
            scheme: parsed.scheme().to_string(),
            host,
            path_prefix: path,
            username: (!parsed.username().is_empty()).then(|| {
                percent_encoding::percent_decode_str(parsed.username())
                    .decode_utf8_lossy()
                    .into_owned()
            }),
            password: parsed.password().map(|p| {
                percent_encoding::percent_decode_str(p)
                    .decode_utf8_lossy()
                    .into_owned()
            }),
        });
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct NotifierOptions {
    pub queue_capacity: usize,
    pub max_batch_size: usize,
    pub timeout: Duration,
    pub refresh_interval: Duration,
    pub user_agent: String,
}

impl Default for NotifierOptions {
    fn default() -> Self {
        Self {
            queue_capacity: 10_000,
            max_batch_size: 256,
            timeout: Duration::from_secs(10),
            refresh_interval: Duration::from_secs(60),
            user_agent: format!("Prometheus/{}", env!("CARGO_PKG_VERSION")),
        }
    }
}

#[derive(Clone)]
pub struct NotifierMetrics {
    pub latency_summary: mimir_common::summary::SummaryVec,
    pub latency_histogram: prometheus::HistogramVec,
    pub errors: prometheus::CounterVec,
    pub sent: prometheus::CounterVec,
    pub dropped: prometheus::CounterVec,
    pub queue_length: prometheus::GaugeVec,
    pub queue_capacity: prometheus::GaugeVec,
    pub alertmanagers_discovered: prometheus::GaugeVec,
    pub sd_failed_configs: prometheus::GaugeVec,
    pub sd_discovered_targets: prometheus::GaugeVec,
    pub sd_received_updates: prometheus::CounterVec,
    pub sd_updates_delayed: prometheus::CounterVec,
    pub sd_updates: prometheus::CounterVec,
    pub sd_last_update_timestamp: prometheus::GaugeVec,
}

impl NotifierMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let counter = |name: &str, help: &str| {
            prometheus::CounterVec::new(prometheus::Opts::new(name, help), &["user", "alertmanager"]).unwrap_or_else(|_| std::process::abort())
        };
        let m = Self {
            latency_summary: {
                let mut opts = mimir_common::summary::SummaryOpts::new(
                    "cortex_prometheus_notifications_latency_seconds",
                    "Latency quantiles for sending alert notifications.",
                );
                opts.objectives = vec![(0.5, 0.05), (0.9, 0.01), (0.99, 0.001)];
                mimir_common::summary::SummaryVec::new(opts, &["user", "alertmanager"])
                    .unwrap_or_else(|_| std::process::abort())
            },
            latency_histogram: prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new(
                    "cortex_prometheus_notifications_latency_histogram_seconds",
                    "Latency histogram for sending alert notifications.",
                )
                .buckets(vec![0.01, 0.1, 1.0, 10.0]),
                &["user", "alertmanager"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            errors: counter("cortex_prometheus_notifications_errors_total", "Total number of sent alerts affected by errors."),
            sent: counter("cortex_prometheus_notifications_sent_total", "Total number of alerts sent."),
            dropped: counter("cortex_prometheus_notifications_dropped_total", "Total number of alerts dropped due to errors when sending to Alertmanager."),
            queue_length: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_queue_length", "The number of alert notifications in the queue."),
                &["user", "alertmanager"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            queue_capacity: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_queue_capacity", "The capacity of the alert notifications queue."),
                &["user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            alertmanagers_discovered: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_notifications_alertmanagers_discovered", "The number of alertmanagers discovered and active."),
                &["user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_failed_configs: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_failed_configs", "Current number of service discovery configurations that failed to load."),
                &["name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_discovered_targets: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_discovered_targets", "Current number of discovered targets."),
                &["config", "name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_received_updates: prometheus::CounterVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_received_updates_total", "Total number of update events received from the SD providers."),
                &["name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_updates_delayed: prometheus::CounterVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_updates_delayed_total", "Total number of update events that couldn't be sent immediately."),
                &["name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_updates: prometheus::CounterVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_updates_total", "Total number of update events sent to the SD consumers."),
                &["name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
            sd_last_update_timestamp: prometheus::GaugeVec::new(
                prometheus::Opts::new("cortex_prometheus_sd_last_update_timestamp_seconds", "Timestamp of the last update sent to the SD consumers."),
                &["config", "name", "user"],
            )
            .unwrap_or_else(|_| std::process::abort()),
        };
        if let Some(r) = registry {
            let _ = r.register(Box::new(m.latency_summary.clone()));
            let _ = r.register(Box::new(m.latency_histogram.clone()));
            let _ = r.register(Box::new(m.errors.clone()));
            let _ = r.register(Box::new(m.sent.clone()));
            let _ = r.register(Box::new(m.dropped.clone()));
            let _ = r.register(Box::new(m.queue_length.clone()));
            let _ = r.register(Box::new(m.queue_capacity.clone()));
            let _ = r.register(Box::new(m.alertmanagers_discovered.clone()));
            let _ = r.register(Box::new(m.sd_failed_configs.clone()));
            let _ = r.register(Box::new(m.sd_discovered_targets.clone()));
            let _ = r.register(Box::new(m.sd_received_updates.clone()));
            let _ = r.register(Box::new(m.sd_updates_delayed.clone()));
            let _ = r.register(Box::new(m.sd_updates.clone()));
            let _ = r.register(Box::new(m.sd_last_update_timestamp.clone()));
        }
        m
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoopStop {
    Running,
    Drain,
    Cancel,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct HttpClientCacheKey {
    tls_enabled: bool,
    cert_path: String,
    key_path: String,
    ca_path: String,
    server_name: String,
    insecure_skip_verify: bool,
    proxy_url: String,
}

impl HttpClientCacheKey {
    fn from_config(cfg: &NotifierConfig) -> Self {
        Self {
            tls_enabled: cfg.tls_enabled,
            cert_path: cfg.tls.cert_path.clone(),
            key_path: cfg.tls.key_path.clone(),
            ca_path: cfg.tls.ca_path.clone(),
            server_name: cfg.tls.server_name.clone(),
            insecure_skip_verify: cfg.tls.insecure_skip_verify,
            proxy_url: cfg.proxy_url.clone(),
        }
    }
}

struct CachedOAuth2Token {
    access_token: String,
    expires_at: Option<Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OAuth2AuthStyle {
    Auto,
    InHeader,
    InParams,
}

struct OAuth2TokenState {
    cached: Option<CachedOAuth2Token>,
    auth_style: OAuth2AuthStyle,
}

/// RFC 6749 §2.3.1: client_id and client_secret must be encoded with
/// application/x-www-form-urlencoded before HTTP Basic base64 encoding.
fn oauth2_form_escape(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

struct OAuth2TokenManager {
    cfg: OAuth2Config,
    state: tokio::sync::Mutex<OAuth2TokenState>,
}

impl OAuth2TokenManager {
    fn new(cfg: OAuth2Config) -> Self {
        Self {
            cfg,
            state: tokio::sync::Mutex::new(OAuth2TokenState {
                cached: None,
                auth_style: OAuth2AuthStyle::Auto,
            }),
        }
    }

    async fn request_token(
        &self,
        client: &reqwest::Client,
        timeout: Duration,
        style: OAuth2AuthStyle,
    ) -> Result<CachedOAuth2Token, (Option<reqwest::StatusCode>, String)> {
        let mut form: Vec<(String, String)> =
            vec![("grant_type".into(), "client_credentials".into())];
        if !self.cfg.scopes.is_empty() {
            form.push(("scope".into(), self.cfg.scopes.join(" ")));
        }
        for (k, v) in &self.cfg.endpoint_params.0 {
            form.push((k.clone(), v.clone()));
        }
        let mut req = client.post(&self.cfg.token_url).timeout(timeout);
        match style {
            OAuth2AuthStyle::InParams => {
                if !self.cfg.client_id.is_empty() {
                    form.push(("client_id".into(), self.cfg.client_id.clone()));
                }
                if !self.cfg.client_secret.is_empty() {
                    form.push(("client_secret".into(), self.cfg.client_secret.clone()));
                }
            }
            OAuth2AuthStyle::InHeader | OAuth2AuthStyle::Auto => {
                let id = oauth2_form_escape(&self.cfg.client_id);
                let secret = oauth2_form_escape(&self.cfg.client_secret);
                req = req.basic_auth(id, Some(secret));
            }
        }
        let resp = req
            .form(&form)
            .send()
            .await
            .map_err(|e| (None, format!("oauth2 token request failed: {}", e.without_url())))?;
        let status = resp.status();
        if !status.is_success() {
            return Err((
                Some(status),
                format!("oauth2 token endpoint returned status {status}"),
            ));
        }
        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| (None, format!("failed to parse oauth2 token response: {}", e.without_url())))?;
        let token = body
            .get("access_token")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| (None, "oauth2 token response missing access_token".to_string()))?
            .to_string();
        let expires_at = body
            .get("expires_in")
            .and_then(|v| v.as_u64())
            .filter(|&secs| secs > 0)
            .map(|secs| Instant::now() + Duration::from_secs(secs));
        Ok(CachedOAuth2Token {
            access_token: token,
            expires_at,
        })
    }

    async fn access_token(
        &self,
        client: &reqwest::Client,
        timeout: Duration,
    ) -> Result<String, String> {
        let mut guard = self.state.lock().await;
        if let Some(ref cached) = guard.cached {
            let valid = cached
                .expires_at
                .is_none_or(|exp| Instant::now() + Duration::from_secs(10) < exp);
            if valid {
                return Ok(cached.access_token.clone());
            }
        }

        let (initial_style, needs_probe) = if self.cfg.client_secret.is_empty() {
            (OAuth2AuthStyle::InParams, false)
        } else {
            match guard.auth_style {
                OAuth2AuthStyle::Auto => (OAuth2AuthStyle::InHeader, true),
                style => (style, false),
            }
        };

        let (winning_style, token) = match self.request_token(client, timeout, initial_style).await
        {
            Ok(tok) => (initial_style, tok),
            Err((Some(status), _))
                if needs_probe
                    && (status == reqwest::StatusCode::UNAUTHORIZED
                        || status == reqwest::StatusCode::BAD_REQUEST) =>
            {
                let tok = self
                    .request_token(client, timeout, OAuth2AuthStyle::InParams)
                    .await
                    .map_err(|(_, msg)| msg)?;
                (OAuth2AuthStyle::InParams, tok)
            }
            Err((_, msg)) => return Err(msg),
        };

        if needs_probe {
            guard.auth_style = winning_style;
        }
        let access_token = token.access_token.clone();
        guard.cached = Some(token);
        Ok(access_token)
    }
}

struct ActiveLoopGuard {
    counter: Arc<AtomicUsize>,
    exited: Arc<AtomicBool>,
    user: String,
    url: String,
    tenants: Arc<Mutex<TenantsState>>,
    metrics: NotifierMetrics,
}

impl ActiveLoopGuard {
    fn new(
        counter: Arc<AtomicUsize>,
        exited: Arc<AtomicBool>,
        user: String,
        url: String,
        tenants: Arc<Mutex<TenantsState>>,
        metrics: NotifierMetrics,
    ) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self {
            counter,
            exited,
            user,
            url,
            tenants,
            metrics,
        }
    }
}

impl Drop for ActiveLoopGuard {
    fn drop(&mut self) {
        self.exited.store(true, Ordering::Release);
        self.counter.fetch_sub(1, Ordering::Relaxed);
        let mut state = self.tenants.lock();
        if state.shutdown {
            return;
        }
        if let Some(list) = state.draining_loops.get_mut(&self.user) {
            list.retain(loop_is_live);
            if list.is_empty() {
                state.draining_loops.remove(&self.user);
            }
        }
        let owned_by_current = state.entries.get(&self.user).is_some_and(|t| {
            AlertmanagerNotifier::current_discovered_urls(t)
                .iter()
                .any(|u| u == &self.url)
                || t.known_urls.lock().contains(&self.url)
        });
        let other_live_loop = state
            .draining_loops
            .get(&self.user)
            .is_some_and(|list| list.iter().any(|l| l.url == self.url && loop_is_live(l)))
            || state
                .entries
                .get(&self.user)
                .is_some_and(|t| {
                    t.loops
                        .lock()
                        .loops
                        .get(&self.url)
                        .is_some_and(loop_is_live)
                });
        if !owned_by_current && !other_live_loop {
            AlertmanagerNotifier::retire_url_metrics_inner(
                &self.metrics,
                &self.user,
                std::iter::once(self.url.as_str()),
            );
        }
    }
}

#[derive(Clone)]
struct SendLoopMetrics {
    latency_summary: mimir_common::summary::SummaryVec,
    user: String,
    url: String,
    latency_histogram: prometheus::Histogram,
    errors: prometheus::Counter,
    sent: prometheus::Counter,
    dropped: prometheus::Counter,
    queue_length: prometheus::Gauge,
}

impl SendLoopMetrics {
    fn resolve(metrics: &NotifierMetrics, user: &str, url: &str) -> Self {
        Self {
            latency_summary: metrics.latency_summary.clone(),
            user: user.to_string(),
            url: url.to_string(),
            latency_histogram: metrics.latency_histogram.with_label_values(&[user, url]),
            errors: metrics.errors.with_label_values(&[user, url]),
            sent: metrics.sent.with_label_values(&[user, url]),
            dropped: metrics.dropped.with_label_values(&[user, url]),
            queue_length: metrics.queue_length.with_label_values(&[user, url]),
        }
    }
}

/// A send loop's pending alerts plus its closed flag. Both live under one mutex so that an
/// enqueue either lands before the loop is closed (and is seen by the loop) or observes `closed`
/// and hands the alerts back to the caller; nothing is ever pushed into a queue nobody drains.
#[derive(Default)]
struct SendLoopQueue {
    alerts: VecDeque<NotifierAlert>,
    closed: bool,
}

#[derive(Debug)]
struct EnqueueStats {
    dropped: usize,
    queue_len: usize,
}

struct SendLoop {
    user: String,
    url: String,
    queue: Mutex<SendLoopQueue>,
    has_work: Notify,
    stop_tx: watch::Sender<LoopStop>,
    handle: Mutex<Option<JoinHandle<()>>>,
    exited: Arc<AtomicBool>,
    url_metrics: SendLoopMetrics,
}

impl SendLoop {
    /// Appends `batch` (already clamped to `cap`), dropping the oldest queued alerts on overflow.
    /// Returns the batch back when the loop has been closed.
    fn enqueue(&self, batch: Vec<NotifierAlert>, cap: usize) -> Result<EnqueueStats, Vec<NotifierAlert>> {
        let mut q = self.queue.lock();
        if q.closed {
            return Err(batch);
        }
        let mut dropped = 0usize;
        let mut batch = batch;
        if batch.len() > cap {
            dropped += batch.len() - cap;
            batch.drain(..batch.len() - cap);
        }
        let over = (q.alerts.len() + batch.len()).saturating_sub(cap);
        if over > 0 {
            dropped += over;
            q.alerts.drain(..over);
        }
        q.alerts.extend(batch);
        let queue_len = q.alerts.len();
        drop(q);
        self.has_work.notify_one();
        Ok(EnqueueStats { dropped, queue_len })
    }

    fn close(&self, stop: LoopStop) {
        self.queue.lock().closed = true;
        self.stop_tx.send_if_modified(|current| {
            if *current == LoopStop::Cancel || *current == stop {
                false
            } else {
                *current = stop;
                true
            }
        });
        self.has_work.notify_one();
    }

    fn cancel(&self) {
        self.close(LoopStop::Cancel);
    }
}

#[derive(Debug)]
struct SniResolver {
    sni_host: String,
    target_host: String,
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

impl reqwest::dns::Resolve for SniResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let lookup_host = if name.as_str().eq_ignore_ascii_case(&self.sni_host) {
            self.target_host.clone()
        } else {
            name.as_str().to_string()
        };
        Box::pin(async move {
            let bare_host = strip_ipv6_brackets(&lookup_host);
            if let Ok(ip) = bare_host.parse::<IpAddr>() {
                let addrs: reqwest::dns::Addrs =
                    Box::new(std::iter::once(SocketAddr::new(ip, 0)));
                return Ok(addrs);
            }
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host((bare_host, 0))
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            let addrs: reqwest::dns::Addrs = Box::new(resolved.into_iter());
            Ok(addrs)
        })
    }
}

fn build_http_client(
    cfg: &NotifierConfig,
    timeout: Duration,
    sni_override: Option<(String, String)>,
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if !cfg.proxy_url.is_empty() {
        let proxy = reqwest::Proxy::all(&cfg.proxy_url)
            .map_err(|e| format!("invalid proxy_url: {}", e.without_url()))?;
        builder = builder.proxy(proxy);
    }
    if cfg.tls_enabled {
        let has_custom_tls = !cfg.tls.ca_path.is_empty()
            || !cfg.tls.cert_path.is_empty()
            || !cfg.tls.key_path.is_empty()
            || cfg.tls.insecure_skip_verify
            || !cfg.tls.server_name.is_empty();
        if has_custom_tls {
            let tls_cfg = mimir_common::tls::ClientConfig {
                cert_path: cfg.tls.cert_path.clone(),
                key_path: cfg.tls.key_path.clone(),
                ca_path: cfg.tls.ca_path.clone(),
                server_name: cfg.tls.server_name.clone(),
                insecure_skip_verify: cfg.tls.insecure_skip_verify,
                cipher_suites: String::new(),
                min_version: String::new(),
            };
            let resolved = tls_cfg.get_tls_config().map_err(|e| e.to_string())?;
            builder = builder.use_preconfigured_tls((*resolved.config).clone());
        }
    }
    if let Some((sni_host, target_host)) = sni_override {
        builder = builder.dns_resolver(Arc::new(SniResolver {
            sni_host,
            target_host,
        }));
    }
    builder.build().map_err(|e| e.to_string())
}

fn sni_rewrite_for_url(
    cfg: &NotifierConfig,
    raw_url: &str,
) -> Option<(String, String, String, String)> {
    if !cfg.tls_enabled || cfg.tls.server_name.is_empty() || !cfg.proxy_url.is_empty() {
        return None;
    }
    if cfg.tls.server_name.parse::<IpAddr>().is_ok() {
        return None;
    }
    let parsed = url::Url::parse(raw_url).ok()?;
    if parsed.scheme() != "https" {
        return None;
    }
    let orig_host = parsed.host_str()?;
    if orig_host.eq_ignore_ascii_case(&cfg.tls.server_name) {
        return None;
    }
    let host_header = match parsed.port() {
        Some(port) => format!("{orig_host}:{port}"),
        None => orig_host.to_string(),
    };
    let mut rewritten = parsed.clone();
    rewritten.set_host(Some(&cfg.tls.server_name)).ok()?;
    Some((
        cfg.tls.server_name.clone(),
        orig_host.to_string(),
        rewritten.to_string(),
        host_header,
    ))
}

struct SendLoopWorker {
    client: reqwest::Client,
    oauth2_client: reqwest::Client,
    request_url: String,
    host_header: Option<String>,
    opts: NotifierOptions,
    url_metrics: SendLoopMetrics,
    auth: Option<(String, String)>,
    oauth2: Option<Arc<OAuth2TokenManager>>,
    #[cfg(test)]
    after_empty_queue: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl SendLoopWorker {
    async fn send_all(&self, l: &SendLoop, alerts: &[NotifierAlert]) -> bool {
        let begin = Instant::now();
        let mut req = self
            .client
            .post(&self.request_url)
            .timeout(self.opts.timeout)
            .header("User-Agent", &self.opts.user_agent)
            .header("Content-Type", "application/json")
            .header("X-Scope-OrgID", &l.user)
            .body(encode_postable_alerts(alerts));
        if let Some(ref host) = self.host_header {
            req = req.header("Host", host);
        }
        if let Some(ref oauth2) = self.oauth2 {
            match oauth2
                .access_token(&self.oauth2_client, self.opts.timeout)
                .await
            {
                Ok(token) => {
                    req = req.bearer_auth(token);
                }
                Err(err) => {
                    tracing::error!(user = %l.user, alertmanager = %l.url, count = alerts.len(), %err, "Error acquiring OAuth2 token for Alertmanager");
                    self.url_metrics.errors.inc_by(alerts.len() as f64);
                    return false;
                }
            }
        } else if let Some((user, pass)) = self.auth.as_ref() {
            req = req.basic_auth(user, Some(pass));
        }
        let result = match req.send().await {
            Ok(resp) if resp.status().is_success() => Ok(()),
            Ok(resp) => Err(format!("bad response status {}", resp.status())),
            Err(e) => Err(e.without_url().to_string()),
        };
        match result {
            Ok(()) => {
                let latency = begin.elapsed().as_secs_f64();
                // sendloop.go sendOne: the summary child exists only once a send has succeeded.
                self.url_metrics
                    .latency_summary
                    .with_label_values(&[&self.url_metrics.user, &self.url_metrics.url])
                    .observe(latency);
                self.url_metrics.latency_histogram.observe(latency);
                self.url_metrics.sent.inc_by(alerts.len() as f64);
                true
            }
            Err(err) => {
                tracing::error!(user = %l.user, alertmanager = %l.url, count = alerts.len(), %err, "Error sending alerts");
                self.url_metrics.errors.inc_by(alerts.len() as f64);
                false
            }
        }
    }
}

async fn wait_for_cancel(stop_rx: &mut watch::Receiver<LoopStop>) {
    loop {
        if *stop_rx.borrow() == LoopStop::Cancel {
            return;
        }
        if stop_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn run_send_loop(
    worker: SendLoopWorker,
    l: Arc<SendLoop>,
    mut stop_rx: watch::Receiver<LoopStop>,
    _guard: ActiveLoopGuard,
) {
    loop {
        loop {
            if *stop_rx.borrow() == LoopStop::Cancel {
                return;
            }
            let batch: Vec<NotifierAlert> = {
                let mut q = l.queue.lock();
                let n = q.alerts.len().min(worker.opts.max_batch_size.max(1));
                let batch = q.alerts.drain(..n).collect();
                worker.url_metrics.queue_length.set(q.alerts.len() as f64);
                batch
            };
            if batch.is_empty() {
                #[cfg(test)]
                if let Some(hook) = &worker.after_empty_queue {
                    hook();
                }
                break;
            }
            let sent = tokio::select! {
                ok = worker.send_all(&l, &batch) => ok,
                _ = wait_for_cancel(&mut stop_rx) => return,
            };
            if !sent {
                worker.url_metrics.dropped.inc_by(batch.len() as f64);
            }
        }
        let stop = *stop_rx.borrow();
        match stop {
            LoopStop::Running => {}
            LoopStop::Cancel => return,
            // An enqueue can land after the queue was seen empty and before the loop was closed.
            // `close` marks the queue closed before it signals `Drain`, so once `Drain` is
            // observed nothing more can be accepted and what is left must still be sent.
            LoopStop::Drain => {
                if l.queue.lock().alerts.is_empty() {
                    return;
                }
                continue;
            }
        }
        tokio::select! {
            _ = l.has_work.notified() => {}
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() == LoopStop::Cancel {
                    return;
                }
            }
        }
    }
}

struct TenantLoops {
    closed: bool,
    loops: HashMap<String, Arc<SendLoop>>,
}

struct ResolvedDnsEntry {
    updated_at: Instant,
    gen: u64,
    hosts: Vec<String>,
}

/// Unbuffered rendezvous channel matching Go `discovery.Manager.syncCh`
/// (`make(chan map[string][]*targetgroup.Group)`): `try_send` succeeds only when
/// the consumer task is actively waiting for the next batch; otherwise the sender
/// observes real receiver backpressure, increments `sd_updates_delayed_total`, and
/// retries on the next backoff cycle.
type DiscoveryBatch = (u64, Vec<String>);

struct DiscoveryChannel {
    waiting_consumer: Mutex<Option<tokio::sync::oneshot::Sender<DiscoveryBatch>>>,
}

impl DiscoveryChannel {
    fn new_with_first() -> (Arc<Self>, tokio::sync::oneshot::Receiver<DiscoveryBatch>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (
            Arc::new(Self {
                waiting_consumer: Mutex::new(Some(tx)),
            }),
            rx,
        )
    }

    fn try_send(&self, batch: (u64, Vec<String>)) -> bool {
        let tx = self.waiting_consumer.lock().take();
        match tx {
            Some(tx) => tx.send(batch).is_ok(),
            None => false,
        }
    }
}

/// Per-tenant coalescing discovery sender + consumer pipeline (Go `discovery.Manager`),
/// kept alive across config replacements for the same tenant and stopped on removal/shutdown.
struct TenantDiscovery {
    trigger_send: AtomicBool,
    stop_tx: watch::Sender<bool>,
    sender_task: Mutex<Option<AbortHandle>>,
    consumer_task: Mutex<Option<AbortHandle>>,
}

impl TenantDiscovery {
    fn trigger(&self) {
        self.trigger_send.store(true, Ordering::Release);
    }

    fn stop(&self) {
        let _ = self.stop_tx.send(true);
        if let Some(h) = self.sender_task.lock().take() {
            h.abort();
        }
        if let Some(h) = self.consumer_task.lock().take() {
            h.abort();
        }
    }
}

struct TenantNotifier {
    cfg: AlertmanagerClientConfig,
    client: Arc<reqwest::Client>,
    oauth2_client: Option<Arc<reqwest::Client>>,
    targets: Vec<AlertmanagerTarget>,
    basic_auth: Option<(String, String)>,
    oauth2: Option<Arc<OAuth2TokenManager>>,
    resolved: Mutex<HashMap<usize, ResolvedDnsEntry>>,
    dns_refresh_locks: HashMap<usize, Arc<tokio::sync::Mutex<()>>>,
    dns_refresh_gen: AtomicU64,
    known_urls: Mutex<HashSet<String>>,
    loops: Mutex<TenantLoops>,
    dns_stop_tx: watch::Sender<bool>,
    dns_task: Mutex<Option<AbortHandle>>,
}

impl TenantNotifier {
    fn stop_dns_task(&self) {
        let _ = self.dns_stop_tx.send(true);
        if let Some(handle) = self.dns_task.lock().take() {
            handle.abort();
        }
    }

    fn cancel_all_loops(&self) {
        self.stop_dns_task();
        for l in self.take_all_loops() {
            l.cancel();
        }
    }

    fn take_all_loops(&self) -> Vec<Arc<SendLoop>> {
        let mut state = self.loops.lock();
        state.closed = true;
        state.loops.drain().map(|(_, l)| l).collect()
    }

    /// Closes every loop with `LoopStop::Drain` so alerts already accepted into their queues are
    /// still delivered before the worker exits.
    fn drain_all_loops(&self) -> Vec<Arc<SendLoop>> {
        self.stop_dns_task();
        let loops = self.take_all_loops();
        for l in &loops {
            l.close(LoopStop::Drain);
        }
        loops
    }
}

fn loop_is_live(l: &Arc<SendLoop>) -> bool {
    !l.exited.load(Ordering::Acquire)
}

pub type ClientConfigProvider = Arc<dyn Fn(&str) -> AlertmanagerClientConfig + Send + Sync>;

pub type DnsResolveFn = Arc<dyn Fn(&str, &str) -> Result<Vec<String>, String> + Send + Sync>;

#[cfg(test)]
pub type DiscoveryConsumerHook =
    Arc<dyn Fn(&str) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct TenantGen {
    version: u64,
    removals: u64,
    seq_removals: u64,
    owner_seq: u64,
    membership_rev: u64,
}

#[derive(Clone, Copy)]
enum RemoveFence {
    Unconditional,
    Version(u64),
    Seq(u64),
}

#[derive(Default)]
struct TenantsState {
    shutdown: bool,
    entries: HashMap<String, Arc<TenantNotifier>>,
    discoveries: HashMap<String, Arc<TenantDiscovery>>,
    generations: HashMap<String, TenantGen>,
    draining_loops: HashMap<String, Vec<Arc<SendLoop>>>,
}

const DEFAULT_DISCOVERY_INITIAL_INTERVAL: Duration = Duration::from_millis(100);
const DEFAULT_DISCOVERY_MAX_INTERVAL: Duration = Duration::from_secs(5);

/// The ruler's per-tenant notifier manager.
pub struct AlertmanagerNotifier {
    opts: NotifierOptions,
    configs: ClientConfigProvider,
    external_url: String,
    metrics: NotifierMetrics,
    clients: Mutex<HashMap<HttpClientCacheKey, Weak<reqwest::Client>>>,
    tenants: Arc<Mutex<TenantsState>>,
    dns: Arc<mimir_ring::dns::Provider>,
    dns_override: Option<DnsResolveFn>,
    active_loops: Arc<AtomicUsize>,
    discovery_initial_interval: Duration,
    discovery_max_interval: Duration,
    #[cfg(test)]
    test_hooks: TestHooks,
}

#[cfg(test)]
type TestHook = Mutex<Option<Arc<dyn Fn() + Send + Sync>>>;

/// One-shot callbacks that let tests land a concurrent change at an exact point of the race.
#[cfg(test)]
#[derive(Default)]
struct TestHooks {
    between_retries: TestHook,
    after_urls_snapshot: TestHook,
    after_send_loop: TestHook,
    before_send_retry: TestHook,
    on_discovery_consume: Mutex<Option<DiscoveryConsumerHook>>,
}

impl Drop for AlertmanagerNotifier {
    fn drop(&mut self) {
        let (drained, discoveries, draining) = {
            let mut state = self.tenants.lock();
            state.shutdown = true;
            (
                state.entries.drain().map(|(_, t)| t).collect::<Vec<_>>(),
                state.discoveries.drain().map(|(_, d)| d).collect::<Vec<_>>(),
                state.draining_loops.drain().flat_map(|(_, v)| v).collect::<Vec<_>>(),
            )
        };
        for disc in discoveries {
            disc.stop();
        }
        for tenant in drained {
            tenant.cancel_all_loops();
        }
        for l in draining {
            l.cancel();
        }
        self.clients.lock().clear();
    }
}

impl AlertmanagerNotifier {
    pub fn new(
        opts: NotifierOptions,
        external_url: String,
        configs: ClientConfigProvider,
        registry: Option<&prometheus::Registry>,
    ) -> Result<Self, String> {
        let dns = mimir_ring::dns::Provider::new(
            &mimir_ring::dns::ResolverType("golang".into()),
            0,
            None,
            "",
            HashMap::new(),
        )
        .map_err(|e| e.to_string())?;
        Ok(Self {
            opts,
            configs,
            external_url,
            metrics: NotifierMetrics::new(registry),
            clients: Mutex::new(HashMap::new()),
            tenants: Arc::new(Mutex::new(TenantsState::default())),
            dns: Arc::new(dns),
            dns_override: None,
            active_loops: Arc::new(AtomicUsize::new(0)),
            discovery_initial_interval: DEFAULT_DISCOVERY_INITIAL_INTERVAL,
            discovery_max_interval: DEFAULT_DISCOVERY_MAX_INTERVAL,
            #[cfg(test)]
            test_hooks: TestHooks::default(),
        })
    }

    #[cfg(test)]
    fn run_test_hook(&self, hook: &TestHook) {
        let hook = hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    pub fn with_discovery_intervals(mut self, initial: Duration, max: Duration) -> Self {
        self.discovery_initial_interval = initial;
        self.discovery_max_interval = max.max(initial);
        self
    }

    #[cfg(test)]
    pub fn set_discovery_consumer_hook(&self, hook: Option<DiscoveryConsumerHook>) {
        *self.test_hooks.on_discovery_consume.lock() = hook;
    }

    #[cfg(test)]
    pub fn set_after_urls_snapshot_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.test_hooks.after_urls_snapshot.lock() = hook;
    }

    pub fn with_dns_resolver(mut self, resolver: DnsResolveFn) -> Self {
        self.dns_override = Some(resolver);
        self
    }

    pub fn metrics(&self) -> &NotifierMetrics {
        &self.metrics
    }

    /// Number of currently running background alert `send_loop` tasks.
    pub fn active_send_loops(&self) -> usize {
        self.active_loops.load(Ordering::Relaxed)
    }

    /// Number of active cached HTTP clients (one per distinct active TLS/proxy configuration).
    pub fn cached_client_count(&self) -> usize {
        let mut clients = self.clients.lock();
        clients.retain(|_, w| w.strong_count() > 0);
        clients.len()
    }

    /// Returns whether `user` currently has an active tenant notifier entry.
    pub fn has_tenant(&self, user: &str) -> bool {
        self.tenants.lock().entries.contains_key(user)
    }

    fn evict_unused_clients(&self) {
        self.clients.lock().retain(|_, w| w.strong_count() > 0);
    }

    fn http_client_for(&self, cfg: &NotifierConfig) -> Result<Arc<reqwest::Client>, String> {
        let key = HttpClientCacheKey::from_config(cfg);
        if let Some(existing) = self.clients.lock().get(&key).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        let client = Arc::new(build_http_client(cfg, self.opts.timeout, None)?);
        let mut clients = self.clients.lock();
        clients.retain(|_, w| w.strong_count() > 0);
        if let Some(existing) = clients.get(&key).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        clients.insert(key, Arc::downgrade(&client));
        Ok(client)
    }

    /// Removal generations of `user`, or `None` once shut down.
    fn pin_removals(&self, user: &str) -> Option<(u64, u64)> {
        let state = self.tenants.lock();
        if state.shutdown {
            return None;
        }
        let g = state.generations.get(user).copied().unwrap_or_default();
        Some((g.removals, g.seq_removals))
    }

    #[cfg(test)]
    fn tenant(&self, user: &str) -> Result<Option<Arc<TenantNotifier>>, String> {
        match self.pin_removals(user) {
            Some((pinned, pinned_seq)) => self
                .tenant_with_pinned_removals(user, pinned, Some(pinned_seq), None)
                .map(|opt| opt.map(|(t, _)| t)),
            None => Ok(None),
        }
    }

    /// `pinned_removals` must be sampled once by the caller before its first attempt: a
    /// `remove_tenant` landing between two attempts must still be seen as a removal rather than
    /// becoming the next attempt's baseline. When `min_seq` is `Some(seq)`, any newer manager
    /// sequence (`owner_seq > seq`) fences installation, while older sequence-fenced removals
    /// (`<= seq`) do not abort a newer `ensure_tenant_for_seq`.
    fn tenant_with_pinned_removals(
        &self,
        user: &str,
        pinned_removals: u64,
        pinned_seq_removals: Option<u64>,
        min_seq: Option<u64>,
    ) -> Result<Option<(Arc<TenantNotifier>, u64)>, String> {
        const MAX_CONFIG_UPDATE_RETRIES: usize = 16;
        for attempt in 0..MAX_CONFIG_UPDATE_RETRIES {
            #[cfg(test)]
            if attempt > 0 {
                self.run_test_hook(&self.test_hooks.between_retries);
            }
            let start_gen = {
                let state = self.tenants.lock();
                if state.shutdown {
                    return Ok(None);
                }
                let g = state.generations.get(user).copied().unwrap_or_default();
                if g.removals != pinned_removals
                    || pinned_seq_removals.is_some_and(|s| g.seq_removals != s)
                    || min_seq.is_some_and(|s| g.owner_seq > s)
                {
                    return Ok(None);
                }
                g
            };
            let cfg = (self.configs)(user);
            let retry_early = {
                let mut state = self.tenants.lock();
                if state.shutdown {
                    return Ok(None);
                }
                let current_gen = state.generations.get(user).copied().unwrap_or_default();
                if current_gen.removals != pinned_removals
                    || pinned_seq_removals.is_some_and(|s| current_gen.seq_removals != s)
                    || min_seq.is_some_and(|s| current_gen.owner_seq > s)
                {
                    return Ok(None);
                }
                if let Some(existing) = state.entries.get(user).cloned() {
                    if existing.cfg == cfg {
                        if let Some(seq) = min_seq {
                            let gen = state.generations.entry(user.to_string()).or_default();
                            gen.owner_seq = gen.owner_seq.max(seq);
                        }
                        return Ok(Some((existing, current_gen.version)));
                    }
                }
                current_gen.version != start_gen.version
            };
            if retry_early {
                if attempt + 1 == MAX_CONFIG_UPDATE_RETRIES {
                    return Err(format!(
                        "concurrent notifier config updates exceeded retry limit for tenant {user}"
                    ));
                }
                continue;
            }
            let targets = parse_alertmanager_urls(&cfg.alertmanager_url)?;
            let n = &cfg.notifier;
            let basic_auth =
                if !n.basic_auth.username.is_empty() || !n.basic_auth.password.is_empty() {
                    Some((n.basic_auth.username.clone(), n.basic_auth.password.clone()))
                } else {
                    None
                };
            let oauth2_enabled = !n.oauth2.client_id.is_empty() || !n.oauth2.token_url.is_empty();
            let oauth2 = if oauth2_enabled {
                if basic_auth.is_some() || targets.iter().any(|t| t.username.is_some()) {
                    return Err(ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH.into());
                }
                if n.oauth2.client_id.is_empty() || n.oauth2.token_url.is_empty() {
                    return Err(
                        "OAuth2 configuration requires both client_id and token_url".into(),
                    );
                }
                Some(Arc::new(OAuth2TokenManager::new(n.oauth2.clone())))
            } else {
                None
            };
            let client = self.http_client_for(n)?;
            let oauth2_client = if oauth2.is_some() {
                // Do not apply Alertmanager's tls.server_name override to the OAuth2 token endpoint;
                // verify the token endpoint's certificate against its own hostname.
                let mut oauth2_cfg = n.clone();
                oauth2_cfg.tls.server_name.clear();
                Some(self.http_client_for(&oauth2_cfg)?)
            } else {
                None
            };
            let (dns_stop_tx, dns_stop_rx) = watch::channel(false);
            let dns_refresh_locks: HashMap<usize, Arc<tokio::sync::Mutex<()>>> = targets
                .iter()
                .enumerate()
                .filter(|(_, t)| !t.qtype.is_empty())
                .map(|(i, _)| (i, Arc::new(tokio::sync::Mutex::new(()))))
                .collect();
            let has_dns_targets = !dns_refresh_locks.is_empty();
            let tenant = Arc::new(TenantNotifier {
                cfg: cfg.clone(),
                client,
                oauth2_client,
                targets,
                basic_auth,
                oauth2,
                resolved: Mutex::new(HashMap::new()),
                dns_refresh_locks,
                dns_refresh_gen: AtomicU64::new(0),
                known_urls: Mutex::new(HashSet::new()),
                loops: Mutex::new(TenantLoops {
                    closed: false,
                    loops: HashMap::new(),
                }),
                dns_stop_tx,
                dns_task: Mutex::new(None),
            });
            let commit_outcome = {
                let mut state = self.tenants.lock();
                let current_gen = state.generations.get(user).copied().unwrap_or_default();
                if state.shutdown
                    || current_gen.removals != pinned_removals
                    || pinned_seq_removals.is_some_and(|s| current_gen.seq_removals != s)
                    || min_seq.is_some_and(|s| current_gen.owner_seq > s)
                {
                    Err(None)
                } else if current_gen.version != start_gen.version {
                    let reusable = state
                        .entries
                        .get(user)
                        .filter(|existing| existing.cfg == cfg)
                        .cloned();
                    if let Some(existing) = reusable {
                        if let Some(seq) = min_seq {
                            let gen = state.generations.entry(user.to_string()).or_default();
                            gen.owner_seq = gen.owner_seq.max(seq);
                        }
                        Err(Some(Some((existing, current_gen.version))))
                    } else {
                        Err(Some(None))
                    }
                } else {
                    let gen = state.generations.entry(user.to_string()).or_default();
                    gen.version = gen.version.wrapping_add(1);
                    if let Some(seq) = min_seq {
                        gen.owner_seq = gen.owner_seq.max(seq);
                    }
                    let committed_version = gen.version;
                    let previous = state.entries.insert(user.to_string(), Arc::clone(&tenant));
                    if let Some(previous) = &previous {
                        let drained = previous.drain_all_loops();
                        if !drained.is_empty() {
                            let list = state.draining_loops.entry(user.to_string()).or_default();
                            list.retain(loop_is_live);
                            list.extend(drained);
                        }
                    }
                    self.ensure_discovery_pipeline_locked(user, &mut state);
                    // Publish and retire discovery/URL metrics atomically under `self.tenants`
                    // lock so superseded generations can never restore retired config/URL series.
                    self.on_tenant_config_applied_locked(user, &tenant, previous.as_deref(), &mut state);
                    if has_dns_targets {
                        self.spawn_dns_refresh_task(user, &tenant, dns_stop_rx);
                    }
                    Ok((previous, committed_version))
                }
            };
            let (previous, committed_version) = match commit_outcome {
                Ok(committed) => committed,
                Err(None) => {
                    tenant.cancel_all_loops();
                    drop(tenant);
                    self.evict_unused_clients();
                    return Ok(None);
                }
                Err(Some(reusable)) => {
                    tenant.cancel_all_loops();
                    drop(tenant);
                    self.evict_unused_clients();
                    if let Some(existing) = reusable {
                        return Ok(Some(existing));
                    }
                    if attempt + 1 == MAX_CONFIG_UPDATE_RETRIES {
                        return Err(format!(
                            "concurrent notifier config updates exceeded retry limit for tenant {user}"
                        ));
                    }
                    continue;
                }
            };
            if let Some(previous) = previous {
                drop(previous);
                self.evict_unused_clients();
            }
            return Ok(Some((tenant, committed_version)));
        }
        Err(format!(
            "concurrent notifier config updates exceeded retry limit for tenant {user}"
        ))
    }

    fn ensure_discovery_pipeline_locked(&self, user: &str, state: &mut TenantsState) {
        if state.discoveries.contains_key(user) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (channel, first_rx) = DiscoveryChannel::new_with_first();
        let (stop_tx, mut sender_stop_rx) = watch::channel(false);
        let mut consumer_stop_rx = stop_tx.subscribe();
        let discovery = Arc::new(TenantDiscovery {
            trigger_send: AtomicBool::new(false),
            stop_tx,
            sender_task: Mutex::new(None),
            consumer_task: Mutex::new(None),
        });

        let user_s = user.to_string();
        let disc_s = Arc::clone(&discovery);
        let chan_s = Arc::clone(&channel);
        let tenants_s = Arc::clone(&self.tenants);
        let metrics_s = self.metrics.clone();
        let initial = self.discovery_initial_interval.max(Duration::from_millis(5));
        let max_interval = self.discovery_max_interval.max(initial);
        let sender_join = handle.spawn(async move {
            let mut backoff = initial;
            let mut last_sent = Instant::now().checked_sub(max_interval).unwrap_or_else(Instant::now);
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    changed = sender_stop_rx.changed() => {
                        if changed.is_err() || *sender_stop_rx.borrow() {
                            return;
                        }
                        continue;
                    }
                }
                if *sender_stop_rx.borrow() {
                    return;
                }
                if !disc_s.trigger_send.swap(false, Ordering::AcqRel) {
                    if last_sent.elapsed() > max_interval {
                        backoff = initial;
                    }
                    continue;
                }
                let batch = {
                    let state = tenants_s.lock();
                    if state.shutdown
                        || !state
                            .discoveries
                            .get(&user_s)
                            .is_some_and(|cur| Arc::ptr_eq(cur, &disc_s))
                    {
                        return;
                    }
                    let Some(tenant) = state.entries.get(&user_s) else {
                        return;
                    };
                    let rev = state
                        .generations
                        .get(&user_s)
                        .map(|g| g.membership_rev)
                        .unwrap_or(0);
                    metrics_s
                        .sd_updates
                        .with_label_values(&["", &user_s])
                        .inc();
                    (rev, Self::current_discovered_urls(tenant))
                };
                if chan_s.try_send(batch) {
                    last_sent = Instant::now();
                } else {
                    let state = tenants_s.lock();
                    if state.shutdown
                        || !state
                            .discoveries
                            .get(&user_s)
                            .is_some_and(|cur| Arc::ptr_eq(cur, &disc_s))
                    {
                        return;
                    }
                    metrics_s
                        .sd_updates_delayed
                        .with_label_values(&["", &user_s])
                        .inc();
                    disc_s.trigger_send.store(true, Ordering::Release);
                }
                if last_sent.elapsed() > max_interval {
                    backoff = initial;
                } else {
                    backoff = backoff.mul_f64(1.5).min(max_interval);
                }
            }
        });

        let user_c = user.to_string();
        let disc_c = Arc::clone(&discovery);
        let chan_c = Arc::clone(&channel);
        let tenants_c = Arc::clone(&self.tenants);
        let metrics_c = self.metrics.clone();
        #[cfg(test)]
        let consumer_hook = self.test_hooks.on_discovery_consume.lock().clone();
        let consumer_join = handle.spawn(async move {
            let mut next_rx = Some(first_rx);
            loop {
                let rx = match next_rx.take() {
                    Some(rx) => rx,
                    None => {
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        *chan_c.waiting_consumer.lock() = Some(tx);
                        rx
                    }
                };
                let (batch_rev, urls) = tokio::select! {
                    res = rx => match res {
                        Ok(batch) => batch,
                        Err(_) => return,
                    },
                    changed = consumer_stop_rx.changed() => {
                        if changed.is_err() || *consumer_stop_rx.borrow() {
                            return;
                        }
                        continue;
                    }
                };
                #[cfg(test)]
                if let Some(ref hook) = consumer_hook {
                    tokio::select! {
                        _ = hook(&user_c) => {}
                        changed = consumer_stop_rx.changed() => {
                            if changed.is_err() || *consumer_stop_rx.borrow() {
                                return;
                            }
                        }
                    }
                }
                if *consumer_stop_rx.borrow() {
                    return;
                }
                let mut state = tenants_c.lock();
                if state.shutdown
                    || !state
                        .discoveries
                        .get(&user_c)
                        .is_some_and(|cur| Arc::ptr_eq(cur, &disc_c))
                {
                    return;
                }
                let current_rev = state
                    .generations
                    .get(&user_c)
                    .map(|g| g.membership_rev)
                    .unwrap_or(0);
                if batch_rev != current_rev {
                    disc_c.trigger();
                    continue;
                }
                if let Some(tenant) = state.entries.get(&user_c).cloned() {
                    Self::apply_discovered_urls_locked(
                        &metrics_c,
                        &user_c,
                        &tenant,
                        &urls,
                        &mut state,
                    );
                }
            }
        });

        *discovery.sender_task.lock() = Some(sender_join.abort_handle());
        *discovery.consumer_task.lock() = Some(consumer_join.abort_handle());
        state.discoveries.insert(user.to_string(), discovery);
    }

    fn now_unix_secs() -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    }

    fn retire_url_metrics_inner<'a>(
        metrics: &NotifierMetrics,
        user: &str,
        urls: impl IntoIterator<Item = &'a str>,
    ) {
        for url in urls {
            let _ = metrics.latency_summary.remove_label_values(&[user, url]);
            let _ = metrics.latency_histogram.remove_label_values(&[user, url]);
            let _ = metrics.queue_length.remove_label_values(&[user, url]);
            let _ = metrics.sent.remove_label_values(&[user, url]);
            let _ = metrics.errors.remove_label_values(&[user, url]);
            let _ = metrics.dropped.remove_label_values(&[user, url]);
        }
    }

    fn retire_config_metrics(&self, user: &str, indices: impl IntoIterator<Item = usize>) {
        for i in indices {
            let cfg_label = format!("config-{i}");
            let _ = self
                .metrics
                .sd_discovered_targets
                .remove_label_values(&[&cfg_label, "", user]);
            let _ = self
                .metrics
                .sd_last_update_timestamp
                .remove_label_values(&[&cfg_label, "", user]);
        }
    }

    fn retire_tenant_metrics_locked(
        &self,
        user: &str,
        tenant: &TenantNotifier,
        live_urls: &HashSet<String>,
    ) {
        self.retire_config_metrics(user, 0..tenant.targets.len());
        let urls: Vec<String> = tenant.known_urls.lock().drain().collect();
        let immediate: Vec<&str> = urls
            .iter()
            .map(String::as_str)
            .filter(|url| !live_urls.contains(*url))
            .collect();
        Self::retire_url_metrics_inner(&self.metrics, user, immediate);
        let _ = self.metrics.queue_capacity.remove_label_values(&[user]);
        let _ = self
            .metrics
            .alertmanagers_discovered
            .remove_label_values(&[user]);
        let _ = self
            .metrics
            .sd_failed_configs
            .remove_label_values(&["", user]);
        let _ = self
            .metrics
            .sd_received_updates
            .remove_label_values(&["", user]);
        let _ = self
            .metrics
            .sd_updates_delayed
            .remove_label_values(&["", user]);
        let _ = self
            .metrics
            .sd_updates
            .remove_label_values(&["", user]);
    }

    fn current_discovered_urls(tenant: &TenantNotifier) -> Vec<String> {
        let resolved = tenant.resolved.lock();
        let mut urls = Vec::new();
        for (i, target) in tenant.targets.iter().enumerate() {
            if target.qtype.is_empty() {
                urls.push(target.url_for(&target.host));
            } else if let Some(entry) = resolved.get(&i) {
                for host in &entry.hosts {
                    urls.push(target.url_for(host));
                }
            }
        }
        urls
    }

    /// Cancels and removes any send loops whose target URL disappeared from active
    /// discovery membership, keeping still-live cancelled loops in `draining_loops` so
    /// `ActiveLoopGuard::drop` retires their URL metrics once the worker exits (F17).
    fn prune_inactive_loops_locked(
        metrics: &NotifierMetrics,
        user: &str,
        tenant: &TenantNotifier,
        state: &mut TenantsState,
    ) {
        let active_set: HashSet<String> = Self::current_discovered_urls(tenant)
            .into_iter()
            .collect();
        let mut cancelled_loops = Vec::new();
        {
            let mut loops = tenant.loops.lock();
            if !loops.closed {
                let stale_keys: Vec<String> = loops
                    .loops
                    .keys()
                    .filter(|u| !active_set.contains(*u))
                    .cloned()
                    .collect();
                for url in stale_keys {
                    if let Some(l) = loops.loops.remove(&url) {
                        l.cancel();
                        cancelled_loops.push(l);
                    }
                }
            }
        }
        if !cancelled_loops.is_empty() {
            let list = state.draining_loops.entry(user.to_string()).or_default();
            list.retain(loop_is_live);
            list.extend(cancelled_loops);
        }
        let removed_urls: Vec<String> = {
            let mut known = tenant.known_urls.lock();
            let removed: Vec<String> = known
                .iter()
                .filter(|u| !active_set.contains(*u))
                .cloned()
                .collect();
            for u in &removed {
                known.remove(u);
            }
            removed
        };
        if !removed_urls.is_empty() {
            let draining_for_user = state.draining_loops.get(user);
            let immediate: Vec<&str> = removed_urls
                .iter()
                .map(String::as_str)
                .filter(|url| {
                    !draining_for_user.is_some_and(|list| {
                        list.iter().any(|l| l.url == *url && loop_is_live(l))
                    })
                })
                .collect();
            Self::retire_url_metrics_inner(metrics, user, immediate);
        }
    }

    /// Applies a discovered target set received by the discovery consumer (F13).
    fn apply_discovered_urls_locked(
        metrics: &NotifierMetrics,
        user: &str,
        tenant: &TenantNotifier,
        urls: &[String],
        state: &mut TenantsState,
    ) {
        let active_set: HashSet<String> = urls.iter().cloned().collect();
        let mut cancelled_loops = Vec::new();
        {
            let mut loops = tenant.loops.lock();
            if !loops.closed {
                let stale_keys: Vec<String> = loops
                    .loops
                    .keys()
                    .filter(|u| !active_set.contains(*u))
                    .cloned()
                    .collect();
                for url in stale_keys {
                    if let Some(l) = loops.loops.remove(&url) {
                        l.cancel();
                        cancelled_loops.push(l);
                    }
                }
            }
        }
        if !cancelled_loops.is_empty() {
            let list = state.draining_loops.entry(user.to_string()).or_default();
            list.retain(loop_is_live);
            list.extend(cancelled_loops);
        }

        let removed_urls: Vec<String> = {
            let mut known = tenant.known_urls.lock();
            let removed: Vec<String> = known
                .iter()
                .filter(|u| !active_set.contains(*u))
                .cloned()
                .collect();
            for u in &removed {
                known.remove(u);
            }
            for u in urls {
                if known.insert(u.clone()) {
                    metrics.queue_length.with_label_values(&[user, u]).set(0.0);
                    let _ = metrics.sent.with_label_values(&[user, u]);
                    let _ = metrics.errors.with_label_values(&[user, u]);
                    let _ = metrics.dropped.with_label_values(&[user, u]);
                }
            }
            removed
        };

        if !removed_urls.is_empty() {
            let draining_for_user = state.draining_loops.get(user);
            let immediate: Vec<&str> = removed_urls
                .iter()
                .map(String::as_str)
                .filter(|url| {
                    !draining_for_user.is_some_and(|list| {
                        list.iter().any(|l| l.url == *url && loop_is_live(l))
                    })
                })
                .collect();
            Self::retire_url_metrics_inner(metrics, user, immediate);
        }

        metrics
            .alertmanagers_discovered
            .with_label_values(&[user])
            .set(urls.len() as f64);
    }

    /// Drives notifier and service-discovery metrics from a real config application event
    /// (first creation or config replacement) while holding `self.tenants.lock()`.
    fn on_tenant_config_applied_locked(
        &self,
        user: &str,
        tenant: &TenantNotifier,
        previous: Option<&TenantNotifier>,
        state: &mut TenantsState,
    ) {
        self.metrics
            .queue_capacity
            .with_label_values(&[user])
            .set(self.opts.queue_capacity as f64);
        self.metrics
            .sd_failed_configs
            .with_label_values(&["", user])
            .set(0.0);
        let _ = self
            .metrics
            .sd_received_updates
            .with_label_values(&["", user]);
        let _ = self
            .metrics
            .sd_updates_delayed
            .with_label_values(&["", user]);
        let _ = self
            .metrics
            .sd_updates
            .with_label_values(&["", user]);

        let gen = state.generations.entry(user.to_string()).or_default();
        gen.membership_rev = gen.membership_rev.wrapping_add(1);
        let now_secs = Self::now_unix_secs();
        let mut trigger_send = false;
        for (i, target) in tenant.targets.iter().enumerate() {
            let cfg_label = format!("config-{i}");
            if target.qtype.is_empty() {
                // Match Go staticDiscoverer.Run (discovery/discovery.go:168-174) +
                // discovery.Manager.updater (discovery/manager.go:430-448):
                // 1 receive for the static target group + 1 receive on channel close.
                self.metrics
                    .sd_received_updates
                    .with_label_values(&["", user])
                    .inc();
                self.metrics
                    .sd_discovered_targets
                    .with_label_values(&[&cfg_label, "", user])
                    .set(1.0);
                self.metrics
                    .sd_last_update_timestamp
                    .with_label_values(&[&cfg_label, "", user])
                    .set(now_secs);
                trigger_send = true;
                self.metrics
                    .sd_received_updates
                    .with_label_values(&["", user])
                    .inc();
            } else {
                self.metrics
                    .sd_discovered_targets
                    .with_label_values(&[&cfg_label, "", user])
                    .set(0.0);
            }
        }

        if trigger_send {
            if let Some(disc) = state.discoveries.get(user) {
                disc.trigger();
            } else {
                // Synchronous fallback when constructed outside a Tokio runtime.
                let urls = Self::current_discovered_urls(tenant);
                self.metrics
                    .sd_updates
                    .with_label_values(&["", user])
                    .inc();
                Self::apply_discovered_urls_locked(&self.metrics, user, tenant, &urls, state);
            }
        } else {
            self.metrics
                .alertmanagers_discovered
                .with_label_values(&[user])
                .set(0.0);
        }

        if let Some(prev) = previous {
            if prev.targets.len() > tenant.targets.len() {
                self.retire_config_metrics(user, tenant.targets.len()..prev.targets.len());
            }
            // If an existing config index switched from static to DNS, clear its stale static timestamp.
            for (i, target) in tenant.targets.iter().enumerate() {
                if !target.qtype.is_empty()
                    && prev.targets.get(i).is_some_and(|p| p.qtype.is_empty())
                {
                    let cfg_label = format!("config-{i}");
                    let _ = self
                        .metrics
                        .sd_last_update_timestamp
                        .remove_label_values(&[&cfg_label, "", user]);
                }
            }
            let current_active: HashSet<String> = Self::current_discovered_urls(tenant)
                .into_iter()
                .collect();
            let draining_for_user = state.draining_loops.get(user);
            let prev_known: Vec<String> = prev.known_urls.lock().iter().cloned().collect();
            let immediate_obsolete: Vec<&str> = prev_known
                .iter()
                .map(String::as_str)
                .filter(|url| {
                    !current_active.contains(*url)
                        && !draining_for_user.is_some_and(|list| {
                            list.iter().any(|l| l.url == *url && loop_is_live(l))
                        })
                })
                .collect();
            Self::retire_url_metrics_inner(&self.metrics, user, immediate_obsolete);
        }
    }

    async fn resolve_dns_target(
        dns: &Arc<mimir_ring::dns::Provider>,
        dns_override: &Option<DnsResolveFn>,
        target: &AlertmanagerTarget,
    ) -> Result<Vec<String>, String> {
        if let Some(ref resolver) = dns_override {
            let resolver = Arc::clone(resolver);
            let qtype = target.qtype.clone();
            let host = target.host.clone();
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::task::spawn_blocking(move || resolver(&qtype, &host))
                    .await
                    .map_err(|e| format!("dns resolver task failed: {e}"))?
            } else {
                resolver(&qtype, &host)
            }
        } else {
            let name = format!("{}+{}", target.qtype, target.host);
            let provider = mimir_ring::dns::Provider::clone_provider(dns);
            provider
                .resolve(&[name])
                .await
                .map(|()| provider.addresses())
                .map_err(|e| e.to_string())
        }
    }

    /// Refreshes one DNS target index under its per-target async mutex and monotonic
    /// generation counter so overlapping timer/send refreshes can never publish a stale
    /// address set over a newer resolution (F15).
    #[allow(clippy::too_many_arguments)]
    async fn refresh_single_dns_target(
        tenants: &Arc<Mutex<TenantsState>>,
        metrics: &NotifierMetrics,
        dns: &Arc<mimir_ring::dns::Provider>,
        dns_override: &Option<DnsResolveFn>,
        refresh_interval: Duration,
        user: &str,
        tenant: &Arc<TenantNotifier>,
        idx: usize,
        target: &AlertmanagerTarget,
        force_refresh: bool,
        mut stop_rx: Option<&mut watch::Receiver<bool>>,
    ) -> bool {
        let Some(lock) = tenant.dns_refresh_locks.get(&idx).cloned() else {
            return false;
        };
        let _guard = if let Some(ref mut rx) = stop_rx {
            tokio::select! {
                g = lock.lock() => g,
                changed = rx.changed() => {
                    if changed.is_err() || *rx.borrow() {
                        return false;
                    }
                    return false;
                }
            }
        } else {
            lock.lock().await
        };
        if !force_refresh {
            let fresh = tenant
                .resolved
                .lock()
                .get(&idx)
                .is_some_and(|e| e.updated_at.elapsed() < refresh_interval);
            if fresh {
                return false;
            }
        }
        {
            let state = tenants.lock();
            if state.shutdown
                || !state
                    .entries
                    .get(user)
                    .is_some_and(|cur| Arc::ptr_eq(cur, tenant))
            {
                return false;
            }
        }
        let my_gen = tenant.dns_refresh_gen.fetch_add(1, Ordering::AcqRel) + 1;
        let res = if let Some(ref mut rx) = stop_rx {
            tokio::select! {
                r = Self::resolve_dns_target(dns, dns_override, target) => r,
                changed = rx.changed() => {
                    if changed.is_err() || *rx.borrow() {
                        return false;
                    }
                    return false;
                }
            }
        } else {
            Self::resolve_dns_target(dns, dns_override, target).await
        };
        let mut state = tenants.lock();
        if state.shutdown
            || !state
                .entries
                .get(user)
                .is_some_and(|cur| Arc::ptr_eq(cur, tenant))
        {
            return false;
        }
        match res {
            Ok(hosts) => {
                {
                    let mut resolved = tenant.resolved.lock();
                    if resolved.get(&idx).is_some_and(|cur| cur.gen > my_gen) {
                        return false;
                    }
                    resolved.insert(
                        idx,
                        ResolvedDnsEntry {
                            updated_at: Instant::now(),
                            gen: my_gen,
                            hosts: hosts.clone(),
                        },
                    );
                }
                let cfg_label = format!("config-{idx}");
                metrics
                    .sd_received_updates
                    .with_label_values(&["", user])
                    .inc();
                metrics
                    .sd_discovered_targets
                    .with_label_values(&[&cfg_label, "", user])
                    .set(hosts.len() as f64);
                metrics
                    .sd_last_update_timestamp
                    .with_label_values(&[&cfg_label, "", user])
                    .set(Self::now_unix_secs());
                let gen = state.generations.entry(user.to_string()).or_default();
                gen.membership_rev = gen.membership_rev.wrapping_add(1);
                Self::prune_inactive_loops_locked(metrics, user, tenant, &mut state);
                if let Some(disc) = state.discoveries.get(user) {
                    disc.trigger();
                } else {
                    let urls = Self::current_discovered_urls(tenant);
                    metrics
                        .sd_updates
                        .with_label_values(&["", user])
                        .inc();
                    Self::apply_discovered_urls_locked(metrics, user, tenant, &urls, &mut state);
                }
                true
            }
            Err(err) => {
                tracing::error!(%err, host = %target.host, "Alertmanager DNS service discovery failed");
                false
            }
        }
    }

    /// Starts a tenant-owned DNS refresh task matching Go's `refresh.Discovery.Run`
    /// (immediate initial refresh + periodic ticker independent of alert sends).
    fn spawn_dns_refresh_task(
        &self,
        user: &str,
        tenant: &Arc<TenantNotifier>,
        mut stop_rx: watch::Receiver<bool>,
    ) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let user_owned = user.to_string();
        let tenant_weak = Arc::downgrade(tenant);
        let tenants = Arc::clone(&self.tenants);
        let metrics = self.metrics.clone();
        let dns = Arc::clone(&self.dns);
        let dns_override = self.dns_override.clone();
        let refresh_interval = self.opts.refresh_interval.max(Duration::from_millis(5));
        let join = handle.spawn(async move {
            let mut first = true;
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + refresh_interval,
                refresh_interval,
            );
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                if !first {
                    tokio::select! {
                        _ = ticker.tick() => {}
                        changed = stop_rx.changed() => {
                            if changed.is_err() || *stop_rx.borrow() {
                                return;
                            }
                        }
                    }
                }
                first = false;
                if *stop_rx.borrow() {
                    return;
                }
                let Some(tenant) = tenant_weak.upgrade() else {
                    return;
                };
                let dns_targets: Vec<(usize, AlertmanagerTarget)> = tenant
                    .targets
                    .iter()
                    .enumerate()
                    .filter(|(_, t)| !t.qtype.is_empty())
                    .map(|(i, t)| (i, t.clone()))
                    .collect();
                if dns_targets.is_empty() {
                    return;
                }
                for (idx, target) in dns_targets {
                    if *stop_rx.borrow() {
                        return;
                    }
                    let _ = Self::refresh_single_dns_target(
                        &tenants,
                        &metrics,
                        &dns,
                        &dns_override,
                        refresh_interval,
                        &user_owned,
                        &tenant,
                        idx,
                        &target,
                        true,
                        Some(&mut stop_rx),
                    )
                    .await;
                }
            }
        });
        *tenant.dns_task.lock() = Some(join.abort_handle());
    }

    async fn urls(&self, user: &str, tenant: &Arc<TenantNotifier>) -> Vec<(usize, String)> {
        let mut stale_indices = Vec::new();
        for (i, target) in tenant.targets.iter().enumerate() {
            if target.qtype.is_empty() {
                continue;
            }
            let fresh = tenant
                .resolved
                .lock()
                .get(&i)
                .is_some_and(|e| e.updated_at.elapsed() < self.opts.refresh_interval);
            if !fresh {
                stale_indices.push((i, target.clone()));
            }
        }
        for (i, target) in stale_indices {
            let _ = Self::refresh_single_dns_target(
                &self.tenants,
                &self.metrics,
                &self.dns,
                &self.dns_override,
                self.opts.refresh_interval,
                user,
                tenant,
                i,
                &target,
                false,
                None,
            )
            .await;
        }
        let resolved = tenant.resolved.lock();
        let mut out = Vec::new();
        for (i, target) in tenant.targets.iter().enumerate() {
            if target.qtype.is_empty() {
                out.push((i, target.url_for(&target.host)));
            } else if let Some(entry) = resolved.get(&i) {
                for host in &entry.hosts {
                    out.push((i, target.url_for(host)));
                }
            }
        }
        out
    }

    fn is_active_target_member(tenant: &TenantNotifier, idx: usize, url: &str) -> Option<AlertmanagerTarget> {
        let target = tenant.targets.get(idx)?;
        let is_member = if target.qtype.is_empty() {
            target.url_for(&target.host) == url
        } else {
            tenant
                .resolved
                .lock()
                .get(&idx)
                .is_some_and(|entry| entry.hosts.iter().any(|h| target.url_for(h) == url))
        };
        if is_member {
            Some(target.clone())
        } else {
            None
        }
    }

    fn send_loop(
        &self,
        user: &str,
        tenant: &Arc<TenantNotifier>,
        idx: usize,
        url: &str,
    ) -> Option<Arc<SendLoop>> {
        // Fast path: check ownership, membership, and existing loop under locks.
        // If an SNI-specific HTTP client needs TLS file I/O, drop locks first so file I/O
        // never blocks other tenants or shutdown, then revalidate before inserting.
        let sni_rewrite = sni_rewrite_for_url(&tenant.cfg.notifier, url);
        let prebuilt_sni = {
            let tenants_state = self.tenants.lock();
            if tenants_state.shutdown
                || !tenants_state
                    .entries
                    .get(user)
                    .is_some_and(|cur| Arc::ptr_eq(cur, tenant))
            {
                return None;
            }
            let target = Self::is_active_target_member(tenant, idx, url)?;
            let mut state = tenant.loops.lock();
            if state.closed {
                return None;
            }
            if let Some(existing) = state.loops.get(url) {
                return Some(Arc::clone(existing));
            }
            if sni_rewrite.is_none() {
                let base_client = (*tenant.client).clone();
                return Some(self.insert_send_loop_locked(
                    user,
                    tenant,
                    &target,
                    url,
                    &mut state,
                    base_client,
                    url.to_string(),
                    None,
                ));
            }
            drop(state);
            drop(tenants_state);
            let (sni_host, target_host, rewritten, host_hdr) = sni_rewrite.unwrap();
            match build_http_client(
                &tenant.cfg.notifier,
                self.opts.timeout,
                Some((sni_host, target_host)),
            ) {
                Ok(sni_client) => (sni_client, rewritten, Some(host_hdr)),
                Err(_) => ((*tenant.client).clone(), url.to_string(), None),
            }
        };

        let tenants_state = self.tenants.lock();
        if tenants_state.shutdown
            || !tenants_state
                .entries
                .get(user)
                .is_some_and(|cur| Arc::ptr_eq(cur, tenant))
        {
            return None;
        }
        let target = Self::is_active_target_member(tenant, idx, url)?;
        let mut state = tenant.loops.lock();
        if state.closed {
            return None;
        }
        if let Some(existing) = state.loops.get(url) {
            return Some(Arc::clone(existing));
        }
        let (client, request_url, host_header) = prebuilt_sni;
        Some(self.insert_send_loop_locked(
            user,
            tenant,
            &target,
            url,
            &mut state,
            client,
            request_url,
            host_header,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_send_loop_locked(
        &self,
        user: &str,
        tenant: &Arc<TenantNotifier>,
        target: &AlertmanagerTarget,
        url: &str,
        state: &mut TenantLoops,
        client: reqwest::Client,
        request_url: String,
        host_header: Option<String>,
    ) -> Arc<SendLoop> {
        let (stop_tx, stop_rx) = watch::channel(LoopStop::Running);
        let exited = Arc::new(AtomicBool::new(false));
        tenant.known_urls.lock().insert(url.to_string());
        let url_metrics = SendLoopMetrics::resolve(&self.metrics, user, url);
        url_metrics.queue_length.set(0.0);
        let send_loop = Arc::new(SendLoop {
            user: user.to_string(),
            url: url.to_string(),
            queue: Mutex::new(SendLoopQueue::default()),
            has_work: Notify::new(),
            stop_tx,
            handle: Mutex::new(None),
            exited: Arc::clone(&exited),
            url_metrics: url_metrics.clone(),
        });
        let auth = tenant.basic_auth.clone().or_else(|| {
            target
                .username
                .clone()
                .map(|u| (u, target.password.clone().unwrap_or_default()))
        });
        let base_client = (*tenant.client).clone();
        let oauth2_client = tenant
            .oauth2_client
            .as_deref()
            .cloned()
            .unwrap_or(base_client);
        let worker = SendLoopWorker {
            client,
            oauth2_client,
            request_url,
            host_header,
            opts: self.opts.clone(),
            url_metrics,
            auth,
            oauth2: tenant.oauth2.clone(),
            #[cfg(test)]
            after_empty_queue: None,
        };
        let guard = ActiveLoopGuard::new(
            Arc::clone(&self.active_loops),
            exited,
            user.to_string(),
            url.to_string(),
            Arc::clone(&self.tenants),
            self.metrics.clone(),
        );
        let handle = tokio::spawn(run_send_loop(
            worker,
            Arc::clone(&send_loop),
            stop_rx,
            guard,
        ));
        *send_loop.handle.lock() = Some(handle);
        state.loops.insert(url.to_string(), Arc::clone(&send_loop));
        send_loop
    }

    /// notifier.Manager.Send for one tenant.
    pub async fn send_notifier_alerts(self: &Arc<Self>, user: &str, alerts: Vec<NotifierAlert>) {
        if alerts.is_empty() {
            return;
        }
        const MAX_SEND_RETRIES: usize = 16;
        let Some((pinned_removals, pinned_seq_removals)) = self.pin_removals(user) else {
            return;
        };
        let mut delivered_urls: HashSet<String> = HashSet::new();
        for attempt in 0..MAX_SEND_RETRIES {
            #[cfg(test)]
            if attempt > 0 {
                self.run_test_hook(&self.test_hooks.before_send_retry);
            }
            #[cfg(not(test))]
            let _ = attempt;
            let Some((tenant, _)) = (match self.tenant_with_pinned_removals(
                user,
                pinned_removals,
                Some(pinned_seq_removals),
                None,
            ) {
                Ok(t) => t,
                Err(err) => {
                    tracing::error!(user, %err, "unable to create notifier");
                    return;
                }
            }) else {
                return;
            };
            let urls = self.urls(user, &tenant).await;
            #[cfg(test)]
            self.run_test_hook(&self.test_hooks.after_urls_snapshot);
            let mut superseded = false;
            for (idx, url) in urls {
                if delivered_urls.contains(&url) {
                    continue;
                }
                let Some(l) = self.send_loop(user, &tenant, idx, &url) else {
                    superseded = true;
                    break;
                };
                #[cfg(test)]
                self.run_test_hook(&self.test_hooks.after_send_loop);
                match l.enqueue(alerts.clone(), self.opts.queue_capacity) {
                    Ok(stats) => {
                        delivered_urls.insert(url.clone());
                        l.url_metrics.queue_length.set(stats.queue_len as f64);
                        if stats.dropped > 0 {
                            tracing::warn!(
                                user,
                                count = stats.dropped,
                                "Alert notification queue full, dropping alerts"
                            );
                            l.url_metrics.dropped.inc_by(stats.dropped as f64);
                        }
                    }
                    Err(_) => {
                        // The loop was cancelled or replaced between lookup and enqueue; look the
                        // tenant up again so the alerts reach the loop of the current config.
                        superseded = true;
                        break;
                    }
                }
            }
            if !superseded {
                return;
            }
            let should_retry = {
                let state = self.tenants.lock();
                let g = state.generations.get(user).copied().unwrap_or_default();
                !state.shutdown
                    && g.removals == pinned_removals
                    && g.seq_removals == pinned_seq_removals
            };
            if !should_retry {
                return;
            }
        }
    }

    /// Initializes or refreshes the tenant's notifier config matching Go's
    /// `getOrCreateNotifier` -> `newRulerNotifier`. Propagates config/TLS setup errors
    /// and never overwrites discovery timestamps/counts when the notifier config is unchanged.
    /// Returns the committed entry's generation version when active.
    pub fn ensure_tenant_versioned(&self, user: &str) -> Result<Option<u64>, String> {
        let (pinned_removals, pinned_seq_removals) = {
            let state = self.tenants.lock();
            if state.shutdown {
                return Err("ruler notifier stopped".to_string());
            }
            let g = state.generations.get(user).copied().unwrap_or_default();
            (g.removals, g.seq_removals)
        };
        let committed =
            self.tenant_with_pinned_removals(user, pinned_removals, Some(pinned_seq_removals), None)?;
        Ok(committed.map(|(_, version)| version))
    }

    /// Monotonic-sequence-fenced variant of `ensure_tenant_versioned` (F11).
    pub fn ensure_tenant_for_seq(&self, user: &str, seq: u64) -> Result<Option<u64>, String> {
        let pinned_removals = {
            let state = self.tenants.lock();
            if state.shutdown {
                return Err("ruler notifier stopped".to_string());
            }
            state.generations.get(user).map(|g| g.removals).unwrap_or(0)
        };
        let committed = self.tenant_with_pinned_removals(user, pinned_removals, None, Some(seq))?;
        Ok(committed.map(|(_, version)| version))
    }

    pub fn ensure_tenant(&self, user: &str) -> Result<(), String> {
        let _ = self.ensure_tenant_versioned(user)?;
        Ok(())
    }

    /// Drops the tenant's notifier and cancels its background send loops.
    pub fn remove_tenant(&self, user: &str) {
        self.remove_tenant_inner(user, RemoveFence::Unconditional);
    }

    /// Drops the tenant's notifier only if the current generation matches `expected_version`.
    pub fn remove_tenant_if_version(&self, user: &str, expected_version: u64) {
        self.remove_tenant_inner(user, RemoveFence::Version(expected_version));
    }

    /// Drops the tenant's notifier only if no newer manager sequence (> `seq`) owns it (F11).
    pub fn remove_tenant_for_seq(&self, user: &str, seq: u64) {
        self.remove_tenant_inner(user, RemoveFence::Seq(seq));
    }

    fn remove_tenant_inner(&self, user: &str, fence: RemoveFence) {
        let (removed, discovery) = {
            let mut state = self.tenants.lock();
            match fence {
                RemoveFence::Version(expected) => {
                    if state.generations.get(user).map(|g| g.version) != Some(expected) {
                        return;
                    }
                    let gen = state.generations.entry(user.to_string()).or_default();
                    gen.version = gen.version.wrapping_add(1);
                    gen.removals = gen.removals.wrapping_add(1);
                }
                RemoveFence::Seq(seq) => {
                    if state.generations.get(user).map(|g| g.owner_seq).unwrap_or(0) > seq {
                        return;
                    }
                    let gen = state.generations.entry(user.to_string()).or_default();
                    gen.owner_seq = seq;
                    gen.version = gen.version.wrapping_add(1);
                    gen.seq_removals = gen.seq_removals.wrapping_add(1);
                }
                RemoveFence::Unconditional => {
                    let gen = state.generations.entry(user.to_string()).or_default();
                    gen.version = gen.version.wrapping_add(1);
                    gen.removals = gen.removals.wrapping_add(1);
                    gen.owner_seq = 0;
                }
            }
            let removed = state.entries.remove(user);
            let discovery = state.discoveries.remove(user);
            if let Some(disc) = &discovery {
                disc.stop();
            }
            // Close and cancel every loop BEFORE retiring URL metrics so no live worker
            // can resurrect retired series after removal (F17).
            let mut all_cancelled = state.draining_loops.remove(user).unwrap_or_default();
            if let Some(tenant) = &removed {
                tenant.stop_dns_task();
                all_cancelled.extend(tenant.take_all_loops());
            }
            for l in &all_cancelled {
                l.cancel();
            }
            all_cancelled.retain(loop_is_live);
            let live_urls: HashSet<String> = all_cancelled.iter().map(|l| l.url.clone()).collect();
            if !all_cancelled.is_empty() {
                state.draining_loops.insert(user.to_string(), all_cancelled);
            }
            if let Some(tenant) = &removed {
                self.retire_tenant_metrics_locked(user, tenant, &live_urls);
            }
            (removed, discovery)
        };
        drop(discovery);
        if let Some(tenant) = removed {
            drop(tenant);
            self.evict_unused_clients();
        }
    }

    /// Gracefully drains all queued alert notifications and joins every
    /// background `send_loop` task, bounded by `timeout`.
    pub async fn shutdown(&self, timeout: Duration) {
        let (tenants, discoveries, draining) = {
            let mut state = self.tenants.lock();
            state.shutdown = true;
            (
                state.entries.drain().map(|(_, t)| t).collect::<Vec<_>>(),
                state.discoveries.drain().map(|(_, d)| d).collect::<Vec<_>>(),
                state.draining_loops.drain().flat_map(|(_, v)| v).collect::<Vec<_>>(),
            )
        };
        for disc in discoveries {
            disc.stop();
        }
        for tenant in &tenants {
            tenant.stop_dns_task();
        }
        let mut handles = Vec::new();
        let mut stop_txs = Vec::new();
        let mut abort_handles: Vec<AbortHandle> = Vec::new();
        let loops = tenants
            .iter()
            .flat_map(|tenant| tenant.take_all_loops())
            .chain(draining);
        for l in loops {
            l.close(LoopStop::Drain);
            stop_txs.push(l.stop_tx.clone());
            if let Some(handle) = l.handle.lock().take() {
                abort_handles.push(handle.abort_handle());
                handles.push(handle);
            }
        }
        self.evict_unused_clients();
        if handles.is_empty() {
            return;
        }
        if tokio::time::timeout(timeout, futures::future::join_all(handles))
            .await
            .is_err()
        {
            for tx in stop_txs {
                let _ = tx.send(LoopStop::Cancel);
            }
            for abort_handle in abort_handles {
                abort_handle.abort();
            }
        }
    }
}

/// Adapter used by the scheduler: rules.SendAlerts(notifier, externalURL).
pub struct SharedNotifier(pub Arc<AlertmanagerNotifier>);

#[async_trait]
impl AlertNotifier for SharedNotifier {
    async fn send(&self, user: &str, expr: &str, alerts: &[Alert]) {
        let converted = alerts
            .iter()
            .map(|a| NotifierAlert::from_rule_alert(a, &self.0.external_url, expr))
            .collect();
        self.0.send_notifier_alerts(user, converted).await;
    }

    fn ensure_tenant(&self, user: &str) -> Result<(), String> {
        self.0.ensure_tenant(user)
    }

    fn ensure_tenant_versioned(&self, user: &str) -> Result<Option<u64>, String> {
        self.0.ensure_tenant_versioned(user)
    }

    fn ensure_tenant_for_seq(&self, user: &str, seq: u64) -> Result<Option<u64>, String> {
        self.0.ensure_tenant_for_seq(user, seq)
    }

    fn remove_tenant(&self, user: &str) {
        self.0.remove_tenant(user);
    }

    fn remove_tenant_if_version(&self, user: &str, expected_version: u64) {
        self.0.remove_tenant_if_version(user, expected_version);
    }

    fn remove_tenant_for_seq(&self, user: &str, seq: u64) {
        self.0.remove_tenant_for_seq(user, seq);
    }

    async fn shutdown(&self, timeout: Duration) {
        self.0.shutdown(timeout).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    async fn spawn_alert_sink() -> (
        String,
        Arc<Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let received = Arc::new(Mutex::new(Vec::new()));
        let recv_clone = Arc::clone(&received);
        let app = axum::Router::new().route(
            "/api/v2/alerts",
            axum::routing::post(move |body: axum::body::Bytes| {
                let recv_clone = Arc::clone(&recv_clone);
                async move {
                    recv_clone
                        .lock()
                        .push(String::from_utf8_lossy(&body).into_owned());
                    axum::http::StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), received, handle)
    }

    fn test_alert(name: &str) -> NotifierAlert {
        NotifierAlert {
            labels: BTreeMap::from([("alertname".to_string(), name.to_string())]),
            annotations: BTreeMap::new(),
            starts_at_ms: 1_700_000_000_000,
            ends_at_ms: 0,
            generator_url: "http://example/graph".to_string(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_config_update_retries_and_delivers_alerts_without_drop() {
        let (url_old, recv_old, srv_old) = spawn_alert_sink().await;
        let (url_new, recv_new, srv_new) = spawn_alert_sink().await;

        // First call to configs() blocks while a concurrent caller installs url_new,
        // forcing the first caller to see current_gen.version != start_gen.version.
        let entered_old = Arc::new(std::sync::Barrier::new(2));
        let release_old = Arc::new(std::sync::Barrier::new(2));
        let calls = Arc::new(AtomicUsize::new(0));
        let active_url = Arc::new(Mutex::new(url_old.clone()));

        let entered_c = Arc::clone(&entered_old);
        let release_c = Arc::clone(&release_old);
        let calls_c = Arc::clone(&calls);
        let active_url_c = Arc::clone(&active_url);

        let notifier = Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions {
                    queue_capacity: 100,
                    max_batch_size: 10,
                    timeout: Duration::from_secs(5),
                    refresh_interval: Duration::from_secs(60),
                    user_agent: "mimir-test".to_string(),
                },
                "http://example".to_string(),
                Arc::new(move |_user: &str| {
                    let n = calls_c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        let old = active_url_c.lock().clone();
                        entered_c.wait();
                        release_c.wait();
                        AlertmanagerClientConfig {
                            alertmanager_url: old,
                            notifier: NotifierConfig::default(),
                        }
                    } else {
                        AlertmanagerClientConfig {
                            alertmanager_url: active_url_c.lock().clone(),
                            notifier: NotifierConfig::default(),
                        }
                    }
                }),
                None,
            )
            .unwrap(),
        );

        let n1 = Arc::clone(&notifier);
        let t1 = tokio::spawn(async move {
            n1.send_notifier_alerts("tenant-a", vec![test_alert("from-concurrent-task")])
                .await;
        });

        // Wait until t1 has snapshotted start_gen=0 and fetched old url, then swap config and send.
        tokio::task::spawn_blocking(move || entered_old.wait())
            .await
            .unwrap();
        *active_url.lock() = url_new.clone();
        notifier
            .send_notifier_alerts("tenant-a", vec![test_alert("from-updater-task")])
            .await;

        // Release t1: it returns url_old, sees version advanced, retries, loads url_new, and delivers!
        tokio::task::spawn_blocking(move || release_old.wait())
            .await
            .unwrap();
        t1.await.unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let joined = recv_new.lock().join("
");
            if joined.contains("from-updater-task") && joined.contains("from-concurrent-task") {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "expected both alerts delivered to new config, got: {joined:?} (old: {:?})",
                *recv_old.lock()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(recv_old.lock().is_empty(), "stale config should not receive alerts");

        notifier.shutdown(Duration::from_secs(2)).await;
        srv_old.abort();
        srv_new.abort();
    }

    fn test_notifier(
        configs: ClientConfigProvider,
    ) -> Arc<AlertmanagerNotifier> {
        Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions {
                    queue_capacity: 100,
                    max_batch_size: 10,
                    timeout: Duration::from_secs(5),
                    refresh_interval: Duration::from_secs(60),
                    user_agent: "mimir-test".to_string(),
                },
                "http://example".to_string(),
                configs,
                None,
            )
            .unwrap(),
        )
    }

    fn config_for(url: &str) -> AlertmanagerClientConfig {
        AlertmanagerClientConfig {
            alertmanager_url: url.to_string(),
            notifier: NotifierConfig::default(),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn config_replaced_between_loop_lookup_and_enqueue_delivers_under_the_new_config() {
        let (url_old, recv_old, srv_old) = spawn_alert_sink().await;
        let (url_new, recv_new, srv_new) = spawn_alert_sink().await;
        let active_url = Arc::new(Mutex::new(url_old.clone()));
        let active_c = Arc::clone(&active_url);
        let notifier = test_notifier(Arc::new(move |_user: &str| config_for(&active_c.lock())));

        // The loop for the old config has been looked up when the config gets replaced, which
        // cancels that loop before the alerts are enqueued into it.
        let weak = Arc::downgrade(&notifier);
        let active_h = Arc::clone(&active_url);
        let url_new_h = url_new.clone();
        *notifier.test_hooks.after_send_loop.lock() = Some(Arc::new(move || {
            *active_h.lock() = url_new_h.clone();
            let n = weak.upgrade().unwrap();
            assert!(n.tenant("tenant-a").unwrap().is_some());
        }));

        notifier
            .send_notifier_alerts("tenant-a", vec![test_alert("raced-alert")])
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !recv_new.lock().join("\n").contains("raced-alert") {
            assert!(
                tokio::time::Instant::now() < deadline,
                "alert was lost in the replaced config's dead queue (old sink got {:?})",
                *recv_old.lock()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(recv_old.lock().is_empty());
        for url in [&url_old, &url_new] {
            assert_eq!(
                notifier
                    .metrics()
                    .dropped
                    .with_label_values(&["tenant-a", url.as_str()])
                    .get(),
                0.0
            );
        }

        notifier.shutdown(Duration::from_secs(2)).await;
        srv_old.abort();
        srv_new.abort();
    }

    #[tokio::test]
    async fn config_replacement_drains_already_enqueued_alerts_to_the_old_destination() {
        let (url_old, recv_old, srv_old) = spawn_alert_sink().await;
        let (url_new, recv_new, srv_new) = spawn_alert_sink().await;
        let active_url = Arc::new(Mutex::new(url_old.clone()));
        let active_c = Arc::clone(&active_url);
        let notifier = test_notifier(Arc::new(move |_user: &str| config_for(&active_c.lock())));

        // Current-thread runtime and no await until the replacement: the old worker has not
        // dequeued yet, so the alert is still queued when its loop is replaced.
        let tenant = notifier.tenant("tenant-a").unwrap().unwrap();
        let old_target = format!("{url_old}/api/v2/alerts");
        let l = notifier.send_loop("tenant-a", &tenant, 0, &old_target).unwrap();
        drop(tenant);
        l.enqueue(vec![test_alert("queued-alert")], 100).unwrap();
        *active_url.lock() = url_new.clone();
        assert!(notifier.tenant("tenant-a").unwrap().is_some());
        assert_eq!(notifier.tenants.lock().draining_loops["tenant-a"].len(), 1);
        drop(l);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !recv_old.lock().join("\n").contains("queued-alert") {
            assert!(
                tokio::time::Instant::now() < deadline,
                "queued alert was dropped by the config replacement"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(recv_new.lock().is_empty());

        notifier.shutdown(Duration::from_secs(2)).await;
        assert_eq!(notifier.active_send_loops(), 0);
        srv_old.abort();
        srv_new.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partial_fan_out_retry_only_delivers_to_the_destination_that_missed_the_alert() {
        let (url_a, recv_a, srv_a) = spawn_alert_sink().await;
        let (url_b, recv_b, srv_b) = spawn_alert_sink().await;
        let order = Arc::new(Mutex::new(format!("{url_a},{url_b}")));
        let order_c = Arc::clone(&order);
        let notifier = test_notifier(Arc::new(move |_user: &str| config_for(&order_c.lock())));

        // Fires on destination B's loop lookup, after A's alert was accepted: the replacement
        // closes B's old loop, so only B has to be retried.
        let weak = Arc::downgrade(&notifier);
        let order_h = Arc::clone(&order);
        let swapped = format!("{url_b},{url_a}");
        let replace: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            *order_h.lock() = swapped.clone();
            assert!(weak.upgrade().unwrap().tenant("tenant-a").unwrap().is_some());
        });
        let weak = Arc::downgrade(&notifier);
        *notifier.test_hooks.after_send_loop.lock() = Some(Arc::new(move || {
            *weak.upgrade().unwrap().test_hooks.after_send_loop.lock() = Some(Arc::clone(&replace));
        }));

        notifier
            .send_notifier_alerts("tenant-a", vec![test_alert("fan-out")])
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while recv_a.lock().is_empty() || recv_b.lock().is_empty() {
            assert!(tokio::time::Instant::now() < deadline, "alert not delivered to both");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        notifier.shutdown(Duration::from_secs(2)).await;
        assert_eq!(recv_a.lock().len(), 1, "destination A was replayed");
        assert_eq!(recv_b.lock().len(), 1);
        assert_eq!(notifier.active_send_loops(), 0);
        srv_a.abort();
        srv_b.abort();
    }

    #[tokio::test]
    async fn remove_tenant_between_send_retries_does_not_reinstall_the_tenant() {
        let active_url = Arc::new(Mutex::new("http://127.0.0.1:1".to_string()));
        let active_c = Arc::clone(&active_url);
        let notifier = test_notifier(Arc::new(move |_user: &str| config_for(&active_c.lock())));

        let weak = Arc::downgrade(&notifier);
        let active_h = Arc::clone(&active_url);
        *notifier.test_hooks.after_send_loop.lock() = Some(Arc::new(move || {
            *active_h.lock() = "http://127.0.0.2:1".to_string();
            assert!(weak.upgrade().unwrap().tenant("tenant-a").unwrap().is_some());
        }));
        let weak = Arc::downgrade(&notifier);
        *notifier.test_hooks.before_send_retry.lock() = Some(Arc::new(move || {
            weak.upgrade().unwrap().remove_tenant("tenant-a");
        }));

        notifier
            .send_notifier_alerts("tenant-a", vec![test_alert("a")])
            .await;

        assert!(!notifier.has_tenant("tenant-a"));
        notifier.shutdown(Duration::from_secs(2)).await;
        for _ in 0..100 {
            if notifier.active_send_loops() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(notifier.active_send_loops(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn alert_accepted_between_empty_queue_check_and_drain_is_still_delivered() {
        let (url, received, srv) = spawn_alert_sink().await;
        let (stop_tx, stop_rx) = watch::channel(LoopStop::Running);
        let metrics = NotifierMetrics::new(None);
        let url_metrics = SendLoopMetrics::resolve(&metrics, "tenant-a", &url);
        let exited = Arc::new(AtomicBool::new(false));
        let l = Arc::new(SendLoop {
            user: "tenant-a".to_string(),
            url: url.clone(),
            queue: Mutex::new(SendLoopQueue::default()),
            has_work: Notify::new(),
            stop_tx,
            handle: Mutex::new(None),
            exited: Arc::clone(&exited),
            url_metrics: url_metrics.clone(),
        });
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (l_h, fired_h) = (Arc::clone(&l), Arc::clone(&fired));
        let worker = SendLoopWorker {
            client: reqwest::Client::new(),
            oauth2_client: reqwest::Client::new(),
            request_url: format!("{url}/api/v2/alerts"),
            host_header: None,
            opts: NotifierOptions::default(),
            url_metrics,
            auth: None,
            oauth2: None,
            after_empty_queue: Some(Arc::new(move || {
                if !fired_h.swap(true, Ordering::SeqCst) {
                    l_h.enqueue(vec![test_alert("late")], 10).unwrap();
                    l_h.close(LoopStop::Drain);
                }
            })),
        };
        let guard = ActiveLoopGuard::new(
            Arc::new(AtomicUsize::new(0)),
            exited,
            "tenant-a".to_string(),
            url.clone(),
            Arc::new(Mutex::new(TenantsState::default())),
            metrics,
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            run_send_loop(worker, Arc::clone(&l), stop_rx, guard),
        )
        .await
        .expect("the send loop must exit after draining");

        assert!(fired.load(Ordering::SeqCst));
        let bodies = received.lock().clone();
        assert_eq!(bodies.len(), 1, "{bodies:?}");
        assert!(bodies[0].contains("late"), "{bodies:?}");
        assert!(l.queue.lock().alerts.is_empty());
        srv.abort();
    }

    #[test]
    fn closed_send_loop_hands_alerts_back_instead_of_queueing_them() {
        let (stop_tx, _stop_rx) = watch::channel(LoopStop::Running);
        let metrics = NotifierMetrics::new(None);
        let l = SendLoop {
            user: "tenant-a".to_string(),
            url: "http://am".to_string(),
            queue: Mutex::new(SendLoopQueue::default()),
            has_work: Notify::new(),
            stop_tx,
            handle: Mutex::new(None),
            exited: Arc::new(AtomicBool::new(false)),
            url_metrics: SendLoopMetrics::resolve(&metrics, "tenant-a", "http://am"),
        };
        assert!(l.enqueue(vec![test_alert("a")], 10).is_ok());
        l.cancel();
        let back = l.enqueue(vec![test_alert("b")], 10).unwrap_err();
        assert_eq!(back, vec![test_alert("b")]);
        assert_eq!(l.queue.lock().alerts.len(), 1);
    }

    #[test]
    fn remove_tenant_between_config_update_retries_does_not_recreate_the_tenant() {
        let slot: Arc<std::sync::OnceLock<Weak<AlertmanagerNotifier>>> = Arc::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let active_url = Arc::new(Mutex::new("http://127.0.0.1:1".to_string()));
        let (slot_c, calls_c, active_c) = (Arc::clone(&slot), Arc::clone(&calls), Arc::clone(&active_url));
        let notifier = test_notifier(Arc::new(move |user: &str| {
            let n = calls_c.fetch_add(1, Ordering::SeqCst);
            let seen = active_c.lock().clone();
            if n == 0 {
                // A concurrent update installs a different config while this call is in flight,
                // which forces the caller to retry.
                *active_c.lock() = "http://127.0.0.2:1".to_string();
                slot_c.get().unwrap().upgrade().unwrap().tenant(user).unwrap();
            }
            config_for(&seen)
        }));
        slot.set(Arc::downgrade(&notifier)).unwrap();

        let weak = Arc::downgrade(&notifier);
        *notifier.test_hooks.between_retries.lock() = Some(Arc::new(move || {
            weak.upgrade().unwrap().remove_tenant("tenant-a");
        }));

        assert!(notifier.tenant("tenant-a").unwrap().is_none());
        assert!(!notifier.has_tenant("tenant-a"));
        assert_eq!(notifier.active_send_loops(), 0);
    }
}
