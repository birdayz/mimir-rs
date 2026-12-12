//! Alert routing tree and dispatcher.
//!
//! The route implementation follows Alertmanager's depth-first, left-to-right
//! matching semantics. A child match stops sibling evaluation unless the child
//! has continue=true. If no child matches, the current route is the match.

use crate::config::{Matchers, Route as ConfigRoute};
use crate::provider::{Alert, Labels};
use chrono::{DateTime, TimeZone, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct RouteOpts {
    pub receiver: String,
    pub group_by: BTreeSet<String>,
    pub group_by_all: bool,
    pub group_wait: Duration,
    pub group_interval: Duration,
    pub repeat_interval: Duration,
    pub mute_time_intervals: Vec<String>,
    pub active_time_intervals: Vec<String>,
    pub labels: Labels,
}
impl Default for RouteOpts {
    fn default() -> Self {
        Self {
            receiver: String::new(),
            group_by: BTreeSet::new(),
            group_by_all: false,
            group_wait: Duration::from_secs(30),
            group_interval: Duration::from_secs(300),
            repeat_interval: Duration::from_secs(4 * 3600),
            mute_time_intervals: vec![],
            active_time_intervals: vec![],
            labels: Labels::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Route {
    pub opts: RouteOpts,
    pub matchers: Matchers,
    pub continue_matching: bool,
    pub routes: Vec<Route>,
    pub idx: usize,
    pub key: String,
}
impl Route {
    pub fn new(config: &ConfigRoute) -> Self {
        let mut idx = 0;
        Self::build(config, None, &RouteOpts::default(), &mut idx)
    }
    fn build(
        c: &ConfigRoute,
        parent_key: Option<&str>,
        inherited: &RouteOpts,
        idx: &mut usize,
    ) -> Self {
        let mut opts = inherited.clone();
        let mut labels = opts.labels.clone();
        labels.extend(c.labels.clone());
        opts.labels = labels;
        if !c.receiver.is_empty() {
            opts.receiver = c.receiver.clone();
        }
        if c.group_by_set || !c.group_by.is_empty() {
            opts.group_by = c.group_by.iter().filter(|g| *g != "...").cloned().collect();
            opts.group_by_all = c.group_by.iter().any(|g| g == "...");
        } else if c.group_by_all {
            opts.group_by_all = true;
        }
        if let Some(v) = c.group_wait {
            opts.group_wait = v;
        }
        if let Some(v) = c.group_interval {
            opts.group_interval = v;
        }
        if let Some(v) = c.repeat_interval {
            opts.repeat_interval = v;
        }
        opts.mute_time_intervals = c.mute_time_intervals.clone();
        opts.active_time_intervals = c.active_time_intervals.clone();
        let mut matchers = c.matchers.clone();
        for (k, v) in &c.r#match {
            if let Ok(m) = crate::config::LabelMatcher::new(crate::config::MatchType::Equal, k, v) {
                matchers.0.push(m);
            }
        }
        for (k, v) in &c.match_re {
            if let Ok(m) =
                crate::config::LabelMatcher::new(crate::config::MatchType::Regex, k, &v.original)
            {
                matchers.0.push(m);
            }
        }
        let my_key = match parent_key {
            Some(parent) => format!("{parent}/{}", matchers_string(&matchers)),
            None => matchers_string(&matchers),
        };
        let mut routes = Vec::new();
        for child in &c.routes {
            routes.push(Self::build(child, Some(&my_key), &opts, &mut *idx));
        }
        let my_idx = *idx;
        *idx += 1;
        Self {
            opts,
            matchers,
            continue_matching: c.r#continue,
            routes,
            idx: my_idx,
            key: my_key,
        }
    }
    /// Depth-first matching with Alertmanager continue semantics.
    pub fn matches(&self, labels: &Labels) -> Vec<&Route> {
        if !self.matchers.matches(labels) {
            return Vec::new();
        }
        let mut all = Vec::new();
        for child in &self.routes {
            let m = child.matches(labels);
            let matched = !m.is_empty();
            all.extend(m);
            if matched && !child.continue_matching {
                break;
            }
        }
        if all.is_empty() {
            all.push(self);
        }
        all
    }
    pub fn key(&self) -> String {
        self.key.clone()
    }
    pub fn walk(&self, f: &mut impl FnMut(&Route)) {
        f(self);
        for r in &self.routes {
            r.walk(f);
        }
    }
    pub fn group_labels(&self, alert: &Alert) -> Labels {
        if self.opts.group_by_all {
            return alert.labels.clone();
        }
        alert
            .labels
            .iter()
            .filter(|(k, _)| self.opts.group_by.contains(*k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
    pub fn group_key(&self, labels: &Labels) -> String {
        format!("{}:{labels:?}", self.key())
    }
}

#[derive(Debug, Clone)]
pub struct AlertGroup {
    pub alerts: Vec<Alert>,
    pub labels: Labels,
    pub route_labels: Labels,
    pub receiver: String,
    pub group_key: String,
    pub storage_key: String,
    pub route_id: String,
    pub statuses: BTreeMap<
        crate::provider::Fingerprint,
        (crate::provider::AlertState, crate::provider::AlertLifecycle),
    >,
}

#[derive(Debug, Clone)]
struct GroupState {
    labels: Labels,
    route: usize,
    alerts: BTreeMap<crate::provider::Fingerprint, Alert>,
    last_notify: Option<DateTime<Utc>>,
    next_flush: Option<DateTime<Utc>>,
    created: DateTime<Utc>,
}

/// Dispatcher groups alerts by route and group labels and determines when a
/// notification batch is due. Actual delivery is delegated to a callback.
pub struct Dispatcher {
    pub route: Route,
    groups: parking_lot::RwLock<BTreeMap<String, GroupState>>,
    pub limits: Option<Arc<dyn Fn() -> i32 + Send + Sync>>,
    pub intervener: crate::timeinterval::Intervener,
    pub marker: Arc<crate::inhibit::Marker>,
    pub group_limit_reached_total: prometheus::IntCounter,
    pub insight_log: Arc<parking_lot::Mutex<Vec<String>>>,
    stopped: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}
impl Dispatcher {
    pub fn new(route: Route, intervener: crate::timeinterval::Intervener) -> Self {
        let group_limit_reached_total = prometheus::IntCounter::new(
            "alertmanager_dispatcher_aggregation_group_limit_reached_total",
            "Number of times the dispatcher group limit was reached",
        )
        .unwrap_or_else(|_| {
            prometheus::IntCounter::new(
                "dispatcher_group_limit_reached_total",
                "Number of times the dispatcher group limit was reached",
            )
            .unwrap_or_else(|_| unreachable!())
        });
        Self {
            route,
            groups: parking_lot::RwLock::new(BTreeMap::new()),
            limits: None,
            intervener,
            marker: Arc::new(crate::inhibit::Marker::new()),
            group_limit_reached_total,
            insight_log: Arc::new(parking_lot::Mutex::new(Vec::new())),
            stopped: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }
    pub fn with_default_receiver(mut self, receiver: &str) -> Self {
        self.route.opts.receiver = receiver.into();
        self
    }
    pub fn change_notifier(&self) -> Arc<tokio::sync::Notify> {
        self.notify.clone()
    }
    pub fn with_limit(mut self, limits: Arc<dyn Fn() -> i32 + Send + Sync>) -> Self {
        self.limits = Some(limits);
        self
    }
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
    pub fn log_insights(&self) -> Vec<String> {
        self.insight_log.lock().clone()
    }
    pub fn process(&self, alerts: impl IntoIterator<Item = Alert>) -> usize {
        let mut count = 0;
        let now = Utc::now();
        let mut groups = self.groups.write();
        for alert in alerts {
            for route in self.route.matches(&alert.labels) {
                let labels = route.group_labels(&alert);
                let key = format!("{}:{}:{}", route.idx, route.key, label_set_string(&labels));
                if !groups.contains_key(&key) {
                    if alert.resolved_at(now) {
                        continue;
                    }
                    if let Some(limit) = &self.limits {
                        let max = limit();
                        if max > 0 && groups.len() as i32 >= max {
                            self.group_limit_reached_total.inc();
                            continue;
                        }
                    }
                    groups.insert(
                        key.clone(),
                        GroupState {
                            labels: labels.clone(),
                            route: route.idx,
                            alerts: BTreeMap::new(),
                            last_notify: None,
                            next_flush: None,
                            created: Utc::now(),
                        },
                    );
                    self.insight_log.lock().push("level=debug component=dispatcher insight=true msg=created aggregation group".into());
                    count += 1;
                    self.notify.notify_one();
                }
                if let Some(g) = groups.get_mut(&key) {
                    g.alerts.insert(alert.fingerprint(), alert.clone());
                }
            }
        }
        count
    }
    pub fn groups(&self) -> Vec<AlertGroup> {
        self.groups_filtered(|_, _| true)
    }
    pub fn groups_filtered(
        &self,
        filter: impl Fn(&Alert, &DateTime<Utc>) -> bool,
    ) -> Vec<AlertGroup> {
        let now = Utc::now();
        let groups = self.groups.read();
        let mut out = Vec::new();
        for (key, g) in groups.iter() {
            let route = self.route_by_index(g.route).unwrap_or(&self.route);
            let alerts: Vec<Alert> = g
                .alerts
                .values()
                .filter(|a| filter(a, &now))
                .cloned()
                .collect();
            if alerts.is_empty() {
                continue;
            }
            let mut statuses = BTreeMap::new();
            for a in &alerts {
                let fp = a.fingerprint();
                let sil = self.marker.silenced(fp);
                let inh = self.marker.inhibited(fp);
                statuses.insert(fp, crate::provider::status_for(a, sil, inh));
            }
            out.push(AlertGroup {
                alerts,
                labels: g.labels.clone(),
                route_labels: route.opts.labels.clone(),
                receiver: route.opts.receiver.clone(),
                group_key: Self::logical_group_key(route, &g.labels),
                storage_key: key.clone(),
                route_id: route.idx.to_string(),
                statuses,
            });
        }
        out.sort_by(|a, b| a.labels.cmp(&b.labels).then(a.receiver.cmp(&b.receiver)));
        for g in &mut out {
            g.alerts.sort_by_key(|a| a.fingerprint());
        }
        out
    }
    fn logical_group_key(route: &Route, labels: &Labels) -> String {
        format!("{}:{}", route.key, label_set_string(labels))
    }
    pub fn route_by_index_public(&self, idx: usize) -> Option<&Route> {
        self.route_by_index(idx)
    }
    fn route_by_index(&self, idx: usize) -> Option<&Route> {
        fn find(r: &Route, idx: usize) -> Option<&Route> {
            if r.idx == idx {
                return Some(r);
            }
            for c in &r.routes {
                if let Some(x) = find(c, idx) {
                    return Some(x);
                }
            }
            None
        }
        find(&self.route, idx)
    }
    /// Return groups due for notification and mark them notified.
    pub fn due_groups(&self, now: DateTime<Utc>) -> Vec<AlertGroup> {
        let groups = self.groups.read();
        let mut due_keys = Vec::new();
        for (key, g) in groups.iter() {
            let route = self.route_by_index(g.route).unwrap_or(&self.route);
            let active_ok = route.opts.active_time_intervals.is_empty()
                || self
                    .intervener
                    .mutes(&route.opts.active_time_intervals, now)
                    .map(|(m, _)| m)
                    .unwrap_or(false);
            let mute = self
                .intervener
                .mutes(&route.opts.mute_time_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false);
            if !active_ok || mute {
                continue;
            }
            let due = match g.next_flush {
                Some(next) => now >= next,
                None => match g.last_notify {
                    None => {
                        now.signed_duration_since(g.created)
                            .to_std()
                            .unwrap_or_default()
                            >= route.opts.group_wait
                    }
                    Some(t) => {
                        now.signed_duration_since(t).to_std().unwrap_or_default()
                            >= route.opts.group_interval
                    }
                },
            };
            if due {
                due_keys.push(key.clone());
            }
        }
        drop(groups);
        let keys: BTreeSet<String> = due_keys.into_iter().collect();
        self.groups_filtered(|_, _| true)
            .into_iter()
            .filter(|g| keys.contains(&g.storage_key))
            .collect()
    }
    fn resolve_storage_key(&self, key: &str) -> Option<String> {
        let groups = self.groups.read();
        if groups.contains_key(key) {
            return Some(key.to_string());
        }
        groups.iter().find_map(|(storage_key, g)| {
            let route = self.route_by_index(g.route).unwrap_or(&self.route);
            (Self::logical_group_key(route, &g.labels) == key).then(|| storage_key.clone())
        })
    }
    pub fn mark_notified(&self, group_key: &str, at: DateTime<Utc>) {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return;
        };
        if let Some(g) = self.groups.write().get_mut(&storage_key) {
            g.last_notify = Some(at);
            g.next_flush = None;
        }
    }

    /// Record a failed delivery. Alertmanager resets each group's timer
    /// before flushing, so a failed notification waits one group interval.
    pub fn mark_failed(&self, group_key: &str, at: DateTime<Utc>, interval: Duration) {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return;
        };
        if let Some(g) = self.groups.write().get_mut(&storage_key) {
            g.last_notify = Some(at);
            g.next_flush = Some(at + chrono::Duration::from_std(interval).unwrap_or_default());
        }
    }

    pub fn acknowledge_resolved(&self, group_key: &str, now: DateTime<Utc>) {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return;
        };
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(&storage_key) else {
            return;
        };
        group.alerts.retain(|_, a| !a.resolved_at(now));
        if group.alerts.is_empty() {
            groups.remove(&storage_key);
        }
    }

    /// Acknowledge only the exact resolved alerts that were part of a
    /// successful delivery snapshot. Alerts added or re-fired after the
    /// snapshot are left untouched.
    pub fn acknowledge_delivered_snapshot(
        &self,
        storage_key: &str,
        delivered: &[Alert],
        now: DateTime<Utc>,
    ) {
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(storage_key) else {
            return;
        };
        for alert in delivered {
            if !alert.resolved_at(now) {
                continue;
            }
            let fp = alert.fingerprint();
            if group.alerts.get(&fp) == Some(alert) {
                group.alerts.remove(&fp);
            }
        }
        if group.alerts.is_empty() {
            groups.remove(storage_key);
        }
    }
    pub fn remove_destroyed(&self, now: DateTime<Utc>) -> usize {
        let mut groups = self.groups.write();
        let before = groups.len();
        groups.retain(|_, g| g.alerts.values().any(|a| !a.resolved_at(now)));
        before - groups.len()
    }
    pub fn group_count(&self) -> usize {
        self.groups.read().len()
    }
    pub fn alert_count(&self) -> usize {
        self.groups.read().values().map(|g| g.alerts.len()).sum()
    }
    pub fn repeat_due(&self, group_key: &str, now: DateTime<Utc>) -> bool {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return false;
        };
        let groups = self.groups.read();
        let Some(g) = groups.get(&storage_key) else {
            return false;
        };
        let Some(last) = g.last_notify else {
            return true;
        };
        let route = self.route_by_index(g.route).unwrap_or(&self.route);
        now.signed_duration_since(last).to_std().unwrap_or_default() >= route.opts.repeat_interval
    }
}

#[allow(clippy::too_many_arguments)]
fn notifications_suppressed(
    notification_log: &crate::nflog::Log,
    receiver: &crate::nflog::Receiver,
    group_key: &str,
    send_resolved: bool,
    firing: &[u64],
    resolved: &[u64],
    repeat: Duration,
    now: DateTime<Utc>,
) -> bool {
        let Ok(entry) = notification_log.query(receiver, group_key) else {
            return firing.is_empty();
        };
        let prev_firing: BTreeSet<u64> = entry.firing_alerts.iter().copied().collect();
        let prev_resolved: BTreeSet<u64> = entry.resolved_alerts.iter().copied().collect();
        let firing_set: BTreeSet<u64> = firing.iter().copied().collect();
        let resolved_set: BTreeSet<u64> = resolved.iter().copied().collect();
        if !firing_set.is_subset(&prev_firing) {
            return false;
        }
        if firing.is_empty() {
            return prev_firing.is_empty();
        }
        if send_resolved && !resolved_set.is_subset(&prev_resolved) {
            return false;
        }
        let timestamp = entry
            .timestamp
            .as_ref()
            .and_then(|t| Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single());
        let Some(timestamp) = timestamp else {
            return false;
        };
        !(timestamp < now - chrono::Duration::from_std(repeat).unwrap_or_default())
    }

pub fn matchers_string(matchers: &Matchers) -> String {
    let mut parts: Vec<String> = matchers
        .0
        .iter()
        .map(|m| {
            format!(
                "{}{}\"{}\"",
                m.name,
                m.match_type.as_str(),
                escape_label_value(&m.value)
            )
        })
        .collect();
    parts.sort();
    format!("{{{}}}", parts.join(","))
}

pub fn label_set_string(labels: &Labels) -> String {
    let parts: Vec<String> = labels
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", escape_label_value(v)))
        .collect();
    format!("{{{}}}", parts.join(", "))
}

fn escape_label_value(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Tokio runtime owned by the Alertmanager service. Dispatch workers and
/// state replication always run here, so they start even when the tenant is
/// initialised from synchronous code and can be joined from any thread.
pub struct ServiceRuntime {
    runtime: Option<tokio::runtime::Runtime>,
    handle: tokio::runtime::Handle,
}

impl ServiceRuntime {
    pub fn new() -> Arc<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("alertmanager-service")
            .enable_all()
            .build()
            .expect("build alertmanager service runtime");
        let handle = runtime.handle().clone();
        Arc::new(Self {
            runtime: Some(runtime),
            handle,
        })
    }

    pub fn handle(&self) -> &tokio::runtime::Handle {
        &self.handle
    }
}

impl Drop for ServiceRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Cluster peer used by the notification pipeline (Go `notify.Peer`):
/// `GossipSettleStage` waits for `ready`, `WaitStage` waits
/// `position * peer_timeout` before deduplicating.
pub trait ClusterPeer: Send + Sync {
    fn position(&self) -> usize;
    fn ready(&self) -> bool;
}

/// Go `notify.MinTimeout`.
pub const MIN_FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// cenkalti/backoff/v5 `ExponentialBackOff` defaults, as used by Go's
/// `notify.RetryStage`.
struct ExponentialBackoff {
    current: Duration,
}

impl ExponentialBackoff {
    const INITIAL: Duration = Duration::from_millis(500);
    const MULTIPLIER: f64 = 1.5;
    const RANDOMIZATION: f64 = 0.5;
    const MAX: Duration = Duration::from_secs(60);

    fn new() -> Self {
        Self {
            current: Self::INITIAL,
        }
    }

    fn next_backoff(&mut self) -> Duration {
        let current = self.current.as_secs_f64();
        let delta = Self::RANDOMIZATION * current;
        let min = current - delta;
        let max = current + delta;
        let next = min + rand::random::<f64>() * (max - min);
        self.current = if current >= Self::MAX.as_secs_f64() / Self::MULTIPLIER {
            Self::MAX
        } else {
            Duration::from_secs_f64(current * Self::MULTIPLIER)
        };
        Duration::from_secs_f64(next)
    }
}

pub struct DispatchWorker {
    dispatcher: Arc<Dispatcher>,
    alerts: Arc<dyn crate::provider::AlertProvider>,
    integrations: Arc<BTreeMap<String, Vec<crate::notify::Integration>>>,
    template: Arc<crate::template::Template>,
    external_url: String,
    marker: Arc<crate::inhibit::Marker>,
    silencer: Arc<crate::silence::Silencer>,
    inhibitor: Arc<crate::inhibit::Inhibitor>,
    intervener: crate::timeinterval::Intervener,
    notification_log: Arc<parking_lot::RwLock<crate::nflog::Log>>,
    peer: Option<Arc<dyn ClusterPeer>>,
    peer_timeout: Duration,
    stopped: Arc<AtomicBool>,
    cancel: Arc<tokio::sync::Notify>,
    in_flight: parking_lot::Mutex<BTreeMap<String, tokio::task::JoinHandle<()>>>,
    main: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
    done: parking_lot::Mutex<bool>,
    done_cv: parking_lot::Condvar,
    started_at: parking_lot::Mutex<Option<std::time::Instant>>,
    finished_at: parking_lot::Mutex<Option<std::time::Instant>>,
}
impl DispatchWorker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dispatcher: Arc<Dispatcher>,
        alerts: Arc<dyn crate::provider::AlertProvider>,
        integrations: BTreeMap<String, Vec<crate::notify::Integration>>,
        template: crate::template::Template,
        external_url: String,
        marker: Arc<crate::inhibit::Marker>,
        silencer: Arc<crate::silence::Silencer>,
        inhibitor: Arc<crate::inhibit::Inhibitor>,
        intervener: crate::timeinterval::Intervener,
        notification_log: Arc<parking_lot::RwLock<crate::nflog::Log>>,
    ) -> Self {
        Self {
            dispatcher,
            alerts,
            integrations: Arc::new(integrations),
            template: Arc::new(template),
            external_url,
            marker,
            silencer,
            inhibitor,
            intervener,
            notification_log,
            peer: None,
            peer_timeout: Duration::ZERO,
            stopped: Arc::new(AtomicBool::new(false)),
            cancel: Arc::new(tokio::sync::Notify::new()),
            in_flight: parking_lot::Mutex::new(BTreeMap::new()),
            main: parking_lot::Mutex::new(None),
            done: parking_lot::Mutex::new(false),
            done_cv: parking_lot::Condvar::new(),
            started_at: parking_lot::Mutex::new(None),
            finished_at: parking_lot::Mutex::new(None),
        }
    }

    pub fn with_peer(mut self, peer: Arc<dyn ClusterPeer>, peer_timeout: Duration) -> Self {
        self.peer = Some(peer);
        self.peer_timeout = peer_timeout;
        self
    }

    /// Go `clusterWait`: one peer timeout per replica ahead of us.
    fn cluster_wait(&self) -> Duration {
        self.peer
            .as_ref()
            .map(|p| self.peer_timeout.saturating_mul(p.position() as u32))
            .unwrap_or_default()
    }

    /// Spawn the dispatch loop on `handle`. A stopped worker never starts.
    pub fn start_on(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        let mut main = self.main.lock();
        if self.stopped.load(Ordering::SeqCst) || main.is_some() {
            return;
        }
        let this = self.clone();
        *self.started_at.lock() = Some(std::time::Instant::now());
        *main = Some(handle.spawn(async move { this.run().await }));
    }

    /// When the dispatch loop was spawned.
    pub fn started_at(&self) -> Option<std::time::Instant> {
        *self.started_at.lock()
    }

    /// When the dispatch loop and every in-flight flush it drained finished.
    pub fn finished_at(&self) -> Option<std::time::Instant> {
        *self.finished_at.lock()
    }

    pub fn is_running(&self) -> bool {
        self.main
            .lock()
            .as_ref()
            .is_some_and(|main| !main.is_finished())
    }

    pub fn in_flight_groups(&self) -> usize {
        self.in_flight
            .lock()
            .values()
            .filter(|task| !task.is_finished())
            .count()
    }

    /// Cancel the loop and every in-flight group flush.
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.dispatcher.stop();
        self.cancel.notify_waiters();
        for task in self.in_flight.lock().values() {
            task.abort();
        }
        if self.main.lock().is_none() {
            self.mark_done();
        }
    }

    /// Block until the loop task, and with it every group task it drained,
    /// has completed (a join on the task handle).
    pub fn wait_stopped(&self) {
        let mut done = self.done.lock();
        loop {
            if self
                .main
                .lock()
                .as_ref()
                .is_none_or(|main| main.is_finished())
            {
                return;
            }
            let wait = if *done {
                Duration::from_millis(1)
            } else {
                Duration::from_millis(20)
            };
            self.done_cv.wait_for(&mut done, wait);
        }
    }

    fn mark_done(&self) {
        *self.done.lock() = true;
        self.done_cv.notify_all();
    }

    async fn cancelled(&self) {
        let notified = self.cancel.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }

    async fn run(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_millis(50));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let changed = self.dispatcher.change_notifier();
        loop {
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }
            tokio::select! {
                _ = interval.tick() => {}
                _ = changed.notified() => {}
                _ = self.cancelled() => break,
            }
            self.tick().await;
        }
        self.drain_in_flight(true).await;
        *self.finished_at.lock() = Some(std::time::Instant::now());
        self.mark_done();
    }

    async fn drain_in_flight(&self, abort: bool) {
        let tasks: Vec<_> = std::mem::take(&mut *self.in_flight.lock())
            .into_values()
            .collect();
        for task in tasks {
            if abort {
                task.abort();
            }
            let _ = task.await;
        }
    }

    async fn tick(self: &Arc<Self>) {
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let now = Utc::now();
        let alerts = self.alerts.list().await.unwrap_or_default();
        if !alerts.is_empty() {
            self.dispatcher.process(alerts.clone());
        }
        let active = alerts
            .into_iter()
            .filter(|a| !a.resolved_at(now))
            .collect::<Vec<_>>();
        for a in &active {
            self.inhibitor.process_alert(a.clone());
        }
        let groups = self.dispatcher.due_groups(now);
        let mut in_flight = self.in_flight.lock();
        in_flight.retain(|_, task| !task.is_finished());
        for group in groups {
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }
            if in_flight.contains_key(&group.storage_key) {
                continue;
            }
            let route = self
                .dispatcher
                .route_by_index_public(group.route_id.parse().unwrap_or(0))
                .unwrap_or(&self.dispatcher.route);
            let group_interval = route.opts.group_interval;
            let timeout = group_interval.max(MIN_FLUSH_TIMEOUT) + self.cluster_wait();
            let worker = Arc::clone(self);
            let key = group.storage_key.clone();
            let task = tokio::spawn(async move {
                let deadline = tokio::time::Instant::now() + timeout;
                let storage_key = group.storage_key.clone();
                let flushed = tokio::select! {
                    flushed = tokio::time::timeout_at(
                        deadline,
                        worker.dispatch_group(group, now, deadline),
                    ) => flushed.unwrap_or(false),
                    _ = worker.cancelled() => return,
                };
                if worker.stopped.load(Ordering::SeqCst) {
                    return;
                }
                if flushed {
                    worker.dispatcher.mark_notified(&storage_key, now);
                } else {
                    worker
                        .dispatcher
                        .mark_failed(&storage_key, now, group_interval);
                }
            });
            in_flight.insert(key, task);
        }
    }

    /// Run one dispatch tick and wait for the group flushes it started.
    pub async fn run_once(self: &Arc<Self>) {
        self.tick().await;
        self.drain_in_flight(false).await;
    }

    /// Go `RetryStage`: retry recoverable errors with exponential backoff
    /// until success, an unrecoverable error or the flush deadline.
    async fn notify_with_retry(
        &self,
        integration: &crate::notify::Integration,
        ctx: &crate::notify::NotifyContext,
        alerts: &[Alert],
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), String> {
        let mut backoff = ExponentialBackoff::new();
        let mut attempts = 0usize;
        let mut last_err: Option<String> = None;
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "{}/{integration:?}: notify retry canceled after {attempts} attempts: {}",
                    integration.receiver,
                    last_err.unwrap_or_else(|| "context deadline exceeded".into())
                ));
            }
            let attempt =
                tokio::time::timeout_at(deadline, integration.notify(ctx, alerts)).await;
            attempts += 1;
            match attempt {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(err)) if !err.recoverable() => {
                    return Err(format!(
                        "{}/{integration:?}: notify retry canceled due to unrecoverable error after {attempts} attempts: {err}",
                        integration.receiver
                    ));
                }
                Ok(Err(err)) => last_err = Some(err.to_string()),
                Err(_) => {
                    return Err(format!(
                        "{}/{integration:?}: notify retry canceled after {attempts} attempts: {}",
                        integration.receiver,
                        last_err.unwrap_or_else(|| "context deadline exceeded".into())
                    ));
                }
            }
            let wake = tokio::time::Instant::now() + backoff.next_backoff();
            tokio::time::sleep_until(wake.min(deadline)).await;
        }
    }

    /// Go `GossipSettleStage`: wait until the peer has settled.
    async fn wait_settled(&self, deadline: tokio::time::Instant) -> bool {
        let Some(peer) = &self.peer else {
            return true;
        };
        while !peer.ready() {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }

    /// Flush one aggregation group. Only alerts from this exact snapshot are
    /// retired on success, so resolutions or re-fires stored while the flush
    /// was in flight are kept for the next flush (Go `DeleteIfNotModified`).
    pub(crate) async fn dispatch_group(
        self: &Arc<Self>,
        group: AlertGroup,
        now: DateTime<Utc>,
        deadline: tokio::time::Instant,
    ) -> bool {
        let snapshot = group.alerts.clone();
        let succeeded = self.flush_group(&group, now, deadline).await;
        if succeeded {
            self.dispatcher.mark_notified(&group.storage_key, now);
            self.dispatcher
                .acknowledge_delivered_snapshot(&group.storage_key, &snapshot, now);
        }
        succeeded
    }

    async fn flush_group(
        self: &Arc<Self>,
        group: &AlertGroup,
        now: DateTime<Utc>,
        deadline: tokio::time::Instant,
    ) -> bool {
        let route_receiver = group.receiver.clone();
        let route = self
            .dispatcher
            .route_by_index_public(group.route_id.parse().unwrap_or(0))
            .unwrap_or(&self.dispatcher.route);
        let route_intervals = &route.opts;
        if !self.wait_settled(deadline).await {
            return false;
        }
        let mut notifications = Vec::new();
        for alert in &group.alerts {
            let sil = self.silencer.mutes_at(&alert.labels, now);
            let inh = self.inhibitor.inhibited_by(&alert.labels, now);
            if !sil.is_empty() || !inh.is_empty() {
                self.marker.set_silenced(alert.fingerprint(), sil);
                self.marker.set_inhibited(alert.fingerprint(), inh);
                continue;
            }
            notifications.push(alert.clone());
        }
        if notifications.is_empty() {
            return true;
        }
        let mut ctx =
            crate::notify::NotifyContext::new(group.group_key.clone(), route_receiver.clone());
        ctx.group_labels = group.labels.clone();
        ctx.route_labels = group.route_labels.clone();
        ctx.external_url = self.external_url.clone();
        ctx.now = now;
        ctx.renderer = Arc::new(crate::notify::AlertmanagerTemplate::new(
            (*self.template).clone(),
        ));
        ctx.notification_reason = "unknown".into();
        let muted = self
            .intervener
            .mutes(&route_intervals.mute_time_intervals, now)
            .map(|(m, _)| m)
            .unwrap_or(false);
        let active = route_intervals.active_time_intervals.is_empty()
            || self
                .intervener
                .mutes(&route_intervals.active_time_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false);
        if muted || !active {
            return true;
        }
        let Some(integrations) = self.integrations.get(&route_receiver) else {
            return false;
        };
        if integrations.is_empty() {
            return true;
        }
        let wait = self.cluster_wait();
        if !wait.is_zero() {
            let wake = tokio::time::Instant::now() + wait;
            if wake >= deadline {
                tokio::time::sleep_until(deadline).await;
                return false;
            }
            tokio::time::sleep_until(wake).await;
        }
        let (firing, resolved) = crate::notify::resolved_alerts(&notifications, now);
        let mut pending = Vec::new();
        for integration in integrations.iter() {
            let receiver = crate::nflog::Receiver {
                group_name: route_receiver.clone(),
                integration: integration.name.clone(),
                idx: integration.index as u32,
            };
            if notifications_suppressed(
                &self.notification_log.read(),
                &receiver,
                &group.group_key,
                integration.send_resolved,
                &firing,
                &resolved,
                route.opts.repeat_interval,
                now,
            ) {
                continue;
            }
            if !integration.send_resolved && firing.is_empty() {
                let _ = self.notification_log.read().log_at(
                    receiver,
                    group.group_key.clone(),
                    firing.clone(),
                    resolved.clone(),
                    None,
                    route.opts.repeat_interval.saturating_mul(2),
                    now,
                );
                continue;
            }
            pending.push((integration, receiver));
        }
        if pending.is_empty() {
            return true;
        }
        let ctx = &ctx;
        let notifications = &notifications;
        let firing = &firing;
        let resolved = &resolved;
        let group_key = &group.group_key;
        let repeat_interval = route.opts.repeat_interval;
        let results = futures::future::join_all(pending.into_iter().map(
            |(integration, receiver)| async move {
                let deliveries = if integration.send_resolved {
                    notifications.clone()
                } else {
                    notifications
                        .iter()
                        .filter(|a| !a.resolved_at(now))
                        .cloned()
                        .collect::<Vec<_>>()
                };
                let result = self
                    .notify_with_retry(integration, ctx, &deliveries, deadline)
                    .await;
                if result.is_ok() {
                    let _ = self.notification_log.read().log_at(
                        receiver,
                        group_key.clone(),
                        firing.clone(),
                        resolved.clone(),
                        None,
                        repeat_interval.saturating_mul(2),
                        now,
                    );
                }
                result
            },
        ))
        .await;
        results.iter().all(|r| r.is_ok())
    }
}

/// Determine group labels for a route/alert pair.
pub fn group_labels(alert: &Alert, route: &Route) -> Labels {
    route.group_labels(alert)
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    use crate::config::LabelMatcher;
    use crate::config::MatchType;
    use crate::provider::AlertProvider;
    fn l(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect()
    }
    fn alert(name: &str) -> Alert {
        Alert {
            labels: l(&[("alertname", name), ("job", "j")]),
            starts_at: Utc::now(),
            ends_at: Utc::now() + chrono::Duration::hours(1),
            ..Default::default()
        }
    }
    #[test]
    fn route_matching_continue() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        let mut c = ConfigRoute::default();
        c.matchers = Matchers(vec![
            LabelMatcher::new(MatchType::Equal, "job", "j").unwrap()
        ]);
        c.receiver = "a".into();
        let mut d = ConfigRoute::default();
        d.matchers = c.matchers.clone();
        d.receiver = "b".into();
        root.routes = vec![c, d];
        let r = Route::new(&root);
        assert_eq!(r.matches(&l(&[("job", "j")])).len(), 1);
        assert_eq!(r.matches(&l(&[("job", "j")])).len(), 1);
    }
    #[test]
    fn groups_alerts() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["job".into()];
        let d = Dispatcher::new(Route::new(&root), Default::default());
        d.process(vec![alert("a"), alert("b")]);
        assert_eq!(d.group_count(), 1);
        assert_eq!(d.alert_count(), 2);
    }
    #[test]
    fn group_limit() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        let d = Dispatcher::new(Route::new(&root), Default::default()).with_limit(Arc::new(|| 1));
        d.process(vec![alert("a"), alert("b")]);
        assert_eq!(d.group_limit_reached_total.get(), 1);
    }
    #[test]
    fn route_inherits_group_by_and_timers() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["job".into()];
        root.group_wait = Some(Duration::from_secs(5));
        let mut child = ConfigRoute::default();
        child.receiver = "child".into();
        child.group_interval = Some(Duration::from_secs(10));
        root.routes = vec![child];
        let route = Route::new(&root);
        let matched = route.matches(&l(&[("x", "y")]));
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0].opts.group_by, BTreeSet::from(["job".into()]));
        assert_eq!(matched[0].opts.group_wait, Duration::from_secs(5));
        assert_eq!(matched[0].opts.group_interval, Duration::from_secs(10));
    }
    #[test]
    fn continue_routes_with_identical_matchers_keep_distinct_groups() {
        let mut root = ConfigRoute::default();
        root.receiver = "root".into();
        root.group_by = vec!["job".into()];
        let mut c = ConfigRoute::default();
        c.receiver = "a".into();
        c.r#continue = true;
        let mut d = ConfigRoute::default();
        d.receiver = "b".into();
        root.routes = vec![c, d];
        let dispatcher = Dispatcher::new(Route::new(&root), Default::default());
        dispatcher.process(vec![alert("x")]);
        let groups = dispatcher.groups();
        assert_eq!(groups.len(), 2);
        let receivers: BTreeSet<_> = groups.iter().map(|g| g.receiver.as_str()).collect();
        assert_eq!(receivers, BTreeSet::from(["a", "b"]));
        assert_ne!(groups[0].storage_key, groups[1].storage_key);
        assert_eq!(groups[0].group_key, groups[1].group_key);
        assert_eq!(dispatcher.alert_count(), 2);
    }

    #[test]
    fn active_time_intervals_deliver_inside_and_suppress_outside() {
        use crate::timeinterval::{Intervener, TimeInterval};
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["job".into()];
        root.group_wait = Some(Duration::ZERO);
        let mut route = Route::new(&root);
        route.opts.active_time_intervals = vec!["business".into()];
        let interval: TimeInterval = serde_yaml::from_str(
            "times:\n- start_time: '09:00'\n  end_time: '17:00'\nweekdays: [tuesday]",
        )
        .unwrap();
        let intervals = std::collections::HashMap::from([("business".into(), vec![interval])]);
        let dispatcher = Dispatcher::new(route, Intervener::new(intervals));
        dispatcher.process(vec![alert("x")]);
        let inside = Utc.with_ymd_and_hms(2024, 1, 2, 12, 0, 0).unwrap();
        let outside = Utc.with_ymd_and_hms(2024, 1, 2, 20, 0, 0).unwrap();
        assert_eq!(dispatcher.due_groups(inside).len(), 1);
        assert!(dispatcher.due_groups(outside).is_empty());
    }

    #[test]
    fn child_continue_dispatches_to_multiple_routes() {
        let mut root = ConfigRoute::default();
        root.receiver = "root".into();
        let mut c = ConfigRoute::default();
        c.receiver = "a".into();
        c.r#continue = true;
        let mut d = ConfigRoute::default();
        d.receiver = "b".into();
        root.routes = vec![c, d];
        let route = Route::new(&root);
        let m = route.matches(&Labels::new());
        assert_eq!(m.len(), 2);
    }
    #[test]
    fn due_groups_respect_wait_and_mute() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(1));
        let d = Dispatcher::new(Route::new(&root), Default::default());
        d.process(vec![alert("a")]);
        assert!(d.due_groups(Utc::now()).is_empty());
        assert_eq!(
            d.due_groups(Utc::now() + chrono::Duration::seconds(2))
                .len(),
            1
        );
        assert!(d.repeat_due(
            &d.groups()[0].group_key,
            Utc::now() + chrono::Duration::hours(5)
        ));
    }

    struct TestNotifier {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: Arc<AtomicBool>,
    }
    #[async_trait::async_trait]
    impl crate::notify::Notifier for TestNotifier {
        async fn notify(
            &self,
            _ctx: &crate::notify::NotifyContext,
            _alerts: &[Alert],
        ) -> crate::notify::Result<bool> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                Err(crate::notify::NotifyError::Failed("test failure".into()))
            } else {
                Ok(false)
            }
        }
    }

    fn worker_for_test(
        fail: Arc<AtomicBool>,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        alerts: Arc<crate::provider::mem::MemAlerts>,
    ) -> (
        Arc<DispatchWorker>,
        Arc<Dispatcher>,
        Arc<parking_lot::RwLock<crate::nflog::Log>>,
    ) {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::ZERO);
        root.repeat_interval = Some(Duration::from_secs(3600));
        let dispatcher = Arc::new(Dispatcher::new(
            Route::new(&root),
            crate::timeinterval::Intervener::default(),
        ));
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let fake = Arc::new(TestNotifier {
            calls: calls.clone(),
            fail: fail.clone(),
        });
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("test", 0, "r", true, fake)],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let worker = Arc::new(DispatchWorker::new(
            dispatcher.clone(),
            alerts,
            integrations,
            crate::template::Template::new("test").unwrap(),
            String::new(),
            Arc::new(crate::inhibit::Marker::new()),
            Arc::new(crate::silence::Silencer::new(silences)),
            Arc::new(crate::inhibit::Inhibitor::new(&[])),
            crate::timeinterval::Intervener::default(),
            nflog.clone(),
        ));
        (worker, dispatcher, nflog)
    }

    #[tokio::test]
    async fn notification_log_dedups_unchanged_firing_group() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(vec![alert("A")]).await.unwrap();
        let fail = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (worker, _, _) = worker_for_test(fail, calls.clone(), alerts);
        worker.run_once().await;
        worker.run_once().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn repeat_interval_controls_nflog_suppression() {
        let now = Utc::now();
        let log = crate::nflog::Log::new(Duration::from_secs(3600));
        let receiver = crate::nflog::Receiver {
            group_name: "r".into(),
            integration: "test".into(),
            idx: 0,
        };
        log.log_at(
            receiver.clone(),
            "group",
            vec![1],
            Vec::new(),
            None,
            Duration::from_secs(7200),
            now,
        )
        .unwrap();

        assert!(notifications_suppressed(
            &log,
            &receiver,
            "group",
            true,
            &[1],
            &[],
            Duration::from_secs(3600),
            now + chrono::Duration::seconds(60),
        ));
        assert!(!notifications_suppressed(
            &log,
            &receiver,
            "group",
            true,
            &[1],
            &[],
            Duration::from_secs(3600),
            now + chrono::Duration::seconds(3601),
        ));
        assert!(!notifications_suppressed(
            &log,
            &receiver,
            "group",
            true,
            &[1, 2],
            &[],
            Duration::from_secs(3600),
            now + chrono::Duration::seconds(60),
        ));
    }

    #[tokio::test]
    async fn fanout_failure_is_retried_without_marking_notified() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(vec![alert("A")]).await.unwrap();
        let fail = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (worker, _, _) = worker_for_test(fail.clone(), calls.clone(), alerts);
        worker.run_once().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        fail.store(false, Ordering::SeqCst);
        worker.run_once().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        worker.run_once().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn resolved_group_is_kept_until_resolved_notification_succeeds() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let firing = alert("A");
        alerts.put(vec![firing.clone()]).await.unwrap();
        let fail = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (worker, dispatcher, _) = worker_for_test(fail.clone(), calls, alerts.clone());
        worker.run_once().await;
        assert_eq!(dispatcher.group_count(), 1);

        let mut resolved = firing;
        resolved.ends_at = Utc::now() - chrono::Duration::seconds(1);
        alerts.put(vec![resolved]).await.unwrap();
        fail.store(true, Ordering::SeqCst);
        worker.run_once().await;
        assert_eq!(dispatcher.group_count(), 1);

        fail.store(false, Ordering::SeqCst);
        worker.run_once().await;
        assert_eq!(dispatcher.group_count(), 0);
    }

    fn group_alerts(count: usize) -> Vec<Alert> {
        (0..count)
            .map(|i| {
                let mut a = alert(&format!("Alert-{i}"));
                a.labels.insert("a".into(), "b".into());
                a
            })
            .collect()
    }

    struct ScriptedNotifier {
        calls: Arc<parking_lot::Mutex<Vec<tokio::time::Instant>>>,
        transient_failures: std::sync::atomic::AtomicUsize,
        stall: Option<Arc<tokio::sync::Notify>>,
    }
    #[async_trait::async_trait]
    impl crate::notify::Notifier for ScriptedNotifier {
        async fn notify(
            &self,
            _ctx: &crate::notify::NotifyContext,
            _alerts: &[Alert],
        ) -> crate::notify::Result<bool> {
            self.calls.lock().push(tokio::time::Instant::now());
            if let Some(stall) = &self.stall {
                stall.notified().await;
            }
            let left = self.transient_failures.load(Ordering::SeqCst);
            if left > 0 {
                self.transient_failures.store(left - 1, Ordering::SeqCst);
                return Err(crate::notify::NotifyError::Recoverable("transient".into()));
            }
            Ok(false)
        }
    }

    fn scripted(
        failures: usize,
        stall: Option<Arc<tokio::sync::Notify>>,
    ) -> (Arc<ScriptedNotifier>, Arc<parking_lot::Mutex<Vec<tokio::time::Instant>>>) {
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        (
            Arc::new(ScriptedNotifier {
                calls: calls.clone(),
                transient_failures: std::sync::atomic::AtomicUsize::new(failures),
                stall,
            }),
            calls,
        )
    }

    fn build_worker(
        root: ConfigRoute,
        integrations: BTreeMap<String, Vec<crate::notify::Integration>>,
        silences: Arc<crate::silence::Silences>,
        alerts: Arc<crate::provider::mem::MemAlerts>,
    ) -> (Arc<DispatchWorker>, Arc<Dispatcher>) {
        let dispatcher = Arc::new(Dispatcher::new(
            Route::new(&root),
            crate::timeinterval::Intervener::default(),
        ));
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let worker = Arc::new(DispatchWorker::new(
            dispatcher.clone(),
            alerts,
            integrations,
            crate::template::Template::new("test").unwrap(),
            String::new(),
            Arc::new(crate::inhibit::Marker::new()),
            Arc::new(crate::silence::Silencer::new(silences)),
            Arc::new(crate::inhibit::Inhibitor::new(&[])),
            crate::timeinterval::Intervener::default(),
            nflog,
        ));
        (worker, dispatcher)
    }

    fn fast_root(receiver: &str) -> ConfigRoute {
        let mut root = ConfigRoute::default();
        root.receiver = receiver.into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::ZERO);
        root.repeat_interval = Some(Duration::from_secs(3600));
        root
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_retry_with_exponential_backoff_within_flush() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(vec![alert("A")]).await.unwrap();
        let (notifier, calls) = scripted(2, None);
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("test", 0, "r", true, notifier)],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let (worker, dispatcher) = build_worker(fast_root("r"), integrations, silences, alerts);
        worker.run_once().await;
        let attempts = calls.lock().clone();
        assert_eq!(attempts.len(), 3, "transient errors must be retried inside one flush");
        let first = attempts[1] - attempts[0];
        let second = attempts[2] - attempts[1];
        assert!(
            first >= Duration::from_millis(250) && first <= Duration::from_millis(750),
            "{first:?}"
        );
        assert!(
            second >= Duration::from_millis(375) && second <= Duration::from_millis(1125),
            "{second:?}"
        );
        assert!(attempts[2] - attempts[0] < MIN_FLUSH_TIMEOUT);
        assert!(dispatcher.groups()[0].alerts.len() == 1);
        worker.run_once().await;
        assert_eq!(calls.lock().len(), 3, "successful flush must be logged to nflog");
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_stop_at_flush_deadline() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(vec![alert("A")]).await.unwrap();
        let (notifier, calls) = scripted(usize::MAX, None);
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("test", 0, "r", true, notifier)],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let (worker, _) = build_worker(fast_root("r"), integrations, silences, alerts);
        let started = tokio::time::Instant::now();
        worker.run_once().await;
        let elapsed = started.elapsed();
        assert!(elapsed >= MIN_FLUSH_TIMEOUT && elapsed < MIN_FLUSH_TIMEOUT + Duration::from_secs(1));
        let n = calls.lock().len();
        assert!((5..=12).contains(&n), "{n} attempts");
    }

    #[tokio::test]
    async fn unrecoverable_error_is_not_retried_within_flush() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(vec![alert("A")]).await.unwrap();
        let fail = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (worker, _, _) = worker_for_test(fail, calls.clone(), alerts);
        let started = std::time::Instant::now();
        worker.run_once().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stalled_route_does_not_delay_unrelated_fast_route() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let mut root = fast_root("fast");
        let mut slow_route = ConfigRoute::default();
        slow_route.receiver = "slow".into();
        slow_route.matchers = Matchers(vec![
            LabelMatcher::new(MatchType::Equal, "alertname", "Slow").unwrap()
        ]);
        slow_route.group_interval = Some(Duration::from_secs(60));
        root.routes = vec![slow_route];
        let stall = Arc::new(tokio::sync::Notify::new());
        let (slow, slow_calls) = scripted(0, Some(stall.clone()));
        let (fast, fast_calls) = scripted(0, None);
        let integrations = BTreeMap::from([
            (
                "slow".to_string(),
                vec![crate::notify::Integration::new("test", 0, "slow", true, slow)],
            ),
            (
                "fast".to_string(),
                vec![crate::notify::Integration::new("test", 0, "fast", true, fast)],
            ),
        ]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let (worker, _) = build_worker(root, integrations, silences, alerts.clone());
        worker.start_on(&tokio::runtime::Handle::current());

        alerts.put(vec![alert("Slow"), alert("Fast1")]).await.unwrap();
        let wait_for = |calls: Arc<parking_lot::Mutex<Vec<tokio::time::Instant>>>, n: usize| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while calls.lock().len() < n {
                assert!(std::time::Instant::now() < deadline, "timed out waiting for {n} calls");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        wait_for(slow_calls.clone(), 1).await;
        wait_for(fast_calls.clone(), 1).await;
        alerts.put(vec![alert("Fast2")]).await.unwrap();
        wait_for(fast_calls.clone(), 2).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(slow_calls.lock().len(), 1, "in-flight group must not run twice");
        assert_eq!(worker.in_flight_groups(), 1);

        let stopping = std::time::Instant::now();
        worker.stop();
        tokio::task::spawn_blocking({
            let worker = worker.clone();
            move || worker.wait_stopped()
        })
        .await
        .unwrap();
        assert!(stopping.elapsed() < Duration::from_secs(1), "stalled flush was not cancelled");
        assert!(!worker.is_running());
        assert_eq!(worker.in_flight_groups(), 0);
        stall.notify_waiters();
    }

    async fn resolve_concurrently(
        alerts: &crate::provider::mem::MemAlerts,
        dispatcher: &Dispatcher,
        firing: &Alert,
    ) -> Alert {
        let mut resolved = firing.clone();
        resolved.ends_at = Utc::now() - chrono::Duration::seconds(1);
        resolved.updated_at = Utc::now();
        alerts.put(vec![resolved.clone()]).await.unwrap();
        dispatcher.process(vec![resolved.clone()]);
        resolved
    }

    #[tokio::test]
    async fn dedup_suppressed_flush_keeps_concurrent_resolution() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let firing = alert("A");
        alerts.put(vec![firing.clone()]).await.unwrap();
        let (notifier, calls) = scripted(0, None);
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("test", 0, "r", true, notifier)],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let (worker, dispatcher) =
            build_worker(fast_root("r"), integrations, silences, alerts.clone());
        worker.run_once().await;
        assert_eq!(calls.lock().len(), 1);

        let stale = dispatcher.groups().remove(0);
        resolve_concurrently(&alerts, &dispatcher, &firing).await;
        let deadline = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        assert!(worker.dispatch_group(stale, Utc::now(), deadline).await);
        assert_eq!(calls.lock().len(), 1, "unchanged firing set must be deduplicated");
        assert_eq!(
            dispatcher.alert_count(),
            1,
            "resolution stored during the flush was swept"
        );

        worker.run_once().await;
        assert_eq!(calls.lock().len(), 2, "resolved notification was never sent");
        assert_eq!(dispatcher.group_count(), 0);
    }

    #[tokio::test]
    async fn filtered_and_empty_receiver_flushes_keep_concurrent_resolution() {
        for case in ["silenced", "empty-receiver"] {
            let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
            let firing = alert("A");
            alerts.put(vec![firing.clone()]).await.unwrap();
            let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
            let (notifier, calls) = scripted(0, None);
            let integrations = if case == "silenced" {
                let now = Utc::now();
                silences
                    .set(crate::silence::Silence {
                        matchers: vec![crate::silence::Matcher {
                            r#type: crate::silence::MatcherType::Equal as i32,
                            name: "alertname".into(),
                            pattern: "A".into(),
                        }],
                        starts_at: Some(prost_types::Timestamp {
                            seconds: now.timestamp() - 60,
                            nanos: 0,
                        }),
                        ends_at: Some(prost_types::Timestamp {
                            seconds: now.timestamp() + 3600,
                            nanos: 0,
                        }),
                        ..Default::default()
                    })
                    .unwrap();
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new("test", 0, "r", true, notifier)],
                )])
            } else {
                BTreeMap::from([("r".to_string(), Vec::new())])
            };
            let (worker, dispatcher) =
                build_worker(fast_root("r"), integrations, silences, alerts.clone());
            worker.run_once().await;
            assert_eq!(dispatcher.alert_count(), 1, "{case}");

            let stale = dispatcher.groups().remove(0);
            resolve_concurrently(&alerts, &dispatcher, &firing).await;
            let deadline = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
            assert!(worker.dispatch_group(stale, Utc::now(), deadline).await, "{case}");
            assert_eq!(
                dispatcher.alert_count(),
                1,
                "{case}: resolution stored during the flush was swept"
            );

            worker.run_once().await;
            assert_eq!(dispatcher.group_count(), 0, "{case}");
            assert!(calls.lock().is_empty(), "{case}");
        }
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestDispatcherGroupLimits
    #[test]
    fn test_dispatcher_group_limits() {
        for (groups, limit, expect_failure) in [(5, 0, false), (5, 10, false), (5, 3, true)] {
            let mut root = ConfigRoute::default();
            root.receiver = "prod".into();
            root.group_by = vec!["alertname".into()];
            let dispatcher = Dispatcher::new(Route::new(&root), Default::default())
                .with_limit(Arc::new(move || limit));
            dispatcher.process(group_alerts(groups));
            let reached = dispatcher.group_limit_reached_total.get();
            if expect_failure {
                assert!(reached >= 1);
            } else {
                assert_eq!(reached, 0);
            }
        }
    }

    // Upstream: pkg/alertmanager/alertmanager_test.go::TestDispatcherLoggerInsightKey
    #[test]
    fn test_dispatcher_logger_insight_key() {
        let mut root = ConfigRoute::default();
        root.receiver = "prod".into();
        root.group_by = vec!["alertname".into()];
        let dispatcher =
            Dispatcher::new(Route::new(&root), Default::default()).with_limit(Arc::new(|| 10));
        dispatcher.process(group_alerts(1));
        let logs = dispatcher.log_insights();
        assert!(logs.iter().any(|line| line.contains("insight=true")));
        assert!(dispatcher.group_limit_reached_total.get() == 0);
    }
}
