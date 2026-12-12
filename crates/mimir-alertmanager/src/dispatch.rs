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
    stopped: Arc<AtomicBool>,
    done: Arc<tokio::sync::Notify>,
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
            stopped: Arc::new(AtomicBool::new(false)),
            done: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn start(self: &Arc<Self>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.stopped.store(true, Ordering::SeqCst);
            return;
        };
        let this = self.clone();
        handle.spawn(async move { this.run().await });
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.dispatcher.stop();
        self.done.notify_waiters();
    }

    pub fn wait_stopped(&self) {
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let notified = self.done.notified();
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(notified);
        });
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
            }
            self.tick().await;
        }
        self.done.notify_waiters();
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
        let mut tasks = Vec::new();
        for group in groups {
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }
            let route = self
                .dispatcher
                .route_by_index_public(group.route_id.parse().unwrap_or(0))
                .unwrap_or(&self.dispatcher.route);
            let timeout = route
                .opts
                .group_interval
                .max(Duration::from_secs(10));
            let group_interval = route.opts.group_interval;
            let worker = Arc::clone(self);
            tasks.push(tokio::spawn(async move {
                let succeeded = tokio::time::timeout(
                    timeout,
                    worker.clone().dispatch_group(group.clone(), now),
                )
                .await
                .unwrap_or_default();
                if succeeded {
                    worker.dispatcher.mark_notified(&group.storage_key, now);
                } else {
                    worker
                        .dispatcher
                        .mark_failed(&group.storage_key, now, group_interval);
                }
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn run_once(self: &Arc<Self>) {
        self.tick().await;
    }

    pub(crate) async fn dispatch_group(
        self: &Arc<Self>,
        group: AlertGroup,
        now: DateTime<Utc>,
    ) -> bool {
        let route_receiver = group.receiver.clone();
        let route = self
            .dispatcher
            .route_by_index_public(group.route_id.parse().unwrap_or(0))
            .unwrap_or(&self.dispatcher.route);
        let route_intervals = &route.opts;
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
            self.dispatcher.mark_notified(&group.storage_key, now);
            self.dispatcher.acknowledge_resolved(&group.storage_key, now);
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
            return true;
        };
        if integrations.is_empty() {
            self.dispatcher.mark_notified(&group.storage_key, now);
            self.dispatcher.acknowledge_resolved(&group.storage_key, now);
            return true;
        }
        let delivered = notifications.clone();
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
            self.dispatcher.mark_notified(&group.storage_key, now);
            self.dispatcher.acknowledge_resolved(&group.storage_key, now);
            return true;
        }
        let mut all_succeeded = true;
        for (integration, receiver) in pending {
            let deliveries = if integration.send_resolved {
                notifications.clone()
            } else {
                notifications
                    .iter()
                    .filter(|a| !a.resolved_at(now))
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let result = crate::notify::fanout(
                std::slice::from_ref(integration),
                &ctx,
                &deliveries,
            )
            .await;
            match result {
                Ok(_) => {
                    let _ = self.notification_log.read().log_at(
                        receiver,
                        group.group_key.clone(),
                        firing.clone(),
                        resolved.clone(),
                        None,
                        route.opts.repeat_interval.saturating_mul(2),
                        now,
                    );
                }
                Err(_) => all_succeeded = false,
            }
        }
        if !all_succeeded {
            return false;
        }
        self.dispatcher.mark_notified(&group.storage_key, now);
        self.dispatcher
            .acknowledge_delivered_snapshot(&group.storage_key, &delivered, now);
        true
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
                Err(crate::notify::NotifyError::Recoverable("test failure".into()))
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
