//! Alert routing tree and dispatcher.
//!
//! The route implementation follows Alertmanager's depth-first, left-to-right
//! matching semantics. A child match stops sibling evaluation unless the child
//! has continue=true. If no child matches, the current route is the match.

use crate::config::{Matchers, Route as ConfigRoute};
use crate::provider::{Alert, Fingerprint, Labels};
use chrono::{DateTime, TimeZone, Utc};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Go `alert.StartsAt.Add(groupWait).Before(now)` without adding a duration
/// to a possibly near-maximum timestamp: signed elapsed age is compared
/// directly, so out-of-range `starts_at` values cannot panic.
fn started_before_group_wait(starts_at: DateTime<Utc>, now: DateTime<Utc>, wait: Duration) -> bool {
    let wait = chrono::Duration::from_std(wait).unwrap_or(chrono::Duration::MAX);
    now.signed_duration_since(starts_at) > wait
}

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
    pub(crate) alert_versions: BTreeMap<Fingerprint, u64>,
}

#[derive(Debug, Clone)]
struct GroupState {
    labels: Labels,
    route: usize,
    alerts: BTreeMap<crate::provider::Fingerprint, Alert>,
    alert_versions: BTreeMap<Fingerprint, u64>,
    next_version: u64,
    /// Wall-clock time of the last notification, used only for repeat
    /// intervals (Go `ag.lastNotify`).
    last_notify: Option<DateTime<Utc>>,
    /// Monotonic retry deadline (Go `ag.next`), set when delivery fails.
    next_flush: Option<Instant>,
    /// Monotonic timer base for the initial group wait, rebased when the group
    /// is marked notified.
    timer_base_monotonic: Instant,
    /// Go `resetTimer(0)` on a newly created aggregation group whose first
    /// alert is already older than group_wait.
    flush_immediately: bool,
    acknowledged_resolved: BTreeMap<Fingerprint, (DateTime<Utc>, DateTime<Utc>)>,
}

/// How long a delivered resolution is remembered; the alert store drops
/// resolved alerts at the latest after one GC period.
const ACKNOWLEDGED_RESOLVED_RETENTION_SECS: i64 = 2 * 3600;
/// Go `inhibitor.Run` GC period.
const INHIBITOR_GC_INTERVAL: Duration = Duration::from_secs(15 * 60);
/// Bounds the subscription batches drained per pass so due groups and
/// cancellation are served while producers keep the channel non-empty.
const MAX_DRAIN_BATCHES: usize = 256;
const MAX_INSIGHT_LOG_ENTRIES: usize = 1024;

/// Go `defer d.metrics.processingDuration.Observe(...)` in `processAlert`.
struct ProcessingTimer<'a> {
    summary: Option<&'a crate::tenant_metrics::Summary>,
    started: std::time::Instant,
}
impl<'a> ProcessingTimer<'a> {
    fn start(summary: Option<&'a crate::tenant_metrics::Summary>) -> Self {
        Self {
            summary,
            started: std::time::Instant::now(),
        }
    }
}
impl Drop for ProcessingTimer<'_> {
    fn drop(&mut self) {
        if let Some(summary) = self.summary {
            summary.observe(self.started.elapsed().as_secs_f64());
        }
    }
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
    processing_duration: Option<Arc<crate::tenant_metrics::Summary>>,
    pub insight_log: Arc<parking_lot::Mutex<VecDeque<String>>>,
    /// Go `time.NewTimer` / `Timer.Reset`: armed waits are monotonic only.
    /// Wall time is consulted solely for the initial alert-age check.
    monotonic_clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    stopped: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
    group_mutes: parking_lot::RwLock<BTreeMap<String, Vec<String>>>,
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
            processing_duration: None,
            insight_log: Arc::new(parking_lot::Mutex::new(VecDeque::new())),
            monotonic_clock: Arc::new(Instant::now),
            stopped: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
            group_mutes: parking_lot::RwLock::new(BTreeMap::new()),
        }
    }
    /// Go `GroupMarker.SetMuted`: the time intervals muting a group, as last
    /// evaluated by its flush.
    pub fn set_group_muted(&self, storage_key: &str, muted_by: Vec<String>) {
        let mut mutes = self.group_mutes.write();
        if muted_by.is_empty() {
            mutes.remove(storage_key);
        } else {
            mutes.insert(storage_key.to_string(), muted_by);
        }
    }
    /// Go `GroupMarker.Muted`.
    pub fn group_muted_by(&self, storage_key: &str) -> Vec<String> {
        self.group_mutes
            .read()
            .get(storage_key)
            .cloned()
            .unwrap_or_default()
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
    #[cfg(test)]
    pub(crate) fn with_monotonic_clock(
        mut self,
        clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        self.monotonic_clock = clock;
        self
    }
    fn monotonic_now(&self) -> Instant {
        (self.monotonic_clock)()
    }
    /// Go `NewDispatcher(..., am.dispatcherMetrics)`: every dispatcher of a
    /// tenant reports into the tenant's dispatcher metrics.
    pub fn with_metrics(mut self, metrics: &crate::tenant_metrics::DispatcherMetrics) -> Self {
        self.group_limit_reached_total = metrics.aggr_group_limit_reached.clone();
        self.processing_duration = Some(Arc::clone(&metrics.processing_duration));
        self
    }
    /// Go `aggrGroupsNum`.
    pub fn aggr_groups_count(&self) -> usize {
        self.groups.read().len()
    }
    /// Go `alertStateCollector.Collect`: unresolved alerts deduplicated by
    /// fingerprint across groups, highest state wins
    /// (suppressed > active > unprocessed). Returns (active, suppressed,
    /// unprocessed).
    pub fn alert_states(&self, marker: &crate::inhibit::Marker) -> (usize, usize, usize) {
        use crate::provider::AlertState;
        let rank = |s: AlertState| match s {
            AlertState::Unprocessed => 0,
            AlertState::Active => 1,
            AlertState::Suppressed => 2,
        };
        let now = Utc::now();
        let mut seen: BTreeMap<crate::provider::Fingerprint, AlertState> = BTreeMap::new();
        for g in self.groups.read().values() {
            for (fp, alert) in &g.alerts {
                if alert.resolved_at(now) {
                    continue;
                }
                let state = marker.state(*fp);
                let entry = seen.entry(*fp).or_insert(state);
                if rank(state) > rank(*entry) {
                    *entry = state;
                }
            }
        }
        let mut counts = (0, 0, 0);
        for state in seen.values() {
            match state {
                AlertState::Active => counts.0 += 1,
                AlertState::Suppressed => counts.1 += 1,
                AlertState::Unprocessed => counts.2 += 1,
            }
        }
        counts
    }
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
    pub fn log_insights(&self) -> Vec<String> {
        self.insight_log.lock().iter().cloned().collect()
    }
    fn push_insight(&self, line: &str) {
        let mut log = self.insight_log.lock();
        if log.len() >= MAX_INSIGHT_LOG_ENTRIES {
            log.pop_front();
        }
        log.push_back(line.to_string());
    }
    pub fn process(&self, alerts: impl IntoIterator<Item = Alert>) -> usize {
        self.process_alerts(alerts, None)
    }
    /// Go `routeAlert` for alerts delivered by the store subscription: each
    /// (alert, route) pass is timed into the processing duration summary.
    pub fn process_received(&self, alerts: impl IntoIterator<Item = Alert>) -> usize {
        self.process_alerts(alerts, self.processing_duration.as_deref())
    }
    fn process_alerts(
        &self,
        alerts: impl IntoIterator<Item = Alert>,
        processing_duration: Option<&crate::tenant_metrics::Summary>,
    ) -> usize {
        self.process_alerts_with_clock(alerts, processing_duration, Utc::now)
    }

    /// `now` is invoked once per alert/route, matching Go `groupAlert`.
    /// Tests inject a scripted clock to observe the per-route sampling.
    fn process_alerts_with_clock(
        &self,
        alerts: impl IntoIterator<Item = Alert>,
        processing_duration: Option<&crate::tenant_metrics::Summary>,
        now: impl FnMut() -> DateTime<Utc>,
    ) -> usize {
        self.process_alerts_with_clocks(alerts, processing_duration, now, || self.monotonic_now())
    }

    /// Wall and monotonic clocks are independently controllable: wall time is
    /// used only for the immediate-flush age check, while each newly created
    /// group captures the monotonic timer base for its group wait.
    fn process_alerts_with_clocks(
        &self,
        alerts: impl IntoIterator<Item = Alert>,
        processing_duration: Option<&crate::tenant_metrics::Summary>,
        mut now: impl FnMut() -> DateTime<Utc>,
        mut monotonic: impl FnMut() -> Instant,
    ) -> usize {
        let mut count = 0;
        let mut groups = self.groups.write();
        for alert in alerts {
            for route in self.route.matches(&alert.labels) {
                // Go samples time.Now() once per alert/route (dispatch.go:453).
                let now = now();
                let _observe = ProcessingTimer::start(processing_duration);
                let labels = route.group_labels(&alert);
                let key = format!("{}:{}:{}", route.idx, route.key, label_set_string(&labels));
                if !groups.contains_key(&key) {
                    if let Some(limit) = &self.limits {
                        let max = limit();
                        if max > 0 && groups.len() as i32 >= max {
                            self.group_limit_reached_total.inc();
                            continue;
                        }
                    }
                    // Go dispatch.go:552: a group whose first alert already
                    // started more than group_wait ago flushes immediately.
                    let flush_immediately =
                        started_before_group_wait(alert.starts_at, now, route.opts.group_wait);
                    let timer_base_monotonic = monotonic();
                    groups.insert(
                        key.clone(),
                        GroupState {
                            labels: labels.clone(),
                            route: route.idx,
                            alerts: BTreeMap::new(),
                            alert_versions: BTreeMap::new(),
                            next_version: 0,
                            last_notify: None,
                            next_flush: None,
                            flush_immediately,
                            timer_base_monotonic,
                            acknowledged_resolved: BTreeMap::new(),
                        },
                    );
                    self.push_insight(
                        "level=debug component=dispatcher insight=true msg=created aggregation group",
                    );
                    count += 1;
                    self.notify.notify_one();
                }
                if let Some(g) = groups.get_mut(&key) {
                    let fp = alert.fingerprint();
                    if alert.resolved_at(now)
                        && g.acknowledged_resolved.get(&fp)
                            == Some(&(alert.updated_at, alert.ends_at))
                    {
                        continue;
                    }
                    g.acknowledged_resolved.remove(&fp);
                    g.next_version = g.next_version.wrapping_add(1);
                    g.alert_versions.insert(fp, g.next_version);
                    g.alerts.insert(fp, alert.clone());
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
            let mut alert_versions = BTreeMap::new();
            for a in &alerts {
                let fp = a.fingerprint();
                let sil = self.marker.silenced(fp);
                let inh = self.marker.inhibited(fp);
                statuses.insert(fp, crate::provider::status_for(a, sil, inh));
                if let Some(&ver) = g.alert_versions.get(&fp) {
                    alert_versions.insert(fp, ver);
                }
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
                alert_versions,
            });
        }
        out.sort_by(|a, b| a.labels.cmp(&b.labels).then(a.receiver.cmp(&b.receiver)));
        for g in &mut out {
            g.alerts.sort_by(compare_alerts);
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
    /// Return groups due for notification.
    ///
    /// Active and mute time intervals are evaluated inside the notification
    /// pipeline (matching Go `TimeActiveStage` / `TimeMuteStage`) so group
    /// mute markers, alert states, and suppression metrics are updated.
    pub fn due_groups(&self, now: DateTime<Utc>) -> Vec<AlertGroup> {
        self.due_groups_at(now, self.monotonic_now())
    }

    /// Due evaluation with independently supplied wall and monotonic clocks.
    /// Wall time is used only for the initial alert-age decision stored in
    /// `flush_immediately`; armed group_wait / group_interval / retry timers
    /// are monotonic, matching Go's `time.Timer`.
    fn due_groups_at(&self, now: DateTime<Utc>, now_mono: Instant) -> Vec<AlertGroup> {
        // Wall time is only an input for API symmetry and the initial age
        // check in process_alerts_with_clocks; armed timers never use it.
        let _ = now;
        let groups = self.groups.read();
        let mut due_keys = Vec::new();
        for (key, g) in groups.iter() {
            let route = self.route_by_index(g.route).unwrap_or(&self.route);
            let due = if g.flush_immediately {
                true
            } else if let Some(next) = g.next_flush {
                now_mono >= next
            } else {
                let wait = if g.last_notify.is_some() {
                    route.opts.group_interval
                } else {
                    route.opts.group_wait
                };
                g.timer_base_monotonic
                    .checked_add(wait)
                    .is_some_and(|deadline| now_mono >= deadline)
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
        self.mark_notified_at(group_key, at, self.monotonic_now());
    }

    /// Variant with an explicitly supplied monotonic timestamp, matching Go
    /// `ag.resetTimer(group_interval)` immediately before the flush.
    pub(crate) fn mark_notified_at(&self, group_key: &str, at: DateTime<Utc>, now_mono: Instant) {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return;
        };
        if let Some(g) = self.groups.write().get_mut(&storage_key) {
            g.last_notify = Some(at);
            g.next_flush = None;
            g.timer_base_monotonic = now_mono;
            g.flush_immediately = false;
        }
    }

    /// Record a failed delivery. Alertmanager resets each group's timer
    /// before flushing, so a failed notification waits one group interval.
    pub fn mark_failed(&self, group_key: &str, at: DateTime<Utc>, interval: Duration) {
        self.mark_failed_at(group_key, at, interval, self.monotonic_now());
    }

    pub(crate) fn mark_failed_at(
        &self,
        group_key: &str,
        at: DateTime<Utc>,
        interval: Duration,
        now_mono: Instant,
    ) {
        let Some(storage_key) = self.resolve_storage_key(group_key) else {
            return;
        };
        if let Some(g) = self.groups.write().get_mut(&storage_key) {
            g.last_notify = Some(at);
            g.next_flush = Some(now_mono + interval);
            g.flush_immediately = false;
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
        let resolved: Vec<_> = group
            .alerts
            .iter()
            .filter(|(_, a)| a.resolved_at(now))
            .map(|(fp, a)| (*fp, (a.updated_at, a.ends_at)))
            .collect();
        for (fp, key) in resolved {
            group.alerts.remove(&fp);
            group.acknowledged_resolved.insert(fp, key);
        }
        group
            .acknowledged_resolved
            .retain(|_, (_, ends_at)| *ends_at > now - chrono::Duration::seconds(ACKNOWLEDGED_RESOLVED_RETENTION_SECS));
        if group.alerts.is_empty() {
            groups.remove(&storage_key);
            self.group_mutes.write().remove(&storage_key);
        }
    }

    /// Acknowledge only the exact resolved alerts that were part of a
    /// successful delivery snapshot. Alerts added or re-fired after the
    /// snapshot are left untouched.
    /// Return the live alert currently stored in the given aggregation group,
    /// used after WaitStage to distinguish genuinely firing alerts from stale
    /// pre-resolution snapshots.
    pub(crate) fn current_group_alert_with_version(
        &self,
        storage_key: &str,
        fp: Fingerprint,
    ) -> Option<(Alert, u64)> {
        let groups = self.groups.read();
        let g = groups.get(storage_key)?;
        let alert = g.alerts.get(&fp)?.clone();
        let ver = g.alert_versions.get(&fp).copied().unwrap_or(0);
        Some((alert, ver))
    }

    pub fn acknowledge_delivered_snapshot(
        &self,
        storage_key: &str,
        delivered: &[Alert],
        now: DateTime<Utc>,
    ) -> Vec<Fingerprint> {
        let mut groups = self.groups.write();
        let Some(group) = groups.get_mut(storage_key) else {
            return Vec::new();
        };
        let mut removed = Vec::new();
        for alert in delivered {
            if !alert.resolved_at(now) {
                continue;
            }
            let fp = alert.fingerprint();
            if group.alerts.get(&fp) == Some(alert) {
                group.alerts.remove(&fp);
                group.alert_versions.remove(&fp);
                group
                    .acknowledged_resolved
                    .insert(fp, (alert.updated_at, alert.ends_at));
                removed.push(fp);
            }
        }
        group
            .acknowledged_resolved
            .retain(|_, (_, ends_at)| *ends_at > now - chrono::Duration::seconds(ACKNOWLEDGED_RESOLVED_RETENTION_SECS));
        if group.alerts.is_empty() {
            groups.remove(storage_key);
            self.group_mutes.write().remove(storage_key);
        }
        removed
    }
    pub fn remove_destroyed(&self, now: DateTime<Utc>) -> usize {
        let mut groups = self.groups.write();
        let before = groups.len();
        groups.retain(|_, g| g.alerts.values().any(|a| !a.resolved_at(now)));
        self.group_mutes.write().retain(|k, _| groups.contains_key(k));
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

/// Go `DedupStage.needsUpdate`: the `NotifyReason` string, or `None` for
/// `ReasonDoNotNotify`.
#[allow(clippy::too_many_arguments)]
/// Go `alert.AlertSlice.Less`: compare `job`, then `instance` (present
/// before absent, then lexicographical), then `model.LabelSet.Before`.
fn compare_alerts(a: &Alert, b: &Alert) -> std::cmp::Ordering {
    for key in ["job", "instance"] {
        match (a.labels.get(key), b.labels.get(key)) {
            (None, None) => {}
            (None, Some(_)) => return std::cmp::Ordering::Greater,
            (Some(_), None) => return std::cmp::Ordering::Less,
            (Some(av), Some(bv)) if av != bv => return av.cmp(bv),
            (Some(_), Some(_)) => {}
        }
    }
    compare_label_sets(&a.labels, &b.labels)
}

/// Go `model.LabelSet.Before`: shorter label set first, then compare sorted
/// union of label names (missing key < present key, else value order).
fn compare_label_sets(a: &Labels, b: &Labels) -> std::cmp::Ordering {
    match a.len().cmp(&b.len()) {
        std::cmp::Ordering::Equal => {}
        ord => return ord,
    }
    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for k in a.keys() {
        keys.insert(k.as_str());
    }
    for k in b.keys() {
        keys.insert(k.as_str());
    }
    for k in keys {
        match (a.get(k), b.get(k)) {
            (None, Some(_)) => return std::cmp::Ordering::Less,
            (Some(_), None) => return std::cmp::Ordering::Greater,
            (Some(av), Some(bv)) if av != bv => return av.cmp(bv),
            _ => {}
        }
    }
    std::cmp::Ordering::Equal
}

/// Go `DedupStage.needsUpdate`: exact upstream decision table against an already-queried nflog entry.
fn notification_reason_from_entry(
    entry: Option<&crate::nflog::Entry>,
    send_resolved: bool,
    firing: &[u64],
    resolved: &[u64],
    repeat: Duration,
    now: DateTime<Utc>,
) -> Option<&'static str> {
    let Some(entry) = entry else {
        return (!firing.is_empty()).then_some("first notification");
    };
    let prev_firing: BTreeSet<u64> = entry.firing_alerts.iter().copied().collect();
    let prev_resolved: BTreeSet<u64> = entry.resolved_alerts.iter().copied().collect();
    let firing_set: BTreeSet<u64> = firing.iter().copied().collect();
    let resolved_set: BTreeSet<u64> = resolved.iter().copied().collect();
    if !firing_set.is_subset(&prev_firing) {
        if prev_firing.is_empty() {
            return Some("first notification");
        }
        return Some("new alerts added");
    }
    if firing.is_empty() {
        return (!prev_firing.is_empty()).then_some("all alerts resolved");
    }
    if send_resolved && !resolved_set.is_subset(&prev_resolved) {
        return Some("some alerts resolved");
    }
    let timestamp = entry
        .timestamp
        .as_ref()
        .and_then(|t| Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single())
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    (timestamp < now - chrono::Duration::from_std(repeat).unwrap_or_default())
        .then_some("repeat interval elapsed")
}

/// Go `DedupStage.needsUpdate`: exact upstream decision table.
#[allow(clippy::too_many_arguments)]
fn notification_reason(
    notification_log: &crate::nflog::Log,
    receiver: &crate::nflog::Receiver,
    group_key: &str,
    send_resolved: bool,
    firing: &[u64],
    resolved: &[u64],
    repeat: Duration,
    now: DateTime<Utc>,
) -> Option<&'static str> {
    let entry = notification_log.query(receiver, group_key).ok();
    notification_reason_from_entry(entry.as_ref(), send_resolved, firing, resolved, repeat, now)
}

fn match_type_order(t: crate::config::MatchType) -> u8 {
    match t {
        crate::config::MatchType::Equal => 0,
        crate::config::MatchType::NotEqual => 1,
        crate::config::MatchType::Regex => 2,
        crate::config::MatchType::NotRegex => 3,
    }
}

fn is_reserved_matcher_char(c: char) -> bool {
    c.is_whitespace() || "{}!=~,\\\"'`".contains(c)
}

/// Go `labels.Matchers.String` over the route's matchers after
/// `sort.Sort(matchers)` (name, then value, then type).
pub fn matchers_string(matchers: &Matchers) -> String {
    let mut sorted: Vec<_> = matchers.0.iter().collect();
    sorted.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.value.cmp(&b.value))
            .then_with(|| match_type_order(a.match_type).cmp(&match_type_order(b.match_type)))
    });
    let parts: Vec<String> = sorted
        .into_iter()
        .map(|m| {
            if m.name.contains(is_reserved_matcher_char) {
                format!(
                    "{}{}{}",
                    crate::util::go_quote(&m.name),
                    m.match_type.as_str(),
                    crate::util::go_quote(&m.value)
                )
            } else {
                format!(
                    "{}{}\"{}\"",
                    m.name,
                    m.match_type.as_str(),
                    escape_label_value(&m.value)
                )
            }
        })
        .collect();
    format!("{{{}}}", parts.join(","))
}

/// Go `model.LabelSet.String`.
pub fn label_set_string(labels: &Labels) -> String {
    let parts: Vec<String> = labels
        .iter()
        .map(|(k, v)| format!("{k}={}", crate::util::go_quote(v)))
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
    metrics: Option<Arc<crate::tenant_metrics::TenantMetrics>>,
    updates: tokio::sync::Mutex<tokio::sync::broadcast::Receiver<Vec<Alert>>>,
    seeded: AtomicBool,
    clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    #[cfg(test)]
    wait_gate: Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>,
}
type AlertUpdate = Result<Vec<Alert>, tokio::sync::broadcast::error::RecvError>;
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
        let updates = tokio::sync::Mutex::new(alerts.subscribe());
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
            metrics: None,
            updates,
            seeded: AtomicBool::new(false),
            clock: Arc::new(Utc::now),
            #[cfg(test)]
            wait_gate: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_clock(
        mut self,
        clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    ) -> Self {
        self.clock = clock;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_wait_gate(
        mut self,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Self {
        self.wait_gate = Some((entered, release));
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<crate::tenant_metrics::TenantMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn notify_metrics(&self) -> Option<&crate::tenant_metrics::NotifyMetrics> {
        self.metrics.as_deref().map(|m| &m.notify)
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
        let mut inhibitor_gc = tokio::time::interval_at(
            tokio::time::Instant::now() + INHIBITOR_GC_INTERVAL,
            INHIBITOR_GC_INTERVAL,
        );
        inhibitor_gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if self.stopped.load(Ordering::SeqCst) {
                break;
            }
            let update = tokio::select! {
                _ = interval.tick() => None,
                _ = changed.notified() => None,
                _ = inhibitor_gc.tick() => {
                    self.inhibitor.gc(Utc::now());
                    None
                }
                update = self.next_update() => Some(update),
                _ = self.cancelled() => break,
            };
            self.tick_with(update).await;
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

    /// Wait for the next store update. A closed channel never resolves.
    async fn next_update(&self) -> AlertUpdate {
        match self.updates.lock().await.recv().await {
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                std::future::pending().await
            }
            other => other,
        }
    }

    async fn tick(self: &Arc<Self>) {
        self.tick_with(None).await;
    }

    /// Go `Dispatcher.run`: alerts reach the dispatcher and the inhibitor from
    /// the store subscription. The store is listed once at start and again
    /// when the subscription lagged.
    async fn tick_with(self: &Arc<Self>, update: Option<AlertUpdate>) {
        use tokio::sync::broadcast::error::{RecvError, TryRecvError};
        if self.stopped.load(Ordering::SeqCst) {
            return;
        }
        let mut batch = Vec::new();
        let mut resync = !self.seeded.load(Ordering::SeqCst);
        match update {
            Some(Ok(alerts)) => batch.extend(alerts),
            Some(Err(RecvError::Lagged(_))) => resync = true,
            Some(Err(RecvError::Closed)) | None => {}
        }
        {
            let mut updates = self.updates.lock().await;
            for _ in 0..MAX_DRAIN_BATCHES {
                match updates.try_recv() {
                    Ok(alerts) => batch.extend(alerts),
                    Err(TryRecvError::Lagged(_)) => resync = true,
                    Err(TryRecvError::Empty | TryRecvError::Closed) => break,
                }
            }
        }
        if resync {
            batch.extend(self.alerts.list().await.unwrap_or_default());
            self.seeded.store(true, Ordering::SeqCst);
        }
        if !batch.is_empty() {
            self.dispatcher.process_received(batch.clone());
            for alert in batch {
                self.inhibitor.process_alert(alert);
            }
        }
        let due_now = (self.clock)();
        let groups = self.dispatcher.due_groups(due_now);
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
            // Go aggrGroup.run resets the group_interval timer immediately before
            // ag.flush inside the running task (after resync & task scheduling),
            // while in_flight prevents concurrent flushes of the same group.
            let task = tokio::spawn(async move {
                let flush_start = (worker.clock)();
                let deadline = tokio::time::Instant::now() + timeout;
                let _ = tokio::select! {
                    flushed = tokio::time::timeout_at(
                        deadline,
                        worker.dispatch_group(group, flush_start, deadline),
                    ) => flushed.unwrap_or(false),
                    _ = worker.cancelled() => return,
                };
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
        let metrics = self.notify_metrics();
        if let Some(m) = metrics {
            m.notifications_total
                .with_label_values(&[&integration.name])
                .inc();
        }
        let result = self
            .notify_attempts(integration, ctx, alerts, deadline, metrics)
            .await;
        if let (Err((_, reason)), Some(m)) = (&result, metrics) {
            m.notifications_failed_total
                .with_label_values(&[&integration.name, reason])
                .inc();
        }
        result.map_err(|(err, _)| err)
    }

    /// Go `RetryStage.exec`. The error carries Go's failure reason.
    async fn notify_attempts(
        &self,
        integration: &crate::notify::Integration,
        ctx: &crate::notify::NotifyContext,
        alerts: &[Alert],
        deadline: tokio::time::Instant,
        metrics: Option<&crate::tenant_metrics::NotifyMetrics>,
    ) -> std::result::Result<(), (String, &'static str)> {
        const DEADLINE_EXCEEDED: &str = "contextDeadlineExceeded";
        let mut backoff = ExponentialBackoff::new();
        let mut attempts = 0usize;
        let mut last_err: Option<(String, &'static str)> = None;
        let canceled = |attempts: usize, last_err: Option<(String, &'static str)>| {
            let (err, reason) =
                last_err.unwrap_or_else(|| ("context deadline exceeded".into(), DEADLINE_EXCEEDED));
            (
                format!(
                    "{}/{integration:?}: notify retry canceled after {attempts} attempts: {err}",
                    integration.receiver
                ),
                reason,
            )
        };
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(canceled(attempts, last_err));
            }
            let started = std::time::Instant::now();
            let attempt =
                tokio::time::timeout_at(deadline, integration.notify(ctx, alerts)).await;
            attempts += 1;
            if let Some(m) = metrics {
                m.notification_latency_seconds
                    .with_label_values(&[&integration.name])
                    .observe(started.elapsed().as_secs_f64());
                m.notification_requests_total
                    .with_label_values(&[&integration.name])
                    .inc();
                if !matches!(attempt, Ok(Ok(_))) {
                    m.notification_requests_failed_total
                        .with_label_values(&[&integration.name])
                        .inc();
                }
            }
            match attempt {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(err)) if !err.recoverable() => {
                    return Err((
                        format!(
                            "{}/{integration:?}: notify retry canceled due to unrecoverable error after {attempts} attempts: {err}",
                            integration.receiver
                        ),
                        failure_reason(&err.to_string()),
                    ));
                }
                Ok(Err(err)) => {
                    let err = err.to_string();
                    let reason = failure_reason(&err);
                    last_err = Some((err, reason));
                }
                Err(_) => return Err(canceled(attempts, last_err)),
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
        // Schedule next flush from flush start (Go ag.resetTimer before ag.flush),
        // regardless of whether delivery succeeds or fails.
        self.dispatcher.mark_notified(&group.storage_key, now);
        let snapshot = group.alerts.clone();
        let succeeded = self.flush_group(&group, now, deadline).await;
        if succeeded {
            let removed = self
                .dispatcher
                .acknowledge_delivered_snapshot(&group.storage_key, &snapshot, now);
            self.marker.delete(&removed);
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
        use crate::tenant_metrics::{
            SUPPRESSED_REASON_ACTIVE_TIME_INTERVAL, SUPPRESSED_REASON_INHIBITION,
            SUPPRESSED_REASON_MUTE_TIME_INTERVAL, SUPPRESSED_REASON_SILENCE,
        };
        let mut after_inhibit = Vec::with_capacity(group.alerts.len());
        let mut inhibited = 0usize;
        for alert in &group.alerts {
            let inh = self.inhibitor.inhibited_by(&alert.labels, now);
            let is_inhibited = !inh.is_empty();
            self.marker.set_inhibited(alert.fingerprint(), inh);
            if is_inhibited {
                inhibited += 1;
                continue;
            }
            after_inhibit.push(alert.clone());
        }
        let notify_metrics = self.notify_metrics();
        if let Some(m) = notify_metrics {
            m.suppressed(SUPPRESSED_REASON_INHIBITION, inhibited);
        }
        if after_inhibit.is_empty() {
            return true;
        }
        let active = route_intervals.active_time_intervals.is_empty()
            || self
                .intervener
                .mutes(&route_intervals.active_time_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false);
        if !active {
            self.dispatcher.set_group_muted(
                &group.storage_key,
                route_intervals.active_time_intervals.clone(),
            );
            if let Some(m) = notify_metrics {
                m.suppressed(SUPPRESSED_REASON_ACTIVE_TIME_INTERVAL, after_inhibit.len());
            }
            return true;
        }
        let muted_by = self
            .intervener
            .mutes(&route_intervals.mute_time_intervals, now)
            .map(|(_, names)| names)
            .unwrap_or_default();
        let muted = !muted_by.is_empty();
        self.dispatcher.set_group_muted(&group.storage_key, muted_by);
        if muted {
            if let Some(m) = notify_metrics {
                m.suppressed(SUPPRESSED_REASON_MUTE_TIME_INTERVAL, after_inhibit.len());
            }
            return true;
        }
        let mut notifications = Vec::with_capacity(after_inhibit.len());
        let mut silenced = 0usize;
        for alert in after_inhibit {
            let sil = self.silencer.mutes_at(&alert.labels, now);
            let is_silenced = !sil.is_empty();
            self.marker.set_silenced(alert.fingerprint(), sil);
            if is_silenced {
                silenced += 1;
                continue;
            }
            notifications.push(alert);
        }
        if let Some(m) = notify_metrics {
            m.suppressed(SUPPRESSED_REASON_SILENCE, silenced);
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
        let Some(integrations) = self.integrations.get(&route_receiver) else {
            return false;
        };
        if integrations.is_empty() {
            return true;
        }
        let wait = self.cluster_wait();
        let waited_for_peer = !wait.is_zero();
        if waited_for_peer {
            let pre_wait_entries: Vec<Option<crate::nflog::Entry>> = {
                let log = self.notification_log.read();
                integrations
                    .iter()
                    .map(|integration| {
                        let receiver = crate::nflog::Receiver {
                            group_name: route_receiver.clone(),
                            integration: integration.name.clone(),
                            idx: integration.index as u32,
                        };
                        log.query(&receiver, &group.group_key).ok()
                    })
                    .collect()
            };
            #[cfg(test)]
            let gated = self.wait_gate.as_ref().is_some();
            #[cfg(not(test))]
            let gated = false;
            if !gated {
                let wake = tokio::time::Instant::now() + wait;
                if wake >= deadline {
                    tokio::time::sleep_until(deadline).await;
                    return false;
                }
                tokio::time::sleep_until(wake).await;
            }
            #[cfg(test)]
            if let Some((entered, release)) = &self.wait_gate {
                entered.notify_one();
                release.notified().await;
            }
            let mut pending = Vec::new();
            for (integration, pre_wait_entry) in integrations.iter().zip(pre_wait_entries.iter()) {
                let receiver = crate::nflog::Receiver {
                    group_name: route_receiver.clone(),
                    integration: integration.name.clone(),
                    idx: integration.index as u32,
                };
                // Reconcile live alert state & version against the exact nflog snapshot
                // used by this integration, retrying if a local update raced with the
                // nflog read (prevents a resolution between live check and nflog query
                // from emitting a phantom firing notification).
                let (prev_entry, reconcile_now, live_states) = {
                    let mut attempt = 0u8;
                    loop {
                        let before_vers: Vec<Option<u64>> = notifications
                            .iter()
                            .map(|a| {
                                if a.resolved_at(now) {
                                    None
                                } else {
                                    self.dispatcher
                                        .current_group_alert_with_version(
                                            &group.storage_key,
                                            a.fingerprint(),
                                        )
                                        .map(|(_, v)| v)
                                }
                            })
                            .collect();
                        let entry = self
                            .notification_log
                            .read()
                            .query(&receiver, &group.group_key)
                            .ok();
                        let reconcile_now = (self.clock)();
                        let after: Vec<Option<(Alert, u64)>> = notifications
                            .iter()
                            .map(|a| {
                                if a.resolved_at(now) {
                                    None
                                } else {
                                    self.dispatcher.current_group_alert_with_version(
                                        &group.storage_key,
                                        a.fingerprint(),
                                    )
                                }
                            })
                            .collect();
                        let after_vers: Vec<Option<u64>> =
                            after.iter().map(|s| s.as_ref().map(|(_, v)| *v)).collect();
                        if before_vers == after_vers || attempt >= 4 {
                            break (entry, reconcile_now, after);
                        }
                        attempt += 1;
                    }
                };
                let mut int_notifications = Vec::with_capacity(notifications.len());
                for (a, live_state) in notifications.iter().zip(live_states) {
                    if a.resolved_at(now) {
                        int_notifications.push(a.clone());
                        continue;
                    }
                    let fp = a.fingerprint();
                    let snap_ver = group.alert_versions.get(&fp).copied().unwrap_or(0);
                    let locally_resolved_at: Option<DateTime<Utc>> = match live_state {
                        None => Some(now.max(a.starts_at)),
                        Some((live, live_ver)) if live_ver != snap_ver => {
                            if live.resolved_at(reconcile_now) {
                                Some(live.ends_at.max(a.starts_at))
                            } else {
                                let inh = self.inhibitor.inhibited_by(&live.labels, reconcile_now);
                                let is_inhibited = !inh.is_empty();
                                self.marker.set_inhibited(fp, inh);
                                if is_inhibited {
                                    continue;
                                }
                                let sil = self.silencer.mutes_at(&live.labels, reconcile_now);
                                let is_silenced = !sil.is_empty();
                                self.marker.set_silenced(fp, sil);
                                if is_silenced {
                                    continue;
                                }
                                int_notifications.push(live);
                                continue;
                            }
                        }
                        Some((live, _)) => {
                            if live.resolved_at(reconcile_now) {
                                Some(live.ends_at.max(a.starts_at))
                            } else {
                                None
                            }
                        }
                    };
                    if let Some(resolved_at) = locally_resolved_at {
                        let h = crate::notify::hash_alert(a);
                        // Require incident-specific evidence before discarding the backup
                        // firing: either peer logged firing, or a NEW resolved entry
                        // arrived during WaitStage with timestamp >= this incident's
                        // resolution time (excluding late gossip or slow overlapping
                        // delivery of a prior incident's resolution).
                        let peer_delivered = prev_entry.as_ref().is_some_and(|e| {
                            if e.firing_alerts.contains(&h) {
                                return true;
                            }
                            if !e.resolved_alerts.contains(&h) {
                                return false;
                            }
                            let changed_during_wait = pre_wait_entry.as_ref() != Some(e);
                            let logged_at_or_after_resolution = e
                                .timestamp
                                .as_ref()
                                .and_then(|t| {
                                    Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single()
                                })
                                .is_some_and(|ts| ts >= resolved_at);
                            changed_during_wait && logged_at_or_after_resolution
                        });
                        if peer_delivered {
                            continue;
                        }
                    }
                    int_notifications.push(a.clone());
                }
                if int_notifications.is_empty() {
                    continue;
                }
                let (int_firing, int_resolved) =
                    crate::notify::resolved_alerts(&int_notifications, now);
                let Some(reason) = notification_reason_from_entry(
                    prev_entry.as_ref(),
                    integration.send_resolved,
                    &int_firing,
                    &int_resolved,
                    route.opts.repeat_interval,
                    now,
                ) else {
                    continue;
                };
                if !integration.send_resolved && int_firing.is_empty() {
                    if let Some(m) = notify_metrics {
                        m.notifications_total
                            .with_label_values(&[&integration.name])
                            .inc();
                    }
                    let logged_at = (self.clock)();
                    let _ = self.notification_log.read().log_at(
                        receiver,
                        group.group_key.clone(),
                        int_firing,
                        int_resolved,
                        None,
                        route.opts.repeat_interval.saturating_mul(2),
                        logged_at,
                    );
                    continue;
                }
                pending.push((
                    integration,
                    receiver,
                    reason,
                    int_notifications,
                    int_firing,
                    int_resolved,
                ));
            }
            if pending.is_empty() {
                return true;
            }
            let ctx = &ctx;
            let group_key = &group.group_key;
            let repeat_interval = route.opts.repeat_interval;
            let results = futures::future::join_all(pending.into_iter().map(
                |(integration, receiver, reason, int_notifications, int_firing, int_resolved)| async move {
                    let mut ctx = ctx.clone();
                    ctx.notification_reason = reason.into();
                    let ctx = &ctx;
                    let deliveries = if integration.send_resolved {
                        int_notifications
                    } else {
                        int_notifications
                            .into_iter()
                            .filter(|a| !a.resolved_at(now))
                            .collect::<Vec<_>>()
                    };
                    let result = self
                        .notify_with_retry(integration, ctx, &deliveries, deadline)
                        .await;
                    if result.is_ok() {
                        let logged_at = (self.clock)();
                        let _ = self.notification_log.read().log_at(
                            receiver,
                            group_key.clone(),
                            int_firing,
                            int_resolved,
                            None,
                            repeat_interval.saturating_mul(2),
                            logged_at,
                        );
                    }
                    result
                },
            ))
            .await;
            return results.iter().all(|r| r.is_ok());
        }
        let (firing, resolved) = crate::notify::resolved_alerts(&notifications, now);
        let mut pending = Vec::new();
        for integration in integrations.iter() {
            let receiver = crate::nflog::Receiver {
                group_name: route_receiver.clone(),
                integration: integration.name.clone(),
                idx: integration.index as u32,
            };
            let Some(reason) = notification_reason(
                &self.notification_log.read(),
                &receiver,
                &group.group_key,
                integration.send_resolved,
                &firing,
                &resolved,
                route.opts.repeat_interval,
                now,
            ) else {
                continue;
            };
            if !integration.send_resolved && firing.is_empty() {
                if let Some(m) = notify_metrics {
                    m.notifications_total
                        .with_label_values(&[&integration.name])
                        .inc();
                }
                let logged_at = (self.clock)();
                let _ = self.notification_log.read().log_at(
                    receiver,
                    group.group_key.clone(),
                    firing.clone(),
                    resolved.clone(),
                    None,
                    route.opts.repeat_interval.saturating_mul(2),
                    logged_at,
                );
                continue;
            }
            pending.push((integration, receiver, reason));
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
            |(integration, receiver, reason)| async move {
                let mut ctx = ctx.clone();
                ctx.notification_reason = reason.into();
                let ctx = &ctx;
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
                    let logged_at = (self.clock)();
                    let _ = self.notification_log.read().log_at(
                        receiver,
                        group_key.clone(),
                        firing.clone(),
                        resolved.clone(),
                        None,
                        repeat_interval.saturating_mul(2),
                        logged_at,
                    );
                }
                result
            },
        ))
        .await;
        results.iter().all(|r| r.is_ok())
    }
}

/// Go `GetFailureReasonFromStatusCode` applied to the HTTP status a
/// notifier reported (`status <code> ...`); anything else is "other".
fn failure_reason(err: &str) -> &'static str {
    let code = err
        .split("status ")
        .nth(1)
        .and_then(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .and_then(|digits| digits.parse::<u16>().ok());
    match code {
        Some(401 | 403) => "authError",
        Some(429) => "rateLimited",
        Some(c) if c / 100 == 4 => "clientError",
        Some(c) if c / 100 == 5 => "serverError",
        _ => "other",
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
    type InstantClock = Arc<dyn Fn() -> Instant + Send + Sync>;
    type WallClock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;
    #[allow(clippy::type_complexity)]
    fn controlled_clocks() -> (
        Arc<parking_lot::Mutex<Instant>>,
        Arc<parking_lot::Mutex<DateTime<Utc>>>,
        InstantClock,
        WallClock,
    ) {
        let monotonic = Arc::new(parking_lot::Mutex::new(Instant::now()));
        let wall = Arc::new(parking_lot::Mutex::new(Utc::now()));
        let mono_fn = {
            let monotonic = Arc::clone(&monotonic);
            Arc::new(move || *monotonic.lock()) as Arc<dyn Fn() -> Instant + Send + Sync>
        };
        let wall_fn = {
            let wall = Arc::clone(&wall);
            Arc::new(move || *wall.lock()) as Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>
        };
        (monotonic, wall, mono_fn, wall_fn)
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

    #[tokio::test]
    async fn active_and_mute_time_intervals_mark_group_muted_and_increment_metrics() {
        use crate::api::v2::engine::AlertmanagerEngine;
        use crate::api::v2::{AlertQuery, Engine};
        use crate::tenant_metrics::{
            TenantMetrics, SUPPRESSED_REASON_ACTIVE_TIME_INTERVAL,
            SUPPRESSED_REASON_MUTE_TIME_INTERVAL,
        };
        use crate::timeinterval::{Intervener, TimeInterval};

        let business: TimeInterval = serde_yaml::from_str(
            "times:\n- start_time: '09:00'\n  end_time: '17:00'\nweekdays: [tuesday]",
        )
        .unwrap();
        let always_mute: TimeInterval =
            serde_yaml::from_str("weekdays: ['sunday:saturday']").unwrap();
        let intervals = std::collections::HashMap::from([
            ("business".into(), vec![business]),
            ("always_mute".into(), vec![always_mute]),
        ]);

        let mut root = fast_root("r");
        root.group_by = vec!["alertname".into()];
        let mut active_child = fast_root("r");
        active_child.matchers = Matchers(vec![
            LabelMatcher::new(MatchType::Equal, "kind", "inactive").unwrap()
        ]);
        active_child.active_time_intervals = vec!["business".into()];
        let mut mute_child = fast_root("r");
        mute_child.matchers = Matchers(vec![
            LabelMatcher::new(MatchType::Equal, "kind", "muted").unwrap()
        ]);
        mute_child.mute_time_intervals = vec!["always_mute".into()];
        root.routes = vec![active_child, mute_child];

        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let mut a_inactive = alert("InactiveWindowAlert");
        a_inactive.labels.insert("kind".into(), "inactive".into());
        let mut a_muted = alert("MutedAlert");
        a_muted.labels.insert("kind".into(), "muted".into());
        alerts
            .put(vec![a_inactive.clone(), a_muted.clone()])
            .await
            .unwrap();

        let (notifier, calls) = scripted(0, None);
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("webhook", 0, "r", true, notifier)],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let intervener = Intervener::new(intervals);
        let dispatcher = Arc::new(Dispatcher::new(Route::new(&root), intervener.clone()));
        let metrics = Arc::new(TenantMetrics::new());
        let marker = Arc::new(crate::inhibit::Marker::new());
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&dispatcher),
                alerts.clone(),
                integrations,
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::clone(&marker),
                Arc::new(crate::silence::Silencer::new(Arc::clone(&silences))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                intervener,
                nflog,
            )
            .with_metrics(Arc::clone(&metrics)),
        );

        dispatcher.process(vec![a_inactive.clone(), a_muted.clone()]);
        let outside = Utc.with_ymd_and_hms(2024, 1, 2, 8, 0, 0).unwrap();
        let due = dispatcher.due_groups(outside);
        assert_eq!(due.len(), 2, "muted/inactive groups must enter flush pipeline");

        let deadline = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        for g in due {
            assert!(worker.dispatch_group(g, outside, deadline).await);
        }
        assert!(calls.lock().is_empty(), "muted/inactive groups must not notify");

        assert_eq!(
            metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[SUPPRESSED_REASON_ACTIVE_TIME_INTERVAL])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[SUPPRESSED_REASON_MUTE_TIME_INTERVAL])
                .get(),
            1
        );
        let (active_cnt, _suppressed_cnt, unprocessed_cnt) = dispatcher.alert_states(&marker);
        assert_eq!(unprocessed_cnt, 0);
        assert_eq!(active_cnt, 2);

        let cfg = crate::config::Config::load("route:\n  receiver: r\nreceivers:\n- name: r\n")
            .unwrap();
        let engine = AlertmanagerEngine::new(
            alerts,
            silences,
            Arc::clone(&dispatcher),
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        let all_groups = engine
            .alert_groups(AlertQuery::from_groups_query(None))
            .await
            .unwrap();
        assert_eq!(all_groups.len(), 2);
        for g in &all_groups {
            assert_eq!(g.alerts.len(), 1);
            assert_eq!(g.alerts[0].status.state, "suppressed");
            let name = g.alerts[0].labels.get("alertname").unwrap().as_str();
            if name == "InactiveWindowAlert" {
                assert_eq!(g.alerts[0].status.muted_by, vec!["business"]);
            } else {
                assert_eq!(g.alerts[0].status.muted_by, vec!["always_mute"]);
            }
        }
        let unmuted_groups = engine
            .alert_groups(AlertQuery::from_groups_query(Some("muted=false")))
            .await
            .unwrap();
        assert!(unmuted_groups.is_empty(), "?muted=false must exclude muted groups");

        let inside = Utc.with_ymd_and_hms(2024, 1, 2, 12, 0, 0).unwrap();
        let due_inside = dispatcher.due_groups(inside);
        for g in due_inside {
            assert!(worker.dispatch_group(g, inside, deadline).await);
        }
        assert_eq!(calls.lock().len(), 1, "active interval must deliver once");

        // Requery status, mutedBy, and ?muted=false after reopening (F39).
        let reopened_all = engine
            .alert_groups(AlertQuery::from_groups_query(None))
            .await
            .unwrap();
        let active_group = reopened_all
            .iter()
            .find(|g| g.alerts[0].labels.get("alertname").map(String::as_str) == Some("InactiveWindowAlert"))
            .expect("reopened group present");
        assert_eq!(active_group.alerts[0].status.state, "active");
        assert!(active_group.alerts[0].status.muted_by.is_empty());
        let reopened_unmuted = engine
            .alert_groups(AlertQuery::from_groups_query(Some("muted=false")))
            .await
            .unwrap();
        assert_eq!(reopened_unmuted.len(), 1);
        assert_eq!(
            reopened_unmuted[0].alerts[0].labels.get("alertname").map(String::as_str),
            Some("InactiveWindowAlert")
        );

        // Verify stage precedence with overlapping inhibition, mute interval, and silence (F39):
        // inhibition runs before mute intervals, which run before silence.
        let mut inh_root = fast_root("r");
        inh_root.group_by = vec!["alertname".into()];
        inh_root.mute_time_intervals = vec!["always_mute".into()];
        let inh_intervals = std::collections::HashMap::from([(
            "always_mute".to_string(),
            vec![crate::timeinterval::TimeInterval::default()],
        )]);
        let inh_silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let t0 = Utc::now() + chrono::Duration::seconds(1);
        let mut sil = crate::silence::Silence {
            starts_at: Some(prost_types::Timestamp {
                seconds: (t0 - chrono::Duration::hours(1)).timestamp(),
                nanos: 0,
            }),
            ends_at: Some(prost_types::Timestamp {
                seconds: (t0 + chrono::Duration::hours(1)).timestamp(),
                nanos: 0,
            }),
            created_by: "ops".into(),
            comment: "silence overlap".into(),
            matcher_sets: vec![crate::silence::MatcherSet {
                matchers: vec![crate::silence::Matcher {
                    r#type: crate::silence::MatcherType::Equal as i32,
                    name: "alertname".into(),
                    pattern: "Target".into(),
                }],
            }],
            ..Default::default()
        };
        let _ = inh_silences.set_at(std::mem::take(&mut sil), t0).unwrap();
        let inh_rule = crate::config::InhibitRule {
            source_matchers: crate::config::Matchers(vec![crate::config::LabelMatcher::new(
                crate::config::MatchType::Equal,
                "alertname",
                "Source",
            )
            .unwrap()]),
            target_matchers: crate::config::Matchers(vec![crate::config::LabelMatcher::new(
                crate::config::MatchType::Equal,
                "alertname",
                "Target",
            )
            .unwrap()]),
            equal: vec!["env".into()],
            ..Default::default()
        };
        let inhibitor = Arc::new(crate::inhibit::Inhibitor::new(&[inh_rule]));
        let src_alert = Alert {
            labels: l(&[("alertname", "Source"), ("env", "prod")]),
            starts_at: t0 - chrono::Duration::minutes(5),
            ends_at: t0 + chrono::Duration::hours(1),
            ..Default::default()
        };
        let tgt_alert = Alert {
            labels: l(&[("alertname", "Target"), ("env", "prod")]),
            starts_at: t0 - chrono::Duration::minutes(5),
            ends_at: t0 + chrono::Duration::hours(1),
            ..Default::default()
        };
        inhibitor.process_alert(src_alert);
        let inh_alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        inh_alerts.put(vec![tgt_alert.clone()]).await.unwrap();
        let inh_intervener = Intervener::new(inh_intervals);
        let inh_disp = Arc::new(Dispatcher::new(Route::new(&inh_root), inh_intervener.clone()));
        let inh_marker = Arc::new(crate::inhibit::Marker::new());
        let inh_metrics = Arc::new(TenantMetrics::new());
        let (inh_notifier, inh_calls) = scripted(0, None);
        let inh_worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&inh_disp),
                inh_alerts,
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new("webhook", 0, "r", true, inh_notifier)],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::clone(&inh_marker),
                Arc::new(crate::silence::Silencer::new(inh_silences)),
                inhibitor,
                inh_intervener,
                Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
                    Duration::from_secs(3600),
                ))),
            )
            .with_metrics(Arc::clone(&inh_metrics)),
        );
        inh_disp.process(vec![tgt_alert.clone()]);
        let g = inh_disp.due_groups(t0).remove(0);
        assert!(inh_worker.dispatch_group(g, t0, deadline).await);
        assert!(inh_calls.lock().is_empty());
        // Inhibition ran first: inhibited metric incremented, mute/silence metrics remain 0.
        assert_eq!(
            inh_metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[crate::tenant_metrics::SUPPRESSED_REASON_INHIBITION])
                .get(),
            1
        );
        assert_eq!(
            inh_metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[SUPPRESSED_REASON_MUTE_TIME_INTERVAL])
                .get(),
            0
        );
        assert_eq!(
            inh_metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[crate::tenant_metrics::SUPPRESSED_REASON_SILENCE])
                .get(),
            0
        );
        assert!(!inh_marker.inhibited(tgt_alert.fingerprint()).is_empty());

        // F44: remove the inhibiting source while BOTH mute interval and silence remain active;
        // mute time interval MUST run before silence (mute increments to 1, silence stays 0,
        // and alert is not marked silenced).
        let src_resolved = Alert {
            labels: l(&[("alertname", "Source"), ("env", "prod")]),
            starts_at: t0 - chrono::Duration::minutes(5),
            ends_at: t0 - chrono::Duration::seconds(1),
            ..Default::default()
        };
        inh_worker.inhibitor.process_alert(src_resolved);
        let g2 = inh_disp.due_groups(t0 + chrono::Duration::seconds(10)).remove(0);
        assert!(inh_worker.dispatch_group(g2, t0 + chrono::Duration::seconds(10), deadline).await);
        assert!(inh_calls.lock().is_empty());
        assert_eq!(
            inh_metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[SUPPRESSED_REASON_MUTE_TIME_INTERVAL])
                .get(),
            1
        );
        assert_eq!(
            inh_metrics
                .notify
                .notifications_suppressed_total
                .with_label_values(&[crate::tenant_metrics::SUPPRESSED_REASON_SILENCE])
                .get(),
            0
        );
        assert!(inh_marker.silenced(tgt_alert.fingerprint()).is_empty());
    }

    #[test]
    fn group_alerts_sort_matches_go_alert_slice_order_before_truncation() {
        let mut root = fast_root("r");
        root.group_by = vec!["grp".into()];
        let dispatcher = Dispatcher::new(Route::new(&root), Default::default());
        let mk = |pairs: &[(&str, &str)]| Alert {
            labels: l(pairs),
            starts_at: Utc::now(),
            ends_at: Utc::now() + chrono::Duration::hours(1),
            ..Default::default()
        };
        dispatcher.process(vec![
            mk(&[("grp", "g"), ("alertname", "Trunc3")]),
            mk(&[("grp", "g"), ("alertname", "Trunc1")]),
            mk(&[("grp", "g"), ("alertname", "Trunc2")]),
        ]);
        let groups = dispatcher.groups();
        assert_eq!(groups.len(), 1);
        let names: Vec<&str> = groups[0]
            .alerts
            .iter()
            .map(|a| a.labels.get("alertname").unwrap().as_str())
            .collect();
        assert_eq!(names, vec!["Trunc1", "Trunc2", "Trunc3"]);

        let dispatcher2 = Dispatcher::new(Route::new(&root), Default::default());
        dispatcher2.process(vec![
            mk(&[("grp", "g"), ("alertname", "NoJob")]),
            mk(&[("grp", "g"), ("alertname", "Z"), ("job", "a"), ("instance", "2")]),
            mk(&[("grp", "g"), ("alertname", "A"), ("job", "a"), ("instance", "1")]),
            mk(&[("grp", "g"), ("alertname", "B"), ("job", "b")]),
        ]);
        let groups2 = dispatcher2.groups();
        let names2: Vec<&str> = groups2[0]
            .alerts
            .iter()
            .map(|a| a.labels.get("alertname").unwrap().as_str())
            .collect();
        assert_eq!(names2, vec!["A", "Z", "B", "NoJob"]);

        // Tied job/instance: Go LabelSet.Before sorts shorter label set first, then missing key < present key (F40).
        let dispatcher3 = Dispatcher::new(Route::new(&root), Default::default());
        dispatcher3.process(vec![
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("a", "1"), ("alertname", "Extra")]),
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("b", "1"), ("alertname", "KeyB")]),
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("alertname", "Short")]),
        ]);
        let groups3 = dispatcher3.groups();
        let names3: Vec<&str> = groups3[0]
            .alerts
            .iter()
            .map(|a| a.labels.get("alertname").unwrap().as_str())
            .collect();
        // Shorter set ("Short", 4 labels) comes before 5-label sets; between "Extra" (has "a")
        // and "KeyB" (missing "a", has "b"), missing "a" < present "a" so "KeyB" precedes "Extra".
        assert_eq!(names3, vec!["Short", "KeyB", "Extra"]);
    }

    #[tokio::test]
    async fn webhook_max_alerts_truncates_in_go_alert_slice_order() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<serde_json::Value>();
        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // F45/F46/F72: read complete HTTP headers and full declared Content-Length body.
            let mut data = Vec::new();
            let mut tmp = [0u8; 4096];
            let header_end = loop {
                let n = sock.read(&mut tmp).await.unwrap();
                assert!(n > 0, "EOF before end of HTTP headers");
                data.extend_from_slice(&tmp[..n]);
                if let Some(pos) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
            };
            let header_str = std::str::from_utf8(&data[..header_end]).unwrap();
            let content_len: usize = header_str
                .lines()
                .filter_map(|l| l.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, v)| v.trim().parse().ok())
                .unwrap_or(0);
            while data.len() < header_end + content_len {
                let n = sock.read(&mut tmp).await.unwrap();
                assert!(n > 0, "EOF before full Content-Length body");
                data.extend_from_slice(&tmp[..n]);
            }
            let body = &data[header_end..header_end + content_len];
            let _ = tx.send(serde_json::from_slice(body).unwrap());
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        });

        let mut root = fast_root("wh");
        root.group_by = vec!["grp".into()];
        let dispatcher = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));
        let now = Utc::now();
        let mk = |pairs: &[(&str, &str)]| Alert {
            labels: l(pairs),
            starts_at: now - chrono::Duration::minutes(1),
            ends_at: now + chrono::Duration::hours(1),
            ..Default::default()
        };
        let batch = vec![
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("a", "1"), ("alertname", "Extra")]),
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("b", "1"), ("alertname", "KeyB")]),
            mk(&[("grp", "g"), ("job", "j"), ("instance", "i"), ("alertname", "Short")]),
        ];
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        alerts.put(batch.clone()).await.unwrap();
        dispatcher.process(batch);
        let wh_cfg = crate::config::WebhookConfig {
            url: crate::config::SecretTemplateUrl(format!("http://{addr}/hook")),
            max_alerts: 2,
            ..Default::default()
        };
        let wh = Arc::new(crate::notify::Webhook::new(wh_cfg));
        let worker = Arc::new(DispatchWorker::new(
            Arc::clone(&dispatcher),
            alerts,
            BTreeMap::from([(
                "wh".to_string(),
                vec![crate::notify::Integration::new("webhook", 0, "wh", true, wh)],
            )]),
            crate::template::Template::new("test").unwrap(),
            "http://localhost:9093".into(),
            Arc::new(crate::inhibit::Marker::new()),
            Arc::new(crate::silence::Silencer::new(Arc::new(
                crate::silence::Silences::new(Duration::from_secs(3600)),
            ))),
            Arc::new(crate::inhibit::Inhibitor::new(&[])),
            Default::default(),
            Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
                Duration::from_secs(3600),
            ))),
        ));
        let g = dispatcher.due_groups(now).remove(0);
        let deadline = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        assert!(worker.dispatch_group(g, now, deadline).await);
        let body = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("webhook mock timed out waiting for request")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), srv)
            .await
            .expect("webhook server task timed out")
            .unwrap();
        assert_eq!(body["truncatedAlerts"], 1);
        let retained: Vec<&str> = body["alerts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["labels"]["alertname"].as_str().unwrap())
            .collect();
        assert_eq!(retained, vec!["Short", "KeyB"]);
    }

    #[tokio::test]
    async fn two_replica_ha_dedup_reconciles_stale_firing_and_preserves_refires_and_resolutions() {
        struct FixedPeer {
            pos: usize,
        }
        impl ClusterPeer for FixedPeer {
            fn position(&self) -> usize {
                self.pos
            }
            fn ready(&self) -> bool {
                true
            }
        }
        type RecordedEvents = Arc<parking_lot::Mutex<Vec<(usize, String, Vec<String>)>>>;
        struct RecordingNotifier {
            events: RecordedEvents,
            replica: usize,
        }
        #[async_trait::async_trait]
        impl crate::notify::Notifier for RecordingNotifier {
            async fn notify(
                &self,
                ctx: &crate::notify::NotifyContext,
                alerts: &[Alert],
            ) -> crate::notify::Result<bool> {
                let status = if alerts.iter().any(|a| !a.resolved_at(ctx.now)) {
                    "firing"
                } else {
                    "resolved"
                };
                let names: Vec<String> = alerts
                    .iter()
                    .map(|a| a.labels.get("alertname").cloned().unwrap_or_default())
                    .collect();
                self.events.lock().push((self.replica, status.into(), names));
                Ok(false)
            }
        }

        let base_time = Utc::now() + chrono::Duration::seconds(1);
        let clock_val = Arc::new(parking_lot::Mutex::new(base_time));
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = {
            let c = Arc::clone(&clock_val);
            Arc::new(move || *c.lock())
        };

        let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let nflog0 = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let nflog1 = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        {
            let nflog1_cb = Arc::clone(&nflog1);
            nflog0.read().set_broadcast(Arc::new(move |bytes| {
                let _ = nflog1_cb.read().merge(bytes);
            }));
        }

        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["grp".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::from_secs(60));
        root.repeat_interval = Some(Duration::from_secs(3600));

        let peer_timeout = Duration::from_secs(5);
        let alerts0 = Arc::new(crate::provider::mem::MemAlerts::new());
        let alerts1 = Arc::new(crate::provider::mem::MemAlerts::new());
        let disp0 = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));
        let disp1 = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));

        let wait_entered = Arc::new(tokio::sync::Notify::new());
        let wait_release = Arc::new(tokio::sync::Notify::new());

        let worker0 = Arc::new(
            DispatchWorker::new(
                Arc::clone(&disp0),
                alerts0.clone(),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new(
                        "webhook",
                        0,
                        "r",
                        true,
                        Arc::new(RecordingNotifier {
                            events: Arc::clone(&events),
                            replica: 0,
                        }),
                    )],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog0),
            )
            .with_peer(Arc::new(FixedPeer { pos: 0 }), peer_timeout)
            .with_clock(Arc::clone(&clock)),
        );
        let worker1 = Arc::new(
            DispatchWorker::new(
                Arc::clone(&disp1),
                alerts1.clone(),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new(
                        "webhook",
                        0,
                        "r",
                        true,
                        Arc::new(RecordingNotifier {
                            events: Arc::clone(&events),
                            replica: 1,
                        }),
                    )],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog1),
            )
            .with_peer(Arc::new(FixedPeer { pos: 1 }), peer_timeout)
            .with_clock(Arc::clone(&clock))
            .with_wait_gate(Arc::clone(&wait_entered), Arc::clone(&wait_release)),
        );

        let recv_key = crate::nflog::Receiver {
            group_name: "r".into(),
            integration: "webhook".into(),
            idx: 0,
        };
        let mk_alert = |name: &str, starts: DateTime<Utc>, ends: DateTime<Utc>, upd: DateTime<Utc>| Alert {
            labels: l(&[("grp", "g1"), ("alertname", name)]),
            starts_at: starts,
            ends_at: ends,
            updated_at: upd,
            ..Default::default()
        };

        // 1. Deterministic stale-firing suppression at the wait/dedup boundary (F18/F41):
        let a_firing = mk_alert("A", base_time, base_time + chrono::Duration::hours(1), base_time);
        disp0.process(vec![a_firing.clone()]);
        disp1.process(vec![a_firing.clone()]);
        let g0 = disp0.groups().remove(0);
        let group_key = g0.group_key.clone();
        let deadline = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        assert!(worker0.dispatch_group(g0, base_time, deadline).await);
        assert_eq!(*events.lock(), vec![(0, "firing".into(), vec!["A".into()])]);

        // F47: race gate arrival against task exit with a bounded timeout so an early
        // exit or panic fails immediately instead of hanging.
        async fn await_gate(
            entered: &tokio::sync::Notify,
            task: &mut tokio::task::JoinHandle<bool>,
        ) {
            tokio::select! {
                _ = entered.notified() => {}
                res = &mut *task => {
                    panic!("worker exited before reaching WaitStage gate: {res:?}");
                }
                _ = tokio::time::sleep(Duration::from_secs(5)) => {
                    panic!("timed out waiting for WaitStage gate");
                }
            }
        }

        // Start replica 1 flush with pre-resolution firing snapshot and pause at WaitStage.
        let stale_group = disp1.groups().remove(0);
        let d1 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut pos1_flush = {
            let w1 = Arc::clone(&worker1);
            tokio::spawn(async move { w1.dispatch_group(stale_group, base_time, d1).await })
        };
        await_gate(&wait_entered, &mut pos1_flush).await;

        // F9: While replica 1 is paused in WaitStage, resolve A locally with an EQUAL
        // updated_at timestamp (clock tie / step-back), while replica 0 delivers & gossips
        // the resolution. Version-based reconciliation must still suppress stale firing A.
        let t_resolve = base_time + chrono::Duration::seconds(10);
        *clock_val.lock() = t_resolve;
        let a_resolved = mk_alert(
            "A",
            base_time,
            t_resolve - chrono::Duration::seconds(1),
            base_time, // equal updated_at (F9)
        );
        disp0.process(vec![a_resolved.clone()]);
        disp1.process(vec![a_resolved]);
        let g0_res = disp0.groups().remove(0);
        assert!(worker0.dispatch_group(g0_res, t_resolve, d1).await);
        // Assert replica 1's nflog ALREADY contains the resolved entry BEFORE releasing it!
        let merged_entry = nflog1.read().query(&recv_key, &group_key).unwrap();
        assert!(merged_entry.firing_alerts.is_empty());
        assert_eq!(merged_entry.resolved_alerts.len(), 1);

        wait_release.notify_one();
        assert!(pos1_flush.await.unwrap());
        assert_eq!(
            *events.lock(),
            vec![
                (0, "firing".into(), vec!["A".into()]),
                (0, "resolved".into(), vec!["A".into()]),
            ],
            "replica 1 must suppress stale pre-resolution firing once A resolved locally (even with tied updated_at)"
        );

        // 2. Genuine re-fire MUST NOT be suppressed even if primary logged resolution with a future clock:
        let t_refire = t_resolve + chrono::Duration::seconds(5);
        let peer_future_ts = t_refire + chrono::Duration::seconds(30);
        let a_hash = crate::notify::hash_alert(&a_firing);
        nflog1
            .read()
            .log_at(
                recv_key.clone(),
                group_key.clone(),
                vec![],
                vec![a_hash],
                None,
                Duration::from_secs(3600),
                peer_future_ts,
            )
            .unwrap();
        *clock_val.lock() = t_refire;
        let a_refire = mk_alert(
            "A",
            t_refire,
            t_refire + chrono::Duration::hours(1),
            t_refire,
        );
        disp1.process(vec![a_refire]);
        let g1_refire = disp1.groups().remove(0);
        let d2 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut refire_task = {
            let w1 = Arc::clone(&worker1);
            tokio::spawn(async move { w1.dispatch_group(g1_refire, t_refire, d2).await })
        };
        await_gate(&wait_entered, &mut refire_task).await;
        wait_release.notify_one();
        assert!(refire_task.await.unwrap());
        assert_eq!(
            events.lock().last().cloned(),
            Some((1, "firing".into(), vec!["A".into()])),
            "genuine re-fire must be delivered despite peer resolution timestamp ahead of local clock"
        );

        // 3. Mixed batch: stale firing A + undelivered resolved B when primary logged {firing: B, resolved: A}.
        let t_mix = peer_future_ts + chrono::Duration::seconds(20);
        *clock_val.lock() = t_mix;
        let a_fire2 = mk_alert("A", t_mix, t_mix + chrono::Duration::hours(1), t_mix);
        let b_res = mk_alert(
            "B",
            t_mix - chrono::Duration::minutes(5),
            t_mix - chrono::Duration::seconds(1),
            t_mix,
        );
        let b_hash = crate::notify::hash_alert(&b_res);
        disp1.process(vec![a_fire2.clone(), b_res.clone()]);
        let mix_group = disp1.groups().remove(0);
        let mix_key = mix_group.group_key.clone();
        let d3 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut mix_task = {
            let w1 = Arc::clone(&worker1);
            tokio::spawn(async move { w1.dispatch_group(mix_group, t_mix, d3).await })
        };
        await_gate(&wait_entered, &mut mix_task).await;

        let t_mix_res = t_mix + chrono::Duration::seconds(5);
        *clock_val.lock() = t_mix_res;
        let a_res2 = mk_alert(
            "A",
            t_mix,
            t_mix_res - chrono::Duration::seconds(1),
            t_mix_res,
        );
        disp1.process(vec![a_res2]);
        // Peer logged {firing: B, resolved: A} at t_mix_res.
        nflog1
            .read()
            .log_at(
                recv_key.clone(),
                mix_key.clone(),
                vec![b_hash],
                vec![a_hash],
                None,
                Duration::from_secs(3600),
                t_mix_res,
            )
            .unwrap();
        assert_eq!(
            nflog1.read().query(&recv_key, &mix_key).unwrap().firing_alerts,
            vec![b_hash]
        );
        wait_release.notify_one();
        assert!(mix_task.await.unwrap());
        assert_eq!(
            events.lock().last().cloned(),
            Some((1, "resolved".into(), vec!["B".into()])),
            "undelivered resolution for B must be delivered when A became stale"
        );

        // Part B: stale firing A (primary delivered & resolved A) + genuinely new firing C -> delivers ONLY C.
        let t_mix2 = t_mix_res + chrono::Duration::seconds(20);
        *clock_val.lock() = t_mix2;
        let a_fire3 = mk_alert("A", t_mix2, t_mix2 + chrono::Duration::hours(1), t_mix2);
        let c_fire = mk_alert("C", t_mix2, t_mix2 + chrono::Duration::hours(1), t_mix2);
        disp1.process(vec![a_fire3, c_fire]);
        let mix2_group = disp1.groups().remove(0);
        let d4 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut mix2_task = {
            let w1 = Arc::clone(&worker1);
            tokio::spawn(async move { w1.dispatch_group(mix2_group, t_mix2, d4).await })
        };
        await_gate(&wait_entered, &mut mix2_task).await;
        let t_mix2_res = t_mix2 + chrono::Duration::seconds(5);
        *clock_val.lock() = t_mix2_res;
        let a_res3 = mk_alert(
            "A",
            t_mix2,
            t_mix2_res - chrono::Duration::seconds(1),
            t_mix2_res,
        );
        disp1.process(vec![a_res3]);
        // Primary logged A's resolution for this integration.
        nflog1
            .read()
            .log_at(
                recv_key.clone(),
                mix_key.clone(),
                vec![],
                vec![a_hash],
                None,
                Duration::from_secs(3600),
                t_mix2_res,
            )
            .unwrap();
        wait_release.notify_one();
        assert!(mix2_task.await.unwrap());
        assert_eq!(
            events.lock().last().cloned(),
            Some((1, "firing".into(), vec!["C".into()])),
            "mixed stale firing A + new firing C must deliver only C"
        );
    }

    #[tokio::test]
    async fn wait_stage_preserves_undelivered_firing_on_primary_failure_and_refreshes_refire_payload() {
        // F10 & F11: dedicated WaitStage tests covering:
        // 1. Primary FAILED to deliver to integration 1 (delivered only to integration 0),
        //    alert resolves locally during WaitStage -> backup suppresses integration 0 (in nflog)
        //    and STILL delivers firing to integration 1 (absent from nflog) (F11).
        // 2. Alert resolves and RE-FIRES during WaitStage -> backup delivers the NEW incident's
        //    startsAt and annotations, NOT the old pre-wait snapshot (F10).
        struct FixedPeer(usize);
        impl ClusterPeer for FixedPeer {
            fn position(&self) -> usize { self.0 }
            fn ready(&self) -> bool { true }
        }
        type DeliveryLog = Arc<parking_lot::Mutex<Vec<(usize, Vec<(String, DateTime<Utc>, String)>)>>>;
        struct PayloadNotifier {
            log: DeliveryLog,
            idx: usize,
        }
        #[async_trait::async_trait]
        impl crate::notify::Notifier for PayloadNotifier {
            async fn notify(
                &self,
                _ctx: &crate::notify::NotifyContext,
                alerts: &[Alert],
            ) -> crate::notify::Result<bool> {
                let items = alerts
                    .iter()
                    .map(|a| {
                        (
                            a.labels.get("alertname").cloned().unwrap_or_default(),
                            a.starts_at,
                            a.annotations.get("incident").cloned().unwrap_or_default(),
                        )
                    })
                    .collect();
                self.log.lock().push((self.idx, items));
                Ok(false)
            }
        }

        let base = Utc::now() + chrono::Duration::seconds(1);
        let clock_val = Arc::new(parking_lot::Mutex::new(base));
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = {
            let c = Arc::clone(&clock_val);
            Arc::new(move || *c.lock())
        };
        let log = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["grp".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::from_secs(60));
        root.repeat_interval = Some(Duration::from_secs(3600));

        let disp = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));
        let wait_entered = Arc::new(tokio::sync::Notify::new());
        let wait_release = Arc::new(tokio::sync::Notify::new());
        let worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&disp),
                Arc::new(crate::provider::mem::MemAlerts::new()),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![
                        crate::notify::Integration::new(
                            "webhook",
                            0,
                            "r",
                            true,
                            Arc::new(PayloadNotifier { log: Arc::clone(&log), idx: 0 }),
                        ),
                        crate::notify::Integration::new(
                            "webhook",
                            1,
                            "r",
                            true,
                            Arc::new(PayloadNotifier { log: Arc::clone(&log), idx: 1 }),
                        ),
                    ],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog),
            )
            .with_peer(Arc::new(FixedPeer(1)), Duration::from_secs(5))
            .with_clock(Arc::clone(&clock))
            .with_wait_gate(Arc::clone(&wait_entered), Arc::clone(&wait_release)),
        );

        // Scenario F11: primary delivered & resolved A to idx=0 ONLY; idx=1 failed (no nflog entry).
        let a_v1 = Alert {
            labels: l(&[("grp", "g1"), ("alertname", "OnlyOnce")]),
            annotations: l(&[("incident", "first")]),
            starts_at: base,
            ends_at: base + chrono::Duration::hours(1),
            updated_at: base,
            ..Default::default()
        };
        let a_hash = crate::notify::hash_alert(&a_v1);
        disp.process(vec![a_v1.clone()]);
        let g = disp.groups().remove(0);
        let gkey = g.group_key.clone();
        let d1 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t1 = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g, base, d1).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t1 => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // Alert resolves locally during WaitStage; only idx=0 received primary's notification.
        let t_res = base + chrono::Duration::seconds(5);
        *clock_val.lock() = t_res;
        disp.process(vec![Alert {
            labels: a_v1.labels.clone(),
            annotations: a_v1.annotations.clone(),
            starts_at: base,
            ends_at: t_res - chrono::Duration::seconds(1),
            updated_at: t_res,
            ..Default::default()
        }]);
        nflog
            .read()
            .log_at(
                crate::nflog::Receiver {
                    group_name: "r".into(),
                    integration: "webhook".into(),
                    idx: 0,
                },
                gkey.clone(),
                vec![],
                vec![a_hash],
                None,
                Duration::from_secs(3600),
                t_res,
            )
            .unwrap();
        wait_release.notify_one();
        assert!(t1.await.unwrap());
        {
            let delivered = log.lock();
            assert_eq!(
                delivered.len(),
                1,
                "idx=0 must be suppressed (peer delivered), idx=1 must receive firing: {delivered:?}"
            );
            assert_eq!(delivered[0].0, 1);
            assert_eq!(delivered[0].1[0].0, "OnlyOnce");
            assert_eq!(delivered[0].1[0].2, "first");
        }

        // Scenario F10: snapshot BEFORE re-fire, pause in WaitStage, resolve + re-fire with
        // NEW startsAt & annotations during WaitStage -> receiver must get NEW payload!
        log.lock().clear();
        let t_old = t_res + chrono::Duration::seconds(20);
        *clock_val.lock() = t_old;
        let old_inc = Alert {
            labels: l(&[("grp", "g2"), ("alertname", "Flap")]),
            annotations: l(&[("incident", "old-incident")]),
            starts_at: t_old,
            ends_at: t_old + chrono::Duration::hours(1),
            updated_at: t_old,
            ..Default::default()
        };
        let flap_hash = crate::notify::hash_alert(&old_inc);
        disp.process(vec![old_inc.clone()]);
        let g2 = disp
            .groups()
            .into_iter()
            .find(|g| g.labels.get("grp").map(String::as_str) == Some("g2"))
            .unwrap();
        let g2_key = g2.group_key.clone();
        let d2 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t2 = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g2, t_old, d2).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t2 => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // During WaitStage: old_inc resolves (primary logs resolution) AND new_inc re-fires!
        let t_new = t_old + chrono::Duration::seconds(8);
        *clock_val.lock() = t_new;
        disp.process(vec![Alert {
            labels: old_inc.labels.clone(),
            annotations: old_inc.annotations.clone(),
            starts_at: t_old,
            ends_at: t_new - chrono::Duration::seconds(2),
            updated_at: t_new - chrono::Duration::seconds(1),
            ..Default::default()
        }]);
        for idx in [0u32, 1u32] {
            nflog
                .read()
                .log_at(
                    crate::nflog::Receiver {
                        group_name: "r".into(),
                        integration: "webhook".into(),
                        idx,
                    },
                    g2_key.clone(),
                    vec![],
                    vec![flap_hash],
                    None,
                    Duration::from_secs(3600),
                    t_new - chrono::Duration::seconds(1),
                )
                .unwrap();
        }
        disp.process(vec![Alert {
            labels: old_inc.labels.clone(),
            annotations: l(&[("incident", "new-incident")]),
            starts_at: t_new,
            ends_at: t_new + chrono::Duration::hours(1),
            updated_at: t_new,
            ..Default::default()
        }]);
        wait_release.notify_one();
        assert!(t2.await.unwrap());
        let delivered = log.lock();
        assert_eq!(delivered.len(), 2);
        for (_, items) in delivered.iter() {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].0, "Flap");
            assert_eq!(items[0].1, t_new, "must deliver new incident startsAt");
            assert_eq!(items[0].2, "new-incident", "must deliver new incident annotations");
        }
    }

    #[tokio::test]
    async fn slow_flush_schedules_group_interval_from_start_and_logs_completion_time() {
        // F13, F15, F38: next group_interval tick is measured from flush START (both success
        // and failure), while nflog records actual completion wall-clock time on both send
        // and skipped-resolved paths.
        struct ClockAdvancingNotifier {
            clock: Arc<parking_lot::Mutex<DateTime<Utc>>>,
            advance: chrono::Duration,
            fail: Arc<AtomicBool>,
        }
        #[async_trait::async_trait]
        impl crate::notify::Notifier for ClockAdvancingNotifier {
            async fn notify(
                &self,
                _ctx: &crate::notify::NotifyContext,
                _alerts: &[Alert],
            ) -> crate::notify::Result<bool> {
                *self.clock.lock() += self.advance;
                if self.fail.load(Ordering::SeqCst) {
                    Err(crate::notify::NotifyError::Failed("permanent 400".into()))
                } else {
                    Ok(false)
                }
            }
        }

        let t0 = Utc::now() + chrono::Duration::seconds(1);
        let clock_val = Arc::new(parking_lot::Mutex::new(t0));
        let clock_steps = Arc::new(parking_lot::Mutex::new(std::collections::VecDeque::<DateTime<Utc>>::new()));
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = {
            let c = Arc::clone(&clock_val);
            let steps = Arc::clone(&clock_steps);
            Arc::new(move || steps.lock().pop_front().unwrap_or_else(|| *c.lock()))
        };
        let fail_flag = Arc::new(AtomicBool::new(false));
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));

        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::from_secs(60));
        root.repeat_interval = Some(Duration::from_secs(3600));

        // F8 & F12: drive through the real worker tick_with -> spawned task path with a
        // slow resync provider (+25s during list()) AND slow notifier (+45s during notify()).
        struct SlowListProvider {
            inner: crate::provider::mem::MemAlerts,
            clock: Arc<parking_lot::Mutex<DateTime<Utc>>>,
            list_advance: chrono::Duration,
        }
        #[async_trait::async_trait]
        impl AlertProvider for SlowListProvider {
            async fn put(&self, alerts: Vec<Alert>) -> Result<(), crate::provider::Error> {
                self.inner.put(alerts).await
            }
            async fn list(&self) -> Result<Vec<Alert>, crate::provider::Error> {
                *self.clock.lock() += self.list_advance;
                self.inner.list().await
            }
            async fn get(&self, fp: Fingerprint) -> Result<Option<Alert>, crate::provider::Error> {
                self.inner.get(fp).await
            }
            async fn gc(&self, retention: Duration) -> Result<crate::provider::GcResult, crate::provider::Error> {
                self.inner.gc(retention).await
            }
            fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Alert>> {
                self.inner.subscribe()
            }
        }

        let alerts = Arc::new(SlowListProvider {
            inner: crate::provider::mem::MemAlerts::new(),
            clock: Arc::clone(&clock_val),
            list_advance: chrono::Duration::seconds(25),
        });
        let monotonic_val = Arc::new(parking_lot::Mutex::new(Instant::now()));
        let dispatcher = Arc::new(
            Dispatcher::new(Route::new(&root), Default::default()).with_monotonic_clock({
                let monotonic_val = Arc::clone(&monotonic_val);
                Arc::new(move || *monotonic_val.lock())
            }),
        );
        let notifier = Arc::new(ClockAdvancingNotifier {
            clock: Arc::clone(&clock_val),
            advance: chrono::Duration::seconds(45),
            fail: Arc::clone(&fail_flag),
        });
        let worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&dispatcher),
                alerts.clone(),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new(
                        "webhook",
                        0,
                        "r",
                        false, // send_resolved = false so we can also verify skipped-resolved nflog time
                        notifier,
                    )],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog),
            )
            .with_clock(clock),
        );

        let a = Alert {
            labels: l(&[("alertname", "SlowDelivery")]),
            starts_at: t0,
            ends_at: t0 + chrono::Duration::hours(1),
            updated_at: t0,
            ..Default::default()
        };
        alerts.put(vec![a.clone()]).await.unwrap();

        // Tick starts at t0; initial resync list() advances clock by +25s -> flush starts at
        // t_flush1 = t0 + 25s; notify() takes +45s -> completes at t0 + 70s.
        worker.tick().await;
        worker.drain_in_flight(false).await;
        let t_flush1 = t0 + chrono::Duration::seconds(25);
        let group_key = dispatcher.groups()[0].group_key.clone();

        // Next flush must be measured from flush start on the monotonic
        // clock; the wall values passed to due_groups must not matter.
        assert!(dispatcher.due_groups(t0 + chrono::Duration::seconds(60)).is_empty());
        *monotonic_val.lock() += Duration::from_secs(59);
        assert!(dispatcher.due_groups(t_flush1 + chrono::Duration::seconds(59)).is_empty());
        *monotonic_val.lock() += Duration::from_secs(1);
        assert_eq!(dispatcher.due_groups(t_flush1 + chrono::Duration::seconds(60)).len(), 1);

        // nflog timestamp must record actual completion time (t_flush1 + 45s = t0 + 70s).
        let recv = crate::nflog::Receiver {
            group_name: "r".into(),
            integration: "webhook".into(),
            idx: 0,
        };
        let entry = nflog.read().query(&recv, &group_key).unwrap();
        let logged_ts = entry.timestamp.as_ref().unwrap().seconds;
        assert_eq!(logged_ts, (t_flush1 + chrono::Duration::seconds(45)).timestamp());

        // Failed flush driven through tick() + spawned worker at t1 = t_flush1 + 60s taking 45s
        // also schedules next flush at t1 + 60s (NOT t1 + 105s).
        let t1 = t_flush1 + chrono::Duration::seconds(60);
        *clock_val.lock() = t1;
        fail_flag.store(true, Ordering::SeqCst);
        let a2 = Alert {
            labels: l(&[("alertname", "SlowDelivery"), ("extra", "1")]),
            starts_at: t1,
            ends_at: t1 + chrono::Duration::hours(1),
            updated_at: t1,
            ..Default::default()
        };
        alerts.put(vec![a2]).await.unwrap();
        worker.tick().await;
        worker.drain_in_flight(false).await;
        *monotonic_val.lock() += Duration::from_secs(59);
        assert!(dispatcher.due_groups(t1 + chrono::Duration::seconds(59)).is_empty());
        *monotonic_val.lock() += Duration::from_secs(1);
        assert_eq!(dispatcher.due_groups(t1 + chrono::Duration::seconds(60)).len(), 1);

        // Skipped resolved-send path (send_resolved = false, all resolved) driven through tick()
        // must log the post-flush completion clock reading (t2 + 7s), NOT flush start (t2).
        let t2 = t1 + chrono::Duration::seconds(120);
        let t2_log = t2 + chrono::Duration::seconds(7);
        *clock_val.lock() = t2_log;
        clock_steps.lock().extend([t2, t2, t2_log]);
        let a_res = Alert {
            labels: l(&[("alertname", "SlowDelivery")]),
            starts_at: t0,
            ends_at: t2 - chrono::Duration::seconds(1),
            updated_at: t2,
            ..Default::default()
        };
        let a2_res = Alert {
            labels: l(&[("alertname", "SlowDelivery"), ("extra", "1")]),
            starts_at: t1,
            ends_at: t2 - chrono::Duration::seconds(1),
            updated_at: t2,
            ..Default::default()
        };
        alerts.put(vec![a_res, a2_res]).await.unwrap();
        worker.tick().await;
        worker.drain_in_flight(false).await;
        let res_entry = nflog.read().query(&recv, &group_key).unwrap();
        assert!(res_entry.firing_alerts.is_empty());
        assert_eq!(
            res_entry.timestamp.as_ref().unwrap().seconds,
            t2_log.timestamp()
        );
    }

    #[tokio::test]
    async fn wait_stage_handles_time_expiry_without_put_and_prior_incident_resolved_entry() {
        struct FixedPeer(usize);
        impl ClusterPeer for FixedPeer {
            fn position(&self) -> usize {
                self.0
            }
            fn ready(&self) -> bool {
                true
            }
        }
        type Delivered = Arc<parking_lot::Mutex<Vec<(usize, Vec<(String, DateTime<Utc>)>)>>>;
        struct RecordingNotifier {
            idx: usize,
            log: Delivered,
        }
        #[async_trait::async_trait]
        impl crate::notify::Notifier for RecordingNotifier {
            async fn notify(
                &self,
                _ctx: &crate::notify::NotifyContext,
                alerts: &[Alert],
            ) -> crate::notify::Result<bool> {
                self.log.lock().push((
                    self.idx,
                    alerts
                        .iter()
                        .map(|a| (a.labels.get("alertname").cloned().unwrap_or_default(), a.starts_at))
                        .collect(),
                ));
                Ok(false)
            }
        }

        let base = Utc::now();
        let clock_val = Arc::new(parking_lot::Mutex::new(base));
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = {
            let c = Arc::clone(&clock_val);
            Arc::new(move || *c.lock())
        };
        let log: Delivered = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["grp".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::from_secs(60));
        root.repeat_interval = Some(Duration::from_secs(3600));

        let disp = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));
        let wait_entered = Arc::new(tokio::sync::Notify::new());
        let wait_release = Arc::new(tokio::sync::Notify::new());
        let worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&disp),
                Arc::new(crate::provider::mem::MemAlerts::new()),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new(
                        "webhook",
                        0,
                        "r",
                        true,
                        Arc::new(RecordingNotifier {
                            idx: 0,
                            log: Arc::clone(&log),
                        }),
                    )],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog),
            )
            .with_peer(Arc::new(FixedPeer(1)), Duration::from_secs(5))
            .with_clock(Arc::clone(&clock))
            .with_wait_gate(Arc::clone(&wait_entered), Arc::clone(&wait_release)),
        );
        let recv = crate::nflog::Receiver {
            group_name: "r".into(),
            integration: "webhook".into(),
            idx: 0,
        };

        // F5: alert expires by ends_at <= post_wait_now during WaitStage with NO new local Put
        // (version unchanged). Primary logged resolution -> backup must suppress stale firing.
        let t_expire = base + chrono::Duration::seconds(10);
        let a_exp = Alert {
            labels: l(&[("grp", "g_exp"), ("alertname", "ExpireOnly")]),
            starts_at: base,
            ends_at: t_expire - chrono::Duration::seconds(1),
            updated_at: base,
            ..Default::default()
        };
        let a_exp_hash = crate::notify::hash_alert(&a_exp);
        disp.process(vec![a_exp]);
        let g_exp = disp.groups().remove(0);
        let g_exp_key = g_exp.group_key.clone();
        let d1 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t1 = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g_exp, base, d1).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t1 => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        *clock_val.lock() = t_expire;
        nflog
            .read()
            .log_at(
                recv.clone(),
                g_exp_key,
                vec![],
                vec![a_exp_hash],
                None,
                Duration::from_secs(3600),
                t_expire,
            )
            .unwrap();
        wait_release.notify_one();
        assert!(t1.await.unwrap());
        assert!(
            log.lock().is_empty(),
            "time-only expiry without version bump must be suppressed once peer logged resolution"
        );

        // F6: retained resolved entry from an EARLIER incident must NOT suppress a new incident's
        // only firing notification when the primary failed and the new incident resolved in WaitStage.
        let t_old = base - chrono::Duration::minutes(10);
        let t_inc2 = base + chrono::Duration::minutes(5);
        *clock_val.lock() = t_inc2;
        let a_inc2 = Alert {
            labels: l(&[("grp", "g_inc"), ("alertname", "ReIncident")]),
            starts_at: t_inc2,
            ends_at: t_inc2 + chrono::Duration::seconds(3),
            updated_at: t_inc2,
            ..Default::default()
        };
        let a_inc2_hash = crate::notify::hash_alert(&a_inc2);
        disp.process(vec![a_inc2]);
        let g_inc = disp
            .groups()
            .into_iter()
            .find(|g| g.labels.get("grp").map(String::as_str) == Some("g_inc"))
            .unwrap();
        let g_inc_key = g_inc.group_key.clone();
        // Prior incident's resolved entry is already retained in nflog BEFORE WaitStage.
        nflog
            .read()
            .log_at(
                recv.clone(),
                g_inc_key,
                vec![],
                vec![a_inc2_hash],
                None,
                Duration::from_secs(3600),
                t_old,
            )
            .unwrap();
        let d2 = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t2 = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g_inc, t_inc2, d2).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t2 => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // New incident expires locally during WaitStage while primary failed (nflog unchanged).
        *clock_val.lock() = t_inc2 + chrono::Duration::seconds(5);
        wait_release.notify_one();
        assert!(t2.await.unwrap());
        {
            let delivered = log.lock();
            assert_eq!(
                delivered.len(),
                1,
                "retained resolved entry from prior incident must not suppress new incident firing: {delivered:?}"
            );
            assert_eq!(delivered[0].1, vec![("ReIncident".into(), t_inc2)]);
        }

        // F4a: late gossip of a PREVIOUS incident's all-resolved entry arriving DURING WaitStage
        // (changing pre-wait None -> Some(old)) must NOT suppress a new incident's only firing
        // when the new incident expires and the primary failed.
        log.lock().clear();
        let t_f4a = t_inc2 + chrono::Duration::minutes(10);
        *clock_val.lock() = t_f4a;
        let a_f4a = Alert {
            labels: l(&[("grp", "g_f4a"), ("alertname", "LateOldGossip")]),
            starts_at: t_f4a,
            ends_at: t_f4a + chrono::Duration::seconds(3),
            updated_at: t_f4a,
            ..Default::default()
        };
        let a_f4a_hash = crate::notify::hash_alert(&a_f4a);
        disp.process(vec![a_f4a]);
        let g_f4a = disp
            .groups()
            .into_iter()
            .find(|g| g.labels.get("grp").map(String::as_str) == Some("g_f4a"))
            .unwrap();
        let g_f4a_key = g_f4a.group_key.clone();
        let d_f4a = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t_f4a_task = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g_f4a, t_f4a, d_f4a).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t_f4a_task => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // Old incident's resolved entry (timestamp predating t_f4a) arrives via late gossip
        // while the new incident expires and the primary fails.
        nflog
            .read()
            .log_at(
                recv.clone(),
                g_f4a_key,
                vec![],
                vec![a_f4a_hash],
                None,
                Duration::from_secs(3600),
                t_f4a - chrono::Duration::minutes(5),
            )
            .unwrap();
        *clock_val.lock() = t_f4a + chrono::Duration::seconds(5);
        wait_release.notify_one();
        assert!(t_f4a_task.await.unwrap());
        {
            let delivered = log.lock();
            assert_eq!(
                delivered.len(),
                1,
                "F4a: late old gossip arriving during wait must not suppress new incident firing: {delivered:?}"
            );
            assert_eq!(delivered[0].1, vec![("LateOldGossip".into(), t_f4a)]);
        }

        // F4b: overlapping slow delivery of a previous incident's resolution logged AFTER the
        // new incident's startsAt (but before the new incident ends) must NOT suppress the new
        // incident's only firing.
        log.lock().clear();
        let t_f4b = t_f4a + chrono::Duration::minutes(10);
        *clock_val.lock() = t_f4b;
        let a_f4b = Alert {
            labels: l(&[("grp", "g_f4b"), ("alertname", "SlowPrevResolve")]),
            starts_at: t_f4b,
            ends_at: t_f4b + chrono::Duration::seconds(4),
            updated_at: t_f4b,
            ..Default::default()
        };
        let a_f4b_hash = crate::notify::hash_alert(&a_f4b);
        disp.process(vec![a_f4b]);
        let g_f4b = disp
            .groups()
            .into_iter()
            .find(|g| g.labels.get("grp").map(String::as_str) == Some("g_f4b"))
            .unwrap();
        let g_f4b_key = g_f4b.group_key.clone();
        let d_f4b = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut t_f4b_task = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g_f4b, t_f4b, d_f4b).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut t_f4b_task => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // Slow resolution of prior incident completes at t_f4b + 1s (after new startsAt,
        // before new endsAt = t_f4b + 4s); then new incident expires at t_f4b + 5s.
        nflog
            .read()
            .log_at(
                recv.clone(),
                g_f4b_key,
                vec![],
                vec![a_f4b_hash],
                None,
                Duration::from_secs(3600),
                t_f4b + chrono::Duration::seconds(1),
            )
            .unwrap();
        *clock_val.lock() = t_f4b + chrono::Duration::seconds(5);
        wait_release.notify_one();
        assert!(t_f4b_task.await.unwrap());
        let delivered = log.lock();
        assert_eq!(
            delivered.len(),
            1,
            "F4b: overlapping slow delivery of prior resolution must not suppress new incident firing: {delivered:?}"
        );
        assert_eq!(delivered[0].1, vec![("SlowPrevResolve".into(), t_f4b)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ha_backup_suppresses_phantom_firing_when_resolution_races_with_nflog_query() {
        struct FixedPeer(usize);
        impl ClusterPeer for FixedPeer {
            fn position(&self) -> usize {
                self.0
            }
            fn ready(&self) -> bool {
                true
            }
        }
        let delivered = Arc::new(parking_lot::Mutex::new(0usize));
        struct CountingNotifier(Arc<parking_lot::Mutex<usize>>);
        #[async_trait::async_trait]
        impl crate::notify::Notifier for CountingNotifier {
            async fn notify(
                &self,
                _ctx: &crate::notify::NotifyContext,
                _alerts: &[Alert],
            ) -> crate::notify::Result<bool> {
                *self.0.lock() += 1;
                Ok(false)
            }
        }

        let base = Utc::now();
        let clock_val = Arc::new(parking_lot::Mutex::new(base));
        let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> = {
            let c = Arc::clone(&clock_val);
            Arc::new(move || *c.lock())
        };
        let nflog = Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
            Duration::from_secs(3600),
        )));
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["grp".into()];
        root.group_wait = Some(Duration::ZERO);
        root.group_interval = Some(Duration::from_secs(60));
        root.repeat_interval = Some(Duration::from_secs(3600));

        let disp = Arc::new(Dispatcher::new(Route::new(&root), Default::default()));
        let wait_entered = Arc::new(tokio::sync::Notify::new());
        let wait_release = Arc::new(tokio::sync::Notify::new());
        let worker = Arc::new(
            DispatchWorker::new(
                Arc::clone(&disp),
                Arc::new(crate::provider::mem::MemAlerts::new()),
                BTreeMap::from([(
                    "r".to_string(),
                    vec![crate::notify::Integration::new(
                        "webhook",
                        0,
                        "r",
                        true,
                        Arc::new(CountingNotifier(Arc::clone(&delivered))),
                    )],
                )]),
                crate::template::Template::new("test").unwrap(),
                "http://localhost:9093".into(),
                Arc::new(crate::inhibit::Marker::new()),
                Arc::new(crate::silence::Silencer::new(Arc::new(
                    crate::silence::Silences::new(Duration::from_secs(3600)),
                ))),
                Arc::new(crate::inhibit::Inhibitor::new(&[])),
                Default::default(),
                Arc::clone(&nflog),
            )
            .with_peer(Arc::new(FixedPeer(1)), Duration::from_secs(5))
            .with_clock(Arc::clone(&clock))
            .with_wait_gate(Arc::clone(&wait_entered), Arc::clone(&wait_release)),
        );
        let recv = crate::nflog::Receiver {
            group_name: "r".into(),
            integration: "webhook".into(),
            idx: 0,
        };
        let a = Alert {
            labels: l(&[("grp", "g_f3"), ("alertname", "RaceResolve")]),
            starts_at: base,
            ends_at: base + chrono::Duration::hours(1),
            updated_at: base,
            ..Default::default()
        };
        let a_hash = crate::notify::hash_alert(&a);
        disp.process(vec![a.clone()]);
        let g = disp.groups().remove(0);
        let gkey = g.group_key.clone();
        let d = tokio::time::Instant::now() + MIN_FLUSH_TIMEOUT;
        let mut task = {
            let w = Arc::clone(&worker);
            tokio::spawn(async move { w.dispatch_group(g, base, d).await })
        };
        tokio::select! {
            _ = wait_entered.notified() => {}
            res = &mut task => panic!("exited before wait gate: {res:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("wait gate timeout"),
        }
        // Hold nflog write lock across WaitStage release while A is still firing, then
        // resolve A locally and install the primary's all-resolved entry before releasing
        // the nflog lock so the worker observes the new nflog entry on its query.
        {
            let nflog_guard = nflog.write();
            wait_release.notify_one();
            std::thread::sleep(Duration::from_millis(20));
            let t_res = base + chrono::Duration::seconds(5);
            *clock_val.lock() = t_res;
            disp.process(vec![Alert {
                labels: a.labels.clone(),
                starts_at: base,
                ends_at: t_res - chrono::Duration::seconds(1),
                updated_at: t_res,
                ..Default::default()
            }]);
            nflog_guard
                .log_at(
                    recv,
                    gkey,
                    vec![],
                    vec![a_hash],
                    None,
                    Duration::from_secs(3600),
                    t_res,
                )
                .unwrap();
        }
        assert!(task.await.unwrap());
        assert_eq!(
            *delivered.lock(),
            0,
            "F3: resolution landing between WaitStage exit and nflog query must not send phantom firing"
        );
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
    /// Go dispatch.go:552: groups for alerts that already started more than
    /// group_wait ago are flushed immediately; recent alerts wait group_wait.
    #[test]
    fn new_group_flushes_immediately_when_alert_predates_group_wait() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(30));
        let now = Utc::now();

        let old = Dispatcher::new(Route::new(&root), Default::default());
        old.process(vec![Alert {
            starts_at: now - chrono::Duration::seconds(60),
            ends_at: now + chrono::Duration::hours(1),
            ..alert("old")
        }]);
        assert_eq!(old.due_groups(Utc::now()).len(), 1);

        let mono = Arc::new(parking_lot::Mutex::new(Instant::now()));
        let recent = Dispatcher::new(Route::new(&root), Default::default()).with_monotonic_clock({
            let mono = Arc::clone(&mono);
            Arc::new(move || *mono.lock())
        });
        recent.process_alerts_with_clock(
            vec![Alert {
                starts_at: now,
                ends_at: now + chrono::Duration::hours(1),
                ..alert("recent")
            }],
            None,
            || now,
        );
        assert!(recent.due_groups_at(now, *mono.lock()).is_empty());
        *mono.lock() += Duration::from_secs(29);
        assert!(recent
            .due_groups_at(now + chrono::Duration::seconds(29), *mono.lock())
            .is_empty());
        *mono.lock() += Duration::from_secs(2);
        assert_eq!(
            recent
                .due_groups_at(now + chrono::Duration::seconds(31), *mono.lock())
                .len(),
            1
        );
    }

    #[test]
    fn near_maximum_starts_at_does_not_panic_and_flushes_immediately() {
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(30));
        let now = Utc::now();
        let mono = Arc::new(parking_lot::Mutex::new(Instant::now()));
        let clock = {
            let mono = Arc::clone(&mono);
            Arc::new(move || *mono.lock()) as Arc<dyn Fn() -> Instant + Send + Sync>
        };

        let d = Dispatcher::new(Route::new(&root), Default::default())
            .with_monotonic_clock(Arc::clone(&clock));
        d.process_alerts_with_clock(
            vec![Alert {
                starts_at: DateTime::<Utc>::MAX_UTC,
                ends_at: DateTime::<Utc>::MAX_UTC,
                ..alert("far-future")
            }],
            None,
            || now,
        );
        let groups = d.groups.read();
        let future_group = groups.values().next().unwrap();
        assert_eq!(future_group.alerts.len(), 1);
        assert!(future_group
            .alerts
            .values()
            .any(|a| a.labels["alertname"] == "far-future"));
        assert!(!future_group.flush_immediately);
        drop(groups);
        // Go's signed age comparison: future starts_at is not old, so wait.
        // A clamped wall deadline must not make this due with monotonic fixed.
        assert!(d.due_groups_at(now, *mono.lock()).is_empty());
        assert!(d
            .due_groups_at(DateTime::<Utc>::MAX_UTC, *mono.lock())
            .is_empty());

        let mut old = Alert {
            starts_at: DateTime::<Utc>::MAX_UTC - chrono::Duration::seconds(60),
            ends_at: DateTime::<Utc>::MAX_UTC,
            ..alert("near-max-old")
        };
        old.labels.insert("alertname".into(), "near-max-old".into());
        let d2 = Dispatcher::new(Route::new(&root), Default::default()).with_monotonic_clock(clock);
        d2.process_alerts_with_clock(vec![old], None, || DateTime::<Utc>::MAX_UTC);
        let groups = d2.groups.read();
        let old_group = groups.values().next().unwrap();
        assert_eq!(old_group.alerts.len(), 1);
        assert!(old_group
            .alerts
            .values()
            .any(|a| a.labels["alertname"] == "near-max-old"));
        assert!(old_group.flush_immediately);
        drop(groups);
        assert_eq!(
            d2.due_groups_at(DateTime::<Utc>::MAX_UTC, *mono.lock())
                .len(),
            1
        );
    }

    #[test]
    fn now_is_sampled_per_alert_route() {
        let mut root = ConfigRoute::default();
        root.receiver = "root".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(30));
        let mut a = ConfigRoute::default();
        a.receiver = "a".into();
        a.r#continue = true;
        a.group_by = vec!["alertname".into()];
        let mut b = ConfigRoute::default();
        b.receiver = "b".into();
        b.group_by = vec!["alertname".into()];
        root.routes = vec![a, b];

        let starts = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        let at_first = starts + chrono::Duration::seconds(30);
        let at_second = starts + chrono::Duration::seconds(31);
        let mut samples = vec![at_first, at_second].into_iter();
        let d = Dispatcher::new(Route::new(&root), Default::default());
        d.process_alerts_with_clock(
            vec![Alert {
                starts_at: starts,
                ends_at: at_second + chrono::Duration::hours(1),
                ..alert("x")
            }],
            None,
            || samples.next().unwrap(),
        );
        let groups = d.groups.read();
        let by_route = |idx: usize| {
            groups
                .values()
                .find(|g| g.route == idx)
                .map(|g| g.flush_immediately)
        };
        // Route indices are assigned post-order: children before the root.
        assert_eq!(by_route(0), Some(false), "first route uses its own now");
        assert_eq!(by_route(1), Some(true), "second route uses its own now");
    }

    #[test]
    fn armed_timers_use_monotonic_time_across_wall_clock_jumps() {
        let (monotonic, wall, mono_clock, wall_clock) = controlled_clocks();
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(30));
        root.group_interval = Some(Duration::from_secs(60));
        let d =
            Dispatcher::new(Route::new(&root), Default::default()).with_monotonic_clock(mono_clock);
        let wall0 = *wall.lock();
        d.process_alerts_with_clock(
            vec![Alert {
                starts_at: wall0,
                ends_at: wall0 + chrono::Duration::hours(1),
                ..alert("a")
            }],
            None,
            || wall_clock(),
        );
        let base = *monotonic.lock();
        let groups = d.groups.read();
        assert!(!groups.values().next().unwrap().flush_immediately);
        drop(groups);

        // Initial group_wait: not due before the deadline even if wall jumps
        // forward, and due at the monotonic deadline even after a backward jump.
        assert!(d
            .due_groups_at(wall0, base + Duration::from_secs(29))
            .is_empty());
        *wall.lock() = wall0 + chrono::Duration::hours(1);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(29))
            .is_empty());
        *wall.lock() = wall0 - chrono::Duration::hours(1);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(29))
            .is_empty());
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(30))
                .len(),
            1
        );
        *wall.lock() = wall0 + chrono::Duration::hours(1);
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(30))
                .len(),
            1
        );

        // group_interval after mark_notified has the same monotonic semantics.
        let key = d.groups()[0].group_key.clone();
        *wall.lock() = wall0 + chrono::Duration::hours(2);
        d.mark_notified_at(&key, *wall.lock(), base + Duration::from_secs(30));
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(89))
            .is_empty());
        *wall.lock() = wall0 + chrono::Duration::hours(3);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(89))
            .is_empty());
        *wall.lock() = wall0 - chrono::Duration::hours(2);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(89))
            .is_empty());
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(90))
                .len(),
            1
        );
        *wall.lock() = wall0 + chrono::Duration::hours(3);
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(90))
                .len(),
            1
        );

        // Retry deadline is monotonic too: wall jumps cannot fire it early.
        d.mark_failed_at(&key, wall0, Duration::from_secs(45), base);
        *wall.lock() = wall0 + chrono::Duration::days(1);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(44))
            .is_empty());
        *wall.lock() = wall0 - chrono::Duration::days(1);
        assert!(d
            .due_groups_at(*wall.lock(), base + Duration::from_secs(44))
            .is_empty());
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(45))
                .len(),
            1
        );
        *wall.lock() = wall0 + chrono::Duration::days(1);
        assert_eq!(
            d.due_groups_at(*wall.lock(), base + Duration::from_secs(45))
                .len(),
            1
        );
    }

    #[test]
    fn due_groups_respect_wait_and_mute() {
        let (monotonic, wall, mono_clock, wall_clock) = controlled_clocks();
        let mut root = ConfigRoute::default();
        root.receiver = "r".into();
        root.group_by = vec!["alertname".into()];
        root.group_wait = Some(Duration::from_secs(1));
        let d =
            Dispatcher::new(Route::new(&root), Default::default()).with_monotonic_clock(mono_clock);
        let base = *monotonic.lock();
        let wall0 = *wall.lock();
        d.process_alerts_with_clock(
            vec![Alert {
                starts_at: wall0,
                ends_at: wall0 + chrono::Duration::hours(1),
                ..alert("a")
            }],
            None,
            || wall_clock(),
        );
        assert!(d.due_groups_at(wall0, base).is_empty());
        assert_eq!(
            d.due_groups_at(wall0, base + Duration::from_secs(1))
                .len(),
            1
        );
        assert!(d.repeat_due(
            &d.groups()[0].group_key,
            wall0 + chrono::Duration::hours(5)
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

        let reason = |send_resolved: bool, firing: &[u64], resolved: &[u64], after: i64| {
            notification_reason(
                &log,
                &receiver,
                "group",
                send_resolved,
                firing,
                resolved,
                Duration::from_secs(3600),
                now + chrono::Duration::seconds(after),
            )
        };
        assert_eq!(reason(true, &[1], &[], 60), None);
        assert_eq!(reason(true, &[1], &[], 3601), Some("repeat interval elapsed"));
        assert_eq!(reason(true, &[1, 2], &[], 60), Some("new alerts added"));
        assert_eq!(reason(true, &[1], &[2], 60), Some("some alerts resolved"));
        assert_eq!(reason(false, &[1], &[2], 60), None);
        assert_eq!(reason(true, &[], &[1], 60), Some("all alerts resolved"));
        let unknown = crate::nflog::Receiver {
            group_name: "other".into(),
            ..receiver.clone()
        };
        let first = |firing: &[u64]| {
            notification_reason(
                &log,
                &unknown,
                "group",
                true,
                firing,
                &[],
                Duration::from_secs(3600),
                now,
            )
        };
        assert_eq!(first(&[1]), Some("first notification"));
        assert_eq!(first(&[]), None);
        log.log_at(
            receiver.clone(),
            "resolved-group",
            Vec::new(),
            vec![1],
            None,
            Duration::from_secs(7200),
            now,
        )
        .unwrap();
        assert_eq!(
            notification_reason(
                &log,
                &receiver,
                "resolved-group",
                true,
                &[1],
                &[],
                Duration::from_secs(3600),
                now,
            ),
            Some("first notification")
        );
        assert_eq!(
            notification_reason(
                &log,
                &receiver,
                "resolved-group",
                true,
                &[],
                &[1],
                Duration::from_secs(3600),
                now,
            ),
            None
        );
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

    fn job_root() -> ConfigRoute {
        let mut root = fast_root("r");
        root.group_by = vec!["job".into()];
        root
    }

    fn resolved_copy(a: &Alert) -> Alert {
        let mut r = a.clone();
        r.ends_at = Utc::now() - chrono::Duration::seconds(1);
        r.updated_at = Utc::now();
        r
    }

    #[test]
    fn acknowledged_resolved_alert_is_not_reinserted_into_live_group() {
        let dispatcher = Dispatcher::new(Route::new(&job_root()), Default::default());
        let mut watchdog = alert("Watchdog");
        watchdog.updated_at = Utc::now();
        let mut a = alert("A");
        a.updated_at = Utc::now();
        dispatcher.process(vec![watchdog, a.clone()]);
        assert_eq!(dispatcher.alert_count(), 2);
        let resolved = resolved_copy(&a);
        dispatcher.process(vec![resolved.clone()]);
        let group = dispatcher.groups().remove(0);
        let removed = dispatcher.acknowledge_delivered_snapshot(
            &group.storage_key,
            std::slice::from_ref(&resolved),
            Utc::now(),
        );
        assert_eq!(removed, vec![resolved.fingerprint()]);
        assert_eq!(dispatcher.alert_count(), 1);

        dispatcher.process(vec![resolved.clone()]);
        dispatcher.process(vec![resolved.clone()]);
        assert_eq!(dispatcher.alert_count(), 1);

        let mut refired = a.clone();
        refired.updated_at = Utc::now() + chrono::Duration::seconds(5);
        dispatcher.process(vec![refired]);
        assert_eq!(dispatcher.alert_count(), 2);

        let mut resolved_again = resolved_copy(&a);
        resolved_again.updated_at = Utc::now() + chrono::Duration::seconds(10);
        dispatcher.process(vec![resolved_again]);
        assert_eq!(dispatcher.alert_count(), 2);
    }

    #[test]
    fn newer_resolution_of_acknowledged_alert_is_inserted() {
        let dispatcher = Dispatcher::new(Route::new(&job_root()), Default::default());
        let mut a = alert("A");
        a.updated_at = Utc::now();
        dispatcher.process(vec![alert("Watchdog"), a.clone()]);
        let resolved = resolved_copy(&a);
        dispatcher.process(vec![resolved.clone()]);
        let group = dispatcher.groups().remove(0);
        dispatcher.acknowledge_delivered_snapshot(
            &group.storage_key,
            std::slice::from_ref(&resolved),
            Utc::now(),
        );
        assert_eq!(dispatcher.alert_count(), 1);
        let mut later = resolved;
        later.updated_at = Utc::now() + chrono::Duration::seconds(30);
        dispatcher.process(vec![later]);
        assert_eq!(dispatcher.alert_count(), 2);
    }

    #[test]
    fn insight_log_is_capped() {
        let mut root = ConfigRoute::default();
        root.receiver = "prod".into();
        root.group_by = vec!["alertname".into()];
        let dispatcher = Dispatcher::new(Route::new(&root), Default::default());
        dispatcher.process(group_alerts(MAX_INSIGHT_LOG_ENTRIES + 100));
        assert_eq!(dispatcher.log_insights().len(), MAX_INSIGHT_LOG_ENTRIES);
    }

    #[derive(Default)]
    struct RecordingNotifier {
        sent: parking_lot::Mutex<Vec<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl crate::notify::Notifier for RecordingNotifier {
        async fn notify(
            &self,
            _ctx: &crate::notify::NotifyContext,
            alerts: &[Alert],
        ) -> crate::notify::Result<bool> {
            let mut names: Vec<String> = alerts.iter().map(|a| a.name().to_string()).collect();
            names.sort();
            self.sent.lock().push(names);
            Ok(false)
        }
    }

    fn worker_with_inhibitor(
        root: ConfigRoute,
        integrations: BTreeMap<String, Vec<crate::notify::Integration>>,
        alerts: Arc<crate::provider::mem::MemAlerts>,
        inhibitor: Arc<crate::inhibit::Inhibitor>,
    ) -> (Arc<DispatchWorker>, Arc<Dispatcher>) {
        let dispatcher = Arc::new(Dispatcher::new(
            Route::new(&root),
            crate::timeinterval::Intervener::default(),
        ));
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let worker = Arc::new(DispatchWorker::new(
            dispatcher.clone(),
            alerts,
            integrations,
            crate::template::Template::new("test").unwrap(),
            String::new(),
            Arc::new(crate::inhibit::Marker::new()),
            Arc::new(crate::silence::Silencer::new(silences)),
            inhibitor,
            crate::timeinterval::Intervener::default(),
            Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
                Duration::from_secs(3600),
            ))),
        ));
        (worker, dispatcher)
    }

    #[tokio::test]
    async fn resolved_alert_is_not_resent_with_later_group_notifications() {
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let a = alert("A");
        alerts.put(vec![alert("Watchdog"), a.clone()]).await.unwrap();
        let notifier = Arc::new(RecordingNotifier::default());
        let integrations = BTreeMap::from([(
            "r".to_string(),
            vec![crate::notify::Integration::new("test", 0, "r", true, notifier.clone())],
        )]);
        let silences = Arc::new(crate::silence::Silences::new(Duration::from_secs(3600)));
        let (worker, dispatcher) = build_worker(job_root(), integrations, silences, alerts.clone());
        worker.run_once().await;
        assert_eq!(notifier.sent.lock().clone(), vec![vec!["A", "Watchdog"]]);

        alerts.put(vec![resolved_copy(&a)]).await.unwrap();
        worker.run_once().await;
        assert_eq!(notifier.sent.lock().len(), 2);
        assert_eq!(dispatcher.alert_count(), 1);

        worker.run_once().await;
        worker.run_once().await;
        assert_eq!(dispatcher.alert_count(), 1);
        assert_eq!(notifier.sent.lock().len(), 2);

        alerts.put(vec![alert("B")]).await.unwrap();
        worker.run_once().await;
        assert_eq!(
            notifier.sent.lock().last().cloned().unwrap(),
            vec!["B", "Watchdog"]
        );
    }

    struct ListCounting {
        inner: crate::provider::mem::MemAlerts,
        lists: std::sync::atomic::AtomicUsize,
    }
    impl ListCounting {
        fn new() -> Self {
            Self {
                inner: crate::provider::mem::MemAlerts::new(),
                lists: Default::default(),
            }
        }
        fn lists(&self) -> usize {
            self.lists.load(Ordering::SeqCst)
        }
    }
    #[async_trait::async_trait]
    impl crate::provider::AlertProvider for ListCounting {
        async fn put(&self, alerts: Vec<Alert>) -> Result<(), crate::provider::Error> {
            self.inner.put(alerts).await
        }
        async fn list(&self) -> Result<Vec<Alert>, crate::provider::Error> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.inner.list().await
        }
        async fn get(&self, fp: Fingerprint) -> Result<Option<Alert>, crate::provider::Error> {
            self.inner.get(fp).await
        }
        async fn gc(
            &self,
            retention: Duration,
        ) -> Result<crate::provider::GcResult, crate::provider::Error> {
            self.inner.gc(retention).await
        }
        fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Alert>> {
            self.inner.subscribe()
        }
    }
    fn build_counting_worker(alerts: Arc<ListCounting>) -> (Arc<DispatchWorker>, Arc<Dispatcher>) {
        let dispatcher = Arc::new(Dispatcher::new(
            Route::new(&fast_root("r")),
            crate::timeinterval::Intervener::default(),
        ));
        let worker = Arc::new(DispatchWorker::new(
            dispatcher.clone(),
            alerts,
            BTreeMap::new(),
            crate::template::Template::new("test").unwrap(),
            String::new(),
            Arc::new(crate::inhibit::Marker::new()),
            Arc::new(crate::silence::Silencer::new(Arc::new(
                crate::silence::Silences::new(Duration::from_secs(3600)),
            ))),
            Arc::new(crate::inhibit::Inhibitor::new(&[])),
            crate::timeinterval::Intervener::default(),
            Arc::new(parking_lot::RwLock::new(crate::nflog::Log::new(
                Duration::from_secs(3600),
            ))),
        ));
        (worker, dispatcher)
    }

    #[tokio::test(start_paused = true)]
    async fn subscription_event_wakes_the_worker_without_listing_the_store() {
        let alerts = Arc::new(ListCounting::new());
        let (worker, dispatcher) = build_counting_worker(alerts.clone());
        worker.start_on(&tokio::runtime::Handle::current());
        while alerts.lists() == 0 {
            tokio::task::yield_now().await;
        }
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(alerts.lists(), 1);
        assert_eq!(dispatcher.alert_count(), 0);

        let started = tokio::time::Instant::now();
        alerts.put(vec![alert("A")]).await.unwrap();
        for _ in 0..100 {
            if dispatcher.alert_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(dispatcher.alert_count(), 1);
        assert_eq!(tokio::time::Instant::now(), started, "woken by the event, not a tick");
        assert_eq!(alerts.lists(), 1, "delivered without re-listing the store");
        worker.stop();
        while worker.is_running() {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn lagged_subscription_resyncs_with_one_store_listing() {
        let alerts = Arc::new(ListCounting::new());
        let (worker, dispatcher) = build_counting_worker(alerts.clone());
        worker.tick().await;
        assert_eq!(alerts.lists(), 1);
        for i in 0..1100 {
            alerts.put(vec![alert(&format!("A{i}"))]).await.unwrap();
        }
        worker.tick().await;
        assert_eq!(alerts.lists(), 2);
        assert_eq!(dispatcher.alert_count(), 1100);
        worker.tick().await;
        assert_eq!(alerts.lists(), 2);
    }

    #[tokio::test]
    async fn one_pass_drains_a_bounded_number_of_batches() {
        let alerts = Arc::new(ListCounting::new());
        let (worker, dispatcher) = build_counting_worker(alerts.clone());
        worker.tick().await;
        let total = MAX_DRAIN_BATCHES + 10;
        for i in 0..total {
            alerts.put(vec![alert(&format!("A{i}"))]).await.unwrap();
        }
        worker.tick().await;
        assert_eq!(dispatcher.alert_count(), MAX_DRAIN_BATCHES);
        worker.tick().await;
        assert_eq!(dispatcher.alert_count(), total);
        assert_eq!(alerts.lists(), 1);
    }

    #[tokio::test]
    async fn resolved_source_alert_reaches_inhibitor() {
        use crate::config::{InhibitRule, LabelMatcher, MatchType, Matchers};
        let m = |k: &str, v: &str| Matchers(vec![LabelMatcher::new(MatchType::Equal, k, v).unwrap()]);
        let inhibitor = Arc::new(crate::inhibit::Inhibitor::new(&[InhibitRule {
            source_matchers: m("severity", "critical"),
            target_matchers: m("severity", "warning"),
            equal: vec!["job".into()],
            ..Default::default()
        }]));
        let alerts = Arc::new(crate::provider::mem::MemAlerts::new());
        let mut src = alert("S");
        src.labels.insert("severity".into(), "critical".into());
        alerts.put(vec![src.clone()]).await.unwrap();
        let (worker, _) = worker_with_inhibitor(
            fast_root("r"),
            BTreeMap::new(),
            alerts.clone(),
            inhibitor.clone(),
        );
        worker.run_once().await;
        let target = l(&[("alertname", "T"), ("job", "j"), ("severity", "warning")]);
        assert!(inhibitor.mutes(&target));

        alerts.put(vec![resolved_copy(&src)]).await.unwrap();
        worker.run_once().await;
        assert!(!inhibitor.mutes(&target));
        assert_eq!(inhibitor.cache_len(), 1);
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
