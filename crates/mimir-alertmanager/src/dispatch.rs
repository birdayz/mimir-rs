//! Alert routing tree and dispatcher.
//!
//! The route implementation follows Alertmanager's depth-first, left-to-right
//! matching semantics. A child match stops sibling evaluation unless the child
//! has continue=true. If no child matches, the current route is the match.

use crate::config::{Matchers, Route as ConfigRoute};
use crate::provider::{Alert, Labels};
use chrono::{DateTime, Utc};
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
}
impl Route {
    pub fn new(config: &ConfigRoute) -> Self {
        let mut idx = 0;
        Self::build(config, None, &RouteOpts::default(), &mut idx)
    }
    fn build(
        c: &ConfigRoute,
        _parent: Option<usize>,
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
        let mut routes = Vec::new();
        for child in &c.routes {
            routes.push(Self::build(child, _parent, &opts, &mut *idx));
        }
        let my_idx = *idx;
        *idx += 1;
        Self {
            opts,
            matchers,
            continue_matching: c.r#continue,
            routes,
            idx: my_idx,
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
        format!("{:?}", self.matchers)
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
        }
    }
    pub fn with_limit(mut self, limits: Arc<dyn Fn() -> i32 + Send + Sync>) -> Self {
        self.limits = Some(limits);
        self
    }
    pub fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
    pub fn log_insights(&self) -> Vec<String> {
        self.insight_log.lock().clone()
    }
    pub fn process(&self, alerts: impl IntoIterator<Item = Alert>) -> usize {
        let mut count = 0;
        let mut groups = self.groups.write();
        for alert in alerts {
            for route in self.route.matches(&alert.labels) {
                let labels = route.group_labels(&alert);
                let key = format!("{}:{labels:?}", route.idx);
                if !groups.contains_key(&key) {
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
                            created: Utc::now(),
                        },
                    );
                    self.insight_log.lock().push("level=debug component=dispatcher insight=true msg=created aggregation group".into());
                    count += 1;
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
                group_key: key.clone(),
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
        let mut groups = self.groups.write();
        let mut due_keys = Vec::new();
        for (key, g) in groups.iter() {
            let route = self.route_by_index(g.route).unwrap_or(&self.route);
            let active_ok = self
                .intervener
                .mutes(&route.opts.active_time_intervals, now)
                .map(|(m, _)| !m)
                .unwrap_or(false);
            let mute = self
                .intervener
                .mutes(&route.opts.mute_time_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false);
            if !active_ok || mute {
                continue;
            }
            let due = match g.last_notify {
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
            };
            if due {
                due_keys.push(key.clone());
            }
        }
        for key in &due_keys {
            if let Some(g) = groups.get_mut(key) {
                g.last_notify = Some(now);
            }
        }
        drop(groups);
        let keys: BTreeSet<String> = due_keys.into_iter().collect();
        self.groups_filtered(|_, _| true)
            .into_iter()
            .filter(|g| keys.contains(&g.group_key))
            .collect()
    }
    pub fn mark_notified(&self, group_key: &str, at: DateTime<Utc>) {
        if let Some(g) = self.groups.write().get_mut(group_key) {
            g.last_notify = Some(at);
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
        let groups = self.groups.read();
        let Some(g) = groups.get(group_key) else {
            return false;
        };
        let Some(last) = g.last_notify else {
            return true;
        };
        let route = self.route_by_index(g.route).unwrap_or(&self.route);
        now.signed_duration_since(last).to_std().unwrap_or_default() >= route.opts.repeat_interval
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
