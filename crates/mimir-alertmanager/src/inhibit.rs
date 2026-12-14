//! Inhibition engine.
//!
//! Ported from Prometheus Alertmanager's inhibit package. An active source
//! alert suppresses target alerts when the configured equal-label projection
//! matches. Alerts matching both sides of a rule do not inhibit each other.

use crate::config::InhibitRule as ConfigRule;
use crate::provider::{Alert, Fingerprint, Labels};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};

/// Marker retained for compatibility with the Mimir per-tenant integration.
#[derive(Debug, Default)]
pub struct Marker {
    silenced: parking_lot::RwLock<BTreeMap<Fingerprint, BTreeSet<String>>>,
    inhibited: parking_lot::RwLock<BTreeMap<Fingerprint, BTreeSet<String>>>,
}
impl Marker {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set_silenced(&self, fp: Fingerprint, ids: Vec<String>) {
        self.silenced.write().insert(fp, ids.into_iter().collect());
    }
    pub fn set_inhibited(&self, fp: Fingerprint, ids: Vec<String>) {
        self.inhibited.write().insert(fp, ids.into_iter().collect());
    }
    pub fn silenced(&self, fp: Fingerprint) -> Vec<String> {
        self.silenced
            .read()
            .get(&fp)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }
    pub fn inhibited(&self, fp: Fingerprint) -> Vec<String> {
        self.inhibited
            .read()
            .get(&fp)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }
    /// Go `MemMarker.Delete`: forget the given alerts.
    pub fn delete(&self, fps: &[Fingerprint]) {
        let mut silenced = self.silenced.write();
        let mut inhibited = self.inhibited.write();
        for fp in fps {
            silenced.remove(fp);
            inhibited.remove(fp);
        }
    }
    /// Number of tracked (silenced, inhibited) fingerprints.
    pub fn len(&self) -> (usize, usize) {
        (self.silenced.read().len(), self.inhibited.read().len())
    }
    pub fn is_empty(&self) -> bool {
        self.len() == (0, 0)
    }
    /// Go `AlertMarker.Status(fp).State`: unprocessed until the notify
    /// pipeline marked the alert, then suppressed while silenced or
    /// inhibited, else active.
    pub fn state(&self, fp: Fingerprint) -> crate::provider::AlertState {
        let silenced = self.silenced.read();
        let inhibited = self.inhibited.read();
        let muted = |m: &BTreeMap<Fingerprint, BTreeSet<String>>| m.get(&fp).is_some_and(|s| !s.is_empty());
        if muted(&silenced) || muted(&inhibited) {
            crate::provider::AlertState::Suppressed
        } else if silenced.contains_key(&fp) || inhibited.contains_key(&fp) {
            crate::provider::AlertState::Active
        } else {
            crate::provider::AlertState::Unprocessed
        }
    }
}

#[derive(Debug)]
struct Rule {
    source: crate::config::Matchers,
    target: crate::config::Matchers,
    equal: Vec<String>,
    legacy_source_match: BTreeMap<String, String>,
    legacy_source_re: BTreeMap<String, crate::config::Regexp>,
    legacy_target_match: BTreeMap<String, String>,
    legacy_target_re: BTreeMap<String, crate::config::Regexp>,
    cache: parking_lot::RwLock<BTreeMap<Fingerprint, Alert>>,
}
impl Rule {
    fn from_config(c: &ConfigRule) -> Self {
        Self {
            source: c.source_matchers.clone(),
            target: c.target_matchers.clone(),
            equal: c.equal.clone(),
            legacy_source_match: c.source_match.clone(),
            legacy_source_re: c.source_match_re.clone(),
            legacy_target_match: c.target_match.clone(),
            legacy_target_re: c.target_match_re.clone(),
            cache: parking_lot::RwLock::new(BTreeMap::new()),
        }
    }
    fn source_matches(&self, l: &Labels) -> bool {
        legacy_matches(&self.legacy_source_match, &self.legacy_source_re, l)
            && self.source.matches(l)
    }
    fn target_matches(&self, l: &Labels) -> bool {
        legacy_matches(&self.legacy_target_match, &self.legacy_target_re, l)
            && self.target.matches(l)
    }
}
fn legacy_matches(
    m: &BTreeMap<String, String>,
    re: &BTreeMap<String, crate::config::Regexp>,
    l: &Labels,
) -> bool {
    m.iter().all(|(k, v)| l.get(k) == Some(v))
        && re
            .iter()
            .all(|(k, r)| r.regex.is_match(l.get(k).map(String::as_str).unwrap_or("")))
}

/// Runtime inhibitor. Each rule keeps its own cache of source alerts
/// (Go `InhibitRule.scache`).
pub struct Inhibitor {
    rules: Vec<Rule>,
}
impl Inhibitor {
    pub fn new(rules: &[ConfigRule]) -> Self {
        Self {
            rules: rules.iter().map(Rule::from_config).collect(),
        }
    }
    /// Go `Inhibitor.Run`: every alert update, resolved ones included,
    /// replaces the cached copy in each rule whose source matchers match.
    pub fn process_alert(&self, alert: Alert) {
        let fp = alert.fingerprint();
        for rule in &self.rules {
            if rule.source_matches(&alert.labels) {
                rule.cache.write().insert(fp, alert.clone());
            }
        }
    }
    pub fn replace_alerts(&self, alerts: impl IntoIterator<Item = Alert>) {
        for rule in &self.rules {
            rule.cache.write().clear();
        }
        for alert in alerts {
            self.process_alert(alert);
        }
    }
    pub fn mutes(&self, labels: &Labels) -> bool {
        !self.inhibited_by(labels, Utc::now()).is_empty()
    }
    pub fn inhibited_by(&self, labels: &Labels, now: DateTime<Utc>) -> Vec<String> {
        for rule in &self.rules {
            if !rule.target_matches(labels) {
                continue;
            }
            let source_and_target = rule.source_matches(labels);
            let cache = rule.cache.read();
            for alert in cache.values() {
                if alert.resolved_at(now) {
                    continue;
                }
                if source_and_target && rule.target_matches(&alert.labels) {
                    continue;
                }
                if rule
                    .equal
                    .iter()
                    .all(|name| labels.get(name) == alert.labels.get(name))
                {
                    return vec![alert.fingerprint().to_string()];
                }
            }
        }
        Vec::new()
    }
    pub fn mutes_at(&self, labels: &Labels, now: DateTime<Utc>) -> bool {
        !self.inhibited_by(labels, now).is_empty()
    }
    /// Go `inhibitor.gc` (every 15 minutes): drop resolved cache entries.
    pub fn gc(&self, now: DateTime<Utc>) {
        for rule in &self.rules {
            rule.cache.write().retain(|_, a| !a.resolved_at(now));
        }
    }
    /// Total number of cached source alerts across all rules.
    pub fn cache_len(&self) -> usize {
        self.rules.iter().map(|r| r.cache.read().len()).sum()
    }
}

/// Combined muting stage used by dispatch and notification integration.
pub trait Muter: Send + Sync {
    fn mutes(&self, labels: &Labels) -> bool;
}
impl Muter for Inhibitor {
    fn mutes(&self, l: &Labels) -> bool {
        Inhibitor::mutes(self, l)
    }
}
impl Muter for crate::silence::Silencer {
    fn mutes(&self, l: &Labels) -> bool {
        !crate::silence::Silencer::mutes(self, l).is_empty()
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    use crate::config::{LabelMatcher, MatchType, Matchers};
    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect()
    }
    fn alert(l: &Labels) -> Alert {
        let mut a = Alert::default();
        a.labels = l.clone();
        a.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a.ends_at = Utc::now() + chrono::Duration::hours(1);
        a
    }
    #[test]
    fn inhibits_matching_source_and_equal() {
        let rule = ConfigRule {
            source_matchers: Matchers(vec![LabelMatcher::new(
                MatchType::Equal,
                "severity",
                "critical",
            )
            .unwrap()]),
            target_matchers: Matchers(vec![LabelMatcher::new(
                MatchType::Equal,
                "severity",
                "warning",
            )
            .unwrap()]),
            equal: vec!["alertname".into()],
            ..Default::default()
        };
        let ih = Inhibitor::new(&[rule]);
        ih.process_alert(alert(&labels(&[
            ("alertname", "A"),
            ("severity", "critical"),
        ])));
        assert!(ih.mutes(&labels(&[("alertname", "A"), ("severity", "warning")])));
        assert!(!ih.mutes(&labels(&[("alertname", "B"), ("severity", "warning")])));
    }
    fn eq_matchers(pairs: &[(&str, &str)]) -> Matchers {
        Matchers(
            pairs
                .iter()
                .map(|(k, v)| LabelMatcher::new(MatchType::Equal, *k, *v).unwrap())
                .collect(),
        )
    }
    fn rule(source: &[(&str, &str)], target: &[(&str, &str)], equal: &[&str]) -> ConfigRule {
        ConfigRule {
            source_matchers: eq_matchers(source),
            target_matchers: eq_matchers(target),
            equal: equal.iter().map(|s| (*s).to_string()).collect(),
            ..Default::default()
        }
    }
    #[test]
    fn source_alert_cached_for_one_rule_does_not_inhibit_via_another_rule() {
        let a = rule(
            &[("severity", "critical")],
            &[("severity", "warning")],
            &["alertname"],
        );
        let b = rule(
            &[("alertname", "Maintenance")],
            &[("team", "db")],
            &["cluster"],
        );
        let ih = Inhibitor::new(&[a, b]);
        ih.process_alert(alert(&labels(&[
            ("alertname", "Maintenance"),
            ("severity", "info"),
        ])));
        assert!(!ih.mutes(&labels(&[
            ("alertname", "Maintenance"),
            ("severity", "warning"),
        ])));
        assert!(ih.mutes(&labels(&[("team", "db")])));
        assert_eq!(ih.cache_len(), 1);
    }
    #[test]
    fn resolved_source_overwrites_firing_copy() {
        let ih = Inhibitor::new(&[rule(
            &[("severity", "critical")],
            &[("severity", "warning")],
            &["alertname"],
        )]);
        let src = alert(&labels(&[("alertname", "A"), ("severity", "critical")]));
        let target = labels(&[("alertname", "A"), ("severity", "warning")]);
        ih.process_alert(src.clone());
        assert!(ih.mutes(&target));
        let mut resolved = src;
        resolved.ends_at = Utc::now() - chrono::Duration::seconds(1);
        ih.process_alert(resolved);
        assert!(!ih.mutes(&target));
        assert_eq!(ih.cache_len(), 1);
    }
    #[test]
    fn gc_drops_resolved_entries_from_every_rule_cache() {
        let r1 = rule(&[("severity", "critical")], &[("x", "y")], &[]);
        let r2 = rule(&[("severity", "critical")], &[("p", "q")], &[]);
        let ih = Inhibitor::new(&[r1, r2]);
        let mut gone = alert(&labels(&[("alertname", "gone"), ("severity", "critical")]));
        gone.ends_at = Utc::now() - chrono::Duration::seconds(1);
        ih.process_alert(gone);
        ih.process_alert(alert(&labels(&[
            ("alertname", "live"),
            ("severity", "critical"),
        ])));
        assert_eq!(ih.cache_len(), 4);
        ih.gc(Utc::now());
        assert_eq!(ih.cache_len(), 2);
    }
    #[test]
    fn marker_delete_removes_silenced_and_inhibited_entries() {
        let m = Marker::new();
        let (a, b) = (Fingerprint(1), Fingerprint(2));
        m.set_silenced(a, vec!["s".into()]);
        m.set_inhibited(a, vec!["i".into()]);
        m.set_silenced(b, vec![]);
        assert_eq!(m.len(), (2, 1));
        m.delete(&[a]);
        assert_eq!(m.len(), (1, 0));
        assert!(m.silenced(a).is_empty());
        m.delete(&[b]);
        assert!(m.is_empty());
    }
    #[test]
    fn does_not_inhibit_two_sided_match() {
        let rule = ConfigRule {
            source_matchers: Matchers(vec![LabelMatcher::new(
                MatchType::Equal,
                "severity",
                "critical",
            )
            .unwrap()]),
            target_matchers: Matchers(vec![
                LabelMatcher::new(MatchType::Regex, "severity", ".*").unwrap()
            ]),
            ..Default::default()
        };
        let ih = Inhibitor::new(&[rule]);
        let a = alert(&labels(&[("severity", "critical")]));
        ih.process_alert(a.clone());
        assert!(!ih.mutes(&a.labels));
    }
}
