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

/// Runtime source-alert cache for inhibition rules.
pub struct Inhibitor {
    rules: Vec<Rule>,
    alerts: parking_lot::RwLock<BTreeMap<Fingerprint, Alert>>,
}
impl Inhibitor {
    pub fn new(rules: &[ConfigRule]) -> Self {
        Self {
            rules: rules.iter().map(Rule::from_config).collect(),
            alerts: parking_lot::RwLock::new(BTreeMap::new()),
        }
    }
    pub fn process_alert(&self, alert: Alert) {
        if self.rules.iter().any(|r| r.source_matches(&alert.labels)) {
            self.alerts.write().insert(alert.fingerprint(), alert);
        }
    }
    pub fn replace_alerts(&self, alerts: impl IntoIterator<Item = Alert>) {
        let mut guard = self.alerts.write();
        guard.clear();
        for alert in alerts {
            if self.rules.iter().any(|r| r.source_matches(&alert.labels)) {
                guard.insert(alert.fingerprint(), alert);
            }
        }
    }
    pub fn mutes(&self, labels: &Labels) -> bool {
        !self.inhibited_by(labels, Utc::now()).is_empty()
    }
    pub fn inhibited_by(&self, labels: &Labels, now: DateTime<Utc>) -> Vec<String> {
        let alerts = self.alerts.read();
        for rule in &self.rules {
            if !rule.target_matches(labels) {
                continue;
            }
            let source_and_target = rule.source_matches(labels);
            for alert in alerts.values() {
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
    pub fn gc(&self) {
        self.alerts.write().retain(|_, a| !a.resolved());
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
