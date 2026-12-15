//! Concrete Alertmanager engine adapter for API v2.
//!
//! This wires the provider, silence store, dispatcher and configuration into
//! the Engine trait used by the HTTP handlers. Integration code may construct
//! one directly or implement Engine for an existing per-tenant Alertmanager.

use super::models::*;
use super::{AlertQuery, ApiError, Engine, Result, SilenceQuery};
use crate::config::{Config, Matchers};
use crate::dispatch::Dispatcher;
use crate::provider::{Alert, AlertProvider, Fingerprint};
use crate::silence::{SilenceState, Silencer, Silences};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub struct AlertmanagerEngine {
    pub alerts: Arc<dyn AlertProvider>,
    pub silences: Arc<Silences>,
    pub dispatcher: Arc<Dispatcher>,
    pub config: Arc<parking_lot::RwLock<Config>>,
    pub silencer: Option<Arc<Silencer>>,
    pub inhibitor: Option<Arc<crate::inhibit::Inhibitor>>,
    pub started_at: DateTime<Utc>,
    pub external_status: Option<AlertmanagerStatus>,
    pub metrics: Option<Arc<crate::tenant_metrics::TenantMetrics>>,
}

impl AlertmanagerEngine {
    pub fn new(
        alerts: Arc<dyn AlertProvider>,
        silences: Arc<Silences>,
        dispatcher: Arc<Dispatcher>,
        config: Arc<parking_lot::RwLock<Config>>,
    ) -> Self {
        Self {
            alerts,
            silences,
            dispatcher,
            config,
            silencer: None,
            inhibitor: None,
            started_at: Utc::now(),
            external_status: None,
            metrics: None,
        }
    }
    fn status_for(&self, alert: &Alert) -> (Vec<String>, Vec<String>) {
        let mut silenced = Vec::new();
        let mut inhibited = Vec::new();
        if let Some(s) = &self.silencer {
            silenced = s.mutes(&alert.labels);
        }
        if let Some(i) = &self.inhibitor {
            inhibited = i.inhibited_by(&alert.labels, Utc::now());
        }
        (silenced, inhibited)
    }
    fn matches(
        matchers: &[crate::config::LabelMatcher],
        labels: &BTreeMap<String, String>,
    ) -> bool {
        matchers
            .iter()
            .all(|m| m.matches(labels.get(&m.name).map(String::as_str).unwrap_or("")))
    }
    fn receiver_name(&self, name: &str) -> Option<crate::config::Receiver> {
        self.config
            .read()
            .receivers
            .iter()
            .find(|r| r.name == name)
            .cloned()
    }
    fn route_receivers(&self, alert: &Alert) -> Vec<String> {
        let unique: BTreeSet<String> = self
            .dispatcher
            .route
            .matches(&alert.labels)
            .into_iter()
            .map(|r| r.opts.receiver.clone())
            .collect();
        unique.into_iter().collect()
    }
    fn alert_matches(&self, alert: &Alert, q: &AlertQuery, p: &ParsedAlertQuery) -> bool {
        let now = Utc::now();
        if alert.ends_at <= now {
            return false;
        }
        if !Self::matches(&p.matchers, &alert.labels) {
            return false;
        }
        let (sil, inh) = self.status_for(alert);
        let state = if !sil.is_empty() || !inh.is_empty() {
            "suppressed"
        } else {
            "active"
        };
        if state == "active" && !q.active {
            return false;
        }
        if state == "suppressed" && !q.silenced && !sil.is_empty() {
            return false;
        }
        if state == "suppressed" && !q.inhibited && !inh.is_empty() {
            return false;
        }
        if let Some(re) = &p.receiver {
            if !self.route_receivers(alert).iter().any(|r| re.is_match(r)) {
                return false;
            }
        }
        if !p.receiver_matchers.is_empty() {
            let ms = &p.receiver_matchers;
            let receivers = self.route_receivers(alert);
            if !receivers.iter().any(|r| {
                self.receiver_name(r)
                    .is_some_and(|rc| Self::matches(ms, &rc.labels))
            }) {
                return false;
            }
        }
        true
    }
}

struct ParsedAlertQuery {
    matchers: Vec<crate::config::LabelMatcher>,
    receiver: Option<regex::Regex>,
    receiver_matchers: Vec<crate::config::LabelMatcher>,
}

/// Go `getAlertsHandler` / `getAlertGroupsHandler` parameter validation,
/// in upstream order, with upstream 400 payloads.
fn parse_alert_query(q: &AlertQuery) -> Result<ParsedAlertQuery> {
    let matchers = parse_matchers(&q.filters).map_err(ApiError::BadRequest)?;
    let receiver = match &q.receiver {
        Some(re) => Some(regex::Regex::new(&format!("^(?:{re})$")).map_err(|e| {
            ApiError::BadRequest(format!("failed to parse receiver param: {e}"))
        })?),
        None => None,
    };
    let receiver_matchers = parse_matchers(&q.receiver_matchers).map_err(|e| {
        ApiError::BadRequest(format!("failed to parse receiver_matchers param: {e}"))
    })?;
    Ok(ParsedAlertQuery {
        matchers,
        receiver,
        receiver_matchers,
    })
}

fn parse_matchers(
    lines: &[String],
) -> std::result::Result<Vec<crate::config::LabelMatcher>, String> {
    lines
        .iter()
        .map(|line| crate::config::parse_matcher_fallback(line))
        .collect()
}

#[async_trait::async_trait]
impl Engine for AlertmanagerEngine {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>> {
        let parsed = parse_alert_query(&filter)?;
        let alerts = self
            .alerts
            .list()
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        let mut out = Vec::new();
        for alert in &alerts {
            if !self.alert_matches(alert, &filter, &parsed) {
                continue;
            }
            let (sil, inh) = self.status_for(alert);
            out.push(super::to_gettable(
                alert,
                sil,
                inh,
                self.route_receivers(alert),
                Vec::new(),
            ));
        }
        out.sort_by(|a, b| a.fingerprint.cmp(&b.fingerprint));
        Ok(out)
    }
    async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()> {
        let now = Utc::now();
        let resolve = self.config.read().global.resolve_timeout;
        let mut all = Vec::new();
        for p in &alerts {
            let mut a = crate::api::v2::models::postable_to_provider(p);
            a.updated_at = now;
            if a.starts_at.timestamp() == 0 {
                a.starts_at = if p.ends_at.is_some() { a.ends_at } else { now };
            }
            if a.ends_at.timestamp() == 0 {
                a.timeout = true;
                a.ends_at = now
                    + chrono::Duration::from_std(resolve)
                        .unwrap_or_else(|_| chrono::Duration::minutes(5));
            }
            if let Some(m) = &self.metrics {
                if a.ends_at > Utc::now() {
                    m.api.firing.inc();
                } else {
                    m.api.resolved.inc();
                }
            }
            all.push(a);
        }
        let mut out = Vec::with_capacity(all.len());
        let mut validation_errs = Vec::new();
        for mut a in all {
            a.labels.retain(|_, v| !v.is_empty());
            if let Err(e) = validate_alert(&a) {
                validation_errs.push(e);
                if let Some(m) = &self.metrics {
                    m.api.invalid.inc();
                }
                continue;
            }
            out.push(a);
        }
        self.alerts
            .put(out.clone())
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        if !validation_errs.is_empty() {
            return Err(ApiError::BadRequest(validation_errs.join("\n")));
        }
        Ok(())
    }
    async fn alert_groups(&self, filter: AlertQuery) -> Result<Vec<AlertGroup>> {
        let parsed = parse_alert_query(&filter)?;
        let groups = self.dispatcher.groups_filtered(|_, _| true);
        // Go Dispatcher.Groups collects all matched route receivers per alert
        // fingerprint across all route-filtered groups (including continue: true).
        let mut matched_groups = Vec::with_capacity(groups.len());
        let mut all_receivers: BTreeMap<Fingerprint, BTreeSet<String>> = BTreeMap::new();
        for g in groups {
            if let Some(re) = &parsed.receiver {
                if !re.is_match(&g.receiver) {
                    continue;
                }
            }
            if !parsed.receiver_matchers.is_empty() {
                let matches_receiver = self
                    .receiver_name(&g.receiver)
                    .is_some_and(|rc| Self::matches(&parsed.receiver_matchers, &rc.labels));
                if !matches_receiver {
                    continue;
                }
            }
            let matching_alerts: Vec<Alert> = g
                .alerts
                .iter()
                .filter(|a| self.alert_matches(a, &filter, &parsed))
                .cloned()
                .collect();
            if matching_alerts.is_empty() {
                continue;
            }
            for a in &matching_alerts {
                all_receivers
                    .entry(a.fingerprint())
                    .or_default()
                    .insert(g.receiver.clone());
            }
            matched_groups.push((g, matching_alerts));
        }
        let mut out = Vec::with_capacity(matched_groups.len());
        for (g, matching_alerts) in matched_groups {
            let muted_by = self.dispatcher.group_muted_by(&g.storage_key);
            if !filter.muted && !muted_by.is_empty() {
                continue;
            }
            let mut alerts = Vec::with_capacity(matching_alerts.len());
            for a in &matching_alerts {
                let (sil, inh) = self.status_for(a);
                let receivers = all_receivers
                    .get(&a.fingerprint())
                    .map(|set| set.iter().cloned().collect())
                    .unwrap_or_else(|| vec![g.receiver.clone()]);
                alerts.push(super::to_gettable(a, sil, inh, receivers, muted_by.clone()));
            }
            out.push(AlertGroup {
                labels: g.labels,
                receiver: ReceiverReference { name: g.receiver },
                route_labels: g.route_labels,
                alerts,
            });
        }
        Ok(out)
    }
    async fn silences(&self, filter: SilenceQuery) -> Result<Vec<GettableSilence>> {
        let mut states = Vec::new();
        if filter.active {
            states.push(SilenceState::Active);
        }
        if filter.expired {
            states.push(SilenceState::Expired);
        }
        if filter.pending {
            states.push(SilenceState::Pending);
        }
        let ms = parse_matchers(&filter.filters).map_err(ApiError::BadRequest)?;
        let (sils, _) = self
            .silences
            .query(&crate::silence::Query::default().states(&states));
        let mut out = Vec::new();
        for s in sils {
            if !ms.is_empty() && !check_silence_matches(&s, &ms) {
                continue;
            }
            out.push(from_proto_silence(&s));
        }
        sort_silences(&mut out);
        Ok(out)
    }
    async fn silence(&self, id: String) -> Result<GettableSilence> {
        self.silences
            .get(&id)
            .map(|s| from_proto_silence(&s))
            .ok_or_else(|| ApiError::NotFound("silence not found".into()))
    }
    async fn set_silence(&self, silence: PostableSilence) -> Result<String> {
        let now = Utc::now();
        if silence.silence.starts_at >= silence.silence.ends_at {
            return Err(ApiError::BadRequest(
                "Failed to create silence: start time must be before end time".into(),
            ));
        }
        if silence.silence.ends_at < now {
            return Err(ApiError::BadRequest(
                "Failed to create silence: end time can't be in the past".into(),
            ));
        }
        let proto = to_proto_silence(&silence).map_err(ApiError::BadRequest)?;
        self.silences.set_at(proto, now).map_err(|e| match e {
            crate::silence::Error::NotFound => ApiError::NotFound(e.to_string()),
            _ => ApiError::BadRequest(e.to_string()),
        })
    }
    async fn delete_silence(&self, id: String) -> Result<()> {
        self.silences.expire(&id).map_err(|e| match e {
            crate::silence::Error::NotFound => ApiError::NotFound(e.to_string()),
            _ => ApiError::Internal(e.to_string()),
        })
    }
    async fn receivers(&self, receiver_matchers: Vec<String>) -> Result<Vec<Receiver>> {
        let matchers = parse_matchers(&receiver_matchers).map_err(|e| {
            ApiError::BadRequest(format!("failed to parse receiver_matchers param: {e}"))
        })?;
        let cfg = self.config.read();
        let mut out = Vec::new();
        for r in &cfg.receivers {
            if !matchers.is_empty() && !Self::matches(&matchers, &r.labels) {
                continue;
            }
            out.push(Receiver {
                name: r.name.clone(),
                labels: r.labels.clone(),
            });
        }
        Ok(out)
    }
    async fn status(&self) -> Result<AlertmanagerStatus> {
        if let Some(s) = &self.external_status {
            return Ok(s.clone());
        }
        let original = self.config.read().go_yaml();
        // Mimir hands the API a `NilPeer` (name "", status "ready", no peers)
        // and never sets prometheus/common/version, so only GoVersion
        // (`runtime.Version()`) is filled.
        Ok(AlertmanagerStatus {
            cluster: ClusterStatus {
                name: String::new(),
                status: "ready".into(),
                peers: vec![],
            },
            version_info: VersionInfo {
                version: String::new(),
                revision: String::new(),
                branch: String::new(),
                build_user: String::new(),
                build_date: String::new(),
                go_version: mimir_config::go_version_str().to_string(),
            },
            config: super::models::Config { original },
            uptime: self.started_at,
        })
    }
}

fn check_silence_matches(
    s: &crate::silence::Silence,
    matchers: &[crate::config::LabelMatcher],
) -> bool {
    let sets = if s.matcher_sets.is_empty() {
        vec![crate::silence::MatcherSet {
            matchers: s.matchers.clone(),
        }]
    } else {
        s.matcher_sets.clone()
    };
    sets.iter().any(|set| {
        matchers.iter().all(|wanted| {
            set.matchers.iter().any(|m| {
                let ty = crate::silence::MatcherType::try_from(m.r#type).ok();
                wanted.name == m.name
                    && wanted.value == m.pattern
                    && matches!(
                        (wanted.match_type, ty),
                        (
                            crate::config::MatchType::Equal,
                            Some(crate::silence::MatcherType::Equal)
                        ) | (
                            crate::config::MatchType::Regex,
                            Some(crate::silence::MatcherType::Regexp)
                        ) | (
                            crate::config::MatchType::NotEqual,
                            Some(crate::silence::MatcherType::NotEqual)
                        ) | (
                            crate::config::MatchType::NotRegex,
                            Some(crate::silence::MatcherType::NotRegexp)
                        )
                    )
            })
        })
    })
}

// Keep these imports used in older integration call sites.
#[allow(dead_code)]
fn _types(_: Fingerprint, _: BTreeSet<String>, _: Matchers) {}

/// Go `alert.Alert.Validate` + `compat.IsValidLabelName`: honors
/// `utf8_strict_mode` (any non-empty valid UTF-8 name when enabled, classic
/// ASCII `[a-zA-Z_][a-zA-Z0-9_]*` otherwise).
fn validate_alert(a: &Alert) -> std::result::Result<(), String> {
    validate_alert_with_mode(a, crate::config::utf8_strict_mode())
}

fn validate_alert_with_mode(a: &Alert, utf8_strict: bool) -> std::result::Result<(), String> {
    if a.ends_at < a.starts_at {
        return Err("start time must be before end time".into());
    }
    if a.labels.is_empty() {
        return Err("at least one label pair required".into());
    }
    let valid_name = |name: &str| {
        if utf8_strict {
            !name.is_empty()
        } else {
            let mut b = name.bytes();
            matches!(b.next(), Some(c) if c.is_ascii_alphabetic() || c == b'_')
                && b.all(|c| c.is_ascii_alphanumeric() || c == b'_')
        }
    };
    if let Some(name) = a.labels.keys().find(|n| !valid_name(n)) {
        return Err(format!("invalid label set: invalid name {name:?}"));
    }
    if let Some(name) = a.annotations.keys().find(|n| !valid_name(n)) {
        return Err(format!("invalid annotations: invalid name {name:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::mem::MemAlerts;
    #[tokio::test]
    async fn concrete_engine_lists_alerts() {
        let p = Arc::new(MemAlerts::new());
        let mut a = Alert::default();
        a.labels.insert("alertname".into(), "A".into());
        a.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a.ends_at = Utc::now() + chrono::Duration::hours(1);
        p.put(vec![a]).await.unwrap();
        let cfg = Config::load(
            "route:
  receiver: r
receivers:
- name: r
",
        )
        .unwrap();
        let d = Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        );
        d.process(p.list().await.unwrap());
        let e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            Arc::new(d),
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        let alerts = e.alerts(AlertQuery::default()).await.unwrap();
        assert_eq!(alerts.len(), 1);
        assert_eq!(
            alerts[0].labels.get("alertname").map(String::as_str),
            Some("A")
        );
    }
    struct RejectAll;
    impl crate::provider::mem::AlertStoreCallback for RejectAll {
        fn pre_store(&self, _: &Alert, _: bool) -> std::result::Result<(), String> {
            Err("too many alerts".into())
        }
        fn post_store(&self, _: &Alert, _: bool) {}
        fn post_delete(&self, _: &Alert) {}
    }
    fn postable(name: &str) -> PostableAlert {
        PostableAlert {
            labels: [("alertname".to_string(), name.to_string())].into(),
            annotations: BTreeMap::new(),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        }
    }
    fn engine_with(p: Arc<MemAlerts>) -> (AlertmanagerEngine, Arc<Dispatcher>) {
        let cfg = Config::load(
            "route:
  receiver: r
receivers:
- name: r
",
        )
        .unwrap();
        let d = Arc::new(Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        let e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            d.clone(),
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        (e, d)
    }
    #[tokio::test]
    async fn post_alerts_leaves_routing_to_the_store_subscription() {
        let p = Arc::new(MemAlerts::new());
        let (e, d) = engine_with(p.clone());
        e.post_alerts(vec![postable("A")]).await.unwrap();
        assert_eq!(p.list().await.unwrap().len(), 1);
        assert_eq!(d.alert_count(), 0);
    }
    #[tokio::test]
    async fn post_alerts_rejected_by_the_store_never_reach_the_dispatcher() {
        let p = Arc::new(MemAlerts::new());
        p.set_callback(Arc::new(RejectAll));
        let (e, d) = engine_with(p.clone());
        e.post_alerts(vec![postable("A")]).await.unwrap();
        assert!(p.list().await.unwrap().is_empty());
        assert_eq!(d.alert_count(), 0);
        assert!(d.groups().is_empty());
    }
    #[tokio::test]
    async fn concrete_engine_manages_silences() {
        let p = Arc::new(MemAlerts::new());
        let cfg = Config::load(
            "route:
  receiver: r
receivers:
- name: r
",
        )
        .unwrap();
        let d = Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        );
        let e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            Arc::new(d),
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        let id = e
            .set_silence(PostableSilence {
                id: String::new(),
                silence: Silence {
                    matchers: vec![Matcher {
                        name: "alertname".into(),
                        value: "A".into(),
                        is_regex: false,
                        is_equal: true,
                    }],
                    starts_at: Utc::now(),
                    ends_at: Utc::now() + chrono::Duration::hours(1),
                    created_by: "me".into(),
                    comment: "c".into(),
                    annotations: BTreeMap::new(),
                },
            })
            .await
            .unwrap();
        assert!(!id.is_empty());
        assert_eq!(e.silences(SilenceQuery::default()).await.unwrap().len(), 1);
        e.delete_silence(id).await.unwrap();
    }

    #[tokio::test]
    async fn post_alerts_accepts_utf8_and_dotted_label_names_in_utf8_strict_mode() {
        struct ModeGuard(bool);
        impl Drop for ModeGuard {
            fn drop(&mut self) {
                crate::config::set_utf8_strict_mode(self.0);
            }
        }
        let _guard = ModeGuard(crate::config::utf8_strict_mode());

        let p = Arc::new(MemAlerts::new());
        let (e, _d) = engine_with(p.clone());
        let utf8_alert = PostableAlert {
            labels: BTreeMap::from([
                ("alertname".into(), "Utf8Alert".into()),
                ("env".into(), "prod".into()),
                ("service.name".into(), "payments-🚀".into()),
            ]),
            annotations: BTreeMap::from([("meta.note".into(), "ok".into())]),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        };

        // Classic mode rejects dotted label names.
        crate::config::set_utf8_strict_mode(false);
        let err = e.post_alerts(vec![utf8_alert.clone()]).await.unwrap_err();
        assert!(err.to_string().contains("service.name"), "{err}");

        // UTF-8 strict mode accepts dotted/UTF-8 label & annotation names.
        crate::config::set_utf8_strict_mode(true);
        e.post_alerts(vec![utf8_alert]).await.unwrap();
        let stored = p.list().await.unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(
            stored[0].labels.get("service.name").map(String::as_str),
            Some("payments-🚀")
        );
    }

    #[tokio::test]
    async fn alert_groups_include_all_continue_route_receivers() {
        let cfg = Config::load(
            r#"
route:
  receiver: root-wh
  group_by: [alertname]
  routes:
  - receiver: default-wh
    continue: true
    matchers: [env="prod"]
  - receiver: custom-tmpl-wh
    matchers: [env="prod"]
receivers:
- name: root-wh
- name: default-wh
- name: custom-tmpl-wh
"#,
        )
        .unwrap();
        let p = Arc::new(MemAlerts::new());
        let mut a = Alert::default();
        a.labels.insert("alertname".into(), "NormalFiring".into());
        a.labels.insert("env".into(), "prod".into());
        a.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a.ends_at = Utc::now() + chrono::Duration::hours(1);
        p.put(vec![a.clone()]).await.unwrap();
        let d = Arc::new(Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        d.process(vec![a]);
        let e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            d,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        let groups = e
            .alert_groups(AlertQuery::from_groups_query(None))
            .await
            .unwrap();
        assert_eq!(groups.len(), 2);
        for g in &groups {
            assert_eq!(g.alerts.len(), 1);
            let names: Vec<&str> = g.alerts[0]
                .receivers
                .iter()
                .map(|r| r.name.as_str())
                .collect();
            assert_eq!(names, vec!["custom-tmpl-wh", "default-wh"]);
        }
    }
}
