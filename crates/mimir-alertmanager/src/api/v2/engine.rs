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
    pub utf8_strict_mode: Option<bool>,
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
            utf8_strict_mode: None,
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
    /// Go `api/v2/api.go:318-322`: preserve exact matched route order and
    /// multiplicity without sorting or deduplicating.
    fn route_receivers(&self, alert: &Alert) -> Vec<String> {
        self.dispatcher
            .route
            .matches(&alert.labels)
            .into_iter()
            .map(|r| r.opts.receiver.clone())
            .collect()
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
fn parse_alert_query(q: &AlertQuery, utf8_strict: bool) -> Result<ParsedAlertQuery> {
    let matchers = parse_matchers(&q.filters, utf8_strict).map_err(ApiError::BadRequest)?;
    let receiver = match &q.receiver {
        Some(re) => Some(regex::Regex::new(&format!("^(?:{re})$")).map_err(|e| {
            ApiError::BadRequest(format!("failed to parse receiver param: {e}"))
        })?),
        None => None,
    };
    let receiver_matchers = parse_matchers(&q.receiver_matchers, utf8_strict).map_err(|e| {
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
    utf8_strict: bool,
) -> std::result::Result<Vec<crate::config::LabelMatcher>, String> {
    lines
        .iter()
        .map(|line| crate::config::parse_matcher_with_mode(line, utf8_strict))
        .collect()
}

impl AlertmanagerEngine {
    fn is_utf8_strict_mode(&self) -> bool {
        self.utf8_strict_mode
            .unwrap_or_else(crate::config::utf8_strict_mode)
    }
}

#[async_trait::async_trait]
impl Engine for AlertmanagerEngine {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>> {
        let parsed = parse_alert_query(&filter, self.is_utf8_strict_mode())?;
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
            if crate::util::is_go_zero_time(a.starts_at) {
                a.starts_at = if !crate::util::is_go_zero_time(a.ends_at) {
                    a.ends_at
                } else {
                    now
                };
            }
            if crate::util::is_go_zero_time(a.ends_at) {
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
        let utf8_strict = self
            .utf8_strict_mode
            .unwrap_or_else(crate::config::utf8_strict_mode);
        let mut out = Vec::with_capacity(all.len());
        let mut validation_errs = Vec::new();
        for mut a in all {
            a.labels.retain(|_, v| !v.is_empty());
            if let Err(e) = validate_alert_with_mode(&a, utf8_strict) {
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
        let parsed = parse_alert_query(&filter, self.is_utf8_strict_mode())?;
        let groups = self.dispatcher.groups_filtered(|_, _| true);
        // Go Dispatcher.Groups (dispatch/dispatch.go:378-386,418-420): append
        // each matched route's receiver per fingerprint, then sort the Vec
        // while preserving duplicates.
        let mut matched_groups = Vec::with_capacity(groups.len());
        let mut all_receivers: BTreeMap<Fingerprint, Vec<String>> = BTreeMap::new();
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
                    .push(g.receiver.clone());
            }
            matched_groups.push((g, matching_alerts));
        }
        for receivers in all_receivers.values_mut() {
            receivers.sort();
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
                    .cloned()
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
        let ms = parse_matchers(&filter.filters, self.is_utf8_strict_mode())
            .map_err(ApiError::BadRequest)?;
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
        // Go validateSilence validates each matcher completely (name first,
        // then regex/value) before moving to the next matcher, so a bad
        // regex at index 0 is reported before a bad name at index 1. The
        // mode-aware name check therefore lives in the store's per-matcher
        // validator (silence.rs) to keep that order exact.
        let utf8_strict = self.is_utf8_strict_mode();
        let mut proto = to_proto_silence(&silence).map_err(ApiError::BadRequest)?;
        self.silences
            .set_mut_at_with_mode(&mut proto, now, utf8_strict)
            .map_err(|e| match e {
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
        let matchers = parse_matchers(&receiver_matchers, self.is_utf8_strict_mode()).map_err(|e| {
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
        // Per-engine mode avoids mutating process-wide atomic during parallel tests (F24).
        let p_classic = Arc::new(MemAlerts::new());
        let (mut classic, _d1) = engine_with(p_classic.clone());
        classic.utf8_strict_mode = Some(false);

        let p_strict = Arc::new(MemAlerts::new());
        let (mut strict, _d2) = engine_with(p_strict.clone());
        strict.utf8_strict_mode = Some(true);

        // Non-ASCII Unicode label key (F25).
        let unicode_label = PostableAlert {
            labels: BTreeMap::from([
                ("alertname".into(), "Utf8LabelAlert".into()),
                ("sérvice.🚀".into(), "payments".into()),
            ]),
            annotations: BTreeMap::new(),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        };
        let err = classic
            .post_alerts(vec![unicode_label.clone()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("sérvice.🚀"), "{err}");
        strict.post_alerts(vec![unicode_label]).await.unwrap();

        // Valid ASCII labels with non-ASCII Unicode annotation key (F25).
        let unicode_ann = PostableAlert {
            labels: BTreeMap::from([("alertname".into(), "Utf8AnnAlert".into())]),
            annotations: BTreeMap::from([("nōte.🚀".into(), "ok".into())]),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        };
        let err = classic
            .post_alerts(vec![unicode_ann.clone()])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("invalid annotations"), "{err}");
        strict.post_alerts(vec![unicode_ann]).await.unwrap();

        // Empty label key and empty annotation key must still be rejected in strict mode (F25).
        let empty_label = PostableAlert {
            labels: BTreeMap::from([("".into(), "v".into()), ("alertname".into(), "E".into())]),
            annotations: BTreeMap::new(),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        };
        assert!(strict.post_alerts(vec![empty_label]).await.is_err());

        let empty_ann = PostableAlert {
            labels: BTreeMap::from([("alertname".into(), "EA".into())]),
            annotations: BTreeMap::from([("".into(), "v".into())]),
            starts_at: Some(Utc::now() - chrono::Duration::minutes(1)),
            ends_at: Some(Utc::now() + chrono::Duration::hours(1)),
            generator_url: String::new(),
        };
        assert!(strict.post_alerts(vec![empty_ann]).await.is_err());

        let stored = p_strict.list().await.unwrap();
        assert_eq!(stored.len(), 2);
        // F26: verify exact persisted UTF-8 label and annotation keys/values.
        let lbl_alert = stored
            .iter()
            .find(|a| a.labels.get("alertname").map(String::as_str) == Some("Utf8LabelAlert"))
            .expect("Utf8LabelAlert persisted");
        assert_eq!(
            lbl_alert.labels.get("sérvice.🚀").map(String::as_str),
            Some("payments")
        );
        let ann_alert = stored
            .iter()
            .find(|a| a.labels.get("alertname").map(String::as_str) == Some("Utf8AnnAlert"))
            .expect("Utf8AnnAlert persisted");
        assert_eq!(
            ann_alert.annotations.get("nōte.🚀").map(String::as_str),
            Some("ok")
        );
    }

    #[tokio::test]
    async fn explicit_unix_epoch_ends_at_stays_resolved_and_not_firing() {
        // F6/F7: explicit endsAt of "" or "1970-01-01" parses to Unix epoch and must
        // NOT be replaced with now + resolve_timeout.
        let p = Arc::new(MemAlerts::new());
        let (e, _d) = engine_with(p.clone());
        let epoch_from_empty = crate::api::v2::models::parse_strfmt_datetime("").unwrap();
        let epoch_from_date = crate::api::v2::models::parse_strfmt_datetime("1970-01-01").unwrap();
        assert_eq!(epoch_from_empty, DateTime::<Utc>::UNIX_EPOCH);
        assert_eq!(epoch_from_date, DateTime::<Utc>::UNIX_EPOCH);

        e.post_alerts(vec![
            PostableAlert {
                labels: BTreeMap::from([("alertname".into(), "EpochEmpty".into())]),
                annotations: BTreeMap::new(),
                starts_at: None,
                ends_at: Some(epoch_from_empty),
                generator_url: String::new(),
            },
            PostableAlert {
                labels: BTreeMap::from([("alertname".into(), "EpochDate".into())]),
                annotations: BTreeMap::new(),
                starts_at: Some(epoch_from_date),
                ends_at: Some(epoch_from_date),
                generator_url: String::new(),
            },
            PostableAlert {
                labels: BTreeMap::from([("alertname".into(), "OmittedEnds".into())]),
                annotations: BTreeMap::new(),
                starts_at: None,
                ends_at: None,
                generator_url: String::new(),
            },
        ])
        .await
        .unwrap();

        let stored = p.list().await.unwrap();
        assert_eq!(stored.len(), 3);
        let a_empty = stored
            .iter()
            .find(|a| a.labels.get("alertname").map(String::as_str) == Some("EpochEmpty"))
            .unwrap();
        assert_eq!(a_empty.ends_at, DateTime::<Utc>::UNIX_EPOCH);
        assert_eq!(a_empty.starts_at, DateTime::<Utc>::UNIX_EPOCH);
        assert!(a_empty.resolved());

        let a_date = stored
            .iter()
            .find(|a| a.labels.get("alertname").map(String::as_str) == Some("EpochDate"))
            .unwrap();
        assert_eq!(a_date.ends_at, DateTime::<Utc>::UNIX_EPOCH);
        assert!(a_date.resolved());

        let a_omitted = stored
            .iter()
            .find(|a| a.labels.get("alertname").map(String::as_str) == Some("OmittedEnds"))
            .unwrap();
        assert!(!a_omitted.resolved());
        assert!(a_omitted.ends_at > Utc::now());
    }

    #[tokio::test]
    async fn alerts_and_groups_preserve_receiver_order_multiplicity_and_filtering() {
        // Reversed lexical order (z-wh then a-wh), duplicate receiver (dup-wh twice),
        // and two distinct fingerprints matching different subsets (F4, F23, F26).
        let cfg = Config::load(
            r#"
route:
  receiver: root-wh
  group_by: [alertname]
  routes:
  - receiver: z-wh
    group_by: [grp_a]
    continue: true
    matchers: [env="prod"]
  - receiver: a-wh
    group_by: [grp_z]
    continue: true
    matchers: [env="prod"]
  - receiver: dup-wh
    continue: true
    matchers: [tier="dup"]
  - receiver: dup-wh
    matchers: [tier="dup"]
receivers:
- name: root-wh
- name: z-wh
- name: a-wh
- name: dup-wh
"#,
        )
        .unwrap();
        let p = Arc::new(MemAlerts::new());
        let mut a1 = Alert::default();
        a1.labels.insert("alertname".into(), "ProdAlert".into());
        a1.labels.insert("env".into(), "prod".into());
        a1.labels.insert("grp_a".into(), "first".into());
        a1.labels.insert("grp_z".into(), "second".into());
        a1.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a1.ends_at = Utc::now() + chrono::Duration::hours(1);

        let mut a2 = Alert::default();
        a2.labels.insert("alertname".into(), "DupAlert".into());
        a2.labels.insert("tier".into(), "dup".into());
        a2.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a2.ends_at = Utc::now() + chrono::Duration::hours(1);

        p.put(vec![a1.clone(), a2.clone()]).await.unwrap();
        let d = Arc::new(Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        d.process(vec![a1, a2]);
        let e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            d,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );

        // GET /api/v2/alerts preserves route traversal order (z-wh, a-wh) and multiplicity (dup-wh, dup-wh).
        let all_alerts = e.alerts(AlertQuery::from_query(None)).await.unwrap();
        let by_name = |name: &str| -> Vec<String> {
            all_alerts
                .iter()
                .find(|a| a.labels.get("alertname").map(String::as_str) == Some(name))
                .unwrap()
                .receivers
                .iter()
                .map(|r| r.name.clone())
                .collect()
        };
        assert_eq!(by_name("ProdAlert"), vec!["z-wh", "a-wh"]);
        assert_eq!(by_name("DupAlert"), vec!["dup-wh", "dup-wh"]);

        // GET /api/v2/alerts/groups sorts per-fingerprint receivers while preserving duplicates,
        // without leaking receivers across fingerprints.
        let all_groups = e
            .alert_groups(AlertQuery::from_groups_query(None))
            .await
            .unwrap();
        let prod_groups: Vec<_> = all_groups
            .iter()
            .filter(|g| g.alerts.iter().any(|a| a.labels.get("alertname").map(String::as_str) == Some("ProdAlert")))
            .collect();
        assert_eq!(prod_groups.len(), 2);
        // F27: dispatcher group order has z-wh (grp_a) before a-wh (grp_z), proving
        // per-fingerprint receiver sorting actually reorders ["z-wh", "a-wh"] -> ["a-wh", "z-wh"].
        assert_eq!(prod_groups[0].receiver.name, "z-wh");
        assert_eq!(prod_groups[1].receiver.name, "a-wh");
        for g in prod_groups {
            let names: Vec<&str> = g.alerts[0].receivers.iter().map(|r| r.name.as_str()).collect();
            assert_eq!(names, vec!["a-wh", "z-wh"]);
        }
        let dup_groups: Vec<_> = all_groups
            .iter()
            .filter(|g| g.alerts.iter().any(|a| a.labels.get("alertname").map(String::as_str) == Some("DupAlert")))
            .collect();
        assert_eq!(dup_groups.len(), 2);
        for g in dup_groups {
            let names: Vec<&str> = g.alerts[0].receivers.iter().map(|r| r.name.as_str()).collect();
            assert_eq!(names, vec!["dup-wh", "dup-wh"]);
        }

        // Filtering by receiver regex restricts both groups and collected receivers (F26).
        let only_z = e
            .alert_groups(AlertQuery::from_groups_query(Some("receiver=z-wh")))
            .await
            .unwrap();
        assert_eq!(only_z.len(), 1);
        assert_eq!(only_z[0].receiver.name, "z-wh");
        let z_recvs: Vec<&str> = only_z[0].alerts[0]
            .receivers
            .iter()
            .map(|r| r.name.as_str())
            .collect();
        assert_eq!(z_recvs, vec!["z-wh"]);
    }

    #[tokio::test]
    async fn utf8_dotted_quoted_and_unquoted_matchers_route_and_filter_identically_to_go() {
        let yaml = r#"
route:
  receiver: default-wh
  group_by: [alertname]
  routes:
  - receiver: utf8-wh
    matchers:
    - '"service.name"="payments-🚀"'
  - receiver: unquoted-wh
    matchers:
    - 'service.name="unquoted-🚀"'
receivers:
- name: default-wh
- name: utf8-wh
- name: unquoted-wh
"#;
        // Classic mode (!utf8_strict_mode) MUST reject dotted/quoted UTF-8 matchers in YAML & parse_matchers!
        assert!(
            crate::config::with_utf8_strict_mode(false, || Config::load(yaml)).is_err(),
            "classic mode YAML load must reject dotted/quoted UTF-8 label matchers"
        );
        assert!(
            crate::config::parse_matchers_with_mode("service.name=prod", false).is_err(),
            "classic mode must reject unquoted dotted service.name=prod"
        );
        assert!(
            crate::config::parse_matchers_with_mode(r#""service.name"="prod""#, false).is_err(),
            "classic mode must reject quoted dotted label names"
        );
        // Classic mode treats spurious escapes like \q as literal (Go pkg/labels/parse.go),
        // while UTF-8 mode rejects invalid Go string escapes (Go strconv.Unquote).
        let classic_esc = crate::config::parse_matchers_with_mode(r#"foo="a\qb""#, false)
            .expect("classic mode treats spurious escape as literal");
        assert_eq!(classic_esc[0].value, r#"a\qb"#);
        assert!(
            crate::config::parse_matchers_with_mode(r#"foo="a\qb""#, true).is_err(),
            "UTF-8 mode must reject invalid Go escape sequence \\q"
        );
        let utf8_dotted = crate::config::parse_matchers_with_mode("service.name=prod", true)
            .expect("UTF-8 mode must accept unquoted dotted service.name=prod");
        assert_eq!(utf8_dotted[0].name, "service.name");
        assert_eq!(utf8_dotted[0].value, "prod");

        // UTF-8 strict mode accepts dotted/quoted UTF-8 matchers in YAML.
        let cfg = crate::config::with_utf8_strict_mode(true, || Config::load(yaml))
            .expect("UTF-8 strict mode config with quoted and unquoted dotted matchers must parse");

        // Verify stored matcher names are UNQUOTED ("service.name", NOT ""service.name"").
        let routes = &cfg.route.as_ref().unwrap().routes;
        assert_eq!(routes[0].matchers.0[0].name, "service.name");
        assert_eq!(routes[0].matchers.0[0].value, "payments-🚀");
        assert_eq!(routes[1].matchers.0[0].name, "service.name");
        assert_eq!(routes[1].matchers.0[0].value, "unquoted-🚀");

        let p = Arc::new(MemAlerts::new());
        let mut quoted_alert = Alert::default();
        quoted_alert.labels.insert("alertname".into(), "Utf8Quoted".into());
        quoted_alert.labels.insert("service.name".into(), "payments-🚀".into());
        quoted_alert.starts_at = Utc::now() - chrono::Duration::minutes(1);
        quoted_alert.ends_at = Utc::now() + chrono::Duration::hours(1);

        let mut unquoted_alert = Alert::default();
        unquoted_alert.labels.insert("alertname".into(), "Utf8Unquoted".into());
        unquoted_alert.labels.insert("service.name".into(), "unquoted-🚀".into());
        unquoted_alert.starts_at = Utc::now() - chrono::Duration::minutes(1);
        unquoted_alert.ends_at = Utc::now() + chrono::Duration::hours(1);

        p.put(vec![quoted_alert.clone(), unquoted_alert.clone()])
            .await
            .unwrap();
        let d = Arc::new(Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        d.process(vec![quoted_alert, unquoted_alert]);
        let mut e = AlertmanagerEngine::new(
            p,
            Arc::new(Silences::new(std::time::Duration::from_secs(3600))),
            d,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        e.utf8_strict_mode = Some(true);

        // Routing: Utf8Quoted -> utf8-wh, Utf8Unquoted -> unquoted-wh (NOT default-wh!).
        let all = e.alerts(AlertQuery::from_query(None)).await.unwrap();
        let recv_for = |name: &str| -> Vec<String> {
            all.iter()
                .find(|a| a.labels.get("alertname").map(String::as_str) == Some(name))
                .unwrap()
                .receivers
                .iter()
                .map(|r| r.name.clone())
                .collect()
        };
        assert_eq!(recv_for("Utf8Quoted"), vec!["utf8-wh"]);
        assert_eq!(recv_for("Utf8Unquoted"), vec!["unquoted-wh"]);

        // ?filter="service.name"="payments-🚀"
        let filtered_quoted = e
            .alerts(AlertQuery::from_query(Some(
                r#"filter=%22service.name%22%3D%22payments-%F0%9F%9A%80%22"#,
            )))
            .await
            .unwrap();
        assert_eq!(filtered_quoted.len(), 1);
        assert_eq!(
            filtered_quoted[0].labels.get("alertname").map(String::as_str),
            Some("Utf8Quoted")
        );

        // ?filter=service.name="unquoted-🚀"
        let filtered_unquoted = e
            .alerts(AlertQuery::from_query(Some(
                r#"filter=service.name%3D%22unquoted-%F0%9F%9A%80%22"#,
            )))
            .await
            .unwrap();
        assert_eq!(filtered_unquoted.len(), 1);
        assert_eq!(
            filtered_unquoted[0].labels.get("alertname").map(String::as_str),
            Some("Utf8Unquoted")
        );

        // Same ?filter= inputs in classic mode MUST be rejected with 400 BadRequest!
        e.utf8_strict_mode = Some(false);
        assert!(
            matches!(
                e.alerts(AlertQuery::from_query(Some("filter=service.name%3Dprod"))).await,
                Err(ApiError::BadRequest(_))
            ),
            "classic mode API ?filter= must reject unquoted dotted service.name=prod"
        );
        assert!(
            matches!(
                e.alerts(AlertQuery::from_query(Some(
                    r#"filter=%22service.name%22%3D%22payments-%F0%9F%9A%80%22"#
                )))
                .await,
                Err(ApiError::BadRequest(_))
            ),
            "classic mode API ?filter= must reject quoted dotted label names"
        );
        // Classic mode accepts classic spurious escape in ?filter=, UTF-8 rejects it.
        e.alerts(AlertQuery::from_query(Some(r#"filter=foo%3D%22a%5Cqb%22"#)))
            .await
            .expect("classic mode API ?filter= treats spurious \\q escape as literal");
        e.utf8_strict_mode = Some(true);
        assert!(
            matches!(
                e.alerts(AlertQuery::from_query(Some(r#"filter=foo%3D%22a%5Cqb%22"#))).await,
                Err(ApiError::BadRequest(_))
            ),
            "UTF-8 mode API ?filter= must reject invalid Go escape \\q"
        );

        // Quoted Go string escapes in label names unquote cleanly in UTF-8 mode.
        let esc = crate::config::parse_matchers_with_mode(r#""a\"b"="c\nd""#, true).unwrap();
        assert_eq!(esc.len(), 1);
        assert_eq!(esc[0].name, "a\"b");
        assert_eq!(esc[0].value, "c\nd");
    }
    #[tokio::test]
    async fn silence_validation_is_per_matcher_and_uses_go_percent_q() {
        let silence = |matchers: Vec<Matcher>| PostableSilence {
            id: String::new(),
            silence: Silence {
                matchers,
                starts_at: Utc::now() - chrono::Duration::minutes(5),
                ends_at: Utc::now() + chrono::Duration::hours(1),
                created_by: "me".into(),
                comment: "c".into(),
                annotations: BTreeMap::new(),
            },
        };
        let p = Arc::new(MemAlerts::new());
        let (mut engine, _d) = engine_with(p);
        engine.utf8_strict_mode = Some(false);

        // A bad regex at index 0 must be reported before a classic-mode
        // bad name at index 1: Go validates each matcher completely.
        let err = engine
            .set_silence(silence(vec![
                Matcher {
                    name: "ok".into(),
                    value: "[".into(),
                    is_regex: true,
                    is_equal: true,
                },
                Matcher {
                    name: "service.name".into(),
                    value: "prod".into(),
                    is_regex: false,
                    is_equal: true,
                },
            ]))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("invalid label matcher 0 in set 0: invalid regular expression"),
            "{err}"
        );
        assert!(err.contains(r#""[""#), "{err}");

        // Go %q renders NUL as \x00, not Rust Debug's \0.
        let err = engine
            .set_silence(silence(vec![Matcher {
                name: "bad\0name".into(),
                value: "v".into(),
                is_regex: false,
                is_equal: true,
            }]))
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "bad request: invalid silence: invalid label matcher 0 in set 0: invalid label name \"bad\\x00name\""
        );

        // Raw-name validation: a single quote character is valid non-empty
        // UTF-8 in strict mode (Go's trim-less compat.IsValidLabelName).
        engine.utf8_strict_mode = Some(true);
        let silencer = Arc::new(Silencer::new(Arc::clone(&engine.silences)));
        engine.silencer = Some(Arc::clone(&silencer));
        let silence_id = engine
            .set_silence(silence(vec![Matcher {
                name: "\"".into(),
                value: "v".into(),
                is_regex: false,
                is_equal: true,
            }]))
            .await
            .expect("strict mode accepts a bare quote label name");

        // Matching must use the raw protobuf matcher name, just like Go
        // silence/silence.go:98 -> labels.Matcher (labels/matcher.go:186).
        let matching = BTreeMap::from([
            ("alertname".into(), "quoted-label".into()),
            ("\"".into(), "v".into()),
        ]);
        assert!(silencer.mutes(&matching).contains(&silence_id));
        let empty_name = BTreeMap::from([
            ("alertname".into(), "empty-label".into()),
            (String::new(), "v".into()),
        ]);
        assert!(!silencer.mutes(&empty_name).contains(&silence_id));
        let different_name = BTreeMap::from([
            ("alertname".into(), "different-label".into()),
            ("other".into(), "v".into()),
        ]);
        assert!(!silencer.mutes(&different_name).contains(&silence_id));
    }

    #[tokio::test]
    async fn post_silence_rejects_classic_label_name_in_classic_mode_only() {
        let silence = |name: &str| PostableSilence {
            id: String::new(),
            silence: Silence {
                matchers: vec![Matcher {
                    name: name.into(),
                    value: "prod".into(),
                    is_regex: false,
                    is_equal: true,
                }],
                starts_at: Utc::now() - chrono::Duration::minutes(5),
                ends_at: Utc::now() + chrono::Duration::hours(1),
                created_by: "me".into(),
                comment: "c".into(),
                annotations: BTreeMap::new(),
            },
        };
        let p = Arc::new(MemAlerts::new());
        let (mut classic, _d1) = engine_with(p.clone());
        classic.utf8_strict_mode = Some(false);
        let err = classic
            .set_silence(silence("service.name"))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            r#"bad request: invalid silence: invalid label matcher 0 in set 0: invalid label name "service.name""#
        );

        let (mut strict, _d2) = engine_with(p);
        strict.utf8_strict_mode = Some(true);
        strict
            .set_silence(silence("service.name"))
            .await
            .expect("UTF-8 strict mode accepts dotted label names");
    }
}
