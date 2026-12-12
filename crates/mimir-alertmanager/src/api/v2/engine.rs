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
        self.dispatcher
            .route
            .matches(&alert.labels)
            .into_iter()
            .map(|r| r.opts.receiver.clone())
            .collect()
    }
    fn alert_matches(&self, alert: &Alert, q: &AlertQuery) -> bool {
        let now = Utc::now();
        if alert.ends_at <= now {
            return false;
        }
        let Ok(ms) = parse_matchers(&q.filters) else {
            return false;
        };
        if !Self::matches(&ms, &alert.labels) {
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
        if let Some(re) = &q.receiver {
            let Ok(re) = regex::Regex::new(&format!("^(?:{re})$")) else {
                return false;
            };
            if !self.route_receivers(alert).iter().any(|r| re.is_match(r)) {
                return false;
            }
        }
        if !q.receiver_matchers.is_empty() {
            let Ok(ms) = parse_matchers(&q.receiver_matchers) else {
                return false;
            };
            let receivers = self.route_receivers(alert);
            if !receivers.iter().any(|r| {
                self.receiver_name(r)
                    .is_some_and(|rc| Self::matches(&ms, &rc.labels))
            }) {
                return false;
            }
        }
        true
    }
}

fn parse_matchers(
    lines: &[String],
) -> std::result::Result<Vec<crate::config::LabelMatcher>, String> {
    let mut out = Vec::new();
    for line in lines {
        out.extend(crate::config::parse_matchers(line)?);
    }
    Ok(out)
}

#[async_trait::async_trait]
impl Engine for AlertmanagerEngine {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>> {
        let alerts = self
            .alerts
            .list()
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        let mut out = Vec::new();
        for alert in &alerts {
            if !self.alert_matches(alert, &filter) {
                continue;
            }
            let (sil, inh) = self.status_for(alert);
            out.push(super::to_gettable(
                alert,
                sil,
                inh,
                self.route_receivers(alert),
            ));
        }
        out.sort_by(|a, b| a.fingerprint.cmp(&b.fingerprint));
        Ok(out)
    }
    async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()> {
        let now = Utc::now();
        let resolve = self.config.read().global.resolve_timeout;
        let mut out = Vec::new();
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
            out.push(a);
        }
        self.alerts
            .put(out.clone())
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        self.dispatcher.process(out);
        Ok(())
    }
    async fn alert_groups(&self, filter: AlertQuery) -> Result<Vec<AlertGroup>> {
        let groups = self.dispatcher.groups_filtered(|_, _| true);
        let mut out = Vec::new();
        for g in groups {
            if let Some(re) = &filter.receiver {
                let Ok(re) = regex::Regex::new(&format!("^(?:{re})$")) else {
                    return Err(ApiError::BadRequest(format!(
                        "failed to parse receiver param: {re}"
                    )));
                };
                if !re.is_match(&g.receiver) {
                    continue;
                }
            }
            let mut alerts = Vec::new();
            for a in &g.alerts {
                if !self.alert_matches(a, &filter) {
                    continue;
                }
                let (sil, inh) = self.status_for(a);
                alerts.push(super::to_gettable(a, sil, inh, vec![g.receiver.clone()]));
            }
            if alerts.is_empty() {
                continue;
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
        let (sils, _) = self
            .silences
            .query(&crate::silence::Query::default().states(&states));
        let mut out = Vec::new();
        for s in sils {
            if !filter.filters.is_empty() {
                let Ok(ms) = parse_matchers(&filter.filters) else {
                    return Err(ApiError::BadRequest("invalid silence filter".into()));
                };
                if !check_silence_matches(&s, &ms) {
                    continue;
                }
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
        let matchers = parse_matchers(&receiver_matchers).map_err(ApiError::BadRequest)?;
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
        let cfg = self.config.read();
        let original = serde_yaml::to_string(&*cfg)
            .map_err(|e| ApiError::Internal(format!("failed to marshal Alertmanager config: {e}")))?;
        Ok(AlertmanagerStatus {
            cluster: ClusterStatus {
                name: String::new(),
                status: "disabled".into(),
                peers: vec![],
            },
            version_info: VersionInfo {
                version: "0.34.1".into(),
                revision: String::new(),
                branch: String::new(),
                build_user: String::new(),
                build_date: String::new(),
                go_version: String::new(),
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
}
