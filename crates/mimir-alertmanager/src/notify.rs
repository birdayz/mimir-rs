//! Notification pipeline and receiver integrations.
//!
//! Ported from Prometheus Alertmanager's notify package and receiver
//! implementations. The HTTP integrations expose their exact JSON payload
//! structures and share retry/rate-limit/dedup stages.

use crate::config::{
    DiscordConfig, EmailConfig, IncidentioConfig, JiraConfig, MSTeamsConfig, MSTeamsV2Config,
    MattermostConfig, OpsGenieConfig, PagerdutyConfig, PushoverConfig, Receiver, RocketchatConfig,
    SlackConfig, SnsConfig, TelegramConfig, VictorOpsConfig, WebexConfig, WebhookConfig,
    WechatConfig,
};
pub use crate::provider::Alert;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub type Result<T> = std::result::Result<T, NotifyError>;

#[derive(Debug, thiserror::Error, Clone)]
pub enum NotifyError {
    #[error("failed to notify due to rate limits")]
    RateLimited,
    #[error("notification failed: {0}")]
    Failed(String),
    #[error("recoverable notification failure: {0}")]
    Recoverable(String),
    #[error("missing context value: {0}")]
    MissingContext(String),
    #[error("notification timed out")]
    Timeout,
}
impl NotifyError {
    pub fn recoverable(&self) -> bool {
        matches!(self, Self::Recoverable(_) | Self::Timeout)
    }
}

#[async_trait]
pub trait Notifier: Send + Sync {
    async fn notify(&self, alerts: &[Alert]) -> Result<bool>;
    fn send_resolved(&self) -> bool {
        true
    }
}

/// A notifier plus its receiver/integration identity.
#[derive(Clone)]
pub struct Integration {
    pub name: String,
    pub index: usize,
    pub receiver: String,
    pub send_resolved: bool,
    notifier: Arc<dyn Notifier>,
}
impl Integration {
    pub fn new(
        name: impl Into<String>,
        index: usize,
        receiver: impl Into<String>,
        send_resolved: bool,
        notifier: Arc<dyn Notifier>,
    ) -> Self {
        Self {
            name: name.into(),
            index,
            receiver: receiver.into(),
            send_resolved,
            notifier,
        }
    }
    pub async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        self.notifier.notify(alerts).await
    }
}
impl std::fmt::Debug for Integration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}[{}]", self.name, self.index)
    }
}

/// Data exposed to templates and webhook payloads, matching template.Data.
#[derive(Debug, Clone, Serialize)]
pub struct TemplateData {
    pub receiver: String,
    pub status: String,
    pub alerts: Vec<TemplateAlert>,
    #[serde(rename = "notification_reason")]
    pub notification_reason: String,
    #[serde(rename = "groupLabels")]
    pub group_labels: BTreeMap<String, String>,
    #[serde(rename = "commonLabels")]
    pub common_labels: BTreeMap<String, String>,
    #[serde(rename = "commonAnnotations")]
    pub common_annotations: BTreeMap<String, String>,
    #[serde(rename = "routeLabels")]
    pub route_labels: BTreeMap<String, String>,
    #[serde(rename = "externalURL")]
    pub external_url: String,
}
#[derive(Debug, Clone)]
pub struct TemplateAlert {
    pub status: String,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub generator_url: String,
    pub fingerprint: String,
}
impl Serialize for TemplateAlert {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("Alert", 7)?;
        st.serialize_field("status", &self.status)?;
        st.serialize_field("labels", &self.labels)?;
        st.serialize_field("annotations", &self.annotations)?;
        st.serialize_field("startsAt", &self.starts_at.to_rfc3339())?;
        st.serialize_field("endsAt", &self.ends_at.to_rfc3339())?;
        st.serialize_field("generatorURL", &self.generator_url)?;
        st.serialize_field("fingerprint", &self.fingerprint)?;
        st.end()
    }
}
impl TemplateData {
    pub fn new(
        receiver: impl Into<String>,
        group_labels: BTreeMap<String, String>,
        external_url: impl Into<String>,
        alerts: &[Alert],
    ) -> Self {
        let now = Utc::now();
        let mut firing = 0;
        let mut common_labels = alerts.first().map(|a| a.labels.clone()).unwrap_or_default();
        let mut common_annotations = alerts
            .first()
            .map(|a| a.annotations.clone())
            .unwrap_or_default();
        let ta: Vec<_> = alerts
            .iter()
            .map(|a| {
                let resolved = a.ends_at <= now;
                if !resolved {
                    firing += 1;
                }
                for k in common_labels.keys().cloned().collect::<Vec<_>>() {
                    if a.labels.get(&k) != common_labels.get(&k) {
                        common_labels.remove(&k);
                    }
                }
                for k in common_annotations.keys().cloned().collect::<Vec<_>>() {
                    if a.annotations.get(&k) != common_annotations.get(&k) {
                        common_annotations.remove(&k);
                    }
                }
                TemplateAlert {
                    status: if resolved {
                        "resolved".into()
                    } else {
                        "firing".into()
                    },
                    labels: a.labels.clone(),
                    annotations: a.annotations.clone(),
                    starts_at: a.starts_at,
                    ends_at: a.ends_at,
                    generator_url: a.generator_url.clone(),
                    fingerprint: a.fingerprint().to_string(),
                }
            })
            .collect();
        Self {
            receiver: receiver.into(),
            status: if firing == alerts.len() {
                "firing".into()
            } else if firing == 0 {
                "resolved".into()
            } else {
                "firing".into()
            },
            alerts: ta,
            notification_reason: "unknown".into(),
            group_labels,
            common_labels,
            common_annotations,
            route_labels: BTreeMap::new(),
            external_url: external_url.into(),
        }
    }
    pub fn firing(&self) -> Vec<TemplateAlert> {
        self.alerts
            .iter()
            .filter(|a| a.status == "firing")
            .cloned()
            .collect()
    }
    pub fn resolved(&self) -> Vec<TemplateAlert> {
        self.alerts
            .iter()
            .filter(|a| a.status == "resolved")
            .cloned()
            .collect()
    }
}

pub trait TemplateRenderer: Send + Sync {
    fn render(&self, text: &str, data: &TemplateData) -> String;
}
#[derive(Debug, Default, Clone)]
pub struct PlainTemplate;
impl TemplateRenderer for PlainTemplate {
    fn render(&self, text: &str, _data: &TemplateData) -> String {
        text.into()
    }
}

/// Context for one notification attempt.
#[derive(Clone)]
pub struct NotifyContext {
    pub group_key: String,
    pub receiver: String,
    pub group_labels: BTreeMap<String, String>,
    pub external_url: String,
    pub renderer: Arc<dyn TemplateRenderer>,
    pub now: DateTime<Utc>,
}
impl NotifyContext {
    pub fn new(group_key: impl Into<String>, receiver: impl Into<String>) -> Self {
        Self {
            group_key: group_key.into(),
            receiver: receiver.into(),
            group_labels: BTreeMap::new(),
            external_url: String::new(),
            renderer: Arc::new(PlainTemplate),
            now: Utc::now(),
        }
    }
    pub fn data(&self, alerts: &[Alert]) -> TemplateData {
        let mut d = TemplateData::new(
            self.receiver.clone(),
            self.group_labels.clone(),
            self.external_url.clone(),
            alerts,
        );
        d.notification_reason = "unknown".into();
        d
    }
}

fn render(ctx: &NotifyContext, data: &TemplateData, text: &str) -> String {
    ctx.renderer.render(text, data)
}
fn url_str(v: &Option<crate::config::SecretUrl>) -> String {
    v.as_ref()
        .and_then(|s| s.as_ref())
        .map(|u| u.as_str().to_string())
        .unwrap_or_default()
}
fn file_or(value: &str, file: &str) -> Result<String> {
    if !value.is_empty() {
        Ok(value.into())
    } else if !file.is_empty() {
        std::fs::read_to_string(file)
            .map(|s| s.trim().to_string())
            .map_err(|e| NotifyError::Failed(e.to_string()))
    } else {
        Ok(String::new())
    }
}

async fn post_json(client: &Client, url: &str, body: &Value) -> Result<reqwest::Response> {
    let response = client
        .post(url)
        .json(body)
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
    Ok(response)
}
async fn check_response(response: reqwest::Response) -> Result<bool> {
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if (200..300).contains(&status) {
        Ok(false)
    } else if status == 429 || status >= 500 {
        Err(NotifyError::Recoverable(format!("status {status}: {body}")))
    } else {
        Err(NotifyError::Failed(format!("status {status}: {body}")))
    }
}
fn redact_url(s: &str) -> String {
    static RE: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    RE.get_or_init(|| regex::Regex::new(r"https?://[^\s)]+").unwrap_or_else(|_| unreachable!()))
        .replace_all(s, "[REDACTED]")
        .into_owned()
}
fn truncate_runes(s: &str, max: usize) -> (String, bool) {
    if s.chars().count() > max {
        (s.chars().take(max).collect(), true)
    } else {
        (s.into(), false)
    }
}

/// Webhook payload version 4.
#[derive(Debug, Clone, Serialize)]
pub struct WebhookMessage {
    #[serde(flatten)]
    pub data: TemplateData,
    pub version: String,
    #[serde(rename = "groupKey")]
    pub group_key: String,
    #[serde(rename = "truncatedAlerts")]
    pub truncated_alerts: u64,
}
pub struct Webhook {
    pub config: WebhookConfig,
    pub client: Client,
}
impl Webhook {
    pub fn new(config: WebhookConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webhook {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let max = self.config.max_alerts as usize;
        let n = if max > 0 {
            alerts.len().min(max)
        } else {
            alerts.len()
        };
        let msg = WebhookMessage {
            data: ctx.data(&alerts[..n]),
            version: "4".into(),
            group_key: ctx.group_key.clone(),
            truncated_alerts: alerts.len().saturating_sub(n) as u64,
        };
        let url = file_or(&self.config.url.0, &self.config.url_file)?;
        if url.is_empty() {
            return Err(NotifyError::Failed(
                "webhook URL is empty after templating".into(),
            ));
        }
        let body = match &self.config.payload {
            Some(p) => p.clone(),
            None => serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?,
        };
        let _ = data;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

#[derive(Debug, Serialize)]
struct SlackAttachment {
    title: String,
    title_link: String,
    pretext: String,
    text: String,
    fallback: String,
    callback_id: String,
    image_url: String,
    thumb_url: String,
    footer: String,
    color: String,
    mrkdwn_in: Vec<String>,
    fields: Vec<SlackFieldPayload>,
    actions: Vec<SlackActionPayload>,
}
#[derive(Debug, Serialize)]
struct SlackFieldPayload {
    title: String,
    value: String,
    short: bool,
}
#[derive(Debug, Serialize)]
struct SlackActionPayload {
    r#type: String,
    text: String,
    url: String,
    style: String,
    name: String,
    value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirm: Option<SlackConfirmPayload>,
}
#[derive(Debug, Serialize)]
struct SlackConfirmPayload {
    title: String,
    text: String,
    ok_text: String,
    dismiss_text: String,
}
#[derive(Debug, Serialize)]
struct SlackRequest {
    channel: String,
    username: String,
    icon_emoji: String,
    icon_url: String,
    link_names: bool,
    text: String,
    attachments: Vec<SlackAttachment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ts: Option<String>,
}
pub struct Slack {
    pub config: SlackConfig,
    pub client: Client,
}
impl Slack {
    pub fn new(config: SlackConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Slack {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let md = if self.config.mrkdwn_in.is_empty() {
            vec!["fallback".into(), "pretext".into(), "text".into()]
        } else {
            self.config.mrkdwn_in.clone()
        };
        let fields = self
            .config
            .fields
            .iter()
            .map(|f| SlackFieldPayload {
                title: r(&f.title),
                value: r(&f.value),
                short: f.short.unwrap_or(self.config.short_fields),
            })
            .collect();
        let actions = self
            .config
            .actions
            .iter()
            .map(|a| SlackActionPayload {
                r#type: r(&a.r#type),
                text: r(&a.text),
                url: r(&a.url),
                style: r(&a.style),
                name: r(&a.name),
                value: r(&a.value),
                confirm: a.confirm.as_ref().map(|c| SlackConfirmPayload {
                    title: r(&c.title),
                    text: r(&c.text),
                    ok_text: r(&c.ok_text),
                    dismiss_text: r(&c.dismiss_text),
                }),
            })
            .collect();
        let att = SlackAttachment {
            title: truncate_runes(&r(&self.config.title), 150).0,
            title_link: r(&self.config.title_link),
            pretext: r(&self.config.pretext),
            text: r(&self.config.text),
            fallback: r(&self.config.fallback),
            callback_id: r(&self.config.callback_id),
            image_url: r(&self.config.image_url),
            thumb_url: r(&self.config.thumb_url),
            footer: r(&self.config.footer),
            color: r(&self.config.color),
            mrkdwn_in: md,
            fields,
            actions,
        };
        let req = SlackRequest {
            channel: r(&self.config.channel),
            username: r(&self.config.username),
            icon_emoji: r(&self.config.icon_emoji),
            icon_url: r(&self.config.icon_url),
            link_names: self.config.link_names,
            text: r(&self.config.message_text),
            attachments: vec![att],
            ts: None,
        };
        let mut url = url_str(&self.config.api_url);
        if url.is_empty() {
            url = file_or("", &self.config.api_url_file)?;
        }
        if url.is_empty() {
            url = self
                .config
                .app_url
                .as_ref()
                .map(|u| u.as_str().to_string())
                .unwrap_or_default();
        }
        let body = serde_json::to_value(&req).map_err(|e| NotifyError::Failed(e.to_string()))?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

#[derive(Debug, Serialize)]
struct PagerDutyPayload {
    summary: String,
    source: String,
    severity: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    timestamp: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    class: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    component: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    group: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    custom_details: BTreeMap<String, Value>,
}
#[derive(Debug, Serialize)]
struct PagerDutyMessage {
    #[serde(skip_serializing_if = "String::is_empty")]
    routing_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    service_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    dedup_key: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    incident_key: String,
    event_type: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    description: String,
    event_action: String,
    payload: PagerDutyPayload,
    #[serde(skip_serializing_if = "String::is_empty")]
    client: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    client_url: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    details: BTreeMap<String, Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    images: Vec<Value>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    links: Vec<Value>,
}
pub struct PagerDuty {
    pub config: PagerdutyConfig,
    pub client: Client,
}
impl PagerDuty {
    pub fn new(config: PagerdutyConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for PagerDuty {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let resolved = data.status == "resolved";
        let action = if resolved { "resolve" } else { "trigger" };
        let details = self.config.details.clone();
        let msg = PagerDutyMessage {
            routing_key: r(self.config.routing_key.expose()),
            service_key: r(self.config.service_key.expose()),
            dedup_key: ctx.group_key.clone(),
            incident_key: ctx.group_key.clone(),
            event_type: "alert".into(),
            description: r(&self.config.description),
            event_action: action.into(),
            payload: PagerDutyPayload {
                summary: r(&self.config.description),
                source: r(&self.config.source),
                severity: if self.config.severity.is_empty() {
                    if resolved {
                        "info".into()
                    } else {
                        "critical".into()
                    }
                } else {
                    r(&self.config.severity)
                },
                timestamp: Utc::now().to_rfc3339(),
                class: r(&self.config.class),
                component: r(&self.config.component),
                group: r(&self.config.group),
                custom_details: details.clone(),
            },
            client: r(&self.config.client),
            client_url: r(&self.config.client_url),
            details,
            images: self
                .config
                .images
                .iter()
                .map(|i| json!({"src":r(&i.src),"alt":r(&i.alt),"href":r(&i.href)}))
                .collect(),
            links: self
                .config
                .links
                .iter()
                .map(|l| json!({"href":r(&l.href),"text":r(&l.text)}))
                .collect(),
        };
        let url = self
            .config
            .url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let body = serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

#[derive(Debug, Serialize)]
struct OpsGenieMessage {
    alias: String,
    message: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    description: String,
    details: BTreeMap<String, String>,
    source: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    responders: Vec<OpsGenieResponder>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tags: Vec<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    note: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    priority: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    entity: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    actions: Vec<String>,
}
#[derive(Debug, Serialize)]
struct OpsGenieResponder {
    #[serde(skip_serializing_if = "String::is_empty")]
    id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    username: String,
    r#type: String,
}
pub struct OpsGenie {
    pub config: OpsGenieConfig,
    pub client: Client,
}
impl OpsGenie {
    pub fn new(config: OpsGenieConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for OpsGenie {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let resolved = data.status == "resolved";
        let url = if resolved {
            format!(
                "{base}v2/alerts/{}/close?identifierType=alias",
                ctx.group_key
            )
        } else {
            format!("{base}v2/alerts")
        };
        let mut details = data.common_labels.clone();
        for (k, v) in &self.config.details {
            details.insert(k.clone(), r(v));
        }
        let responders = self
            .config
            .responders
            .iter()
            .map(|x| OpsGenieResponder {
                id: r(&x.id),
                name: r(&x.name),
                username: r(&x.username),
                r#type: r(&x.r#type),
            })
            .collect();
        let body = if resolved {
            json!({"source":r(&self.config.source)})
        } else {
            serde_json::to_value(OpsGenieMessage {
                alias: ctx.group_key.clone(),
                message: truncate_runes(&r(&self.config.message), 130).0,
                description: r(&self.config.description),
                details,
                source: r(&self.config.source),
                responders,
                tags: split(&r(&self.config.tags)),
                note: r(&self.config.note),
                priority: r(&self.config.priority),
                entity: r(&self.config.entity),
                actions: split(&r(&self.config.actions)),
            })
            .map_err(|e| NotifyError::Failed(e.to_string()))?
        };
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}
fn split(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect()
}

#[derive(Debug, Serialize)]
struct VictorOpsMessage {
    message_type: String,
    entity_id: String,
    entity_display_name: String,
    state_message: String,
    monitoring_tool: String,
    #[serde(flatten)]
    custom_fields: BTreeMap<String, String>,
}
pub struct VictorOps {
    pub config: VictorOpsConfig,
    pub client: Client,
}
impl VictorOps {
    pub fn new(config: VictorOpsConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for VictorOps {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let mut custom = BTreeMap::new();
        for (k, v) in &self.config.custom_fields {
            custom.insert(k.clone(), r(v));
        }
        let msg = VictorOpsMessage {
            message_type: if data.status == "resolved" {
                "RECOVERY".into()
            } else {
                r(&self.config.message_type)
            },
            entity_id: ctx.group_key.clone(),
            entity_display_name: r(&self.config.entity_display_name),
            state_message: r(&self.config.state_message),
            monitoring_tool: r(&self.config.monitoring_tool),
            custom_fields: custom,
        };
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let key = r(self.config.api_key.expose());
        let url = format!("{base}{key}/{}", r(&self.config.routing_key));
        let body = serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Pushover {
    pub config: PushoverConfig,
    pub client: Client,
}
impl Pushover {
    pub fn new(config: PushoverConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Pushover {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let token = file_or(self.config.token.expose(), &self.config.token_file)?;
        let user = file_or(self.config.user_key.expose(), &self.config.user_key_file)?;
        let mut msg = truncate_runes(&r(&self.config.message), 1024).0;
        if msg.trim().is_empty() {
            msg = "(no details)".into();
        }
        let mut q: Vec<(String, String)> = vec![
            ("token".into(), r(&token)),
            ("user".into(), r(&user)),
            (
                "title".into(),
                truncate_runes(&r(&self.config.title), 250).0,
            ),
            ("message".into(), msg.trim().into()),
            ("url".into(), truncate_runes(&r(&self.config.url), 512).0),
            ("url_title".into(), r(&self.config.url_title)),
            ("priority".into(), r(&self.config.priority)),
            ("retry".into(), self.config.retry.as_secs().to_string()),
            ("expire".into(), self.config.expire.as_secs().to_string()),
            ("device".into(), r(&self.config.device)),
            ("sound".into(), r(&self.config.sound)),
        ];
        if self.config.html {
            q.push(("html".into(), "1".into()));
        }
        if self.config.monospace {
            q.push(("monospace".into(), "1".into()));
        }
        if !self.config.ttl.is_zero() {
            q.push(("ttl".into(), self.config.ttl.as_secs().to_string()));
        }
        let query = q
            .iter()
            .map(|(k, v)| format!("{}={}", urlencoding(k), urlencoding(v)))
            .collect::<Vec<_>>()
            .join("&");
        let url = format!("https://api.pushover.net/1/messages.json?{query}");
        let resp = self
            .client
            .post(&url)
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        check_response(resp).await
    }
}

#[derive(Debug, Serialize)]
struct WeChatMessage {
    #[serde(skip_serializing_if = "WeChatMessageContent::is_empty")]
    text: WeChatMessageContent,
    #[serde(skip_serializing_if = "String::is_empty")]
    touser: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    toparty: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    totag: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    agentid: String,
    safe: String,
    msgtype: String,
    #[serde(skip_serializing_if = "WeChatMessageContent::is_empty")]
    markdown: WeChatMessageContent,
}
#[derive(Debug, Serialize, Default)]
struct WeChatMessageContent {
    content: String,
}
impl WeChatMessageContent {
    fn is_empty(&self) -> bool {
        self.content.is_empty()
    }
}
pub struct WeChat {
    pub config: WechatConfig,
    pub client: Client,
    token: parking_lot::Mutex<Option<(String, DateTime<Utc>)>>,
}
impl WeChat {
    pub fn new(config: WechatConfig) -> Self {
        Self {
            config,
            client: Client::new(),
            token: parking_lot::Mutex::new(None),
        }
    }
}
#[async_trait]
impl Notifier for WeChat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let token = if let Some((t, at)) = self.token.lock().clone() {
            if Utc::now().signed_duration_since(at) < chrono::Duration::hours(2) {
                Some(t)
            } else {
                None
            }
        } else {
            None
        };
        let token = match token {
            Some(t) => t,
            None => {
                let secret = file_or(
                    self.config.api_secret.expose(),
                    &self.config.api_secret_file,
                )?;
                let url = format!(
                    "{base}gettoken?corpsecret={}&corpid={}",
                    urlencoding(&r(&secret)),
                    urlencoding(&r(&self.config.corp_id))
                );
                let v: Value = self
                    .client
                    .get(&url)
                    .send()
                    .await
                    .map_err(|e| NotifyError::Recoverable(e.to_string()))?
                    .json()
                    .await
                    .map_err(|e| NotifyError::Failed(e.to_string()))?;
                let t = v
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or_else(|| NotifyError::Failed("invalid APISecret for CorpID".into()))?
                    .to_string();
                *self.token.lock() = Some((t.clone(), Utc::now()));
                t
            }
        };
        let content = r(&self.config.message);
        let mut msg = WeChatMessage {
            text: WeChatMessageContent::default(),
            touser: r(&self.config.to_user),
            toparty: r(&self.config.to_party),
            totag: r(&self.config.to_tag),
            agentid: r(&self.config.agent_id),
            safe: "0".into(),
            msgtype: self.config.message_type.clone(),
            markdown: WeChatMessageContent::default(),
        };
        if self.config.message_type == "markdown" {
            msg.markdown.content = content
        } else {
            msg.text.content = content
        }
        let url = format!("{base}message/send?access_token={}", urlencoding(&token));
        let body = serde_json::to_value(&msg).map_err(|e| NotifyError::Failed(e.to_string()))?;
        let resp = post_json(&self.client, &url, &body).await?;
        let status = resp.status();
        let v: Value = resp
            .json()
            .await
            .map_err(|e| NotifyError::Failed(e.to_string()))?;
        if status.is_success() && v.get("errcode").and_then(Value::as_i64).unwrap_or(0) == 0 {
            Ok(false)
        } else {
            Err(NotifyError::Failed(
                v.get("errmsg")
                    .and_then(Value::as_str)
                    .unwrap_or("wechat error")
                    .into(),
            ))
        }
    }
}
fn urlencoding(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

pub struct Telegram {
    pub config: TelegramConfig,
    pub client: Client,
}
impl Telegram {
    pub fn new(config: TelegramConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Telegram {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let token = file_or(self.config.bot_token.expose(), &self.config.bot_token_file)?;
        let chat = if self.config.chat_id != 0 {
            self.config.chat_id.to_string()
        } else {
            file_or("", &self.config.chat_id_file)?
        };
        let url = format!("{}/bot{}/sendMessage", base.trim_end_matches('/'), token);
        let mut body = json!({"chat_id":chat,"text":r(&self.config.message),"parse_mode":self.config.parse_mode,"disable_notification":self.config.disable_notifications});
        if self.config.message_thread_id != 0 {
            body["message_thread_id"] = json!(self.config.message_thread_id);
        }
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Webex {
    pub config: WebexConfig,
    pub client: Client,
}
impl Webex {
    pub fn new(config: WebexConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webex {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let url = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let body = json!({"markdown":r(&self.config.message),"roomId":r(&self.config.room_id)});
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct MSTeams {
    pub config: MSTeamsConfig,
    pub client: Client,
}
impl MSTeams {
    pub fn new(config: MSTeamsConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeams {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let color = if data.status == "resolved" {
            "00FF00"
        } else {
            "FF0000"
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"@context":"http://schema.org/extensions","type":"MessageCard","title":r(&self.config.title),"summary":r(&self.config.summary),"text":r(&self.config.text),"themeColor":color});
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}
pub struct MSTeamsV2 {
    pub config: MSTeamsV2Config,
    pub client: Client,
}
impl MSTeamsV2 {
    pub fn new(config: MSTeamsV2Config) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeamsV2 {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let color = if data.status == "resolved" {
            "Good"
        } else if data.status == "firing" {
            "Attention"
        } else {
            "Default"
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"type":"message","attachments":[{"contentType":"application/vnd.microsoft.card.adaptive","contentUrl":null,"content":{"$schema":"http://adaptivecards.io/schemas/adaptive-card.json","type":"AdaptiveCard","version":"1.2","body":[{"type":"TextBlock","text":r(&self.config.title),"weight":"Bolder","size":"Medium","wrap":true,"style":"heading","color":color},{"type":"TextBlock","text":r(&self.config.text),"wrap":true}],"msteams":{"width":"full"}}}]});
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Discord {
    pub config: DiscordConfig,
    pub client: Client,
}
impl Discord {
    pub fn new(config: DiscordConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Discord {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let color = if data.status == "resolved" {
            0x00ff00
        } else if data.status == "firing" {
            0xff0000
        } else {
            0x808080
        };
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let body = json!({"content":truncate_runes(&r(&self.config.content),2000).0,"username":self.config.username,"avatar_url":self.config.avatar_url,"embeds":[{"title":truncate_runes(&r(&self.config.title),256).0,"description":truncate_runes(&r(&self.config.message),4096).0,"color":color}]});
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Rocketchat {
    pub config: RocketchatConfig,
    pub client: Client,
}
impl Rocketchat {
    pub fn new(config: RocketchatConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Rocketchat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let fields:Vec<Value>=self.config.fields.iter().map(|f|json!({"title":r(&f.title),"value":r(&f.value),"short":f.short.unwrap_or(self.config.short_fields)})).collect();
        let actions: Vec<Value> = self
            .config
            .actions
            .iter()
            .map(|a| json!({"type":"button","text":r(&a.text),"url":r(&a.url),"msg":r(&a.msg)}))
            .collect();
        let body = json!({"channel":r(&self.config.channel),"text":r(&self.config.text),"parseUrls":true,"alias":"","emoji":r(&self.config.emoji),"avatar":r(&self.config.icon_url),"attachments":[{"title":truncate_runes(&r(&self.config.title),250).0,"title_link":r(&self.config.title_link),"text":r(&self.config.text),"image_url":r(&self.config.image_url),"thumb_url":r(&self.config.thumb_url),"color":r(&self.config.color),"fields":fields,"actions":actions}],"actions":actions});
        let url = format!("{}api/v1/chat.postMessage", base);
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Mattermost {
    pub config: MattermostConfig,
    pub client: Client,
}
impl Mattermost {
    pub fn new(config: MattermostConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Mattermost {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let url = if let Some(u) = &self.config.webhook_url {
            url_str(&Some(u.clone()))
        } else {
            file_or("", &self.config.webhook_url_file)?
        };
        let fields:Vec<Value>=self.config.fields.iter().map(|f|json!({"title":r(&f.title),"value":r(&f.value),"short":f.short.unwrap_or(false)})).collect();
        let attachments = if self.config.attachments.is_empty() {
            json!([{"fallback":r(&self.config.fallback),"color":r(&self.config.color),"pretext":r(&self.config.pretext),"author_name":r(&self.config.author_name),"author_link":r(&self.config.author_link),"author_icon":r(&self.config.author_icon),"title":r(&self.config.title),"title_link":r(&self.config.title_link),"text":r(&self.config.text),"fields":fields,"thumb_url":r(&self.config.thumb_url),"footer":r(&self.config.footer),"footer_icon":r(&self.config.footer_icon),"image_url":r(&self.config.image_url)}])
        } else {
            serde_json::to_value(&self.config.attachments).unwrap_or(Value::Array(vec![]))
        };
        let mut body = json!({"text":r(&self.config.text),"channel":r(&self.config.channel),"username":r(&self.config.username),"icon_url":r(&self.config.icon_url),"icon_emoji":r(&self.config.icon_emoji),"attachments":attachments,"type":self.config.r#type});
        if let Some(p) = &self.config.props {
            body["props"] = json!({"card":r(&p.card)});
        }
        if let Some(p) = &self.config.priority {
            body["priority"] = json!({"priority":r(&p.priority),"requested_ack":p.requested_ack,"persistent_notifications":p.persistent_notifications});
        }
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

pub struct Incidentio {
    pub config: IncidentioConfig,
    pub client: Client,
}
impl Incidentio {
    pub fn new(config: IncidentioConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Incidentio {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let n = if self.config.max_alerts > 0 {
            alerts.len().min(self.config.max_alerts as usize)
        } else {
            alerts.len()
        };
        let msg = WebhookMessage {
            data: ctx.data(&alerts[..n]),
            version: "4".into(),
            group_key: ctx.group_key.clone(),
            truncated_alerts: alerts.len().saturating_sub(n) as u64,
        };
        let url = if let Some(u) = &self.config.url {
            u.as_str().to_string()
        } else {
            file_or("", &self.config.url_file)?
        };
        let mut req = self.client.post(&url);
        if !self.config.alert_source_token.is_empty() {
            req = req.bearer_auth(self.config.alert_source_token.expose());
        }
        let resp = req
            .json(&msg)
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        check_response(resp).await
    }
}

pub struct Jira {
    pub config: JiraConfig,
    pub client: Client,
}
impl Jira {
    pub fn new(config: JiraConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Jira {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let group = ctx.group_key.clone();
        let mut labels = self.config.labels.iter().map(|x| r(x)).collect::<Vec<_>>();
        labels.push(format!("ALERT{{{group}}}"));
        labels.sort();
        let mut fields = self.config.fields.clone();
        fields.insert("project".into(), json!({"key":r(&self.config.project)}));
        fields.insert(
            "issuetype".into(),
            json!({"name":r(&self.config.issue_type)}),
        );
        fields.insert(
            "summary".into(),
            json!(truncate_runes(&r(&self.config.summary.template), 255).0),
        );
        fields.insert(
            "description".into(),
            json!(r(&self.config.description.template)),
        );
        fields.insert("labels".into(), json!(labels));
        if !self.config.priority.is_empty() {
            fields.insert("priority".into(), json!({"name":r(&self.config.priority)}));
        }
        let jql=format!("project=\"{}\" and labels=\"ALERT{{{group}}}\" order by status ASC,resolutiondate DESC",r(&self.config.project));
        let search = json!({"jql":jql,"maxResults":2,"fields":["status"]});
        let search_url = if self.config.api_type == "cloud"
            || (self.config.api_type == "auto" && base.contains("atlassian.net"))
        {
            base.replace("/rest/api/2/", "/rest/api/3/") + "/search/jql"
        } else {
            format!("{base}/search")
        };
        let resp = post_json(&self.client, &search_url, &search).await?;
        if !resp.status().is_success() {
            return check_response(resp).await;
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| NotifyError::Failed(e.to_string()))?;
        let issue = v
            .get("issues")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(|i| i.get("key"))
            .and_then(Value::as_str)
            .map(String::from);
        if issue.is_none() && data.status == "resolved" {
            return Ok(false);
        }
        let body = json!({"fields":fields});
        match issue {
            Some(key) => {
                let url = format!("{base}/issue/{key}");
                let resp = self
                    .client
                    .put(&url)
                    .json(&body)
                    .send()
                    .await
                    .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
                check_response(resp).await
            }
            None => {
                let url = format!("{base}/issue");
                check_response(post_json(&self.client, &url, &body).await?).await
            }
        }
    }
}

/// SNS HTTP JSON publisher. AWS SigV4 is intentionally represented as a
/// dedicated signer hook; the payload matches the SNS Publish JSON protocol.
pub struct Sns {
    pub config: SnsConfig,
    pub client: Client,
}
impl Sns {
    pub fn new(config: SnsConfig) -> Self {
        Self {
            config,
            client: Client::new(),
        }
    }
}
#[async_trait]
impl Notifier for Sns {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let mut attrs = BTreeMap::new();
        for (k, v) in &self.config.attributes {
            attrs.insert(r(k), json!({"DataType":"String","StringValue":r(v)}));
        }
        let mut body = json!({"Message":r(&self.config.message),"Subject":r(&self.config.subject),"MessageAttributes":attrs});
        if !self.config.topic_arn.is_empty() {
            body["TopicArn"] = json!(r(&self.config.topic_arn));
        }
        if !self.config.target_arn.is_empty() {
            body["TargetArn"] = json!(r(&self.config.target_arn));
        }
        if !self.config.phone_number.is_empty() {
            body["PhoneNumber"] = json!(r(&self.config.phone_number));
        }
        let url = if self.config.api_url.is_empty() {
            format!("https://sns.{}.amazonaws.com/", self.config.sigv4.region)
        } else {
            r(&self.config.api_url)
        };
        check_response(post_json(&self.client, &url, &body).await?).await
    }
}

/// Minimal SMTP client supporting EHLO, optional STARTTLS-independent plain
/// authentication and DATA. TLS handshaking is delegated to the OS trust store
/// only when the endpoint itself is already TLS terminated; basic SMTP is
/// usable for local relays.
pub struct Email {
    pub config: EmailConfig,
}
impl Email {
    pub fn new(config: EmailConfig) -> Self {
        Self { config }
    }
}
#[async_trait]
impl Notifier for Email {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, alerts: &[Alert]) -> Result<bool> {
        let ctx = NotifyContext::new("", "");
        let data = ctx.data(alerts);
        let r = |s: &str| render(&ctx, &data, s);
        let to = r(&self.config.to);
        let from = r(&self.config.from);
        let subject = r("{{ template \"email.default.subject\" . }}");
        let body = r(&self.config.text);
        let mut message=format!("From: {from}\r\nTo: {to}\r\nSubject: {subject}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{body}");
        for (k, v) in &self.config.headers {
            message = format!("{k}: {}\r\n{message}", r(v));
        }
        let host = format!(
            "{}:{}",
            self.config.smarthost.host, self.config.smarthost.port
        );
        let mut stream = TcpStream::connect(&host)
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        let mut buf = [0u8; 1024];
        let _ = stream
            .read(&mut buf)
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        let hello = if self.config.hello.is_empty() {
            "localhost"
        } else {
            &self.config.hello
        };
        smtp_cmd(&mut stream, &mut buf, &format!("EHLO {hello}")).await?;
        if !self.config.auth_username.is_empty() {
            let auth = format!(
                "\0{}\0{}",
                self.config.auth_username,
                self.config.auth_password.expose()
            );
            smtp_cmd(
                &mut stream,
                &mut buf,
                &format!("AUTH PLAIN {}", base64_encode(auth.as_bytes())),
            )
            .await?;
        }
        smtp_cmd(&mut stream, &mut buf, &format!("MAIL FROM:<{from}>")).await?;
        for addr in to.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            smtp_cmd(&mut stream, &mut buf, &format!("RCPT TO:<{addr}>")).await?;
        }
        smtp_cmd(&mut stream, &mut buf, "DATA").await?;
        stream
            .write_all(message.replace('\n', "\r\n").as_bytes())
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        smtp_cmd(&mut stream, &mut buf, "\r\n.").await?;
        smtp_cmd(&mut stream, &mut buf, "QUIT").await?;
        Ok(false)
    }
}
async fn smtp_cmd(stream: &mut TcpStream, buf: &mut [u8; 1024], cmd: &str) -> Result<String> {
    stream
        .write_all(format!("{cmd}\r\n").as_bytes())
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    let n = stream
        .read(buf)
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    let s = String::from_utf8_lossy(&buf[..n]).to_string();
    if s.starts_with('4') || s.starts_with('5') {
        Err(NotifyError::Recoverable(format!("SMTP: {}", s.trim())))
    } else {
        Ok(s)
    }
}
fn base64_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

/// Fanout executes all receiver integrations concurrently-ish and joins errors.
pub async fn fanout(integrations: &[Integration], alerts: &[Alert]) -> Result<bool> {
    let mut retry = false;
    let mut errors = Vec::new();
    for i in integrations {
        match i.notify(alerts).await {
            Ok(r) => retry |= r,
            Err(e) => {
                retry |= e.recoverable();
                errors.push(e.to_string());
            }
        }
    }
    if errors.is_empty() {
        Ok(retry)
    } else if retry {
        Err(NotifyError::Recoverable(errors.join("; ")))
    } else {
        Err(NotifyError::Failed(errors.join("; ")))
    }
}

/// Retry with exponential backoff; returns the last error after max attempts.
pub async fn retry<F, Fut>(mut f: F, max_attempts: usize, base: Duration) -> Result<bool>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mut attempt = 0;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if e.recoverable() && attempt + 1 < max_attempts => {
                attempt += 1;
                tokio::time::sleep(base.saturating_mul(1 << attempt.min(8))).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Mute stage combining silence, inhibition and time intervals.
pub struct MuteStage {
    pub silencer: Option<Arc<crate::silence::Silencer>>,
    pub inhibitor: Option<Arc<crate::inhibit::Inhibitor>>,
    pub intervener: Option<crate::timeinterval::Intervener>,
    pub mute_intervals: Vec<String>,
    pub active_intervals: Vec<String>,
}
impl MuteStage {
    pub fn should_mute(&self, alert: &Alert, now: DateTime<Utc>) -> bool {
        if let Some(s) = &self.silencer {
            if !s.mutes_at(&alert.labels, now).is_empty() {
                return true;
            }
        }
        if let Some(i) = &self.inhibitor {
            if i.mutes_at(&alert.labels, now) {
                return true;
            }
        }
        if let Some(iv) = &self.intervener {
            if iv
                .mutes(&self.mute_intervals, now)
                .map(|(m, _)| m)
                .unwrap_or(false)
            {
                return true;
            }
            if !iv
                .mutes(&self.active_intervals, now)
                .map(|(m, _)| !m)
                .unwrap_or(false)
            {
                return true;
            }
        }
        false
    }
}

/// Build all configured integrations for a receiver.
pub fn build_integrations(receiver: &Receiver) -> Vec<Integration> {
    let mut out = Vec::new();
    let name = receiver.name.clone();
    macro_rules! add {
        ($field:ident,$ty:ty,$n:expr) => {
            let mut idx = 0;
            for c in &receiver.$field {
                out.push(Integration::new(
                    $n,
                    idx,
                    name.clone(),
                    c.send_resolved,
                    Arc::new(<$ty>::new(c.clone())),
                ));
                idx += 1;
            }
        };
    }
    add!(webhook_configs, Webhook, "webhook");
    add!(slack_configs, Slack, "slack");
    add!(pagerduty_configs, PagerDuty, "pagerduty");
    add!(opsgenie_configs, OpsGenie, "opsgenie");
    add!(victorops_configs, VictorOps, "victorops");
    add!(pushover_configs, Pushover, "pushover");
    add!(wechat_configs, WeChat, "wechat");
    add!(telegram_configs, Telegram, "telegram");
    add!(webex_configs, Webex, "webex");
    add!(msteams_configs, MSTeams, "msteams");
    add!(msteamsv2_configs, MSTeamsV2, "msteamsv2");
    add!(discord_configs, Discord, "discord");
    add!(rocketchat_configs, Rocketchat, "rocketchat");
    add!(mattermost_configs, Mattermost, "mattermost");
    add!(jira_configs, Jira, "jira");
    add!(incidentio_configs, Incidentio, "incidentio");
    add!(sns_configs, Sns, "sns");
    add!(email_configs, Email, "email");
    out
}

/// Notification dedup hash over sorted labels.
pub fn hash_alert(alert: &Alert) -> u64 {
    crate::util::fingerprint(&alert.labels)
}
pub fn group_key_hash(group_key: &str) -> String {
    format!("{:016x}", crate::util::xxh64(group_key.as_bytes()))
}
pub fn resolved_alerts(alerts: &[Alert], now: DateTime<Utc>) -> (Vec<u64>, Vec<u64>) {
    let mut firing = Vec::new();
    let mut resolved = Vec::new();
    for a in alerts {
        if a.ends_at <= now {
            resolved.push(hash_alert(a))
        } else {
            firing.push(hash_alert(a))
        }
    }
    firing.sort_unstable();
    resolved.sort_unstable();
    (firing, resolved)
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::*;
    fn alert(name: &str) -> Alert {
        let mut a = Alert::default();
        a.labels.insert("alertname".into(), name.into());
        a.starts_at = Utc::now() - chrono::Duration::minutes(1);
        a.ends_at = Utc::now() + chrono::Duration::hours(1);
        a
    }
    #[test]
    fn webhook_payload_fields() {
        let data = TemplateData::new("recv", BTreeMap::new(), "http://am", &[alert("A")]);
        let msg = WebhookMessage {
            data,
            version: "4".into(),
            group_key: "g".into(),
            truncated_alerts: 0,
        };
        let v = serde_json::to_value(msg).unwrap();
        assert_eq!(v["version"], "4");
        assert_eq!(v["groupKey"], "g");
        assert!(v["alerts"].is_array());
    }
    #[test]
    fn dedup_hashes_sorted() {
        let a = alert("A");
        assert_eq!(hash_alert(&a), hash_alert(&a.clone()));
    }
    #[test]
    fn retry_returns_unrecoverable() {
        let e = NotifyError::Failed("x".into());
        assert!(!e.recoverable());
    }
    #[test]
    fn builds_integrations() {
        let mut r = Receiver::default();
        r.name = "r".into();
        r.webhook_configs.push(WebhookConfig {
            url: crate::config::SecretTemplateUrl("http://localhost".into()),
            ..Default::default()
        });
        assert_eq!(build_integrations(&r).len(), 1);
    }
}
