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

/// Outbound HTTP client used by receiver integrations. Direct clients preserve
/// the pre-firewall behavior; firewalled clients validate the target and every
/// DNS answer before a connection can be made.
#[derive(Clone)]
pub enum ReceiverClient {
    Direct(Client),
    Firewall(crate::firewall::FirewallClient),
}

impl Default for ReceiverClient {
    fn default() -> Self {
        Self::Direct(Client::new())
    }
}

impl ReceiverClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn firewalled(policy: crate::firewall::ReceiverFirewallPolicy) -> Result<Self> {
        Ok(Self::Firewall(crate::firewall::FirewallClient::new(policy)?))
    }

    pub fn firewalled_with(provider: crate::firewall::FirewallPolicyProvider) -> Result<Self> {
        Ok(Self::Firewall(crate::firewall::FirewallClient::with_provider(
            provider,
        )?))
    }

    pub async fn post(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        match self {
            Self::Direct(client) => Ok(client.post(url)),
            Self::Firewall(client) => client.post(url).await,
        }
    }

    pub async fn get(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        match self {
            Self::Direct(client) => Ok(client.get(url)),
            Self::Firewall(client) => client.get(url).await,
        }
    }

    pub async fn put(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        match self {
            Self::Direct(client) => Ok(client.put(url)),
            Self::Firewall(client) => client.put(url).await,
        }
    }
}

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
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool>;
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
    pub async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        self.notifier.notify(ctx, alerts).await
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
    fn render_html(&self, text: &str, data: &TemplateData) -> String {
        self.render(text, data)
    }
}
#[derive(Debug, Default, Clone)]
pub struct PlainTemplate;
impl TemplateRenderer for PlainTemplate {
    fn render(&self, text: &str, _data: &TemplateData) -> String {
        text.into()
    }
}

/// Renderer backed by Alertmanager's real template engine.
#[derive(Clone)]
pub struct AlertmanagerTemplate {
    pub template: Arc<crate::template::Template>,
}
impl AlertmanagerTemplate {
    pub fn new(template: crate::template::Template) -> Self {
        Self {
            template: Arc::new(template),
        }
    }
}
impl From<&TemplateData> for crate::template::Data {
    fn from(d: &TemplateData) -> Self {
        let alerts = d
            .alerts
            .iter()
            .map(|a| crate::template::Alert {
                status: a.status.clone(),
                labels: crate::template::KV(a.labels.clone()),
                annotations: crate::template::KV(a.annotations.clone()),
                starts_at: a.starts_at,
                ends_at: a.ends_at,
                generator_url: a.generator_url.clone(),
                fingerprint: a.fingerprint.clone(),
            })
            .collect();
        Self {
            receiver: d.receiver.clone(),
            status: d.status.clone(),
            alerts: crate::template::Alerts(alerts),
            notification_reason: d.notification_reason.clone(),
            group_labels: crate::template::KV(d.group_labels.clone()),
            common_labels: crate::template::KV(d.common_labels.clone()),
            common_annotations: crate::template::KV(d.common_annotations.clone()),
            route_labels: crate::template::KV(d.route_labels.clone()),
            external_url: d.external_url.clone(),
            route_labels_rendered: true,
        }
    }
}
impl TemplateRenderer for AlertmanagerTemplate {
    fn render(&self, text: &str, data: &TemplateData) -> String {
        self.template
            .execute_text_string(text, &data.into())
            .unwrap_or_default()
    }
    fn render_html(&self, text: &str, data: &TemplateData) -> String {
        self.template
            .execute_html_string(text, &data.into())
            .unwrap_or_default()
    }
}

/// Context for one notification attempt.
#[derive(Clone)]
pub struct NotifyContext {
    pub group_key: String,
    pub receiver: String,
    pub group_labels: BTreeMap<String, String>,
    pub route_labels: BTreeMap<String, String>,
    pub external_url: String,
    pub notification_reason: String,
    pub renderer: Arc<dyn TemplateRenderer>,
    pub now: DateTime<Utc>,
}
impl NotifyContext {
    pub fn new(group_key: impl Into<String>, receiver: impl Into<String>) -> Self {
        Self {
            group_key: group_key.into(),
            receiver: receiver.into(),
            group_labels: BTreeMap::new(),
            route_labels: BTreeMap::new(),
            external_url: String::new(),
            notification_reason: "unknown".into(),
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
        d.route_labels = self.route_labels.clone();
        d.notification_reason = self.notification_reason.clone();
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

async fn post_json(client: &ReceiverClient, url: &str, body: &Value) -> Result<reqwest::Response> {
    let response = client
        .post(url)
        .await?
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
    pub client: ReceiverClient,
}
impl Webhook {
    pub fn new(config: WebhookConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webhook {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let max = self.config.max_alerts as usize;
        let n = if max > 0 {
            alerts.len().min(max)
        } else {
            alerts.len()
        };
        let url = render(
            ctx,
            &data,
            &file_or(&self.config.url.0, &self.config.url_file)?,
        );
        let msg = WebhookMessage {
            data: ctx.data(&alerts[..n]),
            version: "4".into(),
            group_key: ctx.group_key.clone(),
            truncated_alerts: alerts.len().saturating_sub(n) as u64,
        };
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
    pub client: ReceiverClient,
}
impl Slack {
    pub fn new(config: SlackConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Slack {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl PagerDuty {
    pub fn new(config: PagerdutyConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    pub fn dedup_key(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
}
#[async_trait]
impl Notifier for PagerDuty {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
        let resolved = data.status == "resolved";
        let action = if resolved { "resolve" } else { "trigger" };
        let details = self.config.details.clone();
        let msg = PagerDutyMessage {
            routing_key: r(self.config.routing_key.expose()),
            service_key: r(self.config.service_key.expose()),
            dedup_key: self.dedup_key(&ctx.group_key),
            incident_key: self.dedup_key(&ctx.group_key),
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
    pub client: ReceiverClient,
}
impl OpsGenie {
    pub fn new(config: OpsGenieConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    pub fn alias(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
}
#[async_trait]
impl Notifier for OpsGenie {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
        let base = self
            .config
            .api_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .unwrap_or_default();
        let resolved = data.status == "resolved";
        let alias = self.alias(&ctx.group_key);
        let url = if resolved {
            format!("{base}v2/alerts/{}/close?identifierType=alias", alias)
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
                alias: alias.clone(),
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
    pub client: ReceiverClient,
}
impl VictorOps {
    pub fn new(config: VictorOpsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
    pub fn entity_id(&self, group_key: &str) -> String {
        group_key_sha256(group_key)
    }
}
#[async_trait]
impl Notifier for VictorOps {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
            entity_id: self.entity_id(&ctx.group_key),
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
    pub client: ReceiverClient,
}
impl Pushover {
    pub fn new(config: PushoverConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Pushover {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
            .await?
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
    pub client: ReceiverClient,
    token: parking_lot::Mutex<Option<(String, DateTime<Utc>)>>,
}
impl WeChat {
    pub fn new(config: WechatConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
            token: parking_lot::Mutex::new(None),
        }
    }
}
#[async_trait]
impl Notifier for WeChat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
                    .await?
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
    pub client: ReceiverClient,
}
impl Telegram {
    pub fn new(config: TelegramConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Telegram {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl Webex {
    pub fn new(config: WebexConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Webex {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl MSTeams {
    pub fn new(config: MSTeamsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeams {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl MSTeamsV2 {
    pub fn new(config: MSTeamsV2Config) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for MSTeamsV2 {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl Discord {
    pub fn new(config: DiscordConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Discord {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl Rocketchat {
    pub fn new(config: RocketchatConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Rocketchat {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl Mattermost {
    pub fn new(config: MattermostConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Mattermost {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
    pub client: ReceiverClient,
}
impl Incidentio {
    pub fn new(config: IncidentioConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Incidentio {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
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
        let mut req = self.client.post(&url).await?;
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
    pub client: ReceiverClient,
}
impl Jira {
    pub fn new(config: JiraConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}
#[async_trait]
impl Notifier for Jira {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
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
                    .await?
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

/// SNS HTTP query-protocol publisher with AWS Signature Version 4 signing.
pub struct Sns {
    pub config: SnsConfig,
    pub client: ReceiverClient,
}
impl Sns {
    pub fn new(config: SnsConfig) -> Self {
        Self {
            config,
            client: ReceiverClient::new(),
        }
    }
}

#[derive(Debug, Clone)]
struct AwsCredentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(key)
        .unwrap_or_else(|_| unreachable!("HMAC accepts keys of any size"));
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

struct Ini {
    sections: BTreeMap<String, BTreeMap<String, String>>,
}
impl Ini {
    fn load(path: &str) -> std::result::Result<Self, String> {
        let text = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        let mut sections = BTreeMap::new();
        let mut current = BTreeMap::new();
        let mut name = "default".to_string();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with(['#', ';']) {
                continue;
            }
            if let Some(section) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
                sections.insert(name.clone(), std::mem::take(&mut current));
                name = section.trim().to_string();
            } else if let Some((k, v)) = line.split_once('=') {
                current.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        sections.insert(name, current);
        Ok(Self { sections })
    }
    fn section(&self, name: &str) -> std::result::Result<&BTreeMap<String, String>, String> {
        self.sections
            .get(name)
            .ok_or_else(|| "missing section".into())
    }
}

struct SnsCredentialsConfig {
    access_key: String,
    secret_key: String,
    profile: String,
    role_arn: String,
    external_id: String,
    /// Effective receiver region (`sigv4.region`, else the default chain);
    /// used for STS endpoint selection and signing, like the AWS SDK's
    /// `config.WithRegion`.
    region: String,
}

impl SnsCredentialsConfig {
    fn effective_region(&self) -> String {
        if self.region.is_empty() {
            sns_region(&self.profile)
        } else {
            self.region.clone()
        }
    }
}

fn sns_env_credentials() -> Option<AwsCredentials> {
    let access_key = std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_default();
    let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_default();
    if access_key.is_empty() || secret_key.is_empty() {
        return None;
    }
    Some(AwsCredentials {
        access_key,
        secret_key,
        session_token: std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|v| !v.is_empty()),
    })
}

async fn sns_credentials(
    config: &SnsCredentialsConfig,
    client: &ReceiverClient,
) -> Result<AwsCredentials> {
    let region = config.effective_region();
    let source = if !config.access_key.is_empty() {
        AwsCredentials {
            access_key: config.access_key.clone(),
            secret_key: config.secret_key.clone(),
            session_token: None,
        }
    } else {
        sns_credentials_from_default_chain(&config.profile, client, &region).await?
    };
    if config.role_arn.is_empty() {
        return Ok(source);
    }
    sns_assume_role(
        client,
        &source,
        &config.role_arn,
        &config.external_id,
        "",
        &region,
    )
    .await
}

async fn sns_credentials_from_default_chain(
    profile: &str,
    client: &ReceiverClient,
    region: &str,
) -> Result<AwsCredentials> {
    if !profile.is_empty() {
        let Some(values) = sns_shared_profile_data(profile) else {
            return Err(NotifyError::Failed(format!(
                "failed to get shared config profile, {profile}"
            )));
        };
        return sns_credentials_from_profile(profile, &values, client, region).await;
    }
    if let Some(creds) = sns_env_credentials() {
        return Ok(creds);
    }
    let token_file = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE").unwrap_or_default();
    let web_identity_role = std::env::var("AWS_ROLE_ARN").unwrap_or_default();
    if !token_file.is_empty() && !web_identity_role.is_empty() {
        let token = std::fs::read_to_string(&token_file)
            .map_err(|e| NotifyError::Failed(format!("read web identity token: {e}")))?;
        let session = std::env::var("AWS_ROLE_SESSION_NAME").unwrap_or_default();
        return sns_sts_web_identity_with_session(
            client,
            region,
            &web_identity_role,
            token.trim(),
            &session,
        )
        .await;
    }
    if let Some(values) = sns_shared_profile_data("") {
        return sns_credentials_from_profile("", &values, client, region).await;
    }
    if let Some(creds) = sns_ecs_credentials(client).await? {
        return Ok(creds);
    }
    sns_imds_credentials(client).await
}

/// Maximum `source_profile` chain length before it is treated as a cycle.
const SNS_MAX_SOURCE_PROFILE_DEPTH: usize = 8;

/// AWS SDK `resolveCredsFromProfile`: a `source_profile` is resolved from
/// the shared config/credentials files (recursively), never from the
/// container or instance metadata fallbacks; each profile in the chain then
/// assumes its own `role_arn`.
async fn sns_credentials_from_profile(
    profile: &str,
    values: &BTreeMap<String, String>,
    client: &ReceiverClient,
    region: &str,
) -> Result<AwsCredentials> {
    let mut chain: Vec<(String, BTreeMap<String, String>)> =
        vec![(profile.to_string(), values.clone())];
    loop {
        let (name, current) = chain.last().cloned().unwrap_or_default();
        let source = current.get("source_profile").cloned().unwrap_or_default();
        if source.is_empty() {
            break;
        }
        if source == name {
            // AWS SDK `setFromIniSections`: the self-linked instance only
            // contributes static keys; without them it is a cycle, never a
            // fall-through to container/instance metadata.
            let has_keys = ["aws_access_key_id", "aws_secret_access_key"]
                .iter()
                .all(|k| current.get(*k).is_some_and(|v| !v.is_empty()));
            if has_keys {
                break;
            }
            return Err(NotifyError::Failed(format!(
                "failed to resolve source_profile chain for profile {profile}: profile {source} names itself as source_profile without static credentials (cycle)"
            )));
        }
        if chain.len() > SNS_MAX_SOURCE_PROFILE_DEPTH || chain.iter().any(|(n, _)| *n == source) {
            return Err(NotifyError::Failed(format!(
                "failed to resolve source_profile chain for profile {profile}: cycle or too deep at {source}"
            )));
        }
        let Some(source_values) = sns_shared_profile_data(&source) else {
            return Err(NotifyError::Failed(format!(
                "failed to get shared config profile, {source}"
            )));
        };
        chain.push((source, source_values));
    }
    let (_, base) = chain.last().cloned().unwrap_or_default();
    let value = |v: &BTreeMap<String, String>, k: &str| v.get(k).cloned().unwrap_or_default();
    let access_key = value(&base, "aws_access_key_id");
    let secret_key = value(&base, "aws_secret_access_key");
    let credential_source = value(&base, "credential_source");
    let token_file = value(&base, "web_identity_token_file");
    let base_role = value(&base, "role_arn");
    let mut credentials = if !access_key.is_empty() && !secret_key.is_empty() {
        AwsCredentials {
            access_key,
            secret_key,
            session_token: Some(value(&base, "aws_session_token")).filter(|v| !v.is_empty()),
        }
    } else if !credential_source.is_empty() {
        match credential_source.as_str() {
            "Environment" => sns_env_credentials().ok_or_else(|| {
                NotifyError::Failed("credential_source Environment: no credentials in environment".into())
            })?,
            "Ec2InstanceMetadata" => sns_imds_credentials(client).await?,
            "EcsContainer" => sns_ecs_credentials(client).await?.ok_or_else(|| {
                NotifyError::Failed("credential_source EcsContainer: container credentials not configured".into())
            })?,
            other => {
                return Err(NotifyError::Failed(format!(
                    "unsupported credential_source {other:?}"
                )))
            }
        }
    } else if !token_file.is_empty() && !base_role.is_empty() {
        let token = std::fs::read_to_string(token_file)
            .map_err(|e| NotifyError::Failed(format!("read web identity token: {e}")))?;
        let creds = sns_sts_web_identity_with_session(
            client,
            region,
            &base_role,
            token.trim(),
            &value(&base, "role_session_name"),
        )
        .await?;
        if chain.len() == 1 {
            return Ok(creds);
        }
        chain.pop();
        creds
    } else if chain.len() > 1 {
        let (name, _) = chain.last().cloned().unwrap_or_default();
        return Err(NotifyError::Failed(format!(
            "source_profile {name} has no static credentials, credential_source or web identity"
        )));
    } else if let Some(creds) = sns_ecs_credentials(client).await? {
        creds
    } else {
        sns_imds_credentials(client).await?
    };
    for (_, step) in chain.iter().rev() {
        let role_arn = value(step, "role_arn");
        if role_arn.is_empty() {
            continue;
        }
        credentials = sns_assume_role(
            client,
            &credentials,
            &role_arn,
            &value(step, "external_id"),
            &value(step, "role_session_name"),
            region,
        )
        .await?;
    }
    Ok(credentials)
}

fn sns_region(profile: &str) -> String {
    let env_region = std::env::var("AWS_REGION")
        .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
        .ok()
        .filter(|v| !v.is_empty());
    if let Some(region) = env_region {
        return region;
    }
    if let Some(region) = sns_profile_value(profile, "region").filter(|r| !r.is_empty()) {
        return region;
    }
    if !profile.is_empty() {
        return String::new();
    }
    let env_profile = std::env::var("AWS_PROFILE")
        .or_else(|_| std::env::var("AWS_DEFAULT_PROFILE"))
        .ok()
        .filter(|v| !v.is_empty());
    if let Some(profile) = env_profile {
        if let Some(region) = sns_profile_value(&profile, "region") {
            return region;
        }
    }
    String::new()
}

fn aws_home() -> String {
    std::env::var("HOME").unwrap_or_default()
}

fn sns_shared_profile_data(profile: &str) -> Option<BTreeMap<String, String>> {
    let profile = if profile.is_empty() {
        std::env::var("AWS_PROFILE")
            .or_else(|_| std::env::var("AWS_DEFAULT_PROFILE"))
            .unwrap_or_else(|_| "default".into())
    } else {
        profile.to_string()
    };
    let home = aws_home();
    let creds_file = std::env::var("AWS_SHARED_CREDENTIALS_FILE")
        .unwrap_or_else(|_| format!("{home}/.aws/credentials"));
    let config_file = std::env::var("AWS_CONFIG_FILE")
        .unwrap_or_else(|_| format!("{home}/.aws/config"));
    let mut merged = BTreeMap::new();
    if let Ok(ini) = Ini::load(&config_file) {
        let section = if profile == "default" {
            "default".into()
        } else {
            format!("profile {profile}")
        };
        if let Ok(values) = ini.section(&section) {
            merged.extend(values.clone());
        }
    }
    if let Ok(ini) = Ini::load(&creds_file) {
        if let Ok(values) = ini.section(&profile) {
            merged.extend(values.clone());
        }
    }
    (!merged.is_empty()).then_some(merged)
}

fn sns_profile_value(profile: &str, key: &str) -> Option<String> {
    sns_shared_profile_data(profile).and_then(|p| p.get(key).cloned())
}

async fn sns_ecs_credentials(client: &ReceiverClient) -> Result<Option<AwsCredentials>> {
    let relative = std::env::var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI").unwrap_or_default();
    let full = std::env::var("AWS_CONTAINER_CREDENTIALS_FULL_URI").unwrap_or_default();
    if relative.is_empty() && full.is_empty() {
        return Ok(None);
    }
    let url = if !relative.is_empty() {
        format!("http://169.254.170.2{relative}")
    } else {
        full
    };
    sns_ecs_credentials_from_url(client, &url).await.map(Some)
}

async fn sns_ecs_credentials_from_url(
    client: &ReceiverClient,
    url: &str,
) -> Result<AwsCredentials> {
    let mut req = client.get(url).await?;
    let mut token = std::env::var("AWS_CONTAINER_AUTHORIZATION_TOKEN").unwrap_or_default();
    let token_file = std::env::var("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE").unwrap_or_default();
    if !token_file.is_empty() {
        token = std::fs::read_to_string(token_file).unwrap_or_default();
    }
    if !token.is_empty() {
        req = req.header("Authorization", token.trim());
    }
    let response = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    let body: Value = response
        .json()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    Ok(AwsCredentials {
        access_key: body["AccessKeyId"].as_str().unwrap_or_default().into(),
        secret_key: body["SecretAccessKey"].as_str().unwrap_or_default().into(),
        session_token: body["Token"].as_str().map(str::to_string),
    })
}

async fn sns_imds_credentials(client: &ReceiverClient) -> Result<AwsCredentials> {
    if std::env::var("AWS_EC2_METADATA_DISABLED").is_ok_and(|v| v.eq_ignore_ascii_case("true")) {
        return Err(NotifyError::Failed("SNS requires AWS SigV4 access key and secret key".into()));
    }
    let endpoint = std::env::var("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        .unwrap_or_else(|_| "http://169.254.169.254".into())
        .trim_end_matches('/')
        .to_string();
    let token = client
        .put(&format!("{endpoint}/latest/api/token"))
        .await?
        .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
        .send()
        .await
        .ok()
        .filter(|r| r.status().is_success())
        .map(|r| async move { r.text().await.unwrap_or_default() });
    let token = match token {
        Some(token) => token.await,
        None => String::new(),
    };
    let mut role_req = client
        .get(&format!(
            "{endpoint}/latest/meta-data/iam/security-credentials/"
        ))
        .await?;
    if !token.is_empty() {
        role_req = role_req.header("X-aws-ec2-metadata-token", token.clone());
    }
    let role = role_req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?
        .text()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let mut req = client
        .get(&format!(
            "{endpoint}/latest/meta-data/iam/security-credentials/{role}"
        ))
        .await?;
    if !token.is_empty() {
        req = req.header("X-aws-ec2-metadata-token", token);
    }
    let body: Value = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?
        .json()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let access_key = body["AccessKeyId"].as_str().unwrap_or_default();
    let secret_key = body["SecretAccessKey"].as_str().unwrap_or_default();
    if access_key.is_empty() || secret_key.is_empty() {
        return Err(NotifyError::Failed(
            "SNS requires AWS SigV4 access key and secret key".into(),
        ));
    }
    Ok(AwsCredentials {
        access_key: access_key.into(),
        secret_key: secret_key.into(),
        session_token: body["Token"].as_str().map(str::to_string),
    })
}

fn sns_sts_endpoint(region: &str) -> String {
    std::env::var("AWS_ENDPOINT_URL_STS")
        .unwrap_or_else(|_| format!("https://sts.{region}.amazonaws.com/"))
}

async fn sns_assume_role(
    client: &ReceiverClient,
    source: &AwsCredentials,
    role_arn: &str,
    external_id: &str,
    role_session_name: &str,
    region: &str,
) -> Result<AwsCredentials> {
    let session_name = if role_session_name.is_empty() {
        std::env::var("AWS_ROLE_SESSION_NAME")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "aws-go-sdk-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                )
            })
    } else {
        role_session_name.to_string()
    };
    let body = {
        let mut body = url::form_urlencoded::Serializer::new(String::new());
        body.append_pair("Action", "AssumeRole")
            .append_pair("Version", "2011-06-15")
            .append_pair("RoleArn", role_arn)
            .append_pair("RoleSessionName", &session_name);
        if !external_id.is_empty() {
            body.append_pair("ExternalId", external_id);
        }
        body.finish()
    };
    sns_sts_request(client, region, source, body).await
}

async fn sns_sts_web_identity_with_session(
    client: &ReceiverClient,
    region: &str,
    role_arn: &str,
    token: &str,
    profile_session_name: &str,
) -> Result<AwsCredentials> {
    let session_name = if !profile_session_name.is_empty() {
        profile_session_name.to_string()
    } else {
        std::env::var("AWS_ROLE_SESSION_NAME")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| {
                format!(
                    "aws-go-sdk-{}",
                    Utc::now().timestamp_nanos_opt().unwrap_or_default()
                )
            })
    };
    let body = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Action", "AssumeRoleWithWebIdentity")
        .append_pair("Version", "2011-06-15")
        .append_pair("RoleArn", role_arn)
        .append_pair("RoleSessionName", &session_name)
        .append_pair("WebIdentityToken", token)
        .finish();
    let sts_url = sns_sts_endpoint(region);
    let response = client
        .post(&sts_url)
        .await?
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    sns_sts_response(response).await
}

async fn sns_sts_request(
    client: &ReceiverClient,
    region: &str,
    source: &AwsCredentials,
    body: String,
) -> Result<AwsCredentials> {
    let content_type = "application/x-www-form-urlencoded";
    let url = sns_sts_endpoint(region);
    let headers = sigv4_authorization_for_service(
        "POST",
        &url,
        &body,
        content_type,
        source,
        region,
        "sts",
        Utc::now(),
    )?;
    let mut req = client
        .post(&url)
        .await?
        .header(reqwest::header::CONTENT_TYPE, content_type)
        .body(body);
    for (name, value) in headers {
        req = req.header(name, value);
    }
    let response = req
        .send()
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    sns_sts_response(response).await
}

async fn sns_sts_response(response: reqwest::Response) -> Result<AwsCredentials> {
    if !response.status().is_success() {
        return Err(NotifyError::Recoverable(format!(
            "STS request failed: {}",
            response.status()
        )));
    }
    let body = response
        .text()
        .await
        .map_err(|e| NotifyError::Failed(e.to_string()))?;
    let mut xml = quick_xml::Reader::from_str(&body);
    xml.config_mut().trim_text(true);
    let mut access_key = String::new();
    let mut secret_key = String::new();
    let mut session_token = None;
    let mut current = String::new();
    loop {
        match xml.read_event() {
            Ok(quick_xml::events::Event::Start(e)) => {
                current = String::from_utf8_lossy(e.name().as_ref()).to_string();
            }
            Ok(quick_xml::events::Event::Text(text)) => {
                let value = text.unescape().unwrap_or_default().to_string();
                match current.as_str() {
                    "AccessKeyId" => access_key = value,
                    "SecretAccessKey" => secret_key = value,
                    "SessionToken" => session_token = Some(value),
                    _ => {}
                }
            }
            Ok(quick_xml::events::Event::End(_)) => current.clear(),
            Ok(quick_xml::events::Event::Eof) => break,
            Err(e) => return Err(NotifyError::Failed(e.to_string())),
            _ => {}
        }
    }
    if access_key.is_empty() || secret_key.is_empty() {
        return Err(NotifyError::Failed("STS response missing credentials".into()));
    }
    Ok(AwsCredentials {
        access_key,
        secret_key,
        session_token,
    })
}

fn sns_publish_form(
    message: String,
    subject: String,
    attrs: BTreeMap<String, String>,
    topic_arn: String,
    target_arn: String,
    phone_number: String,
) -> String {
    let mut pairs = vec![
        ("Action".to_string(), "Publish".to_string()),
        ("Version".to_string(), "2010-03-31".to_string()),
        ("Message".to_string(), message),
    ];
    if !subject.is_empty() {
        pairs.push(("Subject".into(), subject));
    }
    if !topic_arn.is_empty() {
        pairs.push(("TopicArn".into(), topic_arn));
    }
    if !target_arn.is_empty() {
        pairs.push(("TargetArn".into(), target_arn));
    }
    if !phone_number.is_empty() {
        pairs.push(("PhoneNumber".into(), phone_number));
    }
    for (i, (name, value)) in attrs.into_iter().enumerate() {
        let n = i + 1;
        pairs.push((format!("MessageAttributes.entry.{n}.Name"), name));
        pairs.push((
            format!("MessageAttributes.entry.{n}.Value.DataType"),
            "String".into(),
        ));
        pairs.push((
            format!("MessageAttributes.entry.{n}.Value.StringValue"),
            value,
        ));
    }
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in pairs {
        serializer.append_pair(&k, &v);
    }
    serializer.finish()
}

fn sigv4_authorization(
    method: &str,
    url: &str,
    body: &str,
    content_type: &str,
    credentials: &AwsCredentials,
    region: &str,
    now: DateTime<Utc>,
) -> Result<Vec<(String, String)>> {
    sigv4_authorization_for_service(method, url, body, content_type, credentials, region, "sns", now)
}

#[allow(clippy::too_many_arguments)]
fn sigv4_authorization_for_service(
    method: &str,
    url: &str,
    body: &str,
    content_type: &str,
    credentials: &AwsCredentials,
    region: &str,
    service: &str,
    now: DateTime<Utc>,
) -> Result<Vec<(String, String)>> {
    let parsed = url::Url::parse(url).map_err(|e| NotifyError::Failed(e.to_string()))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| NotifyError::Failed("SNS endpoint has no host".into()))?;
    let host = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = now.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(body.as_bytes());
    let canonical_headers =
        format!("content-type:{content_type}\nhost:{host}\nx-amz-date:{amz_date}\n");
    let signed_headers = if credentials.session_token.is_some() {
        "content-type;host;x-amz-date;x-amz-security-token"
    } else {
        "content-type;host;x-amz-date"
    };
    let canonical_headers = match &credentials.session_token {
        Some(token) => format!("{canonical_headers}x-amz-security-token:{token}\n"),
        None => canonical_headers,
    };
    let canonical_request =
        format!("{method}\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let k_date = hmac_sha256(
        format!("AWS4{}", credentials.secret_key).as_bytes(),
        date.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        credentials.access_key
    );
    let mut headers = vec![
        ("Authorization".into(), authorization),
        ("x-amz-date".into(), amz_date),
        ("host".into(), host),
    ];
    if let Some(token) = &credentials.session_token {
        headers.push(("x-amz-security-token".into(), token.clone()));
    }
    Ok(headers)
}

#[async_trait]
impl Notifier for Sns {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
        let attrs = self
            .config
            .attributes
            .iter()
            .map(|(k, v)| (r(k), r(v)))
            .collect();
        let message = r(&self.config.message);
        let subject = r(&self.config.subject);
        let topic_arn = r(&self.config.topic_arn);
        let target_arn = r(&self.config.target_arn);
        let phone_number = r(&self.config.phone_number);
        let mut body = sns_publish_form(
            message,
            subject,
            attrs,
            topic_arn.clone(),
            target_arn,
            phone_number,
        );
        if topic_arn.ends_with(".fifo") {
            let group_id = crate::notify::group_key_sha256(&ctx.group_key);
            let mut serializer = url::form_urlencoded::Serializer::new(String::new());
            for (k, v) in url::form_urlencoded::parse(body.as_bytes()) {
                serializer.append_pair(&k, &v);
            }
            serializer.append_pair("MessageDeduplicationId", &group_id);
            serializer.append_pair("MessageGroupId", &group_id);
            body = serializer.finish();
        }
        let region = if self.config.sigv4.region.is_empty() {
            sns_region(&self.config.sigv4.profile)
        } else {
            self.config.sigv4.region.clone()
        };
        if region.is_empty() {
            return Err(NotifyError::Failed(
                "region not configured in sns.sigv4.region or in default credentials chain".into(),
            ));
        }
        let url = if self.config.api_url.is_empty() {
            format!("https://sns.{region}.amazonaws.com/")
        } else {
            r(&self.config.api_url)
        };
        let credentials = sns_credentials(
            &SnsCredentialsConfig {
                access_key: self.config.sigv4.access_key.clone(),
                secret_key: self.config.sigv4.secret_key.expose().to_string(),
                profile: self.config.sigv4.profile.clone(),
                role_arn: self.config.sigv4.role_arn.clone(),
                external_id: self.config.sigv4.external_id.clone(),
                region: region.clone(),
            },
            &self.client,
        )
        .await?;
        let content_type = "application/x-www-form-urlencoded; charset=utf-8";
        let headers = sigv4_authorization(
            "POST",
            &url,
            &body,
            content_type,
            &credentials,
            &region,
            Utc::now(),
        )?;
        let mut req = self
            .client
            .post(&url)
            .await?
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(body);
        for (name, value) in headers {
            req = req.header(name, value);
        }
        let response = req
            .send()
            .await
            .map_err(|e| NotifyError::Recoverable(redact_url(&e.to_string())))?;
        check_response(response).await
    }
}
/// Minimal SMTP client supporting EHLO, STARTTLS and AUTH PLAIN.
pub struct Email {
    pub config: EmailConfig,
}
impl Email {
    pub fn new(config: EmailConfig) -> Self {
        Self { config }
    }
}

/// Go `net/smtp` `validateLine`, extended to NUL: a command or header
/// built from rendered data must stay on a single line.
pub fn smtp_validate_line(line: &str) -> Result<()> {
    if line.contains(['\r', '\n', '\0']) {
        return Err(NotifyError::Failed(
            "smtp: A line must not contain CR, LF or NUL".into(),
        ));
    }
    Ok(())
}

/// A complete SMTP reply (RFC 5321 4.2), possibly multi-line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpReply {
    pub code: u16,
    pub lines: Vec<String>,
}

impl SmtpReply {
    pub fn raw(&self) -> String {
        self.lines.join("\r\n")
    }
}

/// Read one complete reply: loop over reads until a final `NNN ` (or bare
/// `NNN`) line terminated by CRLF; `NNN-` lines are continuations. EOF
/// before the reply is complete is an error. Bytes after the reply stay in
/// `rd` for the next read.
pub async fn smtp_read_reply<S>(stream: &mut S, rd: &mut Vec<u8>) -> Result<SmtpReply>
where
    S: tokio::io::AsyncRead + Unpin,
{
    let mut code = None;
    let mut lines = Vec::new();
    let mut total = 0usize;
    loop {
        while let Some(end) = rd.iter().position(|b| *b == b'\n') {
            if end > SMTP_MAX_REPLY_LINE {
                return Err(smtp_reply_too_long("line"));
            }
            total += end + 1;
            if total > SMTP_MAX_REPLY_BYTES {
                return Err(smtp_reply_too_long("multi-line reply"));
            }
            let mut line: Vec<u8> = rd.drain(..=end).collect();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = String::from_utf8_lossy(&line).to_string();
            let bytes = line.as_bytes();
            if bytes.len() < 3 || !bytes[..3].iter().all(u8::is_ascii_digit) {
                return Err(NotifyError::Recoverable(format!(
                    "SMTP: short or malformed response: {line:?}"
                )));
            }
            let this: u16 = line[..3].parse().unwrap_or_default();
            if code.is_some_and(|c| c != this) {
                return Err(NotifyError::Recoverable(format!(
                    "SMTP: mismatched multi-line response code: {line:?}"
                )));
            }
            code = Some(this);
            let last = match bytes.get(3) {
                None | Some(b' ') => true,
                Some(b'-') => false,
                Some(_) => {
                    return Err(NotifyError::Recoverable(format!(
                        "SMTP: malformed response: {line:?}"
                    )))
                }
            };
            lines.push(line);
            if last {
                return Ok(SmtpReply {
                    code: this,
                    lines,
                });
            }
        }
        if rd.len() > SMTP_MAX_REPLY_LINE {
            return Err(smtp_reply_too_long("line"));
        }
        let mut chunk = [0u8; 4096];
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        if n == 0 {
            return Err(NotifyError::Recoverable(
                "SMTP: unexpected EOF before a complete reply".into(),
            ));
        }
        rd.extend_from_slice(&chunk[..n]);
    }
}

/// Longest single SMTP reply line accepted from a smarthost.
pub const SMTP_MAX_REPLY_LINE: usize = 8 << 10;
/// Largest complete (multi-line) SMTP reply accepted from a smarthost.
pub const SMTP_MAX_REPLY_BYTES: usize = 64 << 10;
/// QUIT after an accepted message is cleanup only; never wait on it long.
const SMTP_QUIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

fn smtp_reply_too_long(what: &str) -> NotifyError {
    NotifyError::Recoverable(format!("SMTP: response {what} too long"))
}

/// Go `textproto.Reader.ReadResponse(expectCode)`: a 3-digit `expect` must
/// match exactly, a 2-digit one matches its prefix (`25` accepts 250/251).
fn smtp_expect(reply: SmtpReply, expect: u16) -> Result<String> {
    let matches = match expect {
        100..=999 => reply.code == expect,
        10..=99 => reply.code / 10 == expect,
        _ => reply.code / 100 == expect,
    };
    if matches {
        Ok(reply.raw())
    } else {
        Err(NotifyError::Recoverable(format!("SMTP: {}", reply.raw())))
    }
}

async fn smtp_cmd<S>(stream: &mut S, rd: &mut Vec<u8>, cmd: &str, expect: u16) -> Result<String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    smtp_validate_line(cmd)?;
    stream
        .write_all(format!("{cmd}\r\n").as_bytes())
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    smtp_expect(smtp_read_reply(stream, rd).await?, expect)
}

/// Go `textproto.DotWriter`: bare LF becomes CRLF (an existing CRLF is kept
/// as is), lines starting with `.` are dot-stuffed, and the body is closed
/// with `.\r\n` on its own line.
pub fn smtp_dot_encode(body: &[u8]) -> Vec<u8> {
    #[derive(PartialEq)]
    enum State {
        Begin,
        BeginLine,
        Data,
        Cr,
    }
    let mut out = Vec::with_capacity(body.len() + 8);
    let mut state = State::Begin;
    for &c in body {
        match state {
            State::Begin | State::BeginLine | State::Data => {
                if state != State::Data && c == b'.' {
                    out.push(b'.');
                }
                state = State::Data;
                if c == b'\r' {
                    state = State::Cr;
                }
                if c == b'\n' {
                    out.push(b'\r');
                    state = State::BeginLine;
                }
            }
            State::Cr => {
                state = State::Data;
                if c == b'\n' {
                    state = State::BeginLine;
                }
            }
        }
        out.push(c);
    }
    match state {
        State::Begin | State::Data => out.extend_from_slice(b"\r\n"),
        State::Cr => out.push(b'\n'),
        State::BeginLine => {}
    }
    out.extend_from_slice(b".\r\n");
    out
}

fn smtp_tls_config(config: &EmailConfig) -> Result<tokio_rustls::rustls::ClientConfig> {
    let tls = config.tls_config.clone().unwrap_or_default();
    let configured = mimir_common::tls::ClientConfig {
        cert_path: tls.cert_file,
        key_path: tls.key_file,
        ca_path: tls.ca_file,
        server_name: tls.server_name,
        insecure_skip_verify: tls.insecure_skip_verify,
        cipher_suites: String::new(),
        min_version: String::new(),
    };
    let resolved = configured
        .get_tls_config()
        .map_err(|e| NotifyError::Failed(format!("parse TLS configuration: {e}")))?;
    Ok((*resolved.config).clone())
}

fn smtp_tls_server_name(config: &EmailConfig) -> String {
    let server_name = config
        .tls_config
        .as_ref()
        .map(|t| t.server_name.as_str())
        .unwrap_or_default();
    if server_name.is_empty() {
        config.smarthost.host.clone()
    } else {
        server_name.to_string()
    }
}

async fn smtp_starttls<S>(
    mut stream: S,
    rd: &mut Vec<u8>,
    config: &EmailConfig,
    ehlo_response: &str,
) -> Result<tokio_rustls::client::TlsStream<S>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let supports_starttls = ehlo_response.lines().any(|line| {
        line.strip_prefix("250-")
            .or_else(|| line.strip_prefix("250 "))
            .is_some_and(|rest| rest.trim().eq_ignore_ascii_case("STARTTLS"))
    });
    if !supports_starttls {
        return Err(NotifyError::Failed(format!(
            "'require_tls' is true (default) but \"{}\" does not advertise the STARTTLS extension",
            config.smarthost
        )));
    }
    smtp_cmd(&mut stream, rd, "STARTTLS", 220).await?;
    // Never let plaintext pipelined after the STARTTLS reply be read as if
    // it came over TLS.
    rd.clear();
    let tls_config = smtp_tls_config(config)?;
    let server_name = smtp_tls_server_name(config);
    let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(server_name)
        .map_err(|e| NotifyError::Failed(format!("invalid TLS server name: {e}")))?;
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls_config));
    connector
        .connect(server_name, stream)
        .await
        .map_err(|e| NotifyError::Recoverable(format!("send STARTTLS command: {e}")))
}

#[allow(clippy::too_many_arguments)]
async fn smtp_send_authenticated<S>(
    mut stream: S,
    mut rd: Vec<u8>,
    config: &EmailConfig,
    from: &str,
    to: &str,
    message: &str,
    hello: &str,
    encrypted: bool,
) -> Result<bool>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    smtp_deliver(&mut stream, &mut rd, config, from, to, message, hello, encrypted).await?;
    // The message is accepted once DATA got its 250: QUIT is best-effort
    // cleanup detached from the flush deadline, so neither a failing nor a
    // slow QUIT can make RetryStage resend accepted mail (Alertmanager only
    // logs a failed `Quit`).
    tokio::spawn(async move {
        let _ = tokio::time::timeout(
            SMTP_QUIT_TIMEOUT,
            smtp_cmd(&mut stream, &mut rd, "QUIT", 221),
        )
        .await;
    });
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
async fn smtp_deliver<S>(
    stream: &mut S,
    rd: &mut Vec<u8>,
    config: &EmailConfig,
    from: &str,
    to: &str,
    message: &str,
    hello: &str,
    encrypted: bool,
) -> Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    smtp_cmd(stream, rd, &format!("EHLO {hello}"), 250).await?;
    if !config.auth_username.is_empty() {
        let local = matches!(config.smarthost.host.as_str(), "localhost" | "127.0.0.1" | "::1");
        if !encrypted && !local {
            return Err(NotifyError::Failed("unencrypted connection".into()));
        }
        let auth = format!(
            "\0{}\0{}",
            config.auth_username,
            config.auth_password.expose()
        );
        smtp_cmd(
            stream,
            rd,
            &format!("AUTH PLAIN {}", base64_encode(auth.as_bytes())),
            235,
        )
        .await?;
    }
    smtp_cmd(stream, rd, &format!("MAIL FROM:<{from}>"), 250).await?;
    for addr in to.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        smtp_cmd(stream, rd, &format!("RCPT TO:<{addr}>"), 25).await?;
    }
    smtp_cmd(stream, rd, "DATA", 354).await?;
    stream
        .write_all(&smtp_dot_encode(message.as_bytes()))
        .await
        .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
    smtp_expect(smtp_read_reply(stream, rd).await?, 250)?;
    Ok(())
}

#[async_trait]
impl Notifier for Email {
    fn send_resolved(&self) -> bool {
        self.config.send_resolved
    }
    async fn notify(&self, ctx: &NotifyContext, alerts: &[Alert]) -> Result<bool> {
        let data = ctx.data(alerts);
        let r = |s: &str| render(ctx, &data, s);
        let to = r(&self.config.to);
        let from = r(&self.config.from);
        let subject = r("{{ template \"email.default.subject\" . }}");
        let body = r(&self.config.text);
        smtp_validate_line(&from)?;
        smtp_validate_line(&to)?;
        smtp_validate_line(&subject)?;
        let mut message = format!("From: {from}\r\nTo: {to}\r\nSubject: {subject}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n{body}");
        for (k, v) in &self.config.headers {
            let value = r(v);
            smtp_validate_line(k)?;
            smtp_validate_line(&value)?;
            message = format!("{k}: {value}\r\n{message}");
        }
        let host = self.config.smarthost.as_string();
        let mut stream = TcpStream::connect(&host)
            .await
            .map_err(|e| NotifyError::Recoverable(e.to_string()))?;
        let mut rd = Vec::new();
        let hello = if self.config.hello.is_empty() {
            "localhost"
        } else {
            &self.config.hello
        };
        let require_tls = self.config.require_tls.unwrap_or(true);
        let implicit_tls = self
            .config
            .force_implicit_tls
            .unwrap_or(self.config.smarthost.port == "465");
        if implicit_tls {
            let tls_config = smtp_tls_config(&self.config)?;
            let server_name = smtp_tls_server_name(&self.config);
            let server_name = tokio_rustls::rustls::pki_types::ServerName::try_from(server_name)
                .map_err(|e| NotifyError::Failed(format!("invalid TLS server name: {e}")))?;
            let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(tls_config));
            let mut tls = connector.connect(server_name, stream).await.map_err(|e| {
                NotifyError::Recoverable(format!("establish TLS connection to server: {e}"))
            })?;
            smtp_expect(smtp_read_reply(&mut tls, &mut rd).await?, 220)?;
            return smtp_send_authenticated(
                tls,
                rd,
                &self.config,
                &from,
                &to,
                &message,
                hello,
                true,
            )
            .await;
        }
        smtp_expect(smtp_read_reply(&mut stream, &mut rd).await?, 220)?;
        let ehlo = smtp_cmd(&mut stream, &mut rd, &format!("EHLO {hello}"), 250).await?;
        if require_tls {
            let tls = smtp_starttls(stream, &mut rd, &self.config, &ehlo).await?;
            return smtp_send_authenticated(
                tls,
                Vec::new(),
                &self.config,
                &from,
                &to,
                &message,
                hello,
                true,
            )
            .await;
        }
        smtp_send_authenticated(
            stream,
            rd,
            &self.config,
            &from,
            &to,
            &message,
            hello,
            false,
        )
        .await
    }
}
fn base64_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

/// Fanout executes all receiver integrations concurrently-ish and joins errors.
pub async fn fanout(
    integrations: &[Integration],
    ctx: &NotifyContext,
    alerts: &[Alert],
) -> Result<bool> {
    let mut retry = false;
    let mut errors = Vec::new();
    for i in integrations {
        match i.notify(ctx, alerts).await {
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
    build_integrations_with_firewall(receiver, None).unwrap_or_default()
}

pub fn build_integrations_with_firewall(
    receiver: &Receiver,
    firewall: Option<crate::firewall::FirewallPolicyProvider>,
) -> Result<Vec<Integration>> {
    let client = match firewall {
        Some(provider) => ReceiverClient::firewalled_with(provider)?,
        None => ReceiverClient::new(),
    };
    let mut out = Vec::new();
    let name = receiver.name.clone();
    macro_rules! add {
        ($field:ident,$ty:ty,$n:expr) => {
            let mut idx = 0;
            for c in &receiver.$field {
                let mut notifier = <$ty>::new(c.clone());
                notifier.client = client.clone();
                out.push(Integration::new($n, idx, name.clone(), c.send_resolved, Arc::new(notifier)));
                idx += 1;
            }
        };
    }
    macro_rules! add_email {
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
    add_email!(email_configs, Email, "email");
    Ok(out)
}

/// Notification dedup hash over sorted labels.
pub fn hash_alert(alert: &Alert) -> u64 {
    crate::util::fingerprint(&alert.labels)
}
pub fn group_key_hash(group_key: &str) -> String {
    format!("{:016x}", crate::util::xxh64(group_key.as_bytes()))
}

pub fn group_key_sha256(group_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(group_key.as_bytes());
    format!("{:x}", h.finalize())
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
    fn real_template_renderer_renders_group_and_receiver() {
        let template = crate::template::Template::new("tenant-a").unwrap();
        let mut ctx = NotifyContext::new("route:{}:labels", "receiver-a");
        ctx.group_labels
            .insert("alertname".into(), "TestAlert".into());
        ctx.renderer = Arc::new(AlertmanagerTemplate::new(template));
        let rendered = render(
            &ctx,
            &ctx.data(&[alert("TestAlert")]),
            "{{ .Receiver }} {{ .GroupLabels.alertname }}",
        );
        assert_eq!(rendered, "receiver-a TestAlert");
    }

    #[test]
    fn dedup_keys_match_alertmanager_sha256() {
        let key = "{}:{alertname=\"A\"}";
        let expected = "ad4b39d3af6c5f089ddb8504a474cd124febe3ef322f263d58074fb0c51dc572";
        assert_eq!(group_key_sha256(key), expected);
        assert_eq!(PagerDuty::new(Default::default()).dedup_key(key), expected);
        assert_eq!(OpsGenie::new(Default::default()).alias(key), expected);
        assert_eq!(VictorOps::new(Default::default()).entity_id(key), expected);
    }

    #[test]
    fn sns_publish_form_uses_query_action_publish() {
        let body = sns_publish_form(
            "hello".into(),
            "subject".into(),
            BTreeMap::from([("key".into(), "value".into())]),
            "arn:aws:sns:us-east-2:123:topic".into(),
            String::new(),
            String::new(),
        );
        let params: BTreeMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(params["Action"], "Publish");
        assert_eq!(params["Version"], "2010-03-31");
        assert_eq!(params["TopicArn"], "arn:aws:sns:us-east-2:123:topic");
        assert!(!params.contains_key("MessageGroupId"));
        assert_eq!(
            params["MessageAttributes.entry.1.Value.StringValue"],
            "value"
        );
    }

    #[tokio::test]
    async fn sns_notifier_sends_signed_publish_form() {
        use axum::extract::State;
        use axum::http::HeaderMap;
        use tokio::sync::mpsc;

        let (tx, mut rx) = mpsc::unbounded_channel::<(HeaderMap, String)>();
        let app = axum::Router::new()
            .route(
                "/",
                axum::routing::post(
                    |State(tx): State<mpsc::UnboundedSender<(HeaderMap, String)>>,
                     headers: HeaderMap,
                     body: String| async move {
                        let _ = tx.send((headers, body));
                        "<PublishResponse><PublishResult><MessageId>id</MessageId></PublishResult></PublishResponse>"
                    },
                ),
            )
            .with_state(tx);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let config = SnsConfig {
            api_url: format!("http://{addr}/"),
            sigv4: crate::config::SigV4Config {
                region: "us-east-2".into(),
                access_key: "AKIDEXAMPLE".into(),
                secret_key: crate::config::Secret("secret".into()),
                ..Default::default()
            },
            topic_arn: "arn:aws:sns:us-east-2:123:topic.fifo".into(),
            subject: "subject".into(),
            message: "hello".into(),
            ..Default::default()
        };
        let sns = Sns::new(config);
        sns.notify(&NotifyContext::new("group", "sns"), &[alert("A")])
            .await
            .unwrap();
        let (headers, body) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        let auth = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"));
        assert!(auth.contains("/us-east-2/sns/aws4_request, SignedHeaders="));
        let params: BTreeMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        assert_eq!(params["Action"], "Publish");
        assert_eq!(params["TopicArn"], "arn:aws:sns:us-east-2:123:topic.fifo");
        assert_eq!(params["Message"], "hello");
        let group_id = crate::notify::group_key_sha256("group");
        assert_eq!(params["MessageGroupId"], group_id);
        assert_eq!(params["MessageDeduplicationId"], group_id);
    }

    #[test]
    fn sns_sigv4_authorization_has_required_scope_and_signature() {
        let credentials = AwsCredentials {
            access_key: "AKIDEXAMPLE".into(),
            secret_key: "secret".into(),
            session_token: None,
        };
        let now = chrono::TimeZone::with_ymd_and_hms(&Utc, 2024, 1, 2, 3, 4, 5).unwrap();
        let headers = sigv4_authorization(
            "POST",
            "https://sns.us-east-2.amazonaws.com/",
            "Action=Publish&Version=2010-03-31&Message=hello",
            "application/x-www-form-urlencoded; charset=utf-8",
            &credentials,
            "us-east-2",
            now,
        )
        .unwrap();
        let auth = headers
            .iter()
            .find(|(name, _)| name == "Authorization")
            .map(|(_, value)| value.as_str())
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/us-east-2/sns/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature="));
        assert!(auth.contains("Signature="));
        assert_eq!(
            headers
                .iter()
                .find(|(name, _)| name == "x-amz-date")
                .map(|(_, value)| value.as_str()),
            Some("20240102T030405Z")
        );
    }

    #[tokio::test]
    async fn smtp_plain_auth_refused_over_cleartext_remote() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.2:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            auth_username: "user".into(),
            auth_password: crate::config::Secret("pw".into()),
            ..Default::default()
        };
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("unencrypted connection"));
        let mut commands = String::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
        {
            commands.push_str(&line);
        }
        assert!(!commands.contains("AUTH PLAIN"));
    }

    #[tokio::test]
    async fn smtp_implicit_tls_handshakes_before_greeting() {
        use rustls::pki_types::pem::PemObject as _;
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let cert = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web/server.crt");
        let key = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../mimir-cmd/tests/testdata/exporter_toolkit_web/server.key");
        let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_file_iter(cert)
            .unwrap()
            .map(|cert| cert.unwrap())
            .collect();
        let key = rustls::pki_types::PrivateKeyDer::from_pem_file(key).unwrap();
        let server_config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(socket).await.unwrap();
            tls.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = tls.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    tls.write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    tls.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            force_implicit_tls: Some(true),
            tls_config: Some(crate::config::TlsConfig {
                insecure_skip_verify: true,
                server_name: "localhost".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        // No auth is configured so a successful handshake reaches MAIL FROM; use a
        // short timeout because the test server only reads the first command.
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            Email::new(config).notify(&NotifyContext::new("group", "email"), &[alert("A")]),
        )
        .await;
        let first = rx.recv().await.unwrap();
        assert!(
            first.starts_with("EHLO"),
            "TLS handshake must precede SMTP: {first:?}"
        );
        let second = rx.recv().await.unwrap();
        assert!(second.contains("MAIL FROM"), "client must use the TLS stream: {second:?}");
    }

    #[tokio::test]
    async fn smtp_require_tls_refuses_cleartext_auth_and_mail() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                let line = String::from_utf8_lossy(&buf[..n]).to_string();
                let _ = tx.send(line.clone());
                if line.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-AUTH PLAIN\r\n250 OK\r\n")
                        .await
                        .unwrap();
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
        });

        let mut config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: addr.ip().to_string(),
                port: addr.port().to_string(),
            },
            require_tls: Some(true),
            ..Default::default()
        };
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("password".into());
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("does not advertise the STARTTLS extension"));
        let mut commands = String::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
        {
            commands.push_str(&line);
        }
        assert!(commands.contains("EHLO"));
        assert!(!commands.contains("AUTH PLAIN"));
        assert!(!commands.contains("MAIL FROM"));
        assert!(!commands.contains("DATA"));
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

    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvGuard {
        saved: Vec<(String, Option<String>)>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in self.saved.drain(..) {
                match v {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
    fn env_guard(vars: &[(&str, &str)]) -> EnvGuard {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = vars
            .iter()
            .map(|(k, _)| ((*k).to_string(), std::env::var(k).ok()))
            .collect();
        for (k, v) in vars {
            std::env::set_var(k, v);
        }
        EnvGuard { saved, _lock: lock }
    }
    fn env_guard_owned(vars: Vec<(&str, String)>) -> EnvGuard {
        let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = vars
            .iter()
            .map(|(k, _)| ((*k).to_string(), std::env::var(k).ok()))
            .collect();
        for (k, v) in &vars {
            std::env::set_var(k, v);
        }
        EnvGuard { saved, _lock: lock }
    }

    fn with_env<T>(vars: &[(&str, &str)], f: impl FnOnce() -> T) -> T {
        let _env = env_guard(vars);
        f()
    }

    #[test]
    fn sns_credentials_resolve_env_with_session_token() {
        let creds = with_env(
            &[
                ("AWS_ACCESS_KEY_ID", "env-ak"),
                ("AWS_SECRET_ACCESS_KEY", "env-sk"),
                ("AWS_SESSION_TOKEN", "env-token"),
                ("AWS_PROFILE", ""),
                ("AWS_DEFAULT_PROFILE", ""),
                ("AWS_CONFIG_FILE", "/nonexistent"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent"),
                ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", ""),
                ("AWS_CONTAINER_CREDENTIALS_FULL_URI", ""),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", ""),
                ("AWS_ROLE_ARN", ""),
            ],
            || {
                let config = SnsCredentialsConfig {
                    access_key: String::new(),
                    secret_key: String::new(),
                    profile: String::new(),
                    role_arn: String::new(),
                    external_id: String::new(),
                    region: String::new(),
                };
                let client = ReceiverClient::new();
                futures::executor::block_on(sns_credentials(&config, &client)).unwrap()
            },
        );
        assert_eq!(creds.access_key, "env-ak");
        assert_eq!(creds.secret_key, "env-sk");
        assert_eq!(creds.session_token.as_deref(), Some("env-token"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_shared_profile_and_assume_role() {
        let dir = tempfile::tempdir().unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(
            &creds_file,
            "[profile-a]\naws_access_key_id = profile-ak\naws_secret_access_key = profile-sk\naws_session_token = profile-token\n",
        )
        .unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |body: String| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(body);
                    r#"<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>role-ak</AccessKeyId><SecretAccessKey>role-sk</SecretAccessKey><SessionToken>role-token</SessionToken></Credentials></AssumeRoleResult></AssumeRoleResponse>"#
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let config_file = dir.path().join("config");
        let sts_endpoint = format!("http://{addr}/");
        let _env = env_guard(&[
            ("AWS_SHARED_CREDENTIALS_FILE", creds_file.to_str().unwrap()),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap()),
            ("AWS_ENDPOINT_URL_STS", sts_endpoint.as_str()),
            ("HOME", dir.path().to_str().unwrap()),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_SESSION_TOKEN", ""),
        ]);
        let mut config = SnsCredentialsConfig {
            access_key: "tenant-ak".into(),
            secret_key: "tenant-sk".into(),
            profile: "profile-a".into(),
            role_arn: "arn:aws:iam::123:role/r".into(),
            external_id: "external-123".into(),
            region: String::new(),
        };
        let creds = sns_credentials(&config, &ReceiverClient::new()).await.unwrap();
        assert_eq!(creds.access_key, "role-ak");
        assert_eq!(creds.secret_key, "role-sk");
        assert_eq!(creds.session_token.as_deref(), Some("role-token"));
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRole"));
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fr"));
        assert!(body.contains("ExternalId=external-123"));

        config.access_key.clear();
        config.secret_key.clear();
        let creds = sns_credentials(&config, &ReceiverClient::new()).await.unwrap();
        assert_eq!(creds.access_key, "role-ak");
        assert_eq!(creds.session_token.as_deref(), Some("role-token"));
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRole"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_ecs_and_imds() {
        let app = axum::Router::new()
            .route(
                "/creds",
                axum::routing::get(|| async {
                    r#"{"AccessKeyId":"ecs-ak","SecretAccessKey":"ecs-sk","Token":"ecs-token"}"#
                }),
            )
            .route(
                "/latest/api/token",
                axum::routing::put(|| async { "imds-token" }),
            )
            .route(
                "/latest/meta-data/iam/security-credentials/",
                axum::routing::get(|| async { "role" }),
            )
            .route(
                "/latest/meta-data/iam/security-credentials/role",
                axum::routing::get(|| async {
                    r#"{"AccessKeyId":"imds-ak","SecretAccessKey":"imds-sk","Token":"imds-token"}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}");
        let _env = env_guard_owned(vec![
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_PROFILE", String::new()),
            ("AWS_DEFAULT_PROFILE", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
            ("AWS_CONTAINER_AUTHORIZATION_TOKEN", "bearer".into()),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            (
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                format!("{endpoint}/creds"),
            ),
        ]);
        let creds = sns_credentials_from_default_chain("", &ReceiverClient::new(), &sns_region(""))
            .await
            .unwrap();
        assert_eq!(creds.access_key, "ecs-ak");
        assert_eq!(creds.session_token.as_deref(), Some("ecs-token"));
    }

    #[tokio::test]
    async fn sns_credentials_resolve_web_identity() {
        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        std::fs::write(&token, "jwt").unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |body: String| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(body);
                    r#"<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>web-ak</AccessKeyId><SecretAccessKey>web-sk</SecretAccessKey><SessionToken>web-token</SessionToken></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"#
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let endpoint = format!("http://{addr}/");
        let token_path = token.to_str().unwrap();
        let _env = env_guard(&[
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_SESSION_TOKEN", ""),
            ("AWS_PROFILE", ""),
            ("AWS_DEFAULT_PROFILE", ""),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", ""),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", ""),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", token_path),
            ("AWS_ROLE_ARN", "arn:aws:iam::123:role/web"),
            ("AWS_ENDPOINT_URL_STS", endpoint.as_str()),
            ("AWS_REGION", "us-east-1"),
        ]);
        let creds = sns_credentials_from_default_chain("", &ReceiverClient::new(), &sns_region(""))
            .await
            .unwrap();
        assert_eq!(creds.access_key, "web-ak");
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(body.contains("Action=AssumeRoleWithWebIdentity"));
        assert!(body.contains("WebIdentityToken=jwt"));
        assert!(body.contains("RoleSessionName=aws-go-sdk-"));
    }

    #[test]
    fn sns_static_credentials_do_not_inherit_env_session_token() {
        let creds = with_env(
            &[
                ("AWS_SESSION_TOKEN", "ambient-token"),
                ("AWS_ACCESS_KEY_ID", "env-ak"),
                ("AWS_SECRET_ACCESS_KEY", "env-sk"),
            ],
            || {
                let config = SnsCredentialsConfig {
                    access_key: "tenant-ak".into(),
                    secret_key: "tenant-sk".into(),
                    profile: String::new(),
                    role_arn: String::new(),
                    external_id: String::new(),
                    region: String::new(),
                };
                let client = ReceiverClient::new();
                futures::executor::block_on(sns_credentials(&config, &client)).unwrap()
            },
        );
        assert_eq!(creds.access_key, "tenant-ak");
        assert_eq!(creds.session_token, None);
    }

    #[test]
    fn sns_fifo_publish_has_message_group_id() {
        let body = sns_publish_form(
            "hello".into(),
            String::new(),
            BTreeMap::new(),
            "arn:aws:sns:us-east-1:123:topic.fifo".into(),
            String::new(),
            String::new(),
        );
        let group_id = crate::notify::group_key_sha256("group-a");
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url::form_urlencoded::parse(body.as_bytes()) {
            serializer.append_pair(&k, &v);
        }
        serializer.append_pair("MessageDeduplicationId", &group_id);
        serializer.append_pair("MessageGroupId", &group_id);
        let params: BTreeMap<String, String> =
            url::form_urlencoded::parse(serializer.finish().as_bytes())
                .into_owned()
                .collect();
        assert_eq!(params["MessageGroupId"], group_id);
        assert_eq!(params["MessageDeduplicationId"], group_id);
    }
    fn sts_server() -> (
        axum::Router,
        tokio::sync::mpsc::UnboundedReceiver<(String, String)>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<(String, String)>();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let tx = tx.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    let _ = tx.send((auth, body));
                    r#"<AssumeRoleResponse><AssumeRoleResult><Credentials><AccessKeyId>role-ak</AccessKeyId><SecretAccessKey>role-sk</SecretAccessKey><SessionToken>role-token</SessionToken></Credentials></AssumeRoleResult></AssumeRoleResponse>"#
                }
            }),
        );
        (app, rx)
    }

    async fn serve(app: axum::Router) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    #[tokio::test]
    async fn sns_source_profile_is_resolved_from_shared_files_not_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let config_file = dir.path().join("config");
        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = base\nrole_session_name = chained-session\n",
        )
        .unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(
            &creds_file,
            "[base]\naws_access_key_id = base-ak\naws_secret_access_key = base-sk\n",
        )
        .unwrap();
        let metadata_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits = metadata_hits.clone();
        let metadata = axum::Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                r#"{"AccessKeyId":"metadata-ak","SecretAccessKey":"metadata-sk","Token":"t"}"#
            }
        });
        let metadata_addr = serve(metadata).await;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let sts_endpoint = format!("http://{sts_addr}/");
        let metadata_url = format!("http://{metadata_addr}/creds");
        let metadata_endpoint = format!("http://{metadata_addr}");
        let _env = env_guard_owned(vec![
            ("AWS_SHARED_CREDENTIALS_FILE", creds_file.to_str().unwrap().into()),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap().into()),
            ("AWS_ENDPOINT_URL_STS", sts_endpoint),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", metadata_url),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata_endpoint),
            ("AWS_EC2_METADATA_DISABLED", String::new()),
            ("HOME", dir.path().to_str().unwrap().into()),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
        ]);
        let config = SnsCredentialsConfig {
            access_key: String::new(),
            secret_key: String::new(),
            profile: "chained".into(),
            role_arn: String::new(),
            external_id: String::new(),
            region: String::new(),
        };
        let creds = sns_credentials(&config, &ReceiverClient::new()).await.unwrap();
        assert_eq!(creds.access_key, "role-ak");
        let (auth, body) = tokio::time::timeout(std::time::Duration::from_secs(1), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(auth.contains("Credential=base-ak/"), "{auth}");
        assert!(auth.contains("/us-east-1/sts/aws4_request"), "{auth}");
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fchained"));
        assert!(body.contains("RoleSessionName=chained-session"));
        assert_eq!(
            metadata_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "source_profile fell through to ECS/IMDS"
        );

        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = empty\n[profile empty]\nregion = us-east-1\n",
        )
        .unwrap();
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("source_profile empty"), "{err}");
        std::fs::write(
            &config_file,
            "[profile chained]\nrole_arn = arn:aws:iam::123:role/chained\nsource_profile = missing\n",
        )
        .unwrap();
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("failed to get shared config profile, missing"));
        assert_eq!(metadata_hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn sns_self_linked_source_profile_is_a_cycle_not_a_metadata_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let config_file = dir.path().join("config");
        std::fs::write(
            &config_file,
            "[profile selfish]\nrole_arn = arn:aws:iam::123:role/selfish\nsource_profile = selfish\n",
        )
        .unwrap();
        let creds_file = dir.path().join("credentials");
        std::fs::write(&creds_file, "").unwrap();
        let metadata_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits = metadata_hits.clone();
        let metadata = axum::Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                r#"{"AccessKeyId":"metadata-ak","SecretAccessKey":"metadata-sk","Token":"t"}"#
            }
        });
        let metadata_addr = serve(metadata).await;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let _env = env_guard_owned(vec![
            ("AWS_SHARED_CREDENTIALS_FILE", creds_file.to_str().unwrap().into()),
            ("AWS_CONFIG_FILE", config_file.to_str().unwrap().into()),
            ("AWS_ENDPOINT_URL_STS", format!("http://{sts_addr}/")),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", format!("http://{metadata_addr}/creds")),
            ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", String::new()),
            ("AWS_EC2_METADATA_SERVICE_ENDPOINT", format!("http://{metadata_addr}")),
            ("AWS_EC2_METADATA_DISABLED", String::new()),
            ("HOME", dir.path().to_str().unwrap().into()),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_ACCESS_KEY_ID", String::new()),
            ("AWS_SECRET_ACCESS_KEY", String::new()),
            ("AWS_SESSION_TOKEN", String::new()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", String::new()),
            ("AWS_ROLE_ARN", String::new()),
        ]);
        let config = SnsCredentialsConfig {
            access_key: String::new(),
            secret_key: String::new(),
            profile: "selfish".into(),
            role_arn: String::new(),
            external_id: String::new(),
            region: String::new(),
        };
        let err = sns_credentials(&config, &ReceiverClient::new())
            .await
            .unwrap_err();
        assert!(!err.recoverable());
        assert!(err.to_string().contains("cycle"), "{err}");
        assert!(err.to_string().contains("selfish"), "{err}");
        assert_eq!(
            metadata_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "self-linked source_profile fell through to ECS/IMDS"
        );
        assert!(sts_rx.try_recv().is_err(), "no role may be assumed");

        std::fs::write(
            &creds_file,
            "[selfish]\naws_access_key_id = self-ak\naws_secret_access_key = self-sk\n",
        )
        .unwrap();
        let creds = sns_credentials(&config, &ReceiverClient::new()).await.unwrap();
        assert_eq!(creds.access_key, "role-ak");
        let (auth, body) = tokio::time::timeout(std::time::Duration::from_secs(1), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(auth.contains("Credential=self-ak/"), "{auth}");
        assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A123%3Arole%2Fselfish"));
        assert_eq!(metadata_hits.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Minimal smarthost: `reply` maps each command line to its response
    /// (`None` closes the connection); `data_reply` answers the message body.
    async fn scripted_smtp(
        greeting: &'static [u8],
        reply: fn(&str) -> Option<&'static [u8]>,
        data_reply: &'static [u8],
    ) -> (std::net::SocketAddr, tokio::sync::mpsc::UnboundedReceiver<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            if socket.write_all(greeting).await.is_err() {
                return;
            }
            let mut pending = Vec::new();
            let mut in_data = false;
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                pending.extend_from_slice(&buf[..n]);
                loop {
                    if in_data {
                        let Some(end) = pending.windows(5).position(|w| w == b"\r\n.\r\n") else {
                            break;
                        };
                        pending.drain(..end + 5);
                        in_data = false;
                        let _ = tx.send("<body>".into());
                        if socket.write_all(data_reply).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let Some(end) = pending.windows(2).position(|w| w == b"\r\n") else {
                        break;
                    };
                    let line = String::from_utf8_lossy(&pending[..end]).to_string();
                    pending.drain(..end + 2);
                    let _ = tx.send(line.clone());
                    let Some(response) = reply(&line) else {
                        return;
                    };
                    if line == "DATA" && response.starts_with(b"354") {
                        in_data = true;
                    }
                    if socket.write_all(response).await.is_err() {
                        return;
                    }
                }
            }
        });
        (addr, rx)
    }

    fn smtp_config(addr: std::net::SocketAddr) -> EmailConfig {
        EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: "127.0.0.1".into(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            ..Default::default()
        }
    }

    fn standard_reply(line: &str) -> Option<&'static [u8]> {
        Some(match line {
            l if l.starts_with("EHLO") => b"250-localhost\r\n250 AUTH PLAIN\r\n",
            "DATA" => b"354 go ahead\r\n",
            "QUIT" => b"221 bye\r\n",
            l if l.starts_with("AUTH") => b"235 2.7.0 Authentication successful\r\n",
            _ => b"250 OK\r\n",
        })
    }

    async fn drain_commands(rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> Vec<String> {
        let mut seen = Vec::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv()).await
        {
            seen.push(line);
        }
        seen
    }

    #[tokio::test]
    async fn smtp_reply_reader_caps_line_and_total_reply_size() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            let endless = vec![b'2'; 4096];
            while server.write_all(&endless).await.is_ok() {}
        });
        let err = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap_err();
        assert!(err.to_string().contains("line too long"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        tokio::spawn(async move {
            let line = format!("250-{}\r\n", "x".repeat(1000));
            while server.write_all(line.as_bytes()).await.is_ok() {}
        });
        let err = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap_err();
        assert!(err.to_string().contains("multi-line reply too long"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(1 << 16);
        let max_line = format!("250 {}\r\n", "y".repeat(SMTP_MAX_REPLY_LINE - 5));
        server.write_all(max_line.as_bytes()).await.unwrap();
        let reply = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap();
        assert_eq!(reply.code, 250);
    }

    #[tokio::test]
    async fn smtp_requires_the_exact_reply_code_per_command() {
        let (addr, mut rx) =
            scripted_smtp(b"220 localhost\r\n", standard_reply, b"354 still waiting\r\n").await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.recoverable());
        assert!(err.to_string().contains("354 still waiting"), "{err}");
        assert!(!drain_commands(&mut rx).await.contains(&"QUIT".to_string()));

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| if line == "DATA" { Some(b"250 OK\r\n") } else { standard_reply(line) },
            b"250 queued\r\n",
        )
        .await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("250 OK"), "{err}");
        assert!(!drain_commands(&mut rx).await.contains(&"<body>".to_string()));

        let (addr, _rx) = scripted_smtp(b"250 not a greeting\r\n", standard_reply, b"250 queued\r\n").await;
        let err = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not a greeting"), "{err}");

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| if line.starts_with("AUTH") { Some(b"250 OK\r\n") } else { standard_reply(line) },
            b"250 queued\r\n",
        )
        .await;
        let mut config = smtp_config(addr);
        config.auth_username = "user".into();
        config.auth_password = crate::config::Secret("pw".into());
        let err = Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("250 OK"), "{err}");
        assert!(!drain_commands(&mut rx).await.iter().any(|l| l.starts_with("MAIL")));

        let (addr, mut rx) = scripted_smtp(
            b"220 localhost\r\n",
            |line| if line.starts_with("RCPT") { Some(b"251 forwarded\r\n") } else { standard_reply(line) },
            b"250 queued\r\n",
        )
        .await;
        let retry = Email::new(smtp_config(addr))
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap();
        assert!(!retry);
        assert!(drain_commands(&mut rx).await.contains(&"<body>".to_string()));
    }

    #[tokio::test]
    async fn smtp_quit_failure_after_accepted_data_is_not_an_error() {
        for quit in [None, Some(&b"554 no thanks\r\n"[..])] {
            let (addr, mut rx) = match quit {
                None => {
                    scripted_smtp(
                        b"220 localhost\r\n",
                        |line| if line == "QUIT" { None } else { standard_reply(line) },
                        b"250 queued as 1\r\n",
                    )
                    .await
                }
                Some(_) => {
                    scripted_smtp(
                        b"220 localhost\r\n",
                        |line| {
                            if line == "QUIT" {
                                Some(b"554 no thanks\r\n")
                            } else {
                                standard_reply(line)
                            }
                        },
                        b"250 queued as 1\r\n",
                    )
                    .await
                }
            };
            let retry = Email::new(smtp_config(addr))
                .notify(&NotifyContext::new("group", "email"), &[alert("A")])
                .await
                .expect("an accepted message must not be reported as failed");
            assert!(!retry, "an accepted message must not be retried");
            let seen = drain_commands(&mut rx).await;
            assert!(seen.contains(&"<body>".to_string()), "{seen:?}");
            assert_eq!(seen.last().map(String::as_str), Some("QUIT"), "{seen:?}");
        }
    }

    #[tokio::test]
    async fn smtp_slow_quit_near_flush_deadline_does_not_resend_accepted_mail() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let (rd, mut wr) = socket.into_split();
                    let mut lines = tokio::io::BufReader::new(rd).lines();
                    if wr.write_all(b"220 localhost\r\n").await.is_err() {
                        return;
                    }
                    let mut in_data = false;
                    while let Ok(Some(line)) = lines.next_line().await {
                        if in_data {
                            if line == "." {
                                in_data = false;
                                let _ = tx.send("<body>".into());
                                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                                if wr.write_all(b"250 queued as 1\r\n").await.is_err() {
                                    return;
                                }
                            }
                            continue;
                        }
                        let _ = tx.send(line.clone());
                        let reply: &[u8] = match line.as_str() {
                            "DATA" => {
                                in_data = true;
                                b"354 go ahead\r\n"
                            }
                            "QUIT" => {
                                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                                b"221 bye\r\n"
                            }
                            _ => b"250 OK\r\n",
                        };
                        if wr.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let email = Email::new(smtp_config(addr));
        let ctx = NotifyContext::new("group", "email");
        let started = tokio::time::Instant::now();
        let deadline = started + std::time::Duration::from_millis(400);
        let mut attempts = 0;
        let delivered = loop {
            attempts += 1;
            match tokio::time::timeout_at(deadline, email.notify(&ctx, &[alert("A")])).await {
                Ok(Ok(retry)) => break Ok(retry),
                Ok(Err(e)) if e.recoverable() && tokio::time::Instant::now() < deadline => {}
                other => break Err(format!("{other:?}")),
            }
        };
        assert_eq!(delivered, Ok(false), "accepted mail reported as failed");
        assert_eq!(attempts, 1, "accepted mail must not be resent");
        assert!(started.elapsed() < std::time::Duration::from_millis(400));

        let mut seen = Vec::new();
        while let Ok(Some(line)) =
            tokio::time::timeout(std::time::Duration::from_millis(1500), rx.recv()).await
        {
            seen.push(line);
        }
        assert_eq!(seen.iter().filter(|l| *l == "<body>").count(), 1, "{seen:?}");
        assert_eq!(seen.last().map(String::as_str), Some("QUIT"), "{seen:?}");
    }

    #[tokio::test]
    async fn sns_sigv4_region_drives_sts_endpoint_and_signing() {
        use axum::http::HeaderMap;
        let (sts, mut sts_rx) = sts_server();
        let sts_addr = serve(sts).await;
        let (publish_tx, mut publish_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let publish = axum::Router::new().route(
            "/",
            axum::routing::post(move |headers: HeaderMap| {
                let tx = publish_tx.clone();
                async move {
                    let _ = tx.send(
                        headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                            .to_string(),
                    );
                    "<PublishResponse><PublishResult><MessageId>id</MessageId></PublishResult></PublishResponse>"
                }
            }),
        );
        let publish_addr = serve(publish).await;
        let dir = tempfile::tempdir().unwrap();
        let sts_endpoint = format!("http://{sts_addr}/");
        let _env = env_guard_owned(vec![
            ("AWS_ENDPOINT_URL_STS", sts_endpoint),
            ("AWS_REGION", "us-east-1".into()),
            ("AWS_DEFAULT_REGION", "us-east-1".into()),
            ("AWS_CONFIG_FILE", "/nonexistent".into()),
            ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent".into()),
            ("HOME", dir.path().to_str().unwrap().into()),
        ]);
        let config = SnsConfig {
            api_url: format!("http://{publish_addr}/"),
            sigv4: crate::config::SigV4Config {
                region: "eu-west-3".into(),
                access_key: "AKIDEXAMPLE".into(),
                secret_key: crate::config::Secret("secret".into()),
                role_arn: "arn:aws:iam::123:role/sns".into(),
                ..Default::default()
            },
            topic_arn: "arn:aws:sns:eu-west-3:123:topic".into(),
            message: "hello".into(),
            ..Default::default()
        };
        Sns::new(config)
            .notify(&NotifyContext::new("group", "sns"), &[alert("A")])
            .await
            .unwrap();
        let (sts_auth, _) = tokio::time::timeout(std::time::Duration::from_secs(5), sts_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(sts_auth.contains("Credential=AKIDEXAMPLE/"), "{sts_auth}");
        assert!(
            sts_auth.contains("/eu-west-3/sts/aws4_request"),
            "STS must be signed for sigv4.region: {sts_auth}"
        );
        let publish_auth =
            tokio::time::timeout(std::time::Duration::from_secs(5), publish_rx.recv())
                .await
                .unwrap()
                .unwrap();
        assert!(publish_auth.contains("Credential=role-ak/"), "{publish_auth}");
        assert!(publish_auth.contains("/eu-west-3/sns/aws4_request"), "{publish_auth}");

        std::env::remove_var("AWS_ENDPOINT_URL_STS");
        assert_eq!(sns_sts_endpoint("eu-west-3"), "https://sts.eu-west-3.amazonaws.com/");
    }

    #[test]
    fn smtp_envelope_and_headers_reject_line_breaks() {
        for bad in ["a@b.c\r\nRCPT TO:<evil@x>", "a@b.c\nDATA", "a@b.c\0", "a\rb"] {
            assert!(smtp_validate_line(bad).is_err(), "{bad:?}");
        }
        assert!(smtp_validate_line("Alert <a@b.c>").is_ok());
    }

    #[tokio::test]
    async fn smtp_injection_in_rendered_envelope_or_header_is_rejected_before_sending() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (to, header) in [
            ("to@example.com\r\nRCPT TO:<evil@example.com>", "ok"),
            ("to@example.com", "x\r\nBcc: evil@example.com"),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
            tokio::spawn(async move {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                socket.write_all(b"220 localhost ESMTP\r\n").await.unwrap();
                let mut buf = [0u8; 1024];
                loop {
                    let n = socket.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    let _ = tx.send(String::from_utf8_lossy(&buf[..n]).to_string());
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            });
            let config = EmailConfig {
                to: to.into(),
                from: "from@example.com".into(),
                smarthost: crate::config::HostPort {
                    host: "127.0.0.1".into(),
                    port: addr.port().to_string(),
                },
                require_tls: Some(false),
                headers: [("X-Custom".to_string(), header.to_string())].into(),
                ..Default::default()
            };
            let err = Email::new(config)
                .notify(&NotifyContext::new("group", "email"), &[alert("A")])
                .await
                .unwrap_err();
            assert!(!err.recoverable());
            assert!(err.to_string().contains("must not contain CR, LF or NUL"), "{err}");
            let mut seen = String::new();
            while let Ok(Some(chunk)) =
                tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await
            {
                seen.push_str(&chunk);
            }
            assert!(!seen.contains("evil"), "{seen}");
            assert!(!seen.contains("MAIL FROM"), "{seen}");
        }
    }

    #[test]
    fn smtp_dot_encoding_matches_go_dot_writer() {
        assert_eq!(smtp_dot_encode(b"a\nb"), b"a\r\nb\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b"a\r\nb\r\n"), b"a\r\nb\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b".x\n..y\r\n.\nz."), b"..x\r\n...y\r\n..\r\nz.\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b"line\r"), b"line\r\n.\r\n");
        assert_eq!(smtp_dot_encode(b""), b"\r\n.\r\n");
        let encoded = smtp_dot_encode(b"Subject: s\r\n\r\nbody\n.\nend");
        assert!(!encoded.windows(3).any(|w| w == b"\r\r\n"));
        assert!(!encoded[..encoded.len() - 5].windows(5).any(|w| w == b"\r\n.\r\n"));
    }

    #[tokio::test]
    async fn smtp_reply_reader_handles_multiline_split_reads_and_eof() {
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64);
        tokio::spawn(async move {
            for chunk in [&b"250-mail.example"[..], b".com\r\n250-PIPE", b"LINING\r\n250 STARTTLS\r\n354 go"] {
                server.write_all(chunk).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            server.write_all(b" ahead\r\n221 bye").await.unwrap();
        });
        let mut rd = Vec::new();
        let reply = smtp_read_reply(&mut client, &mut rd).await.unwrap();
        assert_eq!(reply.code, 250);
        assert_eq!(
            reply.lines,
            vec!["250-mail.example.com", "250-PIPELINING", "250 STARTTLS"]
        );
        let reply = smtp_read_reply(&mut client, &mut rd).await.unwrap();
        assert_eq!(reply.code, 354);
        assert_eq!(reply.lines, vec!["354 go ahead"]);
        let err = smtp_read_reply(&mut client, &mut rd).await.unwrap_err();
        assert!(err.to_string().contains("unexpected EOF"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(b"250-first\r\n").await.unwrap();
        drop(server);
        let err = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap_err();
        assert!(err.to_string().contains("unexpected EOF"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(b"250-first\r\n550 second\r\n").await.unwrap();
        let err = smtp_read_reply(&mut client, &mut Vec::new()).await.unwrap_err();
        assert!(err.to_string().contains("mismatched"), "{err}");

        let (mut client, mut server) = tokio::io::duplex(64);
        server.write_all(b"OK\r\n").await.unwrap();
        assert!(smtp_read_reply(&mut client, &mut Vec::new()).await.is_err());
    }

    #[tokio::test]
    async fn smtp_data_is_dot_stuffed_and_multiline_ehlo_is_consumed() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.write_all(b"220-localhost ESMTP\r\n220 ready\r\n").await.unwrap();
            let mut seen = Vec::new();
            let mut in_data = false;
            let mut buf = [0u8; 4096];
            loop {
                let n = socket.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                seen.extend_from_slice(&buf[..n]);
                if in_data {
                    if seen.ends_with(b"\r\n.\r\n") {
                        in_data = false;
                        socket.write_all(b"250 queued\r\n").await.unwrap();
                    }
                    continue;
                }
                let text = String::from_utf8_lossy(&buf[..n]).to_string();
                if text.starts_with("EHLO") {
                    socket
                        .write_all(b"250-localhost\r\n250-8BITMIME\r\n250 SIZE 1000\r\n")
                        .await
                        .unwrap();
                } else if text.starts_with("DATA") {
                    in_data = true;
                    socket.write_all(b"354 go ahead\r\n").await.unwrap();
                } else if text.starts_with("QUIT") {
                    socket.write_all(b"221 bye\r\n").await.unwrap();
                    break;
                } else {
                    socket.write_all(b"250 OK\r\n").await.unwrap();
                }
            }
            let _ = tx.send(seen);
        });
        let config = EmailConfig {
            to: "to@example.com".into(),
            from: "from@example.com".into(),
            smarthost: crate::config::HostPort {
                host: "127.0.0.1".into(),
                port: addr.port().to_string(),
            },
            require_tls: Some(false),
            text: "first\n.hidden\r\nlast".into(),
            ..Default::default()
        };
        Email::new(config)
            .notify(&NotifyContext::new("group", "email"), &[alert("A")])
            .await
            .unwrap();
        let seen = String::from_utf8(
            tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(seen.contains("first\r\n..hidden\r\nlast\r\n.\r\n"), "{seen:?}");
        assert!(!seen.contains("\r\r\n"), "{seen:?}");
        let commands: Vec<_> = seen
            .split("\r\n")
            .filter(|l| ["EHLO", "MAIL", "RCPT", "DATA", "QUIT"].iter().any(|c| l.starts_with(c)))
            .collect();
        assert_eq!(commands.first().copied(), Some("EHLO localhost"));
        assert_eq!(
            commands[commands.len() - 4..],
            ["MAIL FROM:<from@example.com>", "RCPT TO:<to@example.com>", "DATA", "QUIT"]
        );
    }
}
