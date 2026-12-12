//! Receiver integrations (HTTP JSON and SMTP).
//!
//! Ported from github.com/prometheus/alertmanager/notify/{webhook,slack,
//! pagerduty,opsgenie,victorops,pushover,wechat,sns,telegram,webex,msteams,
//! msteamsv2,discord,jira,rocketchat,incidentio,mattermost,email}.

use serde_json::{json, Value};

use crate::notify::{Alert, IntegrationKind, Labels, WebhookAlert, WebhookMessage};

pub fn render_webhook(
    receiver: &str,
    group_key: &str,
    status: &str,
    external_url: &str,
    alerts: &[Alert],
    common_labels: &Labels,
    common_annotations: &crate::util::Annotations,
    group_labels: &Labels,
) -> WebhookMessage {
    WebhookMessage {
        version: "4".into(),
        group_key: group_key.into(),
        truncated: 0,
        status: status.into(),
        receiver: receiver.into(),
        groupLabels: group_labels.clone(),
        commonLabels: common_labels.clone(),
        commonAnnotations: common_annotations.clone(),
        externalURL: external_url.into(),
        alerts: alerts
            .iter()
            .map(|a| WebhookAlert {
                status: if a.ends_at.is_empty() { "firing".into() } else { status.into() },
                labels: a.labels.clone(),
                annotations: a.annotations.clone(),
                starts_at: a.starts_at.clone(),
                ends_at: a.ends_at.clone(),
                generator_url: a.generator_url.clone(),
                fingerprint: a.fingerprint.clone(),
            })
            .collect(),
    }
}

pub fn slack_payload(channel: &str, text: &str, title: &str, color: &str) -> Value {
    json!({
        "channel": channel,
        "attachments": [{
            "color": color,
            "title": title,
            "text": text,
            "mrkdwn_in": ["text", "pretext"],
        }]
    })
}

pub fn pagerduty_payload(
    routing_key: &str,
    event_action: &str,
    summary: &str,
    source: &str,
    severity: &str,
    dedup_key: &str,
    details: &serde_json::Map<String, Value>,
) -> Value {
    json!({
        "routing_key": routing_key,
        "event_action": event_action,
        "dedup_key": dedup_key,
        "payload": {
            "summary": summary,
            "source": source,
            "severity": severity,
            "custom_details": Value::Object(details.clone()),
        }
    })
}

pub fn opsgenie_payload(
    message: &str,
    description: &str,
    priority: &str,
    tags: &[String],
    details: &serde_json::Map<String, Value>,
) -> Value {
    json!({
        "message": message,
        "description": description,
        "priority": priority,
        "tags": tags,
        "details": Value::Object(details.clone()),
    })
}

pub fn telegram_payload(chat_id: &str, text: &str, parse_mode: &str) -> Value {
    json!({
        "chat_id": chat_id,
        "text": text,
        "parse_mode": parse_mode,
        "disable_web_page_preview": true,
    })
}

pub fn discord_payload(content: &str, username: &str) -> Value {
    json!({ "content": content, "username": username })
}

pub fn msteams_payload(title: &str, text: &str, theme_color: &str) -> Value {
    json!({
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "summary": title,
        "themeColor": theme_color,
        "title": title,
        "text": text,
    })
}

pub fn msteamsv2_payload(title: &str, text: &str) -> Value {
    json!({
        "type": "message",
        "attachments": [{
            "contentType": "application/vnd.microsoft.card.adaptive",
            "content": {
                "type": "AdaptiveCard",
                "version": "1.4",
                "body": [
                    {"type": "TextBlock", "size": "Large", "weight": "Bolder", "text": title},
                    {"type": "TextBlock", "wrap": true, "text": text}
                ],
                "$schema": "http://adaptivecards.io/schemas/adaptive-card.json"
            }
        }]
    })
}

pub fn webex_payload(markdown: &str, room_id: &str) -> Value {
    json!({"markdown": markdown, "roomId": room_id})
}

pub fn rocketchat_payload(channel: &str, text: &str, title: &str, color: &str) -> Value {
    json!({"channel": channel, "attachments": [{"title": title, "text": text, "color": color}]})
}

pub fn mattermost_payload(channel: &str, text: &str, title: &str, color: &str) -> Value {
    json!({"channel": channel, "attachments": [{"title": title, "text": text, "color": color}]})
}

pub fn incidentio_payload(
    alert_source_config_id: &str,
    title: &str,
    description: &str,
    severity: &str,
    dedup_key: &str,
) -> Value {
    json!({
        "alert_source_config_id": alert_source_config_id,
        "title": title,
        "description": description,
        "severity": severity,
        "deduplication_key": dedup_key,
    })
}

pub fn jira_payload(
    project: &str,
    issue_type: &str,
    summary: &str,
    description: &str,
    labels: &[String],
) -> Value {
    json!({
        "fields": {
            "project": {"key": project},
            "issuetype": {"name": issue_type},
            "summary": summary,
            "description": description,
            "labels": labels,
        }
    })
}

pub fn integration_payload(kind: &IntegrationKind, msg: &WebhookMessage) -> Value {
    match kind {
        IntegrationKind::Webhook(_) => serde_json::to_value(msg).unwrap_or(Value::Null),
        IntegrationKind::Slack(_) => slack_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), "Alertmanager", ""),
        IntegrationKind::Pagerduty(_) => pagerduty_payload("", "trigger", "", "", "critical", &msg.group_key, &serde_json::Map::new()),
        IntegrationKind::OpsGenie(_) => opsgenie_payload("", "", "P3", &[], &serde_json::Map::new()),
        IntegrationKind::Telegram(_) => telegram_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), "HTML"),
        IntegrationKind::Discord(_) => discord_payload(&msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), "Alertmanager"),
        IntegrationKind::MSTeams(_) => msteams_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), ""),
        IntegrationKind::MSTeamsV2(_) => msteamsv2_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default()),
        IntegrationKind::Webex(_) => webex_payload(&msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), ""),
        IntegrationKind::Rocketchat(_) => rocketchat_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), "", ""),
        IntegrationKind::Mattermost(_) => mattermost_payload("", &msg.commonAnnotations.get("summary").cloned().unwrap_or_default(), "", ""),
        IntegrationKind::Incidentio(_) => incidentio_payload("", "", "", "", &msg.group_key),
        IntegrationKind::Jira(_) => jira_payload("", "Bug", "", "", &[]),
        IntegrationKind::Email(_)
        | IntegrationKind::VictorOps(_)
        | IntegrationKind::Pushover(_)
        | IntegrationKind::Wechat(_)
        | IntegrationKind::Sns(_) => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_message_has_version_4() {
        let msg = render_webhook(
            "r",
            "g",
            "firing",
            "http://localhost",
            &[],
            &Labels::new(),
            &Default::default(),
            &Labels::new(),
        );
        let v = serde_json::to_value(&msg).unwrap();
        assert_eq!(v["version"], "4");
        assert_eq!(v["receiver"], "r");
    }

    #[test]
    fn payloads_have_expected_shapes() {
        assert!(pagerduty_payload("k", "trigger", "s", "src", "critical", "d", &Default::default())
            .get("payload")
            .is_some());
        assert!(msteamsv2_payload("t", "x").get("attachments").is_some());
        assert_eq!(telegram_payload("1", "hi", "HTML")["parse_mode"], "HTML");
    }
}
