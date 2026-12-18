//! Prometheus-compatible rule evaluation engine.
//!
//! Ported from github.com/prometheus/prometheus/rules and
//! github.com/grafana/mimir/pkg/ruler.

mod alerting;
mod dependencies;
mod gofmt;
mod group;
mod recording;
mod template;

pub use alerting::{
    is_stale_nan, stale_nan, table_link_for_expression, Alert, AlertState, AlertingRule,
    ERR_DUPLICATE_ALERT_LABEL_SET,
};
pub use dependencies::analyse_rule_dependencies;
pub use group::{
    classify_eval_failure, group_key, EvalContext, GroupStateDesc, RuleGroup, RuleStateDesc,
    RuleStats,
};
pub use recording::{RecordingRule, ERR_DUPLICATE_RECORDING_LABEL_SET};
pub use template::{
    expand_alert_template, expand_template, parse_alert_template_test, AlertTemplateData,
    Expansion, TemplateContext, TemplateError, TemplateQuerySample,
};

use std::time::Duration;

use async_trait::async_trait;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use crate::query::RuleSample;

pub const ALERT_METRIC_NAME: &str = "ALERTS";
pub const ALERT_FOR_STATE_METRIC_NAME: &str = "ALERTS_FOR_STATE";
pub const ALERT_STATE_LABEL: &str = "alertstate";
pub const ALERT_NAME_LABEL: &str = "alertname";
pub const RESOLVED_RETENTION: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuleState {
    Unknown,
    Inactive,
    Pending,
    Firing,
}

impl RuleState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Inactive => "inactive",
            Self::Pending => "pending",
            Self::Firing => "firing",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleHealth {
    Unknown,
    Good,
    Bad,
}

impl RuleHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Good => "ok",
            Self::Bad => "err",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EvaluationResult {
    pub samples: Vec<RuleSample>,
    pub alerts_to_send: Vec<Alert>,
    pub error: Option<String>,
}

#[async_trait]
pub trait Rule: Send + Sync {
    fn name(&self) -> &str;
    fn query(&self) -> &str;
    fn labels(&self) -> &Labels;
    fn annotations(&self) -> Option<&Labels> {
        None
    }
    fn state(&self) -> RuleState;
    fn health(&self) -> RuleHealth;
    fn set_health(&mut self, health: RuleHealth, last_error: Option<String>);
    fn last_error(&self) -> Option<&str>;
    fn evaluation_timestamp_ns(&self) -> i64;
    fn evaluation_duration_ns(&self) -> i64;
    fn active_alerts(&self) -> Vec<Alert>;
    fn is_alerting(&self) -> bool;
    fn hold_duration(&self) -> Duration {
        Duration::ZERO
    }
    fn keep_firing_for(&self) -> Duration {
        Duration::ZERO
    }
    fn set_restored(&mut self, _restored: bool) {}
    fn for_each_alert_mut(&mut self, _f: &mut dyn FnMut(&mut Alert)) {}
    fn box_clone(&self) -> Box<dyn Rule>;
    fn as_alerting(&self) -> Option<&AlertingRule> {
        None
    }
    fn as_alerting_mut(&mut self) -> Option<&mut AlertingRule> {
        None
    }
    async fn eval(&mut self, ctx: &EvalContext<'_>) -> EvaluationResult;
}

/// Builds the group's rules. As in Prometheus' Manager.LoadGroups, each
/// rule's labels are the group labels overlaid by the rule labels.
pub fn build_rules(group: &RuleGroupDesc, restored: bool) -> Vec<Box<dyn Rule>> {
    group
        .rules
        .iter()
        .map(|desc| build_rule(&group.labels, desc, restored))
        .collect()
}

fn build_rule(
    group_labels: &[mimir_proto::compat::LabelAdapter],
    desc: &RuleDesc,
    restored: bool,
) -> Box<dyn Rule> {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for label in group_labels.iter().chain(desc.labels.iter()) {
        builder.set(&label.name, &label.value);
    }
    let labels = builder.labels();
    if !desc.record.is_empty() {
        Box::new(RecordingRule::new(
            desc.record.clone(),
            desc.expr.clone(),
            labels,
        ))
    } else {
        let annotations = labels_from_adapters(&desc.annotations);
        let mut rule = AlertingRule::new(
            desc.alert.clone(),
            desc.expr.clone(),
            desc.r#for.0,
            desc.keep_firing_for.0,
            labels,
            annotations,
        );
        rule.set_restored(restored);
        Box::new(rule)
    }
}

pub fn labels_from_adapters(adapters: &[mimir_proto::compat::LabelAdapter]) -> Labels {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for label in adapters {
        builder.set(&label.name, &label.value);
    }
    builder.labels()
}

pub fn add_rule_labels(sample_labels: &Labels, configured: &Labels, name: &str) -> Labels {
    let mut builder = LabelsBuilder::new(sample_labels.clone());
    configured.range(|name, value| {
        builder.set(name, value);
    });
    builder.del(&[METRIC_NAME]);
    builder.set(METRIC_NAME, name);
    builder.labels()
}

pub(crate) fn rule_identity(rule: &dyn Rule) -> String {
    format!("{}{}", rule.name(), rule.labels())
}

pub fn sendable_alerts(alerts: &[Alert], now_ms: i64, resend_delay: Duration) -> Vec<Alert> {
    alerts
        .iter()
        .filter(|a| a.needs_sending(now_ms, resend_delay))
        .cloned()
        .collect()
}

pub fn mark_alerts_sent(alerts: &mut [Alert], now_ms: i64) {
    for alert in alerts {
        if alert.state == AlertState::Firing || alert.state == AlertState::Inactive {
            alert.last_sent_at_ms = now_ms;
        }
    }
}
