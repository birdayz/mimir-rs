//! Alert state machine.
//!
//! Ported from github.com/prometheus/prometheus/rules/alerting.go and the
//! RestoreForState / CopyState parts of rules/group.go.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use super::template::{expand_alert_template, Expansion, TemplateContext, TemplateQuerySample};
use super::{
    EvalContext, EvaluationResult, Rule, RuleHealth, RuleState, ALERT_FOR_STATE_METRIC_NAME,
    ALERT_METRIC_NAME, ALERT_NAME_LABEL, ALERT_STATE_LABEL, RESOLVED_RETENTION,
};
use crate::query::{RuleSample, RuleSeries};

pub const ERR_DUPLICATE_ALERT_LABEL_SET: &str =
    "vector contains metrics with the same labelset after applying alert labels";

const MAX_TEMPLATE_QUERIES: usize = 64;

pub(crate) fn query_escape(value: &str) -> String {
    super::gofmt::query_escape(value)
}

/// strutil.TableLinkForExpression.
pub fn table_link_for_expression(expr: &str) -> String {
    format!("/graph?g0.expr={}&g0.tab=1", query_escape(expr))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlertState {
    Unknown,
    Inactive,
    Pending,
    Firing,
}

impl AlertState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Inactive => "inactive",
            Self::Pending => "pending",
            Self::Firing => "firing",
        }
    }
}

/// A single alert instance. Timestamps are Unix milliseconds; 0 means the
/// Go zero `time.Time` (unset).
#[derive(Clone, Debug, PartialEq)]
pub struct Alert {
    pub state: AlertState,
    pub labels: Labels,
    pub annotations: Labels,
    pub value: f64,
    pub active_at_ms: i64,
    pub fired_at_ms: i64,
    pub resolved_at_ms: i64,
    pub last_sent_at_ms: i64,
    pub valid_until_ms: i64,
    pub keep_firing_since_ms: i64,
    pub generator_url: String,
}

impl Default for Alert {
    fn default() -> Self {
        Self {
            state: AlertState::Pending,
            labels: Labels::empty(),
            annotations: Labels::empty(),
            value: 0.0,
            active_at_ms: 0,
            fired_at_ms: 0,
            resolved_at_ms: 0,
            last_sent_at_ms: 0,
            valid_until_ms: 0,
            keep_firing_since_ms: 0,
            generator_url: String::new(),
        }
    }
}

impl Alert {
    pub fn needs_sending(&self, now_ms: i64, resend_delay: Duration) -> bool {
        if self.state == AlertState::Pending {
            return false;
        }
        if self.resolved_at_ms > self.last_sent_at_ms {
            return true;
        }
        // 0 is Go's zero time.Time, which is before any evaluation timestamp.
        if self.last_sent_at_ms == 0 {
            return true;
        }
        self.last_sent_at_ms + (resend_delay.as_millis() as i64) < now_ms
    }

    pub fn is_active(&self) -> bool {
        self.resolved_at_ms == 0
    }
}

impl From<AlertState> for RuleState {
    fn from(value: AlertState) -> Self {
        match value {
            AlertState::Unknown => Self::Unknown,
            AlertState::Inactive => Self::Inactive,
            AlertState::Pending => Self::Pending,
            AlertState::Firing => Self::Firing,
        }
    }
}

#[derive(Clone, Debug)]
pub struct AlertingRule {
    name: String,
    vector_string: String,
    hold_duration: Duration,
    keep_firing_for: Duration,
    labels: Labels,
    annotations: Labels,
    active: HashMap<u64, Alert>,
    restored: bool,
    health: RuleHealth,
    last_error: Option<String>,
    evaluation_timestamp_ns: i64,
    evaluation_duration_ns: i64,
}

impl AlertingRule {
    pub fn new(
        name: String,
        query: String,
        hold_duration_ns: i64,
        keep_firing_for_ns: i64,
        labels: Labels,
        annotations: Labels,
    ) -> Self {
        let vector_string = match mimir_promql::promqlext::parse_expr(&query) {
            (Some(expr), Ok(())) => expr.to_string(),
            _ => query.clone(),
        };
        Self {
            name,
            vector_string,
            hold_duration: Duration::from_nanos(hold_duration_ns.max(0) as u64),
            keep_firing_for: Duration::from_nanos(keep_firing_for_ns.max(0) as u64),
            labels,
            annotations,
            active: HashMap::new(),
            restored: false,
            health: RuleHealth::Unknown,
            last_error: None,
            evaluation_timestamp_ns: 0,
            evaluation_duration_ns: 0,
        }
    }

    pub fn active_alerts_map(&self) -> &HashMap<u64, Alert> {
        &self.active
    }

    pub fn restored(&self) -> bool {
        self.restored
    }

    /// The canonical PromQL string (Go `r.vector.String()`).
    pub fn vector_string(&self) -> &str {
        &self.vector_string
    }

    pub fn set_active_alert_for_test(&mut self, alert: Alert) {
        self.active.insert(alert.labels.hash(), alert);
    }

    pub(crate) fn copy_active_from(&mut self, other: &AlertingRule) {
        for (k, v) in &other.active {
            self.active.insert(*k, v.clone());
        }
    }

    fn sample(&self, alert: &Alert, ts_ms: i64) -> RuleSample {
        let mut builder = LabelsBuilder::new(self.labels.clone());
        alert.labels.range(|name, value| {
            builder.set(name, value);
        });
        builder.set(METRIC_NAME, ALERT_METRIC_NAME);
        builder.set(ALERT_NAME_LABEL, &self.name);
        builder.set(ALERT_STATE_LABEL, alert.state.as_str());
        RuleSample::float(builder.labels(), 1.0, ts_ms)
    }

    fn for_state_labels(&self, alert: Option<&Alert>) -> Labels {
        let mut builder = LabelsBuilder::new(self.labels.clone());
        if let Some(alert) = alert {
            alert.labels.range(|name, value| {
                builder.set(name, value);
            });
        }
        builder.set(METRIC_NAME, ALERT_FOR_STATE_METRIC_NAME);
        builder.set(ALERT_NAME_LABEL, &self.name);
        builder.labels()
    }

    fn for_state_sample(&self, alert: &Alert, ts_ms: i64) -> RuleSample {
        RuleSample::float(
            self.for_state_labels(Some(alert)),
            alert.active_at_ms.div_euclid(1000) as f64,
            ts_ms,
        )
    }

    /// The PromQL selector matching every ALERTS_FOR_STATE series of this
    /// rule (QueryForStateSeries); labels holding templates are skipped.
    pub fn for_state_selector(&self) -> String {
        let labels = self.for_state_labels(None);
        let mut matchers = Vec::new();
        labels.range(|name, value| {
            if value.contains("{{") {
                return;
            }
            let name = if is_legacy_label_name(name) {
                name.to_string()
            } else {
                super::gofmt::go_quote(name)
            };
            matchers.push(format!("{name}={}", super::gofmt::go_quote(value)));
        });
        format!("{{{}}}", matchers.join(","))
    }

    /// RestoreForState for one rule, given the ALERTS_FOR_STATE series found
    /// in `[ts - outage_tolerance, ts]`.
    pub fn restore_for_state(
        &mut self,
        series: &[RuleSeries],
        ts_ms: i64,
        for_grace_period: Duration,
    ) {
        let mut by_labels: HashMap<Labels, &RuleSeries> = HashMap::new();
        for s in series {
            let mut builder = LabelsBuilder::new(s.labels.clone());
            builder.del(&[METRIC_NAME]);
            by_labels.insert(builder.labels(), s);
        }
        if by_labels.is_empty() {
            self.restored = true;
            return;
        }
        let hold_ms = self.hold_duration.as_millis() as i64;
        let grace_ms = for_grace_period.as_millis() as i64;
        for alert in self.active.values_mut() {
            let Some(s) = by_labels.get(&alert.labels) else {
                continue;
            };
            let Some(&(t, v)) = s.samples.last() else {
                continue;
            };
            if is_stale_nan(v) {
                continue;
            }
            let down_at_ms = t.div_euclid(1000) * 1000;
            let mut restored_active_at_ms = (v as i64) * 1000;
            let time_spent_pending = down_at_ms - restored_active_at_ms;
            let time_remaining_pending = hold_ms - time_spent_pending;
            if time_remaining_pending <= 0 {
            } else if hold_ms < grace_ms {
                continue;
            } else if time_remaining_pending < grace_ms {
                restored_active_at_ms = ts_ms + grace_ms - hold_ms;
            } else {
                let down_duration = ts_ms - down_at_ms;
                restored_active_at_ms += down_duration;
            }
            alert.active_at_ms = restored_active_at_ms;
        }
        self.restored = true;
    }

    fn fail(&mut self, start: std::time::Instant, error: String) -> EvaluationResult {
        self.health = RuleHealth::Bad;
        self.last_error = Some(error.clone());
        self.evaluation_duration_ns = start.elapsed().as_nanos() as i64;
        EvaluationResult {
            error: Some(error),
            ..Default::default()
        }
    }

    async fn expand(
        &self,
        ctx: &EvalContext<'_>,
        tctx: &mut TemplateContext,
        text: &str,
        data: &super::AlertTemplateData,
    ) -> String {
        let name = format!("__alert_{}", self.name);
        for _ in 0..MAX_TEMPLATE_QUERIES {
            match expand_alert_template(text, data, &name, tctx, true) {
                Expansion::Done(Ok(s)) => return s,
                Expansion::Done(Err(e)) => {
                    tracing::warn!(err = %e, "Expanding alert template failed");
                    return format!("<error expanding template: {e}>");
                }
                Expansion::NeedQuery(q) => {
                    let result = ctx
                        .queryable
                        .instant_query_with_context(&ctx.query_context, &q, ctx.timestamp_ms)
                        .await
                        .map(|r| {
                            r.samples
                                .into_iter()
                                .map(|s| {
                                    let mut labels = std::collections::BTreeMap::new();
                                    s.labels.range(|n, v| {
                                        labels.insert(n.to_string(), v.to_string());
                                    });
                                    TemplateQuerySample {
                                        labels,
                                        value: s.value,
                                    }
                                })
                                .collect()
                        });
                    tctx.query_results.insert(q, result);
                }
            }
        }
        format!(
            "<error expanding template: too many queries in template __alert_{}>",
            self.name
        )
    }

    fn send_alerts(
        &mut self,
        ts_ms: i64,
        resend_delay: Duration,
        interval: Duration,
    ) -> Vec<Alert> {
        let delta = interval.max(resend_delay).as_millis() as i64;
        let mut out = Vec::new();
        for alert in self.active.values_mut() {
            if alert.needs_sending(ts_ms, resend_delay) {
                alert.last_sent_at_ms = ts_ms;
                alert.valid_until_ms = ts_ms + 5 * delta;
                out.push(alert.clone());
            }
        }
        out
    }
}

fn is_legacy_label_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub(crate) const STALE_NAN_BITS: u64 = 0x7ff0000000000002;

pub fn stale_nan() -> f64 {
    f64::from_bits(STALE_NAN_BITS)
}

pub fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}

#[async_trait]
impl Rule for AlertingRule {
    fn name(&self) -> &str {
        &self.name
    }
    fn query(&self) -> &str {
        &self.vector_string
    }
    fn labels(&self) -> &Labels {
        &self.labels
    }
    fn annotations(&self) -> Option<&Labels> {
        Some(&self.annotations)
    }
    fn state(&self) -> RuleState {
        if self.evaluation_timestamp_ns == 0 {
            return RuleState::Unknown;
        }
        self.active
            .values()
            .map(|a| a.state.into())
            .max()
            .unwrap_or(RuleState::Inactive)
    }
    fn health(&self) -> RuleHealth {
        self.health
    }
    fn set_health(&mut self, health: RuleHealth, last_error: Option<String>) {
        self.health = health;
        self.last_error = last_error;
    }
    fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }
    fn evaluation_timestamp_ns(&self) -> i64 {
        self.evaluation_timestamp_ns
    }
    fn evaluation_duration_ns(&self) -> i64 {
        self.evaluation_duration_ns
    }
    fn active_alerts(&self) -> Vec<Alert> {
        self.active
            .values()
            .filter(|a| a.is_active())
            .cloned()
            .collect()
    }
    fn is_alerting(&self) -> bool {
        true
    }
    fn hold_duration(&self) -> Duration {
        self.hold_duration
    }
    fn keep_firing_for(&self) -> Duration {
        self.keep_firing_for
    }
    fn set_restored(&mut self, restored: bool) {
        self.restored = restored;
    }
    fn for_each_alert_mut(&mut self, f: &mut dyn FnMut(&mut Alert)) {
        for alert in self.active.values_mut() {
            f(alert);
        }
    }
    fn box_clone(&self) -> Box<dyn Rule> {
        Box::new(self.clone())
    }
    fn as_alerting(&self) -> Option<&AlertingRule> {
        Some(self)
    }
    fn as_alerting_mut(&mut self) -> Option<&mut AlertingRule> {
        Some(self)
    }

    async fn eval(&mut self, ctx: &EvalContext<'_>) -> EvaluationResult {
        let start = std::time::Instant::now();
        self.evaluation_timestamp_ns = if ctx.evaluation_time_ns != 0 {
            ctx.evaluation_time_ns
        } else {
            ctx.timestamp_ms.saturating_mul(1_000_000)
        };
        let query_ts = ctx.timestamp_ms - ctx.query_offset_ms;
        let result = match ctx
            .queryable
            .instant_query_with_context(&ctx.query_context, &self.vector_string, query_ts)
            .await
        {
            Ok(result) => result,
            Err(error) => return self.fail(start, error),
        };
        let mut tctx = TemplateContext {
            timestamp_ms: ctx.timestamp_ms,
            external_url: ctx.external_url.to_string(),
            query_results: HashMap::new(),
        };
        let mut evaluated: HashMap<u64, Alert> = HashMap::new();
        let mut seen = HashSet::new();
        for sample in result.samples {
            let mut labels_map = std::collections::BTreeMap::new();
            sample.labels.range(|name, value| {
                labels_map.insert(name.to_string(), value.to_string());
            });
            let data = super::AlertTemplateData {
                labels: labels_map,
                external_labels: ctx.external_labels.clone(),
                external_url: ctx.external_url.to_string(),
                value: sample.value,
            };
            let mut builder = LabelsBuilder::new(sample.labels.clone());
            builder.del(&[METRIC_NAME]);
            let mut rule_labels = Vec::new();
            self.labels
                .range(|name, value| rule_labels.push((name.to_string(), value.to_string())));
            for (name, value) in rule_labels {
                let expanded = self.expand(ctx, &mut tctx, &value, &data).await;
                builder.set(&name, &expanded);
            }
            builder.set(ALERT_NAME_LABEL, &self.name);
            let labels = builder.labels();
            let mut annotations = Vec::new();
            self.annotations
                .range(|name, value| annotations.push((name.to_string(), value.to_string())));
            let mut ann_builder = LabelsBuilder::new(Labels::empty());
            for (name, value) in annotations {
                let expanded = self.expand(ctx, &mut tctx, &value, &data).await;
                ann_builder.set(&name, &expanded);
            }
            let hash = labels.hash();
            if !seen.insert(hash) {
                return self.fail(start, ERR_DUPLICATE_ALERT_LABEL_SET.into());
            }
            evaluated.insert(
                hash,
                Alert {
                    state: AlertState::Pending,
                    labels,
                    annotations: ann_builder.labels(),
                    value: sample.value,
                    active_at_ms: ctx.timestamp_ms,
                    generator_url: format!(
                        "{}{}",
                        ctx.external_url,
                        table_link_for_expression(&self.vector_string)
                    ),
                    ..Default::default()
                },
            );
        }
        for (hash, new_alert) in &evaluated {
            match self.active.get_mut(hash) {
                Some(existing) if existing.state != AlertState::Inactive => {
                    existing.value = new_alert.value;
                    existing.annotations = new_alert.annotations.clone();
                    existing.generator_url = new_alert.generator_url.clone();
                }
                _ => {
                    self.active.insert(*hash, new_alert.clone());
                }
            }
        }
        let mut output = Vec::new();
        let mut active_pending = 0usize;
        let mut hashes: Vec<u64> = self.active.keys().copied().collect();
        hashes.sort_unstable();
        for hash in hashes {
            let Some(mut alert) = self.active.remove(&hash) else {
                continue;
            };
            if !evaluated.contains_key(&hash) {
                let mut keep_firing = false;
                if alert.state == AlertState::Firing && self.keep_firing_for > Duration::ZERO {
                    if alert.keep_firing_since_ms == 0 {
                        alert.keep_firing_since_ms = ctx.timestamp_ms;
                    }
                    if ctx.timestamp_ms - alert.keep_firing_since_ms
                        < self.keep_firing_for.as_millis() as i64
                    {
                        keep_firing = true;
                    }
                }
                let delete = alert.state == AlertState::Pending
                    || (alert.resolved_at_ms != 0
                        && ctx.timestamp_ms - alert.resolved_at_ms
                            > RESOLVED_RETENTION.as_millis() as i64);
                if alert.state != AlertState::Inactive && !keep_firing {
                    alert.state = AlertState::Inactive;
                    alert.resolved_at_ms = ctx.timestamp_ms;
                }
                if !keep_firing {
                    if !delete {
                        self.active.insert(hash, alert);
                    }
                    continue;
                }
                if delete {
                    continue;
                }
            } else {
                alert.keep_firing_since_ms = 0;
            }
            active_pending += 1;
            let hold_ms = self.hold_duration.as_millis() as i64;
            if alert.state == AlertState::Pending
                && ctx.timestamp_ms - alert.active_at_ms >= hold_ms
            {
                alert.state = AlertState::Firing;
                alert.fired_at_ms = ctx.timestamp_ms;
            }
            if alert.state == AlertState::Firing && ctx.timestamp_ms - alert.active_at_ms < hold_ms
            {
                alert.state = AlertState::Pending;
                alert.fired_at_ms = 0;
                alert.last_sent_at_ms = 0;
                alert.keep_firing_since_ms = 0;
            }
            if self.restored {
                output.push(self.sample(&alert, query_ts));
                output.push(self.for_state_sample(&alert, query_ts));
            }
            self.active.insert(hash, alert);
        }
        if ctx.limit > 0 && active_pending > ctx.limit {
            self.active.clear();
            return self.fail(
                start,
                format!(
                    "exceeded limit of {} with {} alerts",
                    ctx.limit, active_pending
                ),
            );
        }
        self.health = RuleHealth::Good;
        self.last_error = None;
        self.evaluation_duration_ns = start.elapsed().as_nanos() as i64;
        let alerts_to_send = self.send_alerts(ctx.timestamp_ms, ctx.resend_delay, ctx.interval);
        EvaluationResult {
            samples: output,
            alerts_to_send,
            error: None,
        }
    }
}
