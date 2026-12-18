//! Rule group evaluation, scheduling slots, staleness and state hand-off.
//!
//! Ported from github.com/prometheus/prometheus/rules/group.go and
//! github.com/grafana/mimir/pkg/ruler/ruler.go.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use mimir_proto::rulespb::RuleGroupDesc;
use mimir_tsdb::labels::Labels;

use super::{
    rule_identity, stale_nan, Alert, Rule, RuleHealth, ERR_DUPLICATE_ALERT_LABEL_SET,
    ERR_DUPLICATE_RECORDING_LABEL_SET,
};
use crate::manager::GroupMetricHandles;
use crate::query::{RulePusher, RuleQueryable, RuleSample, RuleWrite};

pub struct EvalContext<'a> {
    pub queryable: &'a dyn RuleQueryable,
    pub timestamp_ms: i64,
    /// Go's `time.Now()` at the start of this rule's evaluation, in Unix
    /// nanoseconds; 0 falls back to `timestamp_ms * 1e6`.
    pub evaluation_time_ns: i64,
    pub query_offset_ms: i64,
    pub resend_delay: Duration,
    pub interval: Duration,
    pub external_url: &'a str,
    pub external_labels: &'a std::collections::BTreeMap<String, String>,
    pub limit: usize,
    pub query_context: crate::query_utils::QueryContext,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleStats {
    pub evaluations: u64,
    pub failures: u64,
    pub samples: u64,
    pub last_evaluation_duration_ms: i64,
    pub last_rule_evaluation_duration_sum_ms: i64,
    pub last_restore_duration_ms: i64,
    pub iterations_missed: u64,
    pub iterations_scheduled: u64,
}

pub struct RuleGroup {
    pub name: String,
    pub namespace: String,
    pub user: String,
    pub file: String,
    pub interval: Duration,
    pub query_offset: Duration,
    pub evaluation_delay: Duration,
    /// The tenant's `ruler_evaluation_delay_duration` (DefaultRuleQueryOffset),
    /// used when the group sets neither query_offset nor evaluation_delay.
    pub default_query_offset: Duration,
    pub align_evaluation_time_on_interval: bool,
    pub limit: usize,
    pub source_tenants: Vec<String>,
    pub labels: Labels,
    pub rules: Vec<Box<dyn Rule>>,
    pub last_evaluation_ns: i64,
    pub last_evaluation_duration_ns: i64,
    pub stats: RuleStats,
    pub restored: bool,
    pub alerts_to_send: Vec<Alert>,
    /// Alerts produced by the last evaluation together with the canonical
    /// expression of their rule, as passed to Prometheus' NotifyFunc.
    pub notifications: Vec<(String, Vec<Alert>)>,
    pub should_restore: bool,
    pub outage_tolerance: Duration,
    pub for_grace_period: Duration,
    pub desc: RuleGroupDesc,
    /// Identity of this group instance; a reload that replaces the group
    /// (Equals is false) assigns a new generation.
    pub generation: u64,
    pub evaluating: bool,
    pub metrics: Option<Arc<GroupMetricHandles>>,
    no_dependency_rules: Vec<bool>,
    series_in_previous_eval: Vec<HashSet<Labels>>,
    stale_series: Vec<Labels>,
    evaluations_since_start: u64,
}

impl RuleGroup {
    pub fn from_desc(desc: &RuleGroupDesc, file: String, restored: bool) -> Self {
        let rules = super::build_rules(desc, restored);
        let no_dependency_rules = super::analyse_rule_dependencies(&rules);
        let n = rules.len();
        Self {
            name: desc.name.clone(),
            namespace: desc.namespace.clone(),
            user: desc.user.clone(),
            file,
            interval: Duration::from_nanos(desc.interval.0.max(0) as u64),
            query_offset: Duration::from_nanos(desc.query_offset.0.max(0) as u64),
            evaluation_delay: Duration::from_nanos(desc.evaluation_delay.0.max(0) as u64),
            default_query_offset: Duration::ZERO,
            align_evaluation_time_on_interval: desc.align_evaluation_time_on_interval,
            limit: desc.limit.max(0) as usize,
            source_tenants: desc.source_tenants.clone(),
            labels: super::labels_from_adapters(&desc.labels),
            rules,
            last_evaluation_ns: 0,
            last_evaluation_duration_ns: 0,
            stats: RuleStats::default(),
            restored,
            alerts_to_send: Vec::new(),
            notifications: Vec::new(),
            should_restore: !restored,
            outage_tolerance: Duration::from_secs(3600),
            for_grace_period: Duration::from_secs(600),
            desc: desc.clone(),
            generation: 0,
            evaluating: false,
            metrics: None,
            no_dependency_rules,
            series_in_previous_eval: vec![HashSet::new(); n],
            stale_series: Vec::new(),
            evaluations_since_start: 0,
        }
    }

    /// A full copy of the group, including rule and alert state.
    pub fn snapshot(&self) -> RuleGroup {
        RuleGroup {
            name: self.name.clone(),
            namespace: self.namespace.clone(),
            user: self.user.clone(),
            file: self.file.clone(),
            interval: self.interval,
            query_offset: self.query_offset,
            evaluation_delay: self.evaluation_delay,
            default_query_offset: self.default_query_offset,
            align_evaluation_time_on_interval: self.align_evaluation_time_on_interval,
            limit: self.limit,
            source_tenants: self.source_tenants.clone(),
            labels: self.labels.clone(),
            rules: self.rules.iter().map(|r| r.box_clone()).collect(),
            last_evaluation_ns: self.last_evaluation_ns,
            last_evaluation_duration_ns: self.last_evaluation_duration_ns,
            stats: self.stats.clone(),
            restored: self.restored,
            alerts_to_send: self.alerts_to_send.clone(),
            notifications: self.notifications.clone(),
            should_restore: self.should_restore,
            outage_tolerance: self.outage_tolerance,
            for_grace_period: self.for_grace_period,
            desc: self.desc.clone(),
            generation: self.generation,
            evaluating: self.evaluating,
            metrics: self.metrics.clone(),
            no_dependency_rules: self.no_dependency_rules.clone(),
            series_in_previous_eval: self.series_in_previous_eval.clone(),
            stale_series: self.stale_series.clone(),
            evaluations_since_start: self.evaluations_since_start,
        }
    }

    pub fn effective_interval(&self, default_interval: Duration) -> Duration {
        if self.interval.is_zero() {
            default_interval
        } else {
            self.interval
        }
    }

    /// Group.QueryOffset: query_offset, else the deprecated evaluation_delay,
    /// else the tenant default.
    pub fn effective_query_offset(&self) -> Duration {
        if !self.query_offset.is_zero() {
            self.query_offset
        } else if !self.evaluation_delay.is_zero() {
            self.evaluation_delay
        } else {
            self.default_query_offset
        }
    }

    /// GroupKey(file, name).
    pub fn key(&self) -> String {
        group_key(&self.file, &self.name)
    }

    /// Prometheus' Group.hash(): labels {name, file} hashed with xxhash.
    pub fn hash(&self) -> u64 {
        let mut builder = mimir_tsdb::labels::LabelsBuilder::new(Labels::empty());
        builder.set("name", &self.name);
        builder.set("file", &self.file);
        builder.labels().hash()
    }

    /// Group.EvalTimestamp in nanoseconds: the immediately preceding
    /// consistently slotted evaluation time.
    pub fn eval_timestamp_ns(&self, start_ns: i64, interval: Duration) -> i64 {
        let interval_ns = interval.as_nanos() as i64;
        if interval_ns <= 0 {
            return start_ns;
        }
        let offset = if self.align_evaluation_time_on_interval {
            0
        } else {
            (self.hash() % interval_ns as u64) as i64
        };
        let adj_now = start_ns - offset;
        let base = adj_now - adj_now % interval_ns;
        base + offset
    }

    pub fn eval_timestamp(&self, now_ms: i64, default_interval: Duration) -> i64 {
        let interval = self.effective_interval(default_interval);
        self.eval_timestamp_ns(now_ms.saturating_mul(1_000_000), interval)
            .div_euclid(1_000_000)
    }

    /// Group.Equals: whether a reloaded group is unchanged, in which case
    /// the running group (and its state) is kept.
    pub fn equals(&self, other: &RuleGroup) -> bool {
        self.file == other.file
            && self.name == other.name
            && self.interval == other.interval
            && self.limit == other.limit
            && self.query_offset == other.query_offset
            && self.evaluation_delay == other.evaluation_delay
            && self.align_evaluation_time_on_interval == other.align_evaluation_time_on_interval
            && self.source_tenants == other.source_tenants
            && self.desc.rules == other.desc.rules
            && self.desc.labels == other.desc.labels
    }

    /// Group.CopyState: carries alert state, last evaluation and staleness
    /// tracking from the group being replaced.
    pub fn copy_state(&mut self, from: &RuleGroup) {
        self.last_evaluation_duration_ns = from.last_evaluation_duration_ns;
        self.last_evaluation_ns = from.last_evaluation_ns;
        let mut rule_map: HashMap<String, Vec<usize>> = HashMap::new();
        for (fi, rule) in from.rules.iter().enumerate() {
            rule_map
                .entry(rule_identity(rule.as_ref()))
                .or_default()
                .push(fi);
        }
        for i in 0..self.rules.len() {
            let id = rule_identity(self.rules[i].as_ref());
            let Some(indexes) = rule_map.get_mut(&id) else {
                continue;
            };
            if indexes.is_empty() {
                continue;
            }
            let fi = indexes.remove(0);
            self.series_in_previous_eval[i] = from.series_in_previous_eval[fi].clone();
            if let (Some(to), Some(src)) = (
                self.rules[i].as_alerting_mut(),
                from.rules[fi].as_alerting(),
            ) {
                to.copy_active_from(src);
            }
        }
        self.stale_series = from.stale_series.clone();
        for (fi, rule) in from.rules.iter().enumerate() {
            if rule_map
                .get(&rule_identity(rule.as_ref()))
                .is_some_and(|l| l.contains(&fi))
            {
                self.stale_series
                    .extend(from.series_in_previous_eval[fi].iter().cloned());
            }
        }
    }

    /// The series a stopped group must mark stale (markStale on removal).
    pub fn series_to_mark_stale(&self) -> Vec<Labels> {
        let mut out: Vec<Labels> = self.stale_series.clone();
        for set in &self.series_in_previous_eval {
            out.extend(set.iter().cloned());
        }
        out
    }

    pub fn pending_stale_series(&self) -> &[Labels] {
        &self.stale_series
    }

    /// Group.Eval at `timestamp_ms`: rules are evaluated sequentially, each
    /// rule's samples (plus stale markers for series it no longer returns) are
    /// committed before the next rule runs, so dependent rules see them.
    /// After the second evaluation of a new group the alert 'for' state is
    /// restored from `ALERTS_FOR_STATE` (RestoreNewRuleGroups).
    /// Per-rule and per-group evaluation metrics are recorded on the handles
    /// bound to this group generation.
    pub async fn eval(
        &mut self,
        queryable: &dyn RuleQueryable,
        pusher: Option<&dyn RulePusher>,
        timestamp_ms: i64,
        default_interval: Duration,
        resend_delay: Duration,
        external_url: &str,
    ) -> Vec<RuleStateDesc> {
        let metrics = self.metrics.clone();
        let metrics = metrics.as_deref();
        let start = std::time::Instant::now();
        let start_wall_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as i64)
            .unwrap_or(0);
        let mut rule_duration_sum = Duration::ZERO;
        let interval = self.effective_interval(default_interval);
        let query_offset_ms = self.effective_query_offset().as_millis() as i64;
        let external_labels = std::collections::BTreeMap::new();
        let group_origin = crate::query_utils::RuleGroupOrigin {
            file: self.file.clone(),
            name: self.name.clone(),
        };
        let mut ctx = EvalContext {
            queryable,
            timestamp_ms,
            evaluation_time_ns: 0,
            query_offset_ms,
            resend_delay,
            interval,
            external_url,
            external_labels: &external_labels,
            limit: self.limit,
            query_context: crate::query_utils::QueryContext::default(),
        };
        let mut states = Vec::with_capacity(self.rules.len());
        let mut samples_count = 0u64;
        let mut failures = 0u64;
        self.alerts_to_send.clear();
        self.notifications.clear();
        for i in 0..self.rules.len() {
            let rule = &mut self.rules[i];
            let no_dependency_rules = self.no_dependency_rules.get(i).copied().unwrap_or(false);
            ctx.query_context = crate::query_utils::QueryContext::default()
                .with_rule_group(group_origin.clone())
                .with_rule_detail(crate::query_utils::RuleDetail {
                    name: rule.name().to_string(),
                    kind: if rule.is_alerting() {
                        "alerting"
                    } else {
                        "recording"
                    }
                    .into(),
                    no_dependency_rules,
                });
            let rule_start = std::time::Instant::now();
            ctx.evaluation_time_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as i64)
                .unwrap_or(0);
            if let Some(metrics) = metrics {
                metrics.eval_total.inc();
            }
            let result = rule.eval(&ctx).await;
            if result.error.is_none() {
                samples_count += result.samples.len() as u64;
                if rule.is_alerting() {
                    let expr = rule
                        .as_alerting()
                        .map(|r| r.vector_string().to_string())
                        .unwrap_or_default();
                    self.alerts_to_send
                        .extend(result.alerts_to_send.iter().cloned());
                    self.notifications.push((expr, result.alerts_to_send));
                }
                let returned: HashSet<Labels> =
                    result.samples.iter().map(|s| s.labels.clone()).collect();
                let mut write = result.samples;
                for lset in &self.series_in_previous_eval[i] {
                    if !returned.contains(lset) {
                        write.push(RuleSample::float(
                            lset.clone(),
                            stale_nan(),
                            timestamp_ms - query_offset_ms,
                        ));
                    }
                }
                let committed = match pusher {
                    Some(pusher) if !write.is_empty() => pusher
                        .push_classified(RuleWrite { samples: write })
                        .await
                        .map(|_| ()),
                    _ => Ok(()),
                };
                match committed {
                    Ok(()) => self.series_in_previous_eval[i] = returned,
                    Err((err, client_error)) => {
                        tracing::warn!(%err, rule = rule.name(), "Rule sample appending failed");
                        if let Some(metrics) = metrics {
                            let reason = classify_eval_failure(queryable, &err, client_error);
                            metrics.eval_failure(reason).inc();
                        }
                        rule.set_health(RuleHealth::Bad, Some(err));
                        failures += 1;
                    }
                }
            } else {
                if let (Some(metrics), Some(err)) = (metrics, result.error.as_deref()) {
                    let reason = classify_eval_failure(queryable, err, false);
                    metrics.eval_failure(reason).inc();
                }
                failures += 1;
            }
            let rule_elapsed = rule_start.elapsed();
            rule_duration_sum += rule_elapsed;
            if let Some(metrics) = metrics {
                metrics.eval_duration.observe(rule_elapsed.as_secs_f64());
            }
            states.push(RuleStateDesc {
                rule: Some(rule.rule_desc()),
                state: rule.state().as_str().into(),
                health: rule.health().as_str().into(),
                last_error: rule.last_error().unwrap_or("").to_string(),
                alerts: rule.active_alerts().into_iter().map(Into::into).collect(),
                evaluation_timestamp_ns: rule.evaluation_timestamp_ns(),
                evaluation_duration_ns: rule.evaluation_duration_ns(),
            });
        }
        if let Some(metrics) = metrics {
            metrics.group_samples.set(samples_count as f64);
            metrics
                .group_last_rule_duration_sum
                .set(rule_duration_sum.as_secs_f64());
        }
        self.cleanup_stale_series(pusher, timestamp_ms - query_offset_ms)
            .await;
        let elapsed = start.elapsed();
        // Go's DefaultEvalIterationFunc records the wall-clock start of the
        // group evaluation as lastEvaluation, not the scheduled slot.
        self.last_evaluation_ns = start_wall_ns;
        self.last_evaluation_duration_ns = elapsed.as_nanos() as i64;
        self.stats.evaluations += 1;
        self.stats.failures += failures;
        self.stats.samples = samples_count;
        self.stats.last_evaluation_duration_ms = elapsed.as_millis() as i64;
        self.stats.last_rule_evaluation_duration_sum_ms = states
            .iter()
            .map(|s| s.evaluation_duration_ns / 1_000_000)
            .sum::<i64>();
        self.evaluations_since_start += 1;
        if self.should_restore && self.evaluations_since_start >= 2 {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(timestamp_ms)
                .max(timestamp_ms);
            self.restore_for_state(queryable, now_ms).await;
        }
        states
    }

    async fn cleanup_stale_series(&mut self, pusher: Option<&dyn RulePusher>, ts_ms: i64) {
        if self.stale_series.is_empty() {
            return;
        }
        let samples: Vec<RuleSample> = self
            .stale_series
            .iter()
            .map(|l| RuleSample::float(l.clone(), stale_nan(), ts_ms))
            .collect();
        let result = match pusher {
            Some(pusher) => pusher.push(RuleWrite { samples }).await.map(|_| ()),
            None => Ok(()),
        };
        match result {
            Ok(()) => self.stale_series.clear(),
            Err(err) => {
                tracing::warn!(%err, "Stale sample appending for previous configuration failed")
            }
        }
    }

    /// Group.RestoreForState.
    pub async fn restore_for_state(&mut self, queryable: &dyn RuleQueryable, ts_ms: i64) {
        let start = std::time::Instant::now();
        let tolerance_ms = self.outage_tolerance.as_millis() as i64;
        let grace = self.for_grace_period;
        for rule in &mut self.rules {
            let Some(alerting) = rule.as_alerting_mut() else {
                continue;
            };
            if alerting.restored() {
                continue;
            }
            let query = format!(
                "{}[{}ms]",
                alerting.for_state_selector(),
                tolerance_ms.max(1)
            );
            let restore_ctx =
                crate::query_utils::rule_query_consistency::apply_read_consistency_for_selector(
                    &crate::query_utils::QueryContext::default(),
                    &query,
                );
            match queryable
                .select_series_with_context(&restore_ctx, &query, ts_ms)
                .await
            {
                Ok(series) => alerting.restore_for_state(&series, ts_ms, grace),
                Err(err) => {
                    tracing::error!(%err, alertname = alerting.name(), stage = "Select", "Failed to restore 'for' state");
                    // Even if we failed to query the ALERTS_FOR_STATE series, we currently
                    // have no way to retry the restore process. So the best we can do is
                    // mark the rule as restored and let it eventually fire.
                    alerting.set_restored(true);
                }
            }
        }
        // Go's RestoreForState defer unconditionally clears shouldRestore after the
        // first attempt, even when a query failed.
        self.should_restore = false;
        self.restored = true;
        self.stats.last_restore_duration_ms = start.elapsed().as_millis() as i64;
        if let Some(metrics) = &self.metrics {
            metrics.set_restore_duration(start.elapsed().as_secs_f64());
        }
    }

    pub fn state_desc(&self) -> GroupStateDesc {
        let rules = self
            .rules
            .iter()
            .map(|rule| RuleStateDesc {
                rule: Some(rule.rule_desc()),
                state: rule.state().as_str().into(),
                health: rule.health().as_str().into(),
                last_error: rule.last_error().unwrap_or("").to_string(),
                alerts: rule.active_alerts().into_iter().map(Into::into).collect(),
                evaluation_timestamp_ns: rule.evaluation_timestamp_ns(),
                evaluation_duration_ns: rule.evaluation_duration_ns(),
            })
            .collect();
        GroupStateDesc {
            group: None,
            rules,
            evaluation_timestamp_ns: self.last_evaluation_ns,
            evaluation_duration_ns: self.last_evaluation_duration_ns,
            stats: self.stats.clone(),
        }
    }
}

/// rulerErrorClassifier.IsOperatorControllable for evaluation errors that reach
/// the ruler as strings: the `reason` label of `rule_evaluation_failures_total`.
pub fn classify_eval_failure(
    queryable: &dyn RuleQueryable,
    err: &str,
    client_error: bool,
) -> &'static str {
    if err.contains(ERR_DUPLICATE_ALERT_LABEL_SET)
        || err.contains(ERR_DUPLICATE_RECORDING_LABEL_SET)
    {
        return "user";
    }
    let http_code = crate::query_utils::remote_querier::error_status_code(err);
    if (100..600).contains(&http_code) {
        return if http_code / 100 == 4 && http_code != 429 {
            "user"
        } else {
            "operator"
        };
    }
    if client_error {
        return "user";
    }
    if err.contains("rpc error: code = ") {
        return "operator";
    }
    if err.contains("context canceled")
        || err.contains("context deadline exceeded")
        || err.contains("(err-mimir-max-")
    {
        return "user";
    }
    if queryable.failed_query_reason(err).is_some() {
        "operator"
    } else {
        "user"
    }
}

/// rules.GroupKey.
pub fn group_key(file: &str, name: &str) -> String {
    format!("{file};{name}")
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleStateDesc {
    pub rule: Option<mimir_proto::rulespb::RuleDesc>,
    pub state: String,
    pub health: String,
    pub last_error: String,
    pub alerts: Vec<mimir_proto::rulerpb::AlertStateDesc>,
    pub evaluation_timestamp_ns: i64,
    pub evaluation_duration_ns: i64,
}

pub struct GroupStateDesc {
    pub group: Option<RuleGroupDesc>,
    pub rules: Vec<RuleStateDesc>,
    pub evaluation_timestamp_ns: i64,
    pub evaluation_duration_ns: i64,
    pub stats: RuleStats,
}

trait RuleExt {
    fn rule_desc(&self) -> mimir_proto::rulespb::RuleDesc;
}

impl<T: Rule + ?Sized> RuleExt for T {
    fn rule_desc(&self) -> mimir_proto::rulespb::RuleDesc {
        if self.is_alerting() {
            mimir_proto::rulespb::RuleDesc {
                alert: self.name().to_string(),
                expr: self.query().to_string(),
                r#for: mimir_proto::well_known::GoDuration(self.hold_duration().as_nanos() as i64),
                keep_firing_for: mimir_proto::well_known::GoDuration(
                    self.keep_firing_for().as_nanos() as i64,
                ),
                labels: crate::model::labels_to_adapters(self.labels()),
                annotations: self
                    .annotations()
                    .map(crate::model::labels_to_adapters)
                    .unwrap_or_default(),
                ..Default::default()
            }
        } else {
            mimir_proto::rulespb::RuleDesc {
                record: self.name().to_string(),
                expr: self.query().to_string(),
                labels: crate::model::labels_to_adapters(self.labels()),
                ..Default::default()
            }
        }
    }
}

impl From<Alert> for mimir_proto::rulerpb::AlertStateDesc {
    fn from(a: Alert) -> Self {
        Self {
            state: a.state.as_str().into(),
            labels: crate::model::labels_to_adapters(&a.labels),
            annotations: crate::model::labels_to_adapters(&a.annotations),
            value: a.value,
            active_at: crate::model::go_timestamp_from_ms(a.active_at_ms),
            fired_at: crate::model::go_timestamp_from_ms(a.fired_at_ms),
            resolved_at: crate::model::go_timestamp_from_ms(a.resolved_at_ms),
            last_sent_at: crate::model::go_timestamp_from_ms(a.last_sent_at_ms),
            valid_until: crate::model::go_timestamp_from_ms(a.valid_until_ms),
            keep_firing_since: crate::model::go_timestamp_from_ms(a.keep_firing_since_ms),
        }
    }
}

impl From<RuleGroupDesc> for RuleGroup {
    fn from(desc: RuleGroupDesc) -> Self {
        Self::from_desc(&desc, String::new(), false)
    }
}
