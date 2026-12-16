//! Multi-tenant Prometheus rules manager.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/manager.go and
//! manager_metrics.go.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_config::LimitsConfig;
use mimir_proto::rulespb::{FormattedRuleGroup, RuleGroupDesc};
use mimir_tsdb::labels::ValidationScheme;
use parking_lot::{Mutex, RwLock};
use prometheus::core::{Collector, Desc};
use prometheus::proto as pb;
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::engine::{GroupStateDesc, RuleGroup, RuleStateDesc};
use crate::mapper::RuleMapper;
use crate::model::{RuleGroupDescExt, RuleGroupListExt};
use crate::query::{RulePusher, RuleQueryStatsRecorder, RuleQueryable};

pub type RuleGroupsByUser = HashMap<String, Vec<RuleGroupDesc>>;

pub trait RulesLimits: Send + Sync {
    fn ruler_evaluation_delay(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_evaluation_consistency_max_delay(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_tenant_shard_size(&self, _user: &str) -> i64 {
        0
    }
    fn ruler_max_rule_groups_per_tenant(&self, _user: &str, _namespace: &str) -> i64 {
        0
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        _user: &str,
        _namespace: &str,
    ) -> bool {
        false
    }
    fn ruler_max_rules_per_rule_group(&self, _user: &str, _namespace: &str) -> i64 {
        0
    }
    fn ruler_recording_rules_evaluation_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_sync_rules_on_changes_enabled(&self, _user: &str) -> bool {
        true
    }
    fn ruler_protected_namespaces(&self, _user: &str) -> Vec<String> {
        Vec::new()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, _user: &str) -> i64 {
        0
    }
    fn ruler_min_rule_evaluation_interval(&self, _user: &str) -> Duration {
        Duration::ZERO
    }
    fn ruler_max_rule_evaluation_results(&self, _user: &str) -> i64 {
        0
    }
    fn name_validation_scheme(&self, _user: &str) -> ValidationScheme {
        ValidationScheme::Legacy
    }
}

#[derive(Clone, Debug, Default)]
pub struct ConfigLimits {
    pub defaults: LimitsConfig,
    pub tenants: HashMap<String, LimitsConfig>,
}

impl ConfigLimits {
    fn for_user(&self, user: &str) -> &LimitsConfig {
        self.tenants.get(user).unwrap_or(&self.defaults)
    }
}

impl RulesLimits for ConfigLimits {
    fn ruler_evaluation_delay(&self, user: &str) -> Duration {
        Duration::from_nanos(self.for_user(user).ruler_evaluation_delay_duration.0.max(0) as u64)
    }
    fn ruler_evaluation_consistency_max_delay(&self, user: &str) -> Duration {
        Duration::from_nanos(
            self.for_user(user)
                .ruler_evaluation_consistency_max_delay
                .0
                .max(0) as u64,
        )
    }
    fn ruler_tenant_shard_size(&self, user: &str) -> i64 {
        self.for_user(user).ruler_tenant_shard_size
    }
    fn ruler_max_rule_groups_per_tenant(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.for_user(user);
        limits
            .ruler_max_rule_groups_per_tenant_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rule_groups_per_tenant)
    }
    fn ruler_max_rule_groups_per_tenant_by_namespace_configured(
        &self,
        user: &str,
        namespace: &str,
    ) -> bool {
        self.for_user(user)
            .ruler_max_rule_groups_per_tenant_by_namespace
            .contains_key(namespace)
    }
    fn ruler_max_rules_per_rule_group(&self, user: &str, namespace: &str) -> i64 {
        let limits = self.for_user(user);
        limits
            .ruler_max_rules_per_rule_group_by_namespace
            .get(namespace)
            .copied()
            .unwrap_or(limits.ruler_max_rules_per_rule_group)
    }
    fn ruler_recording_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_recording_rules_evaluation_enabled
    }
    fn ruler_alerting_rules_evaluation_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_alerting_rules_evaluation_enabled
    }
    fn ruler_sync_rules_on_changes_enabled(&self, user: &str) -> bool {
        self.for_user(user).ruler_sync_rules_on_changes_enabled
    }
    fn ruler_protected_namespaces(&self, user: &str) -> Vec<String> {
        self.for_user(user).ruler_protected_namespaces.0.clone()
    }
    fn ruler_max_independent_rule_evaluation_concurrency_per_tenant(&self, user: &str) -> i64 {
        self.for_user(user)
            .ruler_max_independent_rule_evaluation_concurrency_per_tenant
    }
    fn ruler_min_rule_evaluation_interval(&self, user: &str) -> Duration {
        Duration::from_nanos(
            self.for_user(user)
                .ruler_min_rule_evaluation_interval
                .0
                .max(0) as u64,
        )
    }
    fn ruler_max_rule_evaluation_results(&self, user: &str) -> i64 {
        self.for_user(user).ruler_max_rule_evaluation_results
    }
    fn name_validation_scheme(&self, user: &str) -> ValidationScheme {
        let scheme = match self.for_user(user).name_validation_scheme {
            mimir_config::NameValidationScheme::Unset => self.defaults.name_validation_scheme,
            scheme => scheme,
        };
        match scheme {
            mimir_config::NameValidationScheme::Utf8 => ValidationScheme::Utf8,
            _ => ValidationScheme::Legacy,
        }
    }
}

/// Series of a removed group, to be marked stale once `due_ms` passes
/// (Prometheus waits two group intervals before cleanupStaleSeries).
#[derive(Clone, Debug)]
pub struct PendingStaleSeries {
    pub generation: u64,
    pub awaiting_final: bool,
    pub stopped_ms: i64,
    pub due_ms: i64,
    pub query_offset: Duration,
    pub series: Vec<mimir_tsdb::labels::Labels>,
}

pub struct TenantManager {
    pub user: String,
    pub groups: Vec<RuleGroup>,
    published_groups: Vec<RuleGroupDesc>,
    pub last_reload_successful: bool,
    pub last_reload_successful_timestamp: Option<Instant>,
    pub config_updates_total: u64,
    pub running: bool,
    pub task: Option<JoinHandle<()>>,
    pub pending_stale: Vec<PendingStaleSeries>,
    pub registry: Arc<prometheus::Registry>,
    pub group_metrics: Arc<GroupMetrics>,
}

impl TenantManager {
    fn new(user: String) -> Self {
        let registry = Arc::new(prometheus::Registry::new());
        let group_metrics = Arc::new(GroupMetrics::new(Some(&registry)));
        Self {
            user,
            groups: Vec::new(),
            published_groups: Vec::new(),
            last_reload_successful: true,
            last_reload_successful_timestamp: None,
            config_updates_total: 0,
            running: false,
            task: None,
            pending_stale: Vec::new(),
            registry,
            group_metrics,
        }
    }
}

const SUMMARY_MAX_AGE: Duration = Duration::from_secs(600);
const SUMMARY_MAX_WINDOW_SAMPLES: usize = 8192;

struct SummaryState {
    count: u64,
    sum: f64,
    samples: VecDeque<(Instant, f64)>,
}

impl SummaryState {
    fn prune_expired(&mut self, now: Instant) {
        while let Some(&(ts, _)) = self.samples.front() {
            if now.saturating_duration_since(ts) > SUMMARY_MAX_AGE {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }
}

struct SummaryInner {
    desc: Desc,
    quantiles: Vec<f64>,
    state: Mutex<SummaryState>,
}

/// A label-less Prometheus summary with sliding-window quantiles over Go's
/// DefMaxAge (10 minutes), as prometheus.NewSummary in rules.NewGroupMetrics.
#[derive(Clone)]
pub struct RuleSummary(Arc<SummaryInner>);

impl RuleSummary {
    pub fn new(name: &str, help: &str, quantiles: &[f64]) -> Self {
        let desc = abort_on_invalid_metric(Desc::new(
            name.to_string(),
            help.to_string(),
            Vec::new(),
            HashMap::new(),
        ));
        Self(Arc::new(SummaryInner {
            desc,
            quantiles: quantiles.to_vec(),
            state: Mutex::new(SummaryState {
                count: 0,
                sum: 0.0,
                samples: VecDeque::new(),
            }),
        }))
    }

    pub fn observe(&self, value: f64) {
        let now = Instant::now();
        let mut state = self.0.state.lock();
        state.count += 1;
        state.sum += value;
        state.prune_expired(now);
        if state.samples.len() >= SUMMARY_MAX_WINDOW_SAMPLES {
            state.samples.pop_front();
        }
        state.samples.push_back((now, value));
    }

    pub fn sample_count(&self) -> u64 {
        self.0.state.lock().count
    }
}

impl Collector for RuleSummary {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.0.desc]
    }

    fn collect(&self) -> Vec<pb::MetricFamily> {
        let (count, sum, mut values) = {
            let mut state = self.0.state.lock();
            state.prune_expired(Instant::now());
            let values: Vec<f64> = state.samples.iter().map(|&(_, v)| v).collect();
            (state.count, state.sum, values)
        };
        values.sort_unstable_by(f64::total_cmp);
        let quantiles: Vec<pb::Quantile> = self
            .0
            .quantiles
            .iter()
            .map(|&q| {
                let value = if values.is_empty() {
                    f64::NAN
                } else {
                    let idx = ((q * (values.len() - 1) as f64).round() as usize).min(values.len() - 1);
                    values[idx]
                };
                quantile(q, value)
            })
            .collect();
        vec![family(
            &self.0.desc,
            pb::MetricType::SUMMARY,
            vec![summary_metric(Vec::new(), count, sum, quantiles)],
        )]
    }
}

fn quantile(q: f64, value: f64) -> pb::Quantile {
    let mut out = pb::Quantile::default();
    out.set_quantile(q);
    out.set_value(value);
    out
}

fn label_pair(name: &str, value: &str) -> pb::LabelPair {
    let mut pair = pb::LabelPair::default();
    pair.set_name(name.to_string());
    pair.set_value(value.to_string());
    pair
}

fn summary_metric(
    labels: Vec<pb::LabelPair>,
    count: u64,
    sum: f64,
    quantiles: Vec<pb::Quantile>,
) -> pb::Metric {
    let mut summary = pb::Summary::default();
    summary.set_sample_count(count);
    summary.set_sample_sum(sum);
    summary.set_quantile(quantiles.into());
    let mut metric = pb::Metric::default();
    metric.set_label(labels.into());
    metric.set_summary(summary);
    metric
}

fn family(desc: &Desc, kind: pb::MetricType, metrics: Vec<pb::Metric>) -> pb::MetricFamily {
    let mut out = pb::MetricFamily::default();
    out.set_name(desc.fq_name.clone());
    out.set_help(desc.help.clone());
    out.set_field_type(kind);
    out.set_metric(metrics.into());
    out
}

/// rules.Metrics of Prometheus (rules.NewGroupMetrics), minus the native
/// histogram variants which Mimir does not aggregate.
pub struct GroupMetrics {
    pub eval_duration: RuleSummary,
    pub iteration_duration: RuleSummary,
    pub iterations_missed: prometheus::CounterVec,
    pub iterations_scheduled: prometheus::CounterVec,
    pub eval_total: prometheus::CounterVec,
    pub eval_failures: prometheus::CounterVec,
    pub group_interval: prometheus::GaugeVec,
    pub group_last_eval_time: prometheus::GaugeVec,
    pub group_last_duration: prometheus::GaugeVec,
    pub group_last_rule_duration_sum: prometheus::GaugeVec,
    pub group_last_restore_duration: prometheus::GaugeVec,
    pub group_rules: prometheus::GaugeVec,
    pub group_samples: prometheus::GaugeVec,
}

fn rule_counter_vec(name: &str, help: &str, labels: &[&str]) -> prometheus::CounterVec {
    abort_on_invalid_metric(prometheus::CounterVec::new(
        prometheus::Opts::new(name, help),
        labels,
    ))
}

fn rule_gauge_vec(name: &str, help: &str) -> prometheus::GaugeVec {
    abort_on_invalid_metric(prometheus::GaugeVec::new(
        prometheus::Opts::new(name, help),
        &["rule_group"],
    ))
}

impl GroupMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let metrics = Self {
            eval_duration: RuleSummary::new(
                "prometheus_rule_evaluation_duration_seconds",
                "The duration for a rule to execute.",
                &[0.5, 0.9, 0.99],
            ),
            iteration_duration: RuleSummary::new(
                "prometheus_rule_group_duration_seconds",
                "The duration of rule group evaluations.",
                &[0.01, 0.05, 0.5, 0.9, 0.99],
            ),
            iterations_missed: rule_counter_vec(
                "prometheus_rule_group_iterations_missed_total",
                "The total number of rule group evaluations missed due to slow rule group evaluation.",
                &["rule_group"],
            ),
            iterations_scheduled: rule_counter_vec(
                "prometheus_rule_group_iterations_total",
                "The total number of scheduled rule group evaluations, whether executed or missed.",
                &["rule_group"],
            ),
            eval_total: rule_counter_vec(
                "prometheus_rule_evaluations_total",
                "The total number of rule evaluations.",
                &["rule_group"],
            ),
            eval_failures: rule_counter_vec(
                "prometheus_rule_evaluation_failures_total",
                "The total number of rule evaluation failures.",
                &["rule_group", "reason"],
            ),
            group_interval: rule_gauge_vec(
                "prometheus_rule_group_interval_seconds",
                "The interval of a rule group.",
            ),
            group_last_eval_time: rule_gauge_vec(
                "prometheus_rule_group_last_evaluation_timestamp_seconds",
                "The timestamp of the last rule group evaluation in seconds.",
            ),
            group_last_duration: rule_gauge_vec(
                "prometheus_rule_group_last_duration_seconds",
                "The duration of the last rule group evaluation.",
            ),
            group_last_rule_duration_sum: rule_gauge_vec(
                "prometheus_rule_group_last_rule_duration_sum_seconds",
                "The sum of time in seconds it took to evaluate each rule in the group regardless of concurrency. This should be higher than the group duration if rules are evaluated concurrently.",
            ),
            group_last_restore_duration: rule_gauge_vec(
                "prometheus_rule_group_last_restore_duration_seconds",
                "The duration of the last alert rules alerts restoration using the `ALERTS_FOR_STATE` series.",
            ),
            group_rules: rule_gauge_vec("prometheus_rule_group_rules", "The number of rules."),
            group_samples: rule_gauge_vec(
                "prometheus_rule_group_last_evaluation_samples",
                "The number of samples returned during the last rule group evaluation.",
            ),
        };
        if let Some(registry) = registry {
            let collectors: Vec<Box<dyn Collector>> = vec![
                Box::new(metrics.eval_duration.clone()),
                Box::new(metrics.iteration_duration.clone()),
                Box::new(metrics.iterations_missed.clone()),
                Box::new(metrics.iterations_scheduled.clone()),
                Box::new(metrics.eval_total.clone()),
                Box::new(metrics.eval_failures.clone()),
                Box::new(metrics.group_interval.clone()),
                Box::new(metrics.group_last_eval_time.clone()),
                Box::new(metrics.group_last_duration.clone()),
                Box::new(metrics.group_last_rule_duration_sum.clone()),
                Box::new(metrics.group_last_restore_duration.clone()),
                Box::new(metrics.group_rules.clone()),
                Box::new(metrics.group_samples.clone()),
            ];
            for collector in collectors {
                abort_on_invalid_metric(registry.register(collector));
            }
        }
        metrics
    }

    /// NewGroup: materializes the zero-valued children of one rule group and
    /// binds them to that group generation.
    pub fn group_handles(&self, key: &str) -> GroupMetricHandles {
        GroupMetricHandles {
            eval_duration: self.eval_duration.clone(),
            iteration_duration: self.iteration_duration.clone(),
            iterations_missed: self.iterations_missed.with_label_values(&[key]),
            iterations_scheduled: self.iterations_scheduled.with_label_values(&[key]),
            eval_total: self.eval_total.with_label_values(&[key]),
            eval_failures_user: self.eval_failures.with_label_values(&[key, "user"]),
            eval_failures_operator: self.eval_failures.with_label_values(&[key, "operator"]),
            group_last_eval_time: self.group_last_eval_time.with_label_values(&[key]),
            group_last_duration: self.group_last_duration.with_label_values(&[key]),
            group_last_rule_duration_sum: self.group_last_rule_duration_sum.with_label_values(&[key]),
            group_rules: self.group_rules.with_label_values(&[key]),
            group_samples: self.group_samples.with_label_values(&[key]),
            group_interval: self.group_interval.with_label_values(&[key]),
            restore_duration: Mutex::new(RestoreDuration {
                vec: self.group_last_restore_duration.clone(),
                key: key.to_string(),
                child: None,
                retired: false,
            }),
        }
    }

    /// Manager.Update: drops the label values of a removed rule group.
    pub fn delete_group(&self, key: &str) {
        let _ = self.iterations_missed.remove_label_values(&[key]);
        let _ = self.iterations_scheduled.remove_label_values(&[key]);
        let _ = self.eval_total.remove_label_values(&[key]);
        let _ = self.eval_failures.remove_label_values(&[key, "user"]);
        let _ = self.eval_failures.remove_label_values(&[key, "operator"]);
        let _ = self.group_interval.remove_label_values(&[key]);
        let _ = self.group_last_eval_time.remove_label_values(&[key]);
        let _ = self.group_last_duration.remove_label_values(&[key]);
        let _ = self.group_rules.remove_label_values(&[key]);
        let _ = self.group_samples.remove_label_values(&[key]);
        let _ = self.group_last_rule_duration_sum.remove_label_values(&[key]);
        let _ = self.group_last_restore_duration.remove_label_values(&[key]);
    }
}

struct RestoreDuration {
    vec: prometheus::GaugeVec,
    key: String,
    child: Option<prometheus::Gauge>,
    retired: bool,
}

/// The metric children of one rule group generation. Handles stay valid
/// after the children are deleted from their vectors, so a retiring
/// generation can never re-create or delete the children of a later one.
pub struct GroupMetricHandles {
    pub eval_duration: RuleSummary,
    pub iteration_duration: RuleSummary,
    pub iterations_missed: prometheus::Counter,
    pub iterations_scheduled: prometheus::Counter,
    pub eval_total: prometheus::Counter,
    pub eval_failures_user: prometheus::Counter,
    pub eval_failures_operator: prometheus::Counter,
    pub group_last_eval_time: prometheus::Gauge,
    pub group_last_duration: prometheus::Gauge,
    pub group_last_rule_duration_sum: prometheus::Gauge,
    pub group_rules: prometheus::Gauge,
    pub group_samples: prometheus::Gauge,
    pub group_interval: prometheus::Gauge,
    restore_duration: Mutex<RestoreDuration>,
}

impl GroupMetricHandles {
    pub fn eval_failure(&self, reason: &str) -> &prometheus::Counter {
        if reason == "user" {
            &self.eval_failures_user
        } else {
            &self.eval_failures_operator
        }
    }

    pub fn set_restore_duration(&self, seconds: f64) {
        let mut state = self.restore_duration.lock();
        if state.retired {
            return;
        }
        if state.child.is_none() {
            state.child = Some(state.vec.with_label_values(&[&state.key]));
        }
        if let Some(child) = &state.child {
            child.set(seconds);
        }
    }

    fn retire(&self) {
        self.restore_duration.lock().retired = true;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AggregateKind {
    Summary,
    Counter,
    Gauge,
}

struct AggregatedFamily {
    name: &'static str,
    help: &'static str,
    labels: &'static [&'static str],
    source: &'static str,
    kind: AggregateKind,
}

const AGGREGATED_FAMILIES: [AggregatedFamily; 13] = [
    AggregatedFamily {
        name: "cortex_prometheus_rule_evaluation_duration_seconds",
        help: "The duration for a rule to execute.",
        labels: &[],
        source: "prometheus_rule_evaluation_duration_seconds",
        kind: AggregateKind::Summary,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_duration_seconds",
        help: "The duration of rule group evaluations.",
        labels: &[],
        source: "prometheus_rule_group_duration_seconds",
        kind: AggregateKind::Summary,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_last_restore_duration_seconds",
        help: "The duration of the last alert rules alerts restoration using the `ALERTS_FOR_STATE` series across all rule groups.",
        labels: &[],
        source: "prometheus_rule_group_last_restore_duration_seconds",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_iterations_missed_total",
        help: "The total number of rule group evaluations missed due to slow rule group evaluation.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_iterations_missed_total",
        kind: AggregateKind::Counter,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_iterations_total",
        help: "The total number of scheduled rule group evaluations, whether executed or missed.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_iterations_total",
        kind: AggregateKind::Counter,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_evaluations_total",
        help: "The total number of rule evaluations.",
        labels: &["rule_group"],
        source: "prometheus_rule_evaluations_total",
        kind: AggregateKind::Counter,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_evaluation_failures_total",
        help: "The total number of rule evaluation failures.",
        labels: &["rule_group", "reason"],
        source: "prometheus_rule_evaluation_failures_total",
        kind: AggregateKind::Counter,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_interval_seconds",
        help: "The interval of a rule group.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_interval_seconds",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_last_evaluation_timestamp_seconds",
        help: "The timestamp of the last rule group evaluation in seconds.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_last_evaluation_timestamp_seconds",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_last_duration_seconds",
        help: "The duration of the last rule group evaluation.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_last_duration_seconds",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_last_rule_duration_sum_seconds",
        help: "The sum of time in seconds it took to evaluate each rule in the group regardless of concurrency. This should be higher than the group duration if rules are evaluated concurrently.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_last_rule_duration_sum_seconds",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_rule_group_rules",
        help: "The number of rules.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_rules",
        kind: AggregateKind::Gauge,
    },
    AggregatedFamily {
        name: "cortex_prometheus_last_evaluation_samples",
        help: "The number of samples returned during the last rule group evaluation.",
        labels: &["rule_group"],
        source: "prometheus_rule_group_last_evaluation_samples",
        kind: AggregateKind::Gauge,
    },
];

type UserRegistries = Arc<RwLock<HashMap<String, Arc<prometheus::Registry>>>>;

/// Aggregates the per-tenant rule group registries into the per-user
/// cortex_prometheus_* families (ManagerMetrics.Collect).
struct ManagerMetricsCollector {
    users: UserRegistries,
    descs: Vec<Desc>,
}

impl ManagerMetricsCollector {
    fn new(users: UserRegistries) -> Self {
        let descs = AGGREGATED_FAMILIES
            .iter()
            .map(|spec| {
                let mut labels = vec!["user".to_string()];
                labels.extend(spec.labels.iter().map(|l| l.to_string()));
                abort_on_invalid_metric(Desc::new(
                    spec.name.to_string(),
                    spec.help.to_string(),
                    labels,
                    HashMap::new(),
                ))
            })
            .collect();
        Self { users, descs }
    }
}

fn metric_label_values(metric: &pb::Metric, names: &[&str]) -> Option<Vec<String>> {
    names
        .iter()
        .map(|name| {
            metric
                .get_label()
                .iter()
                .find(|label| label.get_name() == *name)
                .map(|label| label.get_value().to_string())
        })
        .collect()
}

fn sorted_labels(user: &str, names: &[&str], values: &[String]) -> Vec<pb::LabelPair> {
    let mut pairs: Vec<(&str, &str)> = vec![("user", user)];
    pairs.extend(names.iter().copied().zip(values.iter().map(String::as_str)));
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    pairs.into_iter().map(|(n, v)| label_pair(n, v)).collect()
}

impl Collector for ManagerMetricsCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<pb::MetricFamily> {
        let mut registries: Vec<(String, Arc<prometheus::Registry>)> = self
            .users
            .read()
            .iter()
            .map(|(user, registry)| (user.clone(), Arc::clone(registry)))
            .collect();
        registries.sort_by(|a, b| a.0.cmp(&b.0));
        let tenants: Vec<(String, Vec<pb::MetricFamily>)> = registries
            .into_iter()
            .map(|(user, registry)| (user, registry.gather()))
            .collect();

        let mut out = Vec::new();
        for (spec, desc) in AGGREGATED_FAMILIES.iter().zip(&self.descs) {
            let mut metrics = Vec::new();
            for (user, families) in &tenants {
                let source: &[pb::Metric] = families
                    .iter()
                    .find(|f| f.get_name() == spec.source)
                    .map(|f| f.get_metric())
                    .unwrap_or_default();
                match spec.kind {
                    AggregateKind::Summary => {
                        let mut count = 0u64;
                        let mut sum = 0.0;
                        let mut quantiles: BTreeMap<u64, (f64, f64)> = BTreeMap::new();
                        for metric in source {
                            let summary = metric.get_summary();
                            count += summary.get_sample_count();
                            sum += summary.get_sample_sum();
                            for q in summary.get_quantile() {
                                quantiles
                                    .entry(q.get_quantile().to_bits())
                                    .or_insert((q.get_quantile(), 0.0))
                                    .1 += q.get_value();
                            }
                        }
                        metrics.push(summary_metric(
                            sorted_labels(user, &[], &[]),
                            count,
                            sum,
                            quantiles.into_values().map(|(q, v)| quantile(q, v)).collect(),
                        ));
                    }
                    AggregateKind::Counter | AggregateKind::Gauge => {
                        let mut sums: BTreeMap<Vec<String>, f64> = BTreeMap::new();
                        for metric in source {
                            let Some(values) = metric_label_values(metric, spec.labels) else {
                                continue;
                            };
                            let value = if spec.kind == AggregateKind::Counter {
                                metric.get_counter().get_value()
                            } else {
                                metric.get_gauge().get_value()
                            };
                            *sums.entry(values).or_insert(0.0) += value;
                        }
                        for (values, value) in sums {
                            let mut metric = pb::Metric::default();
                            metric.set_label(sorted_labels(user, spec.labels, &values).into());
                            if spec.kind == AggregateKind::Counter {
                                let mut counter = pb::Counter::default();
                                counter.set_value(value);
                                metric.set_counter(counter);
                            } else {
                                let mut gauge = pb::Gauge::default();
                                gauge.set_value(value);
                                metric.set_gauge(gauge);
                            }
                            metrics.push(metric);
                        }
                    }
                }
            }
            if metrics.is_empty() {
                continue;
            }
            let kind = match spec.kind {
                AggregateKind::Summary => pb::MetricType::SUMMARY,
                AggregateKind::Counter => pb::MetricType::COUNTER,
                AggregateKind::Gauge => pb::MetricType::GAUGE,
            };
            out.push(family(desc, kind, metrics));
        }
        out
    }
}

pub struct ManagerMetrics {
    pub users: UserRegistries,
    pub managers_total: prometheus::Gauge,
    pub last_reload_successful: prometheus::GaugeVec,
    pub last_reload_successful_timestamp: prometheus::GaugeVec,
    pub config_updates_total: prometheus::CounterVec,
}

impl ManagerMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let metrics = Self {
            users: Arc::new(RwLock::new(HashMap::new())),
            managers_total: make_gauge(
                "cortex_ruler_managers_total",
                "Total number of managers registered and running in the ruler",
            ),
            last_reload_successful: make_gauge_vec(
                "cortex_ruler_config_last_reload_successful",
                "Boolean set to 1 whenever the last configuration reload attempt was successful.",
            ),
            last_reload_successful_timestamp: make_gauge_vec(
                "cortex_ruler_config_last_reload_successful_seconds",
                "Timestamp of the last successful configuration reload.",
            ),
            config_updates_total: make_counter_vec(
                "cortex_ruler_config_updates_total",
                "Total number of config updates triggered by a user",
            ),
        };
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(metrics.managers_total.clone()));
            let _ = registry.register(Box::new(metrics.last_reload_successful.clone()));
            let _ = registry.register(Box::new(metrics.last_reload_successful_timestamp.clone()));
            let _ = registry.register(Box::new(metrics.config_updates_total.clone()));
            let _ = registry.register(Box::new(ManagerMetricsCollector::new(Arc::clone(&metrics.users))));
        }
        metrics
    }

    pub fn add_user_registry(&self, user: &str, registry: Arc<prometheus::Registry>) {
        self.users.write().insert(user.to_string(), registry);
    }

    pub fn remove_user_registry(&self, user: &str) {
        self.users.write().remove(user);
    }

    pub fn has_user_registry(&self, user: &str) -> bool {
        self.users.read().contains_key(user)
    }

    pub fn gather_per_user(&self) -> Vec<(String, Vec<prometheus::proto::MetricFamily>)> {
        self.users
            .read()
            .iter()
            .map(|(user, registry)| (user.clone(), registry.gather()))
            .collect()
    }
}

fn abort_on_invalid_metric<T>(value: Result<T, prometheus::Error>) -> T {
    match value {
        Ok(value) => value,
        Err(_) => std::process::abort(),
    }
}

fn make_gauge(name: &str, help: &str) -> prometheus::Gauge {
    abort_on_invalid_metric(prometheus::Gauge::new(name, help))
}

fn make_gauge_vec(name: &str, help: &str) -> prometheus::GaugeVec {
    abort_on_invalid_metric(prometheus::GaugeVec::new(
        prometheus::Opts::new(name, help),
        &["user"],
    ))
}

fn make_counter_vec(name: &str, help: &str) -> prometheus::CounterVec {
    abort_on_invalid_metric(prometheus::CounterVec::new(
        prometheus::Opts::new(name, help),
        &["user"],
    ))
}

struct TenantCoord {
    latest_seq: u64,
    mapper_mu: Arc<parking_lot::Mutex<()>>,
    in_flight: usize,
    deferred_cleanup: bool,
}

impl TenantCoord {
    fn new(seq: u64) -> Self {
        Self {
            latest_seq: seq,
            mapper_mu: Arc::new(parking_lot::Mutex::new(())),
            in_flight: 0,
            deferred_cleanup: false,
        }
    }
}

#[derive(Default)]
struct CoordState {
    next_seq: u64,
    tenants: HashMap<String, TenantCoord>,
}

impl CoordState {
    fn alloc_seq(&mut self) -> u64 {
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        self.next_seq
    }

    fn latest_seq(&self, user: &str) -> u64 {
        self.tenants.get(user).map(|t| t.latest_seq).unwrap_or(0)
    }

    fn total_in_flight(&self) -> usize {
        self.tenants.values().map(|t| t.in_flight).sum()
    }
}

struct PendingRemoval {
    user: String,
    seq: u64,
    manager: Option<TenantManager>,
    mapper_mu: Option<Arc<parking_lot::Mutex<()>>>,
    defer_disk_cleanup: bool,
}

struct InFlightTenantGuard<'a> {
    manager: &'a DefaultMultiTenantManager,
    user: String,
    seq: u64,
    mapper_mu: Arc<parking_lot::Mutex<()>>,
}

impl Drop for InFlightTenantGuard<'_> {
    fn drop(&mut self) {
        let should_cleanup = {
            let mut coord = self.manager.coord.lock();
            coord
                .tenants
                .get_mut(&self.user)
                .is_some_and(|entry| {
                    entry.in_flight = entry.in_flight.saturating_sub(1);
                    entry.in_flight == 0 && entry.deferred_cleanup
                })
        };
        if should_cleanup {
            let _disk_guard = self.mapper_mu.lock();
            let do_wipe = {
                let mut coord = self.manager.coord.lock();
                let managers = self.manager.user_managers.read();
                let still_deferred = coord
                    .tenants
                    .get(&self.user)
                    .is_some_and(|e| e.in_flight == 0 && e.deferred_cleanup);
                if still_deferred && !managers.contains_key(&self.user) {
                    if let Some(entry) = coord.tenants.get_mut(&self.user) {
                        entry.deferred_cleanup = false;
                    }
                    true
                } else {
                    false
                }
            };
            if do_wipe {
                self.manager.mapper.cleanup_user(&self.user);
            }
        }
    }
}

fn canonical_rule_groups(groups: &[RuleGroupDesc]) -> Vec<RuleGroupDesc> {
    let mut out = groups.to_vec();
    out.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    out
}

pub struct DefaultMultiTenantManager {
    pub cfg: Config,
    pub limits: Arc<dyn RulesLimits>,
    pub mapper: RuleMapper,
    pub queryable: Arc<dyn RuleQueryable>,
    pub pusher: Option<Arc<dyn RulePusher>>,
    pub query_stats: Arc<dyn RuleQueryStatsRecorder>,
    pub eval_metrics: Option<crate::query::RuleEvalMetrics>,
    pub user_managers: RwLock<HashMap<String, TenantManager>>,
    coord: parking_lot::Mutex<CoordState>,
    stopped: std::sync::atomic::AtomicBool,
    lifecycle_gen: std::sync::atomic::AtomicU64,
    pub notifiers: RwLock<HashSet<String>>,
    pub alert_notifier: RwLock<Option<Arc<dyn crate::notifier::AlertNotifier>>>,
    pub manager_metrics: ManagerMetrics,
    pub running: RwLock<bool>,
    pub evaluation_interval: Duration,
    pub outage_tolerance: Duration,
    pub for_grace_period: Duration,
    pub resend_delay: Duration,
    pub external_url: String,
    pub evaluator_enabled: bool,
    pub group_generation: std::sync::atomic::AtomicU64,
}

impl DefaultMultiTenantManager {
    pub fn new(
        cfg: Config,
        limits: Arc<dyn RulesLimits>,
        queryable: Arc<dyn RuleQueryable>,
        pusher: Option<Arc<dyn RulePusher>>,
        query_stats: Arc<dyn RuleQueryStatsRecorder>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        let cfg_write_enabled = cfg.rule_evaluation_write_enabled;
        Self {
            mapper: RuleMapper::new(cfg.rule_path.clone()),
            evaluation_interval: cfg.evaluation_interval,
            outage_tolerance: cfg.outage_tolerance,
            for_grace_period: cfg.for_grace_period,
            resend_delay: cfg.resend_delay,
            external_url: cfg.external_url.clone(),
            cfg,
            limits,
            queryable,
            pusher: if cfg_write_enabled { pusher } else { None },
            query_stats,
            eval_metrics: registry.map(|registry| crate::query::RuleEvalMetrics::new(Some(registry))),
            user_managers: RwLock::new(HashMap::new()),
            coord: parking_lot::Mutex::new(CoordState::default()),
            stopped: std::sync::atomic::AtomicBool::new(false),
            lifecycle_gen: std::sync::atomic::AtomicU64::new(0),
            notifiers: RwLock::new(HashSet::new()),
            alert_notifier: RwLock::new(None),
            manager_metrics: ManagerMetrics::new(registry),
            running: RwLock::new(false),
            evaluator_enabled: true,
            group_generation: std::sync::atomic::AtomicU64::new(1),
        }
    }

    pub fn set_notifier(&self, notifier: Option<Arc<dyn crate::notifier::AlertNotifier>>) {
        *self.alert_notifier.write() = notifier;
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Marks the manager as stopping and advances its lifecycle epoch so in-flight
    /// blocking sync jobs cannot map further tenants or publish managers during/after shutdown.
    pub fn mark_stopping(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Release);
        self.lifecycle_gen
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    fn detach_removed_tenant_locked(
        &self,
        user: &str,
        seq: u64,
        coord: &mut CoordState,
        managers: &mut HashMap<String, TenantManager>,
    ) -> PendingRemoval {
        let entry = coord
            .tenants
            .entry(user.to_string())
            .or_insert_with(|| TenantCoord::new(seq));
        entry.latest_seq = seq;
        let mapper_mu = Arc::clone(&entry.mapper_mu);
        let defer_disk_cleanup = entry.in_flight > 0;
        if defer_disk_cleanup {
            entry.deferred_cleanup = true;
        }
        let removed = managers.remove(user);
        self.notifiers.write().remove(user);
        let _ = self
            .manager_metrics
            .last_reload_successful
            .remove_label_values(&[user]);
        let _ = self
            .manager_metrics
            .last_reload_successful_timestamp
            .remove_label_values(&[user]);
        let _ = self
            .manager_metrics
            .config_updates_total
            .remove_label_values(&[user]);
        self.manager_metrics.manager_metrics_remove(user);
        PendingRemoval {
            user: user.to_string(),
            seq,
            manager: removed,
            mapper_mu: Some(mapper_mu),
            defer_disk_cleanup,
        }
    }

    pub fn stop_user_manager(&self, user: &str) {
        let pending = {
            let mut coord = self.coord.lock();
            let mut managers = self.user_managers.write();
            let seq = coord.alloc_seq();
            let pending = self.detach_removed_tenant_locked(user, seq, &mut coord, &mut managers);
            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            pending
        };
        self.finish_pending_removal(pending);
    }

    pub fn sync_full_rule_groups(&self, rule_groups: &RuleGroupsByUser) {
        let start_lifecycle = self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire);
        if self.is_stopped() {
            return;
        }
        let mut cloned = rule_groups.clone();
        if !self.cfg.tenant_federation.enabled {
            remove_federated_rule_groups(&mut cloned);
        }
        let (filtered, _empty) = filter_rule_groups_by_not_empty_users(&cloned);
        let mut desired_users: Vec<String> = filtered.keys().cloned().collect();
        desired_users.sort();

        // Admit the entire snapshot (desired updates AND absent/pending removals) atomically
        // under coord + user_managers locks so overlapping full/partial syncs are strictly
        // ordered by admission sequence (F5).
        let (admitted, pending_removals) = {
            let mut coord = self.coord.lock();
            let mut managers = self.user_managers.write();
            if self.is_stopped()
                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire) != start_lifecycle
            {
                return;
            }
            let my_seq = coord.alloc_seq();

            let mut absent_users: Vec<String> = managers
                .keys()
                .chain(coord.tenants.keys())
                .filter(|user| !filtered.contains_key(*user))
                .cloned()
                .collect();
            absent_users.sort();
            absent_users.dedup();

            let mut removals = Vec::with_capacity(absent_users.len());
            for user in absent_users {
                removals.push(self.detach_removed_tenant_locked(
                    &user,
                    my_seq,
                    &mut coord,
                    &mut managers,
                ));
            }

            let mut admitted = Vec::with_capacity(desired_users.len());
            for user in &desired_users {
                let entry = coord
                    .tenants
                    .entry(user.clone())
                    .or_insert_with(|| TenantCoord::new(my_seq));
                entry.latest_seq = my_seq;
                entry.in_flight += 1;
                entry.deferred_cleanup = false;
                admitted.push(InFlightTenantGuard {
                    manager: self,
                    user: user.clone(),
                    seq: my_seq,
                    mapper_mu: Arc::clone(&entry.mapper_mu),
                });
            }

            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            (admitted, removals)
        };

        for rem in pending_removals {
            self.finish_pending_removal(rem);
        }

        for guard in admitted {
            if self.is_stopped()
                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire) != start_lifecycle
            {
                return;
            }
            if let Some(groups) = filtered.get(&guard.user) {
                self.sync_rules_for_admitted_user(
                    &guard.user,
                    groups,
                    start_lifecycle,
                    guard.seq,
                    &guard.mapper_mu,
                );
            }
        }
    }

    pub fn sync_partial_rule_groups(&self, rule_groups: &RuleGroupsByUser) {
        let start_lifecycle = self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire);
        if self.is_stopped() {
            return;
        }
        let mut cloned = rule_groups.clone();
        if !self.cfg.tenant_federation.enabled {
            remove_federated_rule_groups(&mut cloned);
        }
        let (filtered, removed_set) = filter_rule_groups_by_not_empty_users(&cloned);
        let mut desired_users: Vec<String> = filtered.keys().cloned().collect();
        desired_users.sort();
        let mut removed: Vec<String> = removed_set.into_iter().collect();
        removed.sort();

        let (admitted, pending_removals) = {
            let mut coord = self.coord.lock();
            let mut managers = self.user_managers.write();
            if self.is_stopped()
                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire) != start_lifecycle
            {
                return;
            }
            let my_seq = coord.alloc_seq();

            let mut removals = Vec::with_capacity(removed.len());
            for user in removed {
                removals.push(self.detach_removed_tenant_locked(
                    &user,
                    my_seq,
                    &mut coord,
                    &mut managers,
                ));
            }

            let mut admitted = Vec::with_capacity(desired_users.len());
            for user in &desired_users {
                let entry = coord
                    .tenants
                    .entry(user.clone())
                    .or_insert_with(|| TenantCoord::new(my_seq));
                entry.latest_seq = my_seq;
                entry.in_flight += 1;
                entry.deferred_cleanup = false;
                admitted.push(InFlightTenantGuard {
                    manager: self,
                    user: user.clone(),
                    seq: my_seq,
                    mapper_mu: Arc::clone(&entry.mapper_mu),
                });
            }

            self.manager_metrics
                .managers_total
                .set(managers.len() as f64);
            (admitted, removals)
        };

        for rem in pending_removals {
            self.finish_pending_removal(rem);
        }

        for guard in admitted {
            if self.is_stopped()
                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire) != start_lifecycle
            {
                return;
            }
            if let Some(groups) = filtered.get(&guard.user) {
                self.sync_rules_for_admitted_user(
                    &guard.user,
                    groups,
                    start_lifecycle,
                    guard.seq,
                    &guard.mapper_mu,
                );
            }
        }
    }

    fn new_group(&self, user: &str, desc: &RuleGroupDesc) -> RuleGroup {
        let file = self.mapper.file_for(user, &desc.namespace);
        let mut group = RuleGroup::from_desc(desc, file, false);
        group.default_query_offset = self.limits.ruler_evaluation_delay(user);
        group.outage_tolerance = self.outage_tolerance;
        group.for_grace_period = self.for_grace_period;
        group.generation = self
            .group_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        group
    }

    /// Manager.Update: unchanged groups keep running with their state,
    /// changed groups copy state from the group they replace, and removed
    /// groups have their series marked stale after two intervals.
    fn update_groups(&self, manager: &mut TenantManager, user: &str, groups: &[RuleGroupDesc]) {
        let mut old: HashMap<String, RuleGroup> = std::mem::take(&mut manager.groups)
            .into_iter()
            .map(|g| (g.key(), g))
            .collect();
        let mut new_groups = Vec::with_capacity(groups.len());
        for desc in groups {
            let mut group = self.new_group(user, desc);
            match old.remove(&group.key()) {
                Some(old_group) if old_group.equals(&group) => new_groups.push(old_group),
                Some(old_group) => {
                    group.copy_state(&old_group);
                    new_groups.push(group);
                }
                None => new_groups.push(group),
            }
        }
        let group_metrics = Arc::clone(&manager.group_metrics);
        for group in &mut new_groups {
            let handles = match &group.metrics {
                Some(handles) => Arc::clone(handles),
                None => {
                    let handles = Arc::new(group_metrics.group_handles(&group.key()));
                    group.metrics = Some(Arc::clone(&handles));
                    handles
                }
            };
            handles.group_rules.set(group.rules.len() as f64);
            handles
                .group_interval
                .set(group.effective_interval(self.evaluation_interval).as_secs_f64());
        }
        let now_ms = current_unix_millis();
        for (key, removed) in old {
            if let Some(handles) = &removed.metrics {
                handles.retire();
            }
            group_metrics.delete_group(&key);
            let interval = removed.effective_interval(self.evaluation_interval);
            let series = removed.series_to_mark_stale();
            if series.is_empty() && !removed.evaluating {
                continue;
            }
            manager.pending_stale.push(PendingStaleSeries {
                generation: removed.generation,
                awaiting_final: removed.evaluating,
                stopped_ms: now_ms,
                due_ms: if removed.evaluating {
                    i64::MAX
                } else {
                    now_ms + 2 * interval.as_millis() as i64
                },
                query_offset: removed.effective_query_offset(),
                series,
            });
        }
        manager.groups = new_groups;
    }

    fn sync_rules_for_admitted_user(
        &self,
        user: &str,
        groups: &[RuleGroupDesc],
        start_lifecycle: u64,
        my_seq: u64,
        mapper_mu: &Arc<parking_lot::Mutex<()>>,
    ) {
        let is_superseded = || -> bool {
            self.is_stopped()
                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire) != start_lifecycle
                || self.coord.lock().latest_seq(user) != my_seq
        };
        if is_superseded() {
            return;
        }
        let formatted: Vec<FormattedRuleGroup> =
            groups.iter().map(FormattedRuleGroup::from_proto).collect();

        // Serialize disk mapping per-tenant (F7) so one slow filesystem mount never stalls
        // other tenants or blocks shutdown past its deadline.
        let map_result = {
            let _disk_guard = mapper_mu.lock();
            if is_superseded() {
                return;
            }
            self.mapper.map_rules(user, &formatted)
        };

        match map_result {
            Ok((disk_updated, _files)) => {
                if is_superseded() {
                    return;
                }
                let default_offset = self.limits.ruler_evaluation_delay(user);
                let canonical = canonical_rule_groups(groups);

                // Prepare or refresh the notifier outside manager locks so slow setup for one
                // tenant never stalls unrelated tenants' rule lookups, AND run it even when
                // rule files are unchanged so notifier-only config changes take effect.
                let notifier = self.alert_notifier.read().clone();
                if let Some(ref notifier) = notifier {
                    if let Err(error) = notifier.ensure_tenant_for_seq(user, my_seq) {
                        let remove_stale_notifier = {
                            let mut coord = self.coord.lock();
                            let mut managers = self.user_managers.write();
                            let superseded = self.is_stopped()
                                || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire)
                                    != start_lifecycle
                                || coord.latest_seq(user) != my_seq;
                            if !superseded {
                                let has_manager = if let Some(manager) = managers.get_mut(user) {
                                    manager.last_reload_successful = false;
                                    true
                                } else {
                                    false
                                };
                                self.manager_metrics
                                    .last_reload_successful
                                    .with_label_values(&[user])
                                    .set(0.0);
                                tracing::error!(%error, user, "unable to create rule manager notifier");
                                !has_manager
                            } else {
                                if self.is_stopped() {
                                    if let Some(entry) = coord.tenants.get_mut(user) {
                                        entry.deferred_cleanup = true;
                                    }
                                }
                                false
                            }
                        };
                        if remove_stale_notifier {
                            notifier.remove_tenant_for_seq(user, my_seq);
                        }
                        return;
                    }
                }

                let rollback_on_stop = {
                    let mut coord = self.coord.lock();
                    let mut managers = self.user_managers.write();
                    let stopped = self.is_stopped()
                        || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire)
                            != start_lifecycle;
                    let latest = coord.latest_seq(user);
                    if latest != my_seq {
                        // A newer sync or removal owns disk, notifier, and publication (F5/F10/F11).
                        false
                    } else if stopped {
                        if let Some(entry) = coord.tenants.get_mut(user) {
                            entry.deferred_cleanup = true;
                        }
                        !managers.contains_key(user)
                    } else {
                        // Compare against the last successfully published manager rules, NOT
                        // just disk file diffs, so two overlapping reloads of the same revision
                        // can never skip publishing into a manager still running older rules (F9).
                        let unchanged = managers.get_mut(user).is_some_and(|manager| {
                            for group in &mut manager.groups {
                                group.default_query_offset = default_offset;
                            }
                            !disk_updated
                                && manager.published_groups == canonical
                                && manager.config_updates_total > 0
                                && manager.last_reload_successful
                        });
                        if unchanged {
                            if notifier.is_some() {
                                self.notifiers.write().insert(user.to_string());
                            }
                        } else {
                            let manager = match managers.entry(user.to_string()) {
                                Entry::Occupied(entry) => entry.into_mut(),
                                Entry::Vacant(entry) => {
                                    let created = TenantManager::new(user.to_string());
                                    self.manager_metrics
                                        .add_user_registry(user, Arc::clone(&created.registry));
                                    entry.insert(created)
                                }
                            };
                            for group in &mut manager.groups {
                                group.default_query_offset = default_offset;
                            }
                            self.update_groups(manager, user, groups);
                            manager.published_groups = canonical;
                            if notifier.is_some() {
                                self.notifiers.write().insert(user.to_string());
                            }
                            manager.last_reload_successful = true;
                            manager.last_reload_successful_timestamp = Some(Instant::now());
                            manager.config_updates_total += 1;
                            self.manager_metrics
                                .managers_total
                                .set(managers.len() as f64);
                            self.manager_metrics
                                .last_reload_successful
                                .with_label_values(&[user])
                                .set(1.0);
                            self.manager_metrics
                                .last_reload_successful_timestamp
                                .with_label_values(&[user])
                                .set(current_unix_seconds());
                            self.manager_metrics
                                .config_updates_total
                                .with_label_values(&[user])
                                .inc();
                        }
                        false
                    }
                };
                if rollback_on_stop {
                    if let Some(notifier) = notifier {
                        notifier.remove_tenant_for_seq(user, my_seq);
                    }
                }
            }
            Err(error) => {
                // Validate ownership and commit failure state + metric atomically under
                // coord + user_managers locks so a stale failure never overwrites a newer
                // replacement or recreates a removed tenant's series (F10).
                let coord = self.coord.lock();
                let mut managers = self.user_managers.write();
                if self.is_stopped()
                    || self.lifecycle_gen.load(std::sync::atomic::Ordering::Acquire)
                        != start_lifecycle
                    || coord.latest_seq(user) != my_seq
                {
                    return;
                }
                if let Some(manager) = managers.get_mut(user) {
                    manager.last_reload_successful = false;
                }
                self.manager_metrics
                    .last_reload_successful
                    .with_label_values(&[user])
                    .set(0.0);
                tracing::error!(%error, user, "unable to map rule files");
            }
        }
    }

    fn finish_pending_removal_in_memory(&self, rem: PendingRemoval) -> Option<PendingRemoval> {
        if let Some(manager) = rem.manager {
            if let Some(task) = manager.task {
                task.abort();
            }
        }
        if let Some(notifier) = self.alert_notifier.read().clone() {
            notifier.remove_tenant_for_seq(&rem.user, rem.seq);
        }
        if rem.defer_disk_cleanup || rem.mapper_mu.is_none() {
            return None;
        }
        Some(PendingRemoval {
            user: rem.user,
            seq: rem.seq,
            manager: None,
            mapper_mu: rem.mapper_mu,
            defer_disk_cleanup: false,
        })
    }

    fn cleanup_pending_removal_disk(&self, rem: PendingRemoval) {
        let Some(mapper_mu) = rem.mapper_mu else {
            return;
        };
        let disk_guard = if self.is_stopped() {
            match mapper_mu.try_lock() {
                Some(g) => Some(g),
                None => {
                    if let Some(entry) = self.coord.lock().tenants.get_mut(&rem.user) {
                        entry.deferred_cleanup = true;
                    }
                    None
                }
            }
        } else {
            Some(mapper_mu.lock())
        };
        if let Some(_disk_guard) = disk_guard {
            let still_removed = {
                let coord = self.coord.lock();
                let managers = self.user_managers.read();
                coord.latest_seq(&rem.user) == rem.seq && !managers.contains_key(&rem.user)
            };
            if still_removed {
                self.mapper.cleanup_user(&rem.user);
            }
        }
    }

    fn finish_pending_removal(&self, rem: PendingRemoval) {
        if let Some(disk_rem) = self.finish_pending_removal_in_memory(rem) {
            self.cleanup_pending_removal_disk(disk_rem);
        }
    }

    pub fn start(&self) {
        self.stopped
            .store(false, std::sync::atomic::Ordering::Release);
        self.lifecycle_gen
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let mut running = self.running.write();
        if *running {
            return;
        }
        *running = true;
        drop(running);
        let mut managers = self.user_managers.write();
        for manager in managers.values_mut() {
            manager.running = true;
        }
    }

    fn stop_in_memory(&self) -> (Vec<PendingRemoval>, bool) {
        self.mark_stopping();
        *self.running.write() = false;
        let (pending_removals, any_in_flight) = {
            let mut coord = self.coord.lock();
            let mut managers = self.user_managers.write();
            let stop_seq = coord.alloc_seq();
            let mut users: Vec<String> = managers
                .keys()
                .chain(coord.tenants.keys())
                .cloned()
                .collect();
            users.sort();
            users.dedup();
            let mut removals = Vec::with_capacity(users.len());
            for user in users {
                removals.push(self.detach_removed_tenant_locked(
                    &user,
                    stop_seq,
                    &mut coord,
                    &mut managers,
                ));
            }
            self.manager_metrics.managers_total.set(0.0);
            let any_in_flight = coord.total_in_flight() > 0;
            (removals, any_in_flight)
        };
        let mut disk_cleanups = Vec::with_capacity(pending_removals.len());
        for rem in pending_removals {
            if let Some(disk_rem) = self.finish_pending_removal_in_memory(rem) {
                disk_cleanups.push(disk_rem);
            }
        }
        self.notifiers.write().clear();
        (disk_cleanups, any_in_flight)
    }

    fn run_stop_disk_cleanup(&self, disk_cleanups: Vec<PendingRemoval>, any_in_flight: bool) {
        for rem in disk_cleanups {
            self.cleanup_pending_removal_disk(rem);
        }
        if !any_in_flight {
            let safe_to_sweep = {
                let coord = self.coord.lock();
                let managers = self.user_managers.read();
                self.is_stopped() && coord.total_in_flight() == 0 && managers.is_empty()
            };
            if safe_to_sweep {
                self.mapper.cleanup();
            }
        }
    }

    pub fn stop(&self) {
        let (disk_cleanups, any_in_flight) = self.stop_in_memory();
        self.run_stop_disk_cleanup(disk_cleanups, any_in_flight);
    }

    pub async fn stop_with_timeout(self: &Arc<Self>, timeout: Duration) {
        let (disk_cleanups, any_in_flight) = self.stop_in_memory();
        if disk_cleanups.is_empty() && any_in_flight {
            return;
        }
        let mgr = Arc::clone(self);
        let handle = tokio::task::spawn_blocking(move || {
            mgr.run_stop_disk_cleanup(disk_cleanups, any_in_flight);
        });
        if !timeout.is_zero() {
            let _ = tokio::time::timeout(timeout, handle).await;
        }
    }

    pub fn get_rules(&self, user: &str) -> Vec<RuleGroup> {
        let managers = self.user_managers.read();
        let Some(manager) = managers.get(user) else {
            return Vec::new();
        };
        let mut groups: Vec<RuleGroup> = manager
            .groups
            .iter()
            .map(|group| {
                let mut snap = group.snapshot();
                let effective_interval = group.effective_interval(self.evaluation_interval);
                snap.interval = effective_interval;
                snap.desc.interval = mimir_proto::well_known::GoDuration(
                    effective_interval.as_nanos() as i64,
                );
                if snap.desc.user.is_empty() {
                    snap.desc.user = user.to_string();
                }
                snap.desc.rules = snap
                    .state_desc()
                    .rules
                    .into_iter()
                    .filter_map(|r| r.rule)
                    .collect();
                snap
            })
            .collect();
        groups.sort_by(|a, b| (&a.file, &a.name).cmp(&(&b.file, &b.name)));
        groups
    }

    pub fn validate_rule_group(
        &self,
        user: &str,
        group: &FormattedRuleGroup,
        federation_enabled: bool,
    ) -> Vec<String> {
        let proto = group.to_proto();
        let mut errors =
            proto.validation_errors(federation_enabled, self.limits.name_validation_scheme(user));
        if errors.is_empty() && group.rules.is_empty() {
            errors.push(format!(
                "invalid rules configuration: rule group '{}' has no rules",
                group.name
            ));
        }
        errors
    }

    /// Manager.RuleGroups order (file, then name) with each group's state.
    pub fn group_states(&self, user: &str) -> Vec<GroupStateDesc> {
        let managers = self.user_managers.read();
        let Some(manager) = managers.get(user) else {
            return Vec::new();
        };
        let mut groups: Vec<&RuleGroup> = manager.groups.iter().collect();
        groups.sort_by(|a, b| (&a.file, &a.name).cmp(&(&b.file, &b.name)));
        groups
            .into_iter()
            .map(|group| {
                let mut state = group.state_desc();
                let desc = RuleGroupDesc {
                    name: group.name.clone(),
                    namespace: group.namespace.clone(),
                    interval: mimir_proto::well_known::GoDuration(
                        group.effective_interval(self.evaluation_interval).as_nanos() as i64,
                    ),
                    rules: state.rules.iter().filter_map(|r| r.rule.clone()).collect(),
                    user: user.to_string(),
                    source_tenants: group.source_tenants.clone(),
                    labels: group.desc.labels.clone(),
                    limit: group.limit as i32,
                    query_offset: group.desc.query_offset,
                    evaluation_delay: group.desc.evaluation_delay,
                    align_evaluation_time_on_interval: group.align_evaluation_time_on_interval,
                    ..Default::default()
                };
                state.group = Some(desc);
                state
            })
            .collect()
    }

    pub fn rules_state_desc(&self, user: &str) -> Vec<RuleStateDesc> {
        let mut out = Vec::new();
        let managers = self.user_managers.read();
        if let Some(manager) = managers.get(user) {
            for group in &manager.groups {
                let states = group.state_desc();
                out.extend(states.rules);
            }
        }
        out
    }
}

trait ManagerMetricsRemoveExt {
    fn manager_metrics_remove(&self, user: &str);
}

impl ManagerMetricsRemoveExt for ManagerMetrics {
    fn manager_metrics_remove(&self, user: &str) {
        self.remove_user_registry(user);
    }
}

pub(crate) fn current_unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn current_unix_seconds() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn remove_federated_rule_groups(groups: &mut RuleGroupsByUser) {
    for groups in groups.values_mut() {
        groups.retain(|group| group.source_tenants.is_empty());
    }
}

pub fn filter_rule_groups_by_not_empty_users(
    groups: &RuleGroupsByUser,
) -> (RuleGroupsByUser, HashSet<String>) {
    let removed: HashSet<String> = groups
        .iter()
        .filter(|(_, groups)| groups.is_empty())
        .map(|(user, _)| user.clone())
        .collect();
    if removed.is_empty() {
        return (groups.clone(), removed);
    }
    let filtered = groups
        .iter()
        .filter(|(user, _)| !removed.contains(*user))
        .map(|(user, groups)| (user.clone(), groups.clone()))
        .collect();
    (filtered, removed)
}

pub fn filter_rule_groups_by_enabled(
    groups: &RuleGroupsByUser,
    limits: &dyn RulesLimits,
) -> RuleGroupsByUser {
    let mut filtered = RuleGroupsByUser::new();
    for (user, groups) in groups {
        let recording = limits.ruler_recording_rules_evaluation_enabled(user);
        let alerting = limits.ruler_alerting_rules_evaluation_enabled(user);
        if !recording && !alerting {
            continue;
        }
        if recording && alerting {
            filtered.insert(user.clone(), groups.clone());
            continue;
        }
        let mut user_groups = Vec::new();
        for group in groups {
            let mut group = group.clone();
            group.rules.retain(|rule| {
                (!rule.record.is_empty() && recording) || (!rule.alert.is_empty() && alerting)
            });
            if !group.rules.is_empty() {
                user_groups.push(group);
            }
        }
        filtered.insert(user.clone(), user_groups);
    }
    filtered
}

pub fn filter_rule_groups_by_not_missing(
    groups: &RuleGroupsByUser,
    missing: &[RuleGroupDesc],
) -> RuleGroupsByUser {
    if missing.is_empty() {
        return groups.clone();
    }
    let missing_keys: HashSet<String> = missing
        .iter()
        .map(|g| crate::rulestore::group_key(&g.user, &g.namespace, &g.name))
        .collect();
    let mut filtered = RuleGroupsByUser::new();
    for (user, groups) in groups {
        let kept: Vec<RuleGroupDesc> = groups
            .iter()
            .filter(|g| {
                !missing_keys.contains(&crate::rulestore::group_key(&g.user, &g.namespace, &g.name))
            })
            .cloned()
            .collect();
        if !kept.is_empty() {
            filtered.insert(user.clone(), kept);
        }
    }
    filtered
}

pub fn apply_rule_group_limits(
    groups: &RuleGroupsByUser,
    limits: &dyn RulesLimits,
    ruler_cfg: &Config,
) -> RuleGroupsByUser {
    let mut adjusted = groups.clone();
    for (user, groups) in &mut adjusted {
        let min_interval = limits.ruler_min_rule_evaluation_interval(user);
        let max_results = limits.ruler_max_rule_evaluation_results(user);
        for group in groups {
            if min_interval > Duration::ZERO {
                let group_interval = Duration::from_nanos(group.interval.0.max(0) as u64);
                if (group.interval.0 == 0 || group_interval < min_interval)
                    && (group_interval != Duration::ZERO
                        || min_interval > ruler_cfg.evaluation_interval)
                {
                    group.interval.0 = min_interval.as_nanos() as i64;
                }
            }
            if max_results > 0 && (group.limit == 0 || max_results < group.limit as i64) {
                group.limit = max_results as i32;
            }
        }
    }
    adjusted
}

pub fn token_for_group(group: &RuleGroupDesc) -> u32 {
    let mut hash: u32 = 2166136261;
    for byte in group
        .user
        .bytes()
        .chain(*b"/")
        .chain(group.namespace.bytes())
        .chain(*b"/")
        .chain(group.name.bytes())
    {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(16777619);
    }
    hash
}

pub fn formatted_rules(groups: &[RuleGroupDesc]) -> BTreeMap<String, Vec<FormattedRuleGroup>> {
    groups.to_vec().formatted_by_namespace()
}
