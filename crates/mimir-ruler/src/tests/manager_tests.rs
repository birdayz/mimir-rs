//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_test.go,
//! manager_test.go, mapper_test.go and api_test.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_proto::well_known::GoDuration;
use mimir_tsdb::labels::{Labels, LabelsBuilder};

use crate::engine::is_stale_nan;
use crate::manager::{
    apply_rule_group_limits, filter_rule_groups_by_enabled, filter_rule_groups_by_not_empty_users,
    filter_rule_groups_by_not_missing, DefaultMultiTenantManager, GroupMetrics, ManagerMetrics,
    RuleGroupsByUser,
};
use crate::query::{NoopRuleQueryStats, QueryResult, RulePusher, RuleQueryable, RuleSample};
use crate::ruler::Ruler;
use crate::scheduler::{flush_due_stale_series, Scheduler};
use crate::test_support::{MemoryRuleStore, RecordingPusher, TestLimitValues, TestLimits};
use crate::Config;

fn rule(record: &str, alert: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: record.into(),
        alert: alert.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn group(name: &str, user: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        name: name.into(),
        namespace: "test".into(),
        user: user.into(),
        rules,
        ..Default::default()
    }
}

#[test]
fn filter_rule_groups_by_not_empty_users_removes_empty() {
    let mut configs = HashMap::new();
    configs.insert("user1".to_string(), vec![]);
    configs.insert(
        "user2".to_string(),
        vec![group("g", "user2", vec![rule("r", "", "up")])],
    );
    let (filtered, removed) = filter_rule_groups_by_not_empty_users(&configs);
    assert!(filtered.contains_key("user2"));
    assert!(removed.contains("user1"));
}

#[test]
fn filter_rule_groups_by_enabled_respects_tenant_flags() {
    let mut configs = HashMap::new();
    configs.insert(
        "user1".to_string(),
        vec![group(
            "g",
            "user1",
            vec![rule("r", "", "up"), rule("", "a", "up")],
        )],
    );
    let mut limits = TestLimits::new();
    limits.tenants.insert(
        "user1".to_string(),
        TestLimitValues {
            alerting_enabled: false,
            ..Default::default()
        },
    );
    let filtered = filter_rule_groups_by_enabled(&configs, &limits);
    assert_eq!(filtered["user1"][0].rules.len(), 1);
    assert_eq!(filtered["user1"][0].rules[0].record, "r");
}

#[test]
fn filter_missing_groups_by_key() {
    let mut configs = HashMap::new();
    configs.insert(
        "user1".to_string(),
        vec![group("g", "user1", vec![rule("r", "", "up")])],
    );
    let missing = vec![group("g", "user1", vec![])];
    let filtered = filter_rule_groups_by_not_missing(&configs, &missing);
    assert!(filtered.is_empty());
}

#[test]
fn apply_rule_group_limits_adjusts_interval_and_limit() {
    let mut configs = HashMap::new();
    let mut g = group("g", "user1", vec![rule("r", "", "up")]);
    g.interval.0 = 10_000_000_000;
    g.limit = 0;
    configs.insert("user1".to_string(), vec![g]);
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        min_interval: Duration::from_secs(20),
        max_results: 100,
        ..Default::default()
    };
    let cfg = crate::Config::default();
    let adjusted = apply_rule_group_limits(&configs, &limits, &cfg);
    assert_eq!(adjusted["user1"][0].interval.0, 20_000_000_000);
    assert_eq!(adjusted["user1"][0].limit, 100);
}

const AGGREGATED_NAMES: [&str; 13] = [
    "cortex_prometheus_rule_evaluation_duration_seconds",
    "cortex_prometheus_rule_group_duration_seconds",
    "cortex_prometheus_rule_group_last_restore_duration_seconds",
    "cortex_prometheus_rule_group_iterations_missed_total",
    "cortex_prometheus_rule_group_iterations_total",
    "cortex_prometheus_rule_evaluations_total",
    "cortex_prometheus_rule_evaluation_failures_total",
    "cortex_prometheus_rule_group_interval_seconds",
    "cortex_prometheus_rule_group_last_evaluation_timestamp_seconds",
    "cortex_prometheus_rule_group_last_duration_seconds",
    "cortex_prometheus_rule_group_last_rule_duration_sum_seconds",
    "cortex_prometheus_rule_group_rules",
    "cortex_prometheus_last_evaluation_samples",
];

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for (k, v) in pairs {
        builder.set(k, v);
    }
    builder.labels()
}

#[derive(Default)]
struct FixedQueryable;

#[async_trait]
impl RuleQueryable for FixedQueryable {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        if query == "bad" {
            return Err("rpc error: code = Code(400) desc = bad query".into());
        }
        Ok(QueryResult {
            samples: vec![RuleSample::float(labels(&[("job", "a")]), 1.0, timestamp_ms)],
            ..Default::default()
        })
    }
}

fn config_for(dir: &std::path::Path) -> Config {
    Config {
        rule_path: dir.to_string_lossy().into_owned(),
        ..Config::default()
    }
}

fn manager_for(
    cfg: Config,
    registry: Option<&prometheus::Registry>,
    pusher: Option<Arc<dyn RulePusher>>,
) -> Arc<DefaultMultiTenantManager> {
    Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::new(FixedQueryable),
        pusher,
        Arc::new(NoopRuleQueryStats),
        registry,
    ))
}

fn single_user(user: &str, groups: Vec<RuleGroupDesc>) -> RuleGroupsByUser {
    let mut out = RuleGroupsByUser::new();
    out.insert(user.to_string(), groups);
    out
}

fn families(
    registry: &prometheus::Registry,
) -> HashMap<String, prometheus::proto::MetricFamily> {
    registry
        .gather()
        .into_iter()
        .map(|family| (family.get_name().to_string(), family))
        .collect()
}

fn reload_gauges(registry: &prometheus::Registry) -> HashMap<String, f64> {
    families(registry)
        .get("cortex_ruler_config_last_reload_successful")
        .map(|family| {
            family
                .get_metric()
                .iter()
                .map(|metric| {
                    (
                        label_value(metric, "user").unwrap_or_default().to_string(),
                        metric.get_gauge().get_value(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn label_value<'a>(metric: &'a prometheus::proto::Metric, name: &str) -> Option<&'a str> {
    metric
        .get_label()
        .iter()
        .find(|label| label.get_name() == name)
        .map(|label| label.get_value())
}

// P1-1: stale markers of a removed group are written at the time the group
// was stopped, not at the time the grace period elapsed and they were flushed.
#[tokio::test]
async fn removed_group_stale_markers_use_stop_time() {
    let dir = tempfile::tempdir().unwrap();
    let pusher = RecordingPusher::default();
    let manager = manager_for(
        config_for(dir.path()),
        None,
        Some(Arc::new(pusher.clone()) as Arc<dyn RulePusher>),
    );
    let mut desc = group("g1", "u", vec![rule("r", "", "up")]);
    desc.interval = GoDuration(10_000_000_000);
    desc.query_offset = GoDuration(5_000_000_000);
    manager.sync_full_rule_groups(&single_user("u", vec![desc]));

    let mut evaluated = manager.user_managers.read()["u"].groups[0].snapshot();
    evaluated
        .eval(
            &FixedQueryable,
            Some(&pusher),
            100_000,
            Duration::from_secs(60),
            Duration::from_secs(60),
            "http://ruler.example",
        )
        .await;
    manager.user_managers.write().get_mut("u").unwrap().groups[0] = evaluated;

    manager.sync_full_rule_groups(&single_user(
        "u",
        vec![group("other", "u", vec![rule("o", "", "up")])],
    ));
    let pending = manager.user_managers.read()["u"].pending_stale.clone();
    assert_eq!(pending.len(), 1);
    let stopped_ms = pending[0].stopped_ms;
    assert!(stopped_ms > 0);
    assert_eq!(pending[0].due_ms, stopped_ms + 20_000);

    let before = pusher.writes.lock().len();
    flush_due_stale_series(&manager, stopped_ms + 19_999).await;
    assert_eq!(pusher.writes.lock().len(), before);

    flush_due_stale_series(&manager, stopped_ms + 2 * 10_000 + 5_000).await;
    let writes = pusher.writes.lock();
    assert_eq!(writes.len(), before + 1);
    let sample = &writes.last().unwrap().samples[0];
    assert!(is_stale_nan(sample.value));
    assert_eq!(sample.timestamp_ms, stopped_ms - 5_000);
}

// Go counts every PusherAppender.Commit, including the stale-marker cleanup of a removed group.
#[tokio::test]
async fn failed_stale_marker_push_is_counted_in_write_requests_failed() {
    let dir = tempfile::tempdir().unwrap();
    let registry = prometheus::Registry::new();
    let pusher = RecordingPusher::default();
    let manager = manager_for(
        config_for(dir.path()),
        Some(&registry),
        Some(Arc::new(pusher.clone()) as Arc<dyn RulePusher>),
    );
    let mut desc = group("g1", "u", vec![rule("r", "", "up")]);
    desc.interval = GoDuration(10_000_000_000);
    manager.sync_full_rule_groups(&single_user("u", vec![desc]));

    let mut evaluated = manager.user_managers.read()["u"].groups[0].snapshot();
    evaluated
        .eval(
            &FixedQueryable,
            Some(&pusher),
            100_000,
            Duration::from_secs(60),
            Duration::from_secs(60),
            "http://ruler.example",
        )
        .await;
    manager.user_managers.write().get_mut("u").unwrap().groups[0] = evaluated;
    manager.sync_full_rule_groups(&single_user(
        "u",
        vec![group("other", "u", vec![rule("o", "", "up")])],
    ));
    let pending = manager.user_managers.read()["u"].pending_stale.clone();
    assert_eq!(pending.len(), 1);

    fn series(
        registry: &prometheus::Registry,
        name: &str,
    ) -> HashMap<Vec<(String, String)>, f64> {
        families(registry)
            .get(name)
            .map(|family| {
                family
                    .get_metric()
                    .iter()
                    .map(|m| {
                        let mut labels: Vec<(String, String)> = m
                            .get_label()
                            .iter()
                            .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
                            .collect();
                        labels.sort();
                        (labels, m.get_counter().get_value())
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
    let total_before = series(&registry, "cortex_ruler_write_requests_total");
    let failed_before = series(&registry, "cortex_ruler_write_requests_failed_total");

    *pusher.error.lock() = Some("push failed".to_string());
    flush_due_stale_series(&manager, pending[0].due_ms).await;

    let user_u = vec![("user".to_string(), "u".to_string())];
    let user_u_server_error = vec![
        ("reason".to_string(), "server_error".to_string()),
        ("user".to_string(), "u".to_string()),
    ];
    let mut expected_total = total_before.clone();
    *expected_total.entry(user_u).or_insert(0.0) += 1.0;
    assert_eq!(
        series(&registry, "cortex_ruler_write_requests_total"),
        expected_total
    );
    let mut expected_failed = failed_before.clone();
    *expected_failed.entry(user_u_server_error).or_insert(0.0) += 1.0;
    assert_eq!(
        series(&registry, "cortex_ruler_write_requests_failed_total"),
        expected_failed
    );
}

#[test]
fn manager_metrics_export_all_aggregated_families_per_user() {
    let registry = prometheus::Registry::new();
    let metrics = ManagerMetrics::new(Some(&registry));
    let tenant_registry = Arc::new(prometheus::Registry::new());
    let gm = GroupMetrics::new(Some(&tenant_registry));
    metrics.add_user_registry("u1", Arc::clone(&tenant_registry));

    let initial = families(&registry);
    assert!(initial.contains_key("cortex_prometheus_rule_evaluation_duration_seconds"));
    assert!(initial.contains_key("cortex_prometheus_rule_group_duration_seconds"));
    assert!(!initial.contains_key("cortex_prometheus_rule_group_rules"));

    gm.eval_duration.observe(0.5);
    gm.eval_duration.observe(1.5);
    gm.iteration_duration.observe(2.0);
    for (key, restore) in [("f;g1", 1.0), ("f;g2", 2.0)] {
        gm.iterations_missed.with_label_values(&[key]).inc();
        gm.iterations_scheduled.with_label_values(&[key]).inc_by(3.0);
        gm.eval_total.with_label_values(&[key]).inc_by(4.0);
        gm.eval_failures.with_label_values(&[key, "user"]).inc();
        gm.group_interval.with_label_values(&[key]).set(10.0);
        gm.group_last_eval_time.with_label_values(&[key]).set(1_700_000_000.0);
        gm.group_last_duration.with_label_values(&[key]).set(0.25);
        gm.group_last_rule_duration_sum.with_label_values(&[key]).set(0.5);
        gm.group_last_restore_duration.with_label_values(&[key]).set(restore);
        gm.group_rules.with_label_values(&[key]).set(2.0);
        gm.group_samples.with_label_values(&[key]).set(7.0);
    }

    let exported = families(&registry);
    for name in AGGREGATED_NAMES {
        let family = exported
            .get(name)
            .unwrap_or_else(|| panic!("missing family {name}"));
        for metric in family.get_metric() {
            assert_eq!(label_value(metric, "user"), Some("u1"), "{name}");
        }
    }

    let summary = exported["cortex_prometheus_rule_evaluation_duration_seconds"].get_metric()[0]
        .get_summary();
    assert_eq!(summary.get_sample_count(), 2);
    assert_eq!(summary.get_sample_sum(), 2.0);
    assert_eq!(summary.get_quantile().len(), 3);
    let group_summary = exported["cortex_prometheus_rule_group_duration_seconds"].get_metric()[0]
        .get_summary();
    assert_eq!(group_summary.get_sample_count(), 1);
    assert_eq!(group_summary.get_quantile().len(), 5);

    let restore = &exported["cortex_prometheus_rule_group_last_restore_duration_seconds"];
    assert_eq!(restore.get_metric().len(), 1);
    assert_eq!(restore.get_metric()[0].get_gauge().get_value(), 3.0);
    assert_eq!(restore.get_metric()[0].get_label().len(), 1);
    assert_eq!(
        restore.get_help(),
        "The duration of the last alert rules alerts restoration using the `ALERTS_FOR_STATE` series across all rule groups."
    );

    let failures = &exported["cortex_prometheus_rule_evaluation_failures_total"];
    assert_eq!(failures.get_metric().len(), 2);
    for metric in failures.get_metric() {
        assert_eq!(label_value(metric, "reason"), Some("user"));
        assert!(label_value(metric, "rule_group").is_some());
        assert_eq!(metric.get_counter().get_value(), 1.0);
    }
    let samples = &exported["cortex_prometheus_last_evaluation_samples"];
    assert_eq!(samples.get_metric().len(), 2);
    assert_eq!(samples.get_metric()[0].get_gauge().get_value(), 7.0);

    gm.delete_group("f;g1");
    let after_delete = families(&registry);
    assert_eq!(after_delete["cortex_prometheus_rule_group_rules"].get_metric().len(), 1);
    assert_eq!(
        label_value(&after_delete["cortex_prometheus_rule_group_rules"].get_metric()[0], "rule_group"),
        Some("f;g2")
    );

    metrics.remove_user_registry("u1");
    let removed = families(&registry);
    for name in AGGREGATED_NAMES {
        assert!(!removed.contains_key(name), "{name} must disappear with the tenant");
    }
}

#[tokio::test]
async fn scheduled_evaluation_exports_cortex_prometheus_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let registry = prometheus::Registry::new();
    let manager = manager_for(config_for(dir.path()), Some(&registry), None);
    let mut desc = group("g1", "u", vec![rule("r", "", "up"), rule("bad_r", "", "bad")]);
    desc.interval = GoDuration(1_000_000_000);
    manager.sync_full_rule_groups(&single_user("u", vec![desc]));

    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), None);
    scheduler.notify_sync();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if families(&registry)
            .contains_key("cortex_prometheus_rule_group_last_restore_duration_seconds")
        {
            break;
        }
        assert!(Instant::now() < deadline, "evaluation metrics never exported");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    scheduler.stop();

    let key = manager.user_managers.read()["u"].groups[0].key();

    let exported = families(&registry);
    for name in AGGREGATED_NAMES {
        let family = exported
            .get(name)
            .unwrap_or_else(|| panic!("missing family {name}"));
        for metric in family.get_metric() {
            assert_eq!(label_value(metric, "user"), Some("u"), "{name}");
            if family.get_name() != "cortex_prometheus_rule_group_last_restore_duration_seconds"
                && !matches!(
                    family.get_name(),
                    "cortex_prometheus_rule_evaluation_duration_seconds"
                        | "cortex_prometheus_rule_group_duration_seconds"
                )
            {
                assert_eq!(label_value(metric, "rule_group"), Some(key.as_str()), "{name}");
            }
        }
    }
    let evaluations = &exported["cortex_prometheus_rule_evaluations_total"];
    assert!(evaluations.get_metric()[0].get_counter().get_value() >= 2.0);
    let failures = &exported["cortex_prometheus_rule_evaluation_failures_total"];
    let failure_count = |reason: &str| {
        failures
            .get_metric()
            .iter()
            .find(|metric| label_value(metric, "reason") == Some(reason))
            .map(|metric| metric.get_counter().get_value())
            .unwrap_or_else(|| panic!("missing {reason} failure series"))
    };
    assert!(failure_count("user") >= 1.0);
    assert_eq!(failure_count("operator"), 0.0);
    assert_eq!(
        exported["cortex_prometheus_rule_group_rules"].get_metric()[0]
            .get_gauge()
            .get_value(),
        2.0
    );
    assert_eq!(
        exported["cortex_prometheus_rule_group_interval_seconds"].get_metric()[0]
            .get_gauge()
            .get_value(),
        1.0
    );

    manager.sync_full_rule_groups(&single_user(
        "u",
        vec![group("g2", "u", vec![rule("r", "", "up")])],
    ));
    let after_removal = families(&registry);
    let rules = &after_removal["cortex_prometheus_rule_group_rules"];
    assert_eq!(rules.get_metric().len(), 1);
    assert_ne!(label_value(&rules.get_metric()[0], "rule_group"), Some(key.as_str()));
    let evaluations_after = &after_removal["cortex_prometheus_rule_evaluations_total"];
    assert_eq!(evaluations_after.get_metric().len(), 1);
    assert_ne!(label_value(&evaluations_after.get_metric()[0], "rule_group"), Some(key.as_str()));
    assert_eq!(evaluations_after.get_metric()[0].get_counter().get_value(), 0.0);

    manager.sync_full_rule_groups(&RuleGroupsByUser::new());
    let gone = families(&registry);
    for name in AGGREGATED_NAMES {
        assert!(!gone.contains_key(name), "{name} must disappear with the tenant");
    }
}

// P1-6: a tenant whose rule files cannot be written is logged and flagged via
// last_reload_successful, but neither fails the sync nor blocks other tenants.
#[tokio::test]
async fn failing_tenant_mapping_does_not_fail_sync_or_other_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config_for(dir.path());
    let registry = prometheus::Registry::new();
    let manager = manager_for(cfg.clone(), Some(&registry), None);

    let mut bad = group("g", "bad-user", vec![rule("r", "", "up")]);
    bad.namespace = "n".repeat(300);
    let good = group("g", "good-user", vec![rule("r", "", "up")]);
    let mut groups: HashMap<String, Vec<RuleGroupDesc>> = HashMap::new();
    groups.insert("bad-user".into(), vec![bad]);
    groups.insert("good-user".into(), vec![good]);

    let store = Arc::new(MemoryRuleStore::with_groups(groups));
    let ruler = Ruler::new(cfg, Arc::clone(&manager), store, Arc::new(TestLimits::new()));
    ruler
        .initial_sync()
        .await
        .expect("a single tenant's mapping failure must not fail initial_sync");
    ruler
        .sync_rules(&[], crate::ruler::RuleSyncReason::Periodic, true)
        .await
        .expect("a single tenant's mapping failure must not fail sync_rules");

    let reload = reload_gauges(&registry);
    assert_eq!(reload.get("bad-user"), Some(&0.0), "{reload:?}");
    assert_eq!(reload.get("good-user"), Some(&1.0), "{reload:?}");
    assert!(manager.get_rules("bad-user").is_empty());

    let mut evaluated = manager.user_managers.read()["good-user"].groups[0].snapshot();
    evaluated
        .eval(
            &FixedQueryable,
            None,
            10_000,
            Duration::from_secs(60),
            Duration::from_secs(60),
            "http://ruler.example",
        )
        .await;
    assert_eq!(evaluated.stats.evaluations, 1);
    assert_eq!(evaluated.stats.failures, 0);
}
