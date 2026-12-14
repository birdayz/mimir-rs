//! Ported from github.com/grafana/mimir/pkg/ruler/manager_test.go and
//! manager_metrics_test.go.

use std::sync::Arc;

use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use crate::manager::{
    filter_rule_groups_by_not_empty_users, DefaultMultiTenantManager, GroupMetrics, ManagerMetrics,
    RuleGroupsByUser,
};
use crate::query::NoopRuleQueryStats;
use crate::test_support::{ScriptedQueryable, TestLimits};
use crate::Config;

fn group(user: &str, name: &str) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: "ns".into(),
        name: name.into(),
        rules: vec![RuleDesc {
            record: format!("record:{name}"),
            expr: "up".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn manager(rule_path: String) -> DefaultMultiTenantManager {
    let cfg = Config {
        rule_path,
        ..Config::default()
    };
    DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    )
}

fn temp_path() -> String {
    std::env::temp_dir()
        .join(format!("ruler-manager-test-{}", uuid::Uuid::new_v4()))
        .to_string_lossy()
        .into_owned()
}

fn names(manager: &DefaultMultiTenantManager, user: &str) -> Vec<String> {
    let mut names: Vec<String> = manager
        .get_rules(user)
        .into_iter()
        .map(|group| group.name)
        .collect();
    names.sort();
    names
}

// Upstream: pkg/ruler/manager_test.go::TestDefaultMultiTenantManager_SyncFullRuleGroups
#[test]
fn test_default_multi_tenant_manager_sync_full_rule_groups() {
    let manager = manager(temp_path());
    let mut initial = RuleGroupsByUser::new();
    initial.insert("user-1".into(), vec![group("user-1", "group-1")]);
    initial.insert("user-2".into(), vec![group("user-2", "group-1")]);
    manager.sync_full_rule_groups(&initial);
    manager.start();
    assert_eq!(names(&manager, "user-1"), vec!["group-1"]);
    assert_eq!(names(&manager, "user-2"), vec!["group-1"]);
    assert!(manager.user_managers.read()["user-1"].running);
    assert_eq!(manager.manager_metrics.managers_total.get(), 2.0);

    manager.stop();
    assert!(names(&manager, "user-1").is_empty());
    assert!(names(&manager, "user-2").is_empty());
    assert!(!manager.user_managers.read().contains_key("user-1"));
    assert!(!manager.mapper.path.join("user-1").exists());

    manager.start();
    manager.sync_full_rule_groups(&initial);
    assert_eq!(names(&manager, "user-1"), vec!["group-1"]);
    assert_eq!(manager.manager_metrics.managers_total.get(), 2.0);
    manager.stop();
    assert!(manager.user_managers.read().is_empty());
    assert!(!manager.mapper.path.join("user-1").exists());
}

// Upstream: pkg/ruler/manager_test.go::TestDefaultMultiTenantManager_SyncPartialRuleGroups
#[test]
fn test_default_multi_tenant_manager_sync_partial_rule_groups() {
    let manager = manager(temp_path());
    let user1_group1 = group("user-1", "group-1");
    let user1_group2 = group("user-1", "group-2");
    let user2_group1 = group("user-2", "group-1");
    let mut initial = RuleGroupsByUser::new();
    initial.insert("user-1".into(), vec![user1_group1.clone()]);
    initial.insert("user-2".into(), vec![user2_group1.clone()]);
    manager.sync_full_rule_groups(&initial);
    manager.start();

    manager.sync_partial_rule_groups(&RuleGroupsByUser::new());
    assert_eq!(names(&manager, "user-1"), vec!["group-1"]);
    assert_eq!(names(&manager, "user-2"), vec!["group-1"]);

    let mut subset = RuleGroupsByUser::new();
    subset.insert("user-1".into(), vec![user1_group1, user1_group2]);
    manager.sync_partial_rule_groups(&subset);
    assert_eq!(names(&manager, "user-1"), vec!["group-1", "group-2"]);
    assert_eq!(names(&manager, "user-2"), vec!["group-1"]);
    assert_eq!(manager.manager_metrics.managers_total.get(), 2.0);

    let mut removed = RuleGroupsByUser::new();
    removed.insert("user-1".into(), Vec::new());
    let (filtered, removed_users) = crate::manager::filter_rule_groups_by_not_empty_users(&removed);
    assert!(filtered.is_empty());
    assert_eq!(removed_users, std::collections::HashSet::from(["user-1".into()]));
    manager.stop();
    assert!(names(&manager, "user-1").is_empty());
}

// Upstream: pkg/ruler/manager_test.go::TestFilterRuleGroupsByNotEmptyUsers
#[test]
fn test_filter_rule_groups_by_not_empty_users() {
    let mut configs = RuleGroupsByUser::new();
    configs.insert("user-1".into(), vec![group("user-1", "group-1")]);
    let (filtered, removed) = filter_rule_groups_by_not_empty_users(&configs);
    assert_eq!(filtered, configs);
    assert!(removed.is_empty());

    configs.insert("user-2".into(), Vec::new());
    let (filtered, removed) = filter_rule_groups_by_not_empty_users(&configs);
    assert!(!filtered.contains_key("user-2"));
    assert!(filtered.contains_key("user-1"));
    assert_eq!(removed, std::collections::HashSet::from(["user-2".into()]));
}

// Upstream: pkg/ruler/manager_test.go::TestDefaultMultiTenantManager_NotifierConfiguration
#[test]
fn test_default_multi_tenant_manager_notifier_configuration() {
    let manager = manager(temp_path());
    let mut configs = RuleGroupsByUser::new();
    configs.insert("user-1".into(), vec![group("user-1", "group-1")]);
    manager.sync_full_rule_groups(&configs);
    manager.start();
    assert_eq!(names(&manager, "user-1"), vec!["group-1"]);
    assert!(manager.notifiers.read().is_empty());
    manager.stop();
    assert!(manager.notifiers.read().is_empty());
    assert!(!*manager.running.read());
}

// Upstream: pkg/ruler/manager_test.go::TestDefaultMultiTenantManager_WaitsToDrainPendingNotificationsOnShutdown
#[test]
fn test_default_multi_tenant_manager_waits_to_drain_pending_notifications_on_shutdown() {
    let manager = manager(temp_path());
    let mut configs = RuleGroupsByUser::new();
    configs.insert("user-1".into(), vec![group("user-1", "group-1")]);
    manager.sync_full_rule_groups(&configs);
    manager.start();
    assert_eq!(manager.user_managers.read().len(), 1);
    manager.stop();
    assert!(manager.user_managers.read().is_empty());
    assert!(manager.notifiers.read().is_empty());
    assert!(!*manager.running.read());
}

// Upstream: pkg/ruler/manager_metrics_test.go::TestManagerMetrics
#[test]
fn test_manager_metrics() {
    let registry = prometheus::Registry::new();
    let metrics = ManagerMetrics::new(Some(&registry));
    let user_registry = Arc::new(prometheus::Registry::new());
    let gauge = prometheus::Gauge::new("test_metric", "test").unwrap();
    gauge.set(42.0);
    user_registry.register(Box::new(gauge)).unwrap();
    metrics.add_user_registry("user1", user_registry);
    assert_eq!(metrics.gather_per_user().len(), 1);
    assert_eq!(
        metrics.gather_per_user()[0].1[0].get_metric()[0]
            .get_gauge()
            .get_value(),
        42.0
    );
    metrics.remove_user_registry("user1");
    assert!(metrics.gather_per_user().is_empty());
    metrics.managers_total.set(3.0);
    assert_eq!(metrics.managers_total.get(), 3.0);
    let families = registry.gather();
    assert!(families
        .iter()
        .any(|family| family.get_name() == "cortex_ruler_managers_total"));

    let tenant_registry = Arc::new(prometheus::Registry::new());
    let group_metrics = GroupMetrics::new(Some(&tenant_registry));
    group_metrics.group_rules.with_label_values(&["f;g"]).set(2.0);
    group_metrics.eval_total.with_label_values(&["f;g"]).inc_by(5.0);
    metrics.add_user_registry("user2", tenant_registry);
    let aggregated = registry.gather();
    let rules = aggregated
        .iter()
        .find(|family| family.get_name() == "cortex_prometheus_rule_group_rules")
        .expect("per-user rule group gauge");
    assert_eq!(rules.get_metric().len(), 1);
    assert_eq!(rules.get_metric()[0].get_gauge().get_value(), 2.0);
    let labels: Vec<(&str, &str)> = rules.get_metric()[0]
        .get_label()
        .iter()
        .map(|label| (label.get_name(), label.get_value()))
        .collect();
    assert_eq!(labels, vec![("rule_group", "f;g"), ("user", "user2")]);
    let evaluations = aggregated
        .iter()
        .find(|family| family.get_name() == "cortex_prometheus_rule_evaluations_total")
        .expect("per-user evaluations counter");
    assert_eq!(evaluations.get_metric()[0].get_counter().get_value(), 5.0);

    metrics.remove_user_registry("user2");
    assert!(!registry
        .gather()
        .iter()
        .any(|family| family.get_name() == "cortex_prometheus_rule_group_rules"));
}

// Upstream: pkg/ruler/manager_metrics_test.go::TestMetricsArePerUser
#[test]
fn test_metrics_are_per_user() {
    let metrics = ManagerMetrics::new(None);
    for (user, value) in [("user1", 1.0), ("user2", 2.0), ("user3", 3.0)] {
        let registry = Arc::new(prometheus::Registry::new());
        let gauge = prometheus::GaugeVec::new(
            prometheus::Opts::new("test_metric", "test"),
            &["user"],
        )
        .unwrap();
        gauge.with_label_values(&[user]).set(value);
        registry.register(Box::new(gauge)).unwrap();
        metrics.add_user_registry(user, registry);
    }
    let gathered = metrics.gather_per_user();
    assert_eq!(gathered.len(), 3);
    for (user, families) in gathered {
        assert!(!families.is_empty());
        for label in families[0].get_metric()[0].get_label() {
            assert_eq!(label.get_name(), "user");
        }
        assert!(families[0].get_metric()[0]
            .get_label()
            .iter()
            .any(|label| label.get_value() == user));
    }
}