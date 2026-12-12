// Upstream test ports for alertmanager_metrics.go.

use super::*;
use prometheus::{Histogram, HistogramOpts, IntCounter, IntGauge};

fn counter(reg: &Registry, name: &str, value: u64) {
    let metric = IntCounter::new(name, "help").unwrap();
    metric.inc_by(value);
    reg.register(Box::new(metric)).unwrap();
}

fn gauge(reg: &Registry, name: &str, labels: &[&str], value: i64) {
    let metric = IntGauge::new(name, "help").unwrap();
    metric.set(value);
    reg.register(Box::new(metric)).unwrap();
    let _ = labels;
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsStore
#[test]
fn test_alertmanager_metrics_store() {
    let metrics = AlertmanagerMetrics::new();
    for (user, base) in [("user1", 1u64), ("user2", 10), ("user3", 100)] {
        let reg = Arc::new(Registry::new());
        counter(&reg, "alertmanager_alerts_received_total", 10 * base);
        counter(&reg, "alertmanager_alerts_invalid_total", 2 * base);
        gauge(&reg, "alertmanager_alerts", &[], base as i64);
        gauge(&reg, "alertmanager_config_hash", &[], 0);
        let histogram = Histogram::with_opts(HistogramOpts::new(
            "alertmanager_notification_latency_seconds",
            "help",
        ))
        .unwrap();
        histogram.observe(base as f64);
        reg.register(Box::new(histogram)).unwrap();
        metrics.add_user_registry(user, reg);
    }

    let names = metrics.describe_names();
    assert!(names.contains(&"cortex_alertmanager_alerts"));
    assert!(names.contains(&"cortex_alertmanager_notifications_total"));
    assert_eq!(ALL_DESCS.len(), 47);

    let gathered = metrics.gather();
    let received = gathered
        .iter()
        .find(|mf| mf.get_name() == "cortex_alertmanager_alerts_received_total")
        .unwrap();
    assert_eq!(received.get_metric().len(), 3);
    for (idx, user) in ["user1", "user2", "user3"].iter().enumerate() {
        let metric = &received.get_metric()[idx];
        assert!(metric
            .get_label()
            .iter()
            .any(|label| label.get_name() == "user" && label.get_value() == *user));
    }
    assert_eq!(
        received
            .get_metric()
            .iter()
            .map(|metric| metric.get_counter().get_value())
            .sum::<f64>(),
        1110.0
    );
}

// Upstream: pkg/alertmanager/alertmanager_metrics_test.go::TestAlertmanagerMetricsRemoval
#[test]
fn test_alertmanager_metrics_removal() {
    let metrics = AlertmanagerMetrics::new();
    let reg = Arc::new(Registry::new());
    counter(&reg, "alertmanager_alerts_received_total", 1);
    gauge(&reg, "alertmanager_alerts", &[], 1);
    metrics.add_user_registry("user1", reg);
    metrics.remove_user_registry("user1");
    let gathered = metrics.gather();
    assert!(gathered
        .iter()
        .any(|mf| mf.get_name() == "cortex_alertmanager_alerts_received_total"));
    assert!(!gathered
        .iter()
        .any(|mf| mf.get_name() == "cortex_alertmanager_alerts"));
}
