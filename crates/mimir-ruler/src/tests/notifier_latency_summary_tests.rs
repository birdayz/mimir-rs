//! The `cortex_prometheus_notifications_latency_seconds` summary child of an Alertmanager URL
//! appears with the first successful send (Prometheus `sendloop.go` sendOne), not on discovery,
//! and disappears with the URL.

use std::sync::Arc;
use std::time::Duration;

use prometheus::proto::{MetricFamily, MetricType};

use crate::notifier::{
    AlertmanagerClientConfig, AlertmanagerNotifier, NotifierAlert, NotifierOptions,
};

const LATENCY: &str = "cortex_prometheus_notifications_latency_seconds";
const SENT: &str = "cortex_prometheus_notifications_sent_total";

fn series<'a>(
    families: &'a [MetricFamily],
    name: &str,
    user: &str,
    url: &str,
) -> Option<(&'a MetricFamily, &'a prometheus::proto::Metric)> {
    let family = families.iter().find(|f| f.get_name() == name)?;
    let metric = family.get_metric().iter().find(|m| {
        let has = |k: &str, v: &str| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == k && l.get_value() == v)
        };
        has("user", user) && has("alertmanager", url)
    })?;
    Some((family, metric))
}

#[tokio::test]
async fn latency_summary_child_is_created_by_first_success_and_retired_with_the_url() {
    let app = axum::Router::new().route(
        "/api/v2/alerts",
        axum::routing::post(|_body: axum::body::Bytes| async { axum::http::StatusCode::OK }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let reg = prometheus::Registry::new();
    let url = format!("http://{addr}/api/v2/alerts");
    let current_url = Arc::new(parking_lot::Mutex::new(format!("http://{addr}")));
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                max_batch_size: 1,
                timeout: Duration::from_secs(5),
                ..Default::default()
            },
            "http://mimir.example.com".to_string(),
            Arc::new({
                let current_url = Arc::clone(&current_url);
                move |_| AlertmanagerClientConfig {
                    alertmanager_url: current_url.lock().clone(),
                    ..Default::default()
                }
            }),
            Some(&reg),
        )
        .unwrap()
        .with_discovery_intervals(Duration::from_millis(20), Duration::from_millis(40)),
    );

    notifier.ensure_tenant("tenant").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let before = loop {
        let families = reg.gather();
        if series(&families, "cortex_prometheus_notifications_queue_length", "tenant", &url).is_some() {
            break families;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "discovery never published the URL's other series"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(
        series(&before, LATENCY, "tenant", &url).is_none(),
        "no latency series before a notification was accepted"
    );

    notifier
        .send_notifier_alerts(
            "tenant",
            vec![NotifierAlert {
                labels: std::collections::BTreeMap::from([(
                    "alertname".to_string(),
                    "A".to_string(),
                )]),
                annotations: std::collections::BTreeMap::new(),
                starts_at_ms: 1_700_000_000_000,
                ends_at_ms: 0,
                generator_url: "http://mimir.example.com".to_string(),
            }],
        )
        .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let families = reg.gather();
        let sent = series(&families, SENT, "tenant", &url)
            .map(|(_, m)| m.get_counter().get_value())
            .unwrap_or(0.0);
        if sent >= 1.0 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "alert was never sent");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let after = reg.gather();
    let (family, metric) = series(&after, LATENCY, "tenant", &url)
        .expect("a successful send creates the latency summary child");
    assert_eq!(family.get_field_type(), MetricType::SUMMARY);
    let summary = metric.get_summary();
    assert_eq!(summary.get_sample_count(), 1);
    let quantiles: Vec<f64> = summary
        .get_quantile()
        .iter()
        .map(|q| q.get_quantile())
        .collect();
    assert_eq!(quantiles, vec![0.5, 0.9, 0.99]);

    *current_url.lock() = "http://127.0.0.1:19999".to_string();
    notifier.ensure_tenant("tenant").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let families = reg.gather();
        if series(&families, LATENCY, "tenant", &url).is_none() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "latency series of the retired URL was never removed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    srv.abort();
}
