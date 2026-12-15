//! Wave-2 ruler conformance & hardening regression tests
//! (F11/F34/F42, F12/F35, F13/F16/F36/F44, F14/F15, F17/F40/F41, F21/F32/F33).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_tsdb::labels::Labels;
use parking_lot::Mutex;
use prometheus::proto::{Metric, MetricFamily};

use crate::api::{query_map, API};
use crate::config::RingConfig as RulerRingConfig;
use crate::engine::{Alert, AlertingRule, EvalContext, RecordingRule, Rule};
use crate::manager::{DefaultMultiTenantManager, RuleGroupsByUser};
use crate::notifier::{
    AlertNotifier, AlertmanagerClientConfig, AlertmanagerNotifier, NotifierAlert, NotifierOptions,
    SharedNotifier,
};
use crate::query::{NoopRuleQueryStats, QueryResult, RuleQueryable, RuleSample};
use crate::query_utils::remote_querier_decoder::{JsonDecoder, QueryDecoder};
use crate::ring::RulerRing;
use crate::ruler::{RuleSyncReason, Ruler};
use crate::rulestore::{BucketRuleStore, LocalBucket, RuleStore};
use crate::test_support::TestLimits;
use crate::Config;

#[derive(Default)]
struct CapturingQueryable {
    queries: Mutex<Vec<String>>,
}

#[async_trait]
impl RuleQueryable for CapturingQueryable {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        self.queries.lock().push(query.to_string());
        Ok(QueryResult {
            samples: vec![RuleSample::float(
                Labels::from_pairs([("__name__", "up")]),
                1.0,
                timestamp_ms,
            )],
            ..Default::default()
        })
    }
}

fn find_metric<'a>(
    families: &'a [MetricFamily],
    name: &str,
    labels: &[(&str, &str)],
) -> Option<&'a Metric> {
    families
        .iter()
        .find(|mf| mf.get_name() == name)
        .and_then(|mf| {
            mf.get_metric().iter().find(|m| {
                labels.iter().all(|(k, v)| {
                    m.get_label()
                        .iter()
                        .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
                })
            })
        })
}

#[test]
fn json_decoder_matches_go_model_sample_and_histogram_validation() {
    // Valid histogram: projects to float-only 0.0 with histogram timestamp (no histogram slots).
    let valid = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"hist_metric","job":"j"},"histogram":[1797333763.098,{"count":"10","sum":"25.5","buckets":[[3,"-0.001","0.001","2"],[0,"0.5","1","5"]]}]}]}}"#;
    let samples = JsonDecoder.decode(valid).expect("valid JSON histogram vector must decode");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp_ms, 1_797_333_763_098);
    assert_eq!(samples[0].value, 0.0);
    assert!(samples[0].histogram.is_none());
    assert!(samples[0].int_histogram.is_none());
    assert_eq!(samples[0].labels.get("__name__"), "hist_metric");
    assert_eq!(samples[0].labels.get("job"), "j");

    // Malformed fixtures rejected by Go model.Sample.UnmarshalJSON / SampleHistogramPair.UnmarshalJSON:
    let invalid_cases: &[(&str, &[u8])] = &[
        (
            "null histogram pair without value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,null]}]}}"#,
        ),
        (
            "null histogram pair with valid value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"value":[1,"5"],"histogram":[1,null]}]}}"#,
        ),
        (
            "non-numeric histogram count",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":"nope","sum":"1"}]}]}}"#,
        ),
        (
            "unquoted numeric histogram count",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":10,"sum":"1"}]}]}}"#,
        ),
        (
            "malformed bucket length",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":"1","sum":"1","buckets":[[0,"0","1"]]}]}]}}"#,
        ),
        (
            "non-integer bucket boundary",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":"1","sum":"1","buckets":[["0","0","1","1"]]}]}]}}"#,
        ),
        (
            "non-string bucket count",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":"1","sum":"1","buckets":[[0,"0","1",1]]}]}]}}"#,
        ),
        (
            "valid histogram with invalid accompanying value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"value":[1,"not_a_float"],"histogram":[1,{"count":"1","sum":"1"}]}]}}"#,
        ),
        (
            "non-object vector element",
            br#"{"status":"success","data":{"resultType":"vector","result":[42]}}"#,
        ),
    ];
    for (name, body) in invalid_cases {
        assert!(
            JsonDecoder.decode(body).is_err(),
            "expected decode error for case {name:?}"
        );
    }
}

#[tokio::test]
async fn recording_and_alerting_rules_display_and_evaluate_canonical_promql() {
    let queryable = Arc::new(CapturingQueryable::default());
    let external_labels = std::collections::BTreeMap::new();
    let ctx = EvalContext {
        timestamp_ms: 1_700_000_000_000,
        query_offset_ms: 0,
        resend_delay: Duration::from_secs(60),
        interval: Duration::from_secs(60),
        queryable: queryable.as_ref(),
        external_url: "http://mimir.example.com",
        external_labels: &external_labels,
        limit: 0,
        query_context: Default::default(),
    };

    // 1. Recording rule with UTF-8 quoted metric selector + non-canonical spacing.
    let mut rec_utf8 = RecordingRule::new(
        "wt.rec.utf8/日本語".to_string(),
        r#"{"wt.src.utf8/日本語"}"#.to_string(),
        Labels::empty(),
    );
    assert_eq!(rec_utf8.query(), r#"{__name__="wt.src.utf8/日本語"}"#);
    let _ = rec_utf8.eval(&ctx).await;

    let mut rec_spaced = RecordingRule::new(
        "rec_spaced".to_string(),
        "up   +   1".to_string(),
        Labels::empty(),
    );
    assert_eq!(rec_spaced.query(), "up + 1");
    let _ = rec_spaced.eval(&ctx).await;

    // 2. Alerting rule using extended UTF-8 syntax.
    let mut alert_utf8 = AlertingRule::new(
        "AlertUtf8".to_string(),
        r#"{"wt.alert.utf8/日本語"}   >   0"#.to_string(),
        0,
        0,
        Labels::empty(),
        Labels::empty(),
    );
    assert_eq!(alert_utf8.query(), r#"{__name__="wt.alert.utf8/日本語"} > 0"#);
    let _ = alert_utf8.eval(&ctx).await;

    let seen = queryable.queries.lock().clone();
    assert_eq!(
        seen,
        vec![
            r#"{__name__="wt.src.utf8/日本語"}"#.to_string(),
            "up + 1".to_string(),
            r#"{__name__="wt.alert.utf8/日本語"} > 0"#.to_string(),
        ],
        "both recording and alerting rule evaluation must send canonical PromQL expressions"
    );
}

#[tokio::test]
async fn config_api_unknown_fields_and_go_compatible_pagination_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn RuleStore> = Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(
        object_store::memory::InMemory::new(),
    ))));
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), store, limits);

    // Unknown YAML field must return 202 Accepted; create three sorted groups: ns-a/grp-1, ns-m/grp-2, ns-z/grp-3.
    let specs = [
        (
            "ns-a",
            r#"name: grp-1
unknown_extra_field: 123
rules:
  - record: wt.rec.utf8/日本語
    expr: '{"wt.src.utf8/日本語"}'
"#,
        ),
        (
            "ns-m",
            r#"name: grp-2
rules:
  - alert: AlertUtf8
    expr: '{"wt.alert.utf8/日本語"} > 0'
"#,
        ),
        (
            "ns-z",
            "name: grp-3
rules:
  - record: r3
    expr: vector(1)
",
        ),
    ];
    for (ns, yaml) in specs {
        let resp = api
            .create_rule_group("tenant-p", ns, yaml, &axum::http::HeaderMap::new())
            .await;
        assert_eq!(resp.status(), axum::http::StatusCode::ACCEPTED);
    }
    ruler
        .sync_rules(&[], RuleSyncReason::Initial, true)
        .await
        .unwrap();

    // Verify canonical display on both recording and alerting rules in /prometheus/api/v1/rules.
    let all_resp = api
        .prometheus_rules("tenant-p", &crate::api::QueryParams::default())
        .await;
    let all_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(all_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        all_json["data"]["groups"][0]["rules"][0]["query"].as_str(),
        Some(r#"{__name__="wt.src.utf8/日本語"}"#)
    );
    assert_eq!(
        all_json["data"]["groups"][1]["rules"][0]["query"].as_str(),
        Some(r#"{__name__="wt.alert.utf8/日本語"} > 0"#)
    );

    // Table-test pagination against Go base64.URLEncoding.DecodeString partial-byte behavior:
    // 1. "!" -> decodes to [] (empty prefix) -> returns page 1 ("grp-1") + next token for "grp-2".
    // 2. "invalid_token" -> decodes 3 quanta starting with 0x8a (> 'n') -> returns [].
    // 3. "bnMt!" -> "bnMt" decodes to "ns-" (< "ns-a/grp-1") -> returns "grp-1".
    // 4. "bnMtbQ==!" -> "bnMtbQ==" decodes to "ns-m" (> "ns-a/grp-1", < "ns-m/grp-2") -> returns "grp-2".
    // 5. Valid cursor returned from page 1 -> returns "grp-2".
    let page1_query = query_map(Some("group_limit=1"));
    let page1_resp = api.prometheus_rules("tenant-p", &page1_query).await;
    let page1_json: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(page1_resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    let valid_page2_token = page1_json["data"]["groupNextToken"]
        .as_str()
        .expect("page 1 must emit groupNextToken")
        .to_string();

    let cases: &[(&str, Vec<&str>)] = &[
        ("!", vec!["grp-1"]),
        ("invalid_token", vec![]),
        ("bnMt!", vec!["grp-1"]),
        ("bnMtbQ==!", vec!["grp-2"]),
        (&valid_page2_token, vec!["grp-2"]),
    ];
    for (token, expected_groups) in cases {
        let qs = format!("group_limit=1&group_next_token={token}");
        let resp = api.prometheus_rules("tenant-p", &query_map(Some(&qs))).await;
        assert_eq!(resp.status(), axum::http::StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let names: Vec<String> = body["data"]["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["name"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            names, *expected_groups,
            "unexpected pagination result for group_next_token={token:?}"
        );
    }
}

#[tokio::test]
async fn slow_notifier_setup_does_not_block_other_tenants_and_errors_prevent_install() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let reg = prometheus::Registry::new();
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        Some(&reg),
    ));

    // Seed tenant-other first so get_rules has a tenant to read.
    let mut initial: RuleGroupsByUser = HashMap::new();
    initial.insert(
        "tenant-other".to_string(),
        vec![RuleGroupDesc {
            name: "g-other".into(),
            namespace: "ns".into(),
            user: "tenant-other".into(),
            rules: vec![RuleDesc {
                record: "r".into(),
                expr: "vector(1)".into(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    );
    manager.sync_full_rule_groups(&initial);

    // 1. Blocking ensure_tenant for tenant-slow must NOT block get_rules("tenant-other") (F12/F35).
    struct BlockingNotifier {
        entered: Arc<std::sync::Barrier>,
        release: Arc<std::sync::Barrier>,
    }

    #[async_trait]
    impl AlertNotifier for BlockingNotifier {
        async fn send(&self, _user: &str, _expr: &str, _alerts: &[Alert]) {}
        fn ensure_tenant(&self, user: &str) -> Result<(), String> {
            if user == "tenant-slow" {
                self.entered.wait();
                self.release.wait();
            }
            Ok(())
        }
    }

    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    manager.set_notifier(Some(Arc::new(BlockingNotifier {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    })));

    let mut slow_map: RuleGroupsByUser = HashMap::new();
    slow_map.insert(
        "tenant-slow".to_string(),
        vec![RuleGroupDesc {
            name: "g-slow".into(),
            namespace: "ns".into(),
            user: "tenant-slow".into(),
            rules: vec![RuleDesc {
                record: "r".into(),
                expr: "vector(1)".into(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    );
    let mgr_sync = Arc::clone(&manager);
    let sync_handle = tokio::task::spawn_blocking(move || {
        mgr_sync.sync_partial_rule_groups(&slow_map);
    });
    tokio::task::spawn_blocking({
        let entered = Arc::clone(&entered);
        move || {
            entered.wait();
        }
    })
    .await
    .unwrap();

    // While ensure_tenant("tenant-slow") is blocked, get_rules("tenant-other") must succeed immediately.
    let other_groups = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking({
            let mgr = Arc::clone(&manager);
            move || mgr.get_rules("tenant-other")
        }),
    )
    .await
    .expect("get_rules for unrelated tenant stalled on global write lock")
    .unwrap();
    assert_eq!(other_groups.len(), 1);

    release.wait();
    sync_handle.await.unwrap();

    // 2. Notifier setup failure must prevent installing manager, set last_reload_successful=0,
    // and retry cleanly on the next unchanged sync once config is fixed (F14/F15).
    let am_url = Arc::new(Mutex::new("://invalid-alertmanager-url".to_string()));
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://mimir.example.com".to_string(),
            Arc::new({
                let am_url = Arc::clone(&am_url);
                move |_| AlertmanagerClientConfig {
                    alertmanager_url: am_url.lock().clone(),
                    ..Default::default()
                }
            }),
            Some(&reg),
        )
        .unwrap(),
    );
    manager.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&notifier)))));

    let mut bad_map: RuleGroupsByUser = HashMap::new();
    bad_map.insert(
        "tenant-bad".to_string(),
        vec![RuleGroupDesc {
            name: "g-bad".into(),
            namespace: "ns".into(),
            user: "tenant-bad".into(),
            rules: vec![RuleDesc {
                record: "r".into(),
                expr: "vector(1)".into(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    );
    manager.sync_partial_rule_groups(&bad_map);
    assert!(
        manager.get_rules("tenant-bad").is_empty(),
        "failing notifier setup must not publish tenant manager"
    );
    let families = reg.gather();
    let reload_ok = find_metric(
        &families,
        "cortex_ruler_config_last_reload_successful",
        &[("user", "tenant-bad")],
    )
    .expect("last_reload_successful metric for tenant-bad");
    assert_eq!(reload_ok.get_gauge().get_value(), 0.0);

    // Fix the alertmanager URL and re-sync the exact same rules: must retry and succeed!
    *am_url.lock() = "http://127.0.0.1:9093".to_string();
    manager.sync_partial_rule_groups(&bad_map);
    assert_eq!(manager.get_rules("tenant-bad").len(), 1);
    let families = reg.gather();
    let reload_ok = find_metric(
        &families,
        "cortex_ruler_config_last_reload_successful",
        &[("user", "tenant-bad")],
    )
    .unwrap();
    assert_eq!(reload_ok.get_gauge().get_value(), 1.0);
}

#[tokio::test]
async fn notifier_discovery_metrics_track_real_events_preserve_dns_and_retire_removed_configs() {
    let reg = prometheus::Registry::new();
    let ring_cfg = RulerRingConfig {
        instance_id: "ruler-1".to_string(),
        instance_addr: "127.0.0.1".to_string(),
        instance_port: 9095,
        ..Default::default()
    };
    let mut ring = RulerRing::new(&ring_cfg, None, Some(&reg)).await.unwrap();
    let lc_svc = ring.lifecycler_service().unwrap();
    let ring_svc = ring.ring.clone().into_service();
    let ctx = mimir_common::services::ServiceContext::background();
    mimir_common::services::start_and_await_running(ctx.clone(), lc_svc.as_ref())
        .await
        .unwrap();
    mimir_common::services::start_and_await_running(ctx.clone(), ring_svc.as_ref())
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn RuleStore> = Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(
        object_store::memory::InMemory::new(),
    ))));
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        Some(&reg),
    ));

    let tenant_urls = Arc::new(Mutex::new(HashMap::from([
        (
            "tenant-static".to_string(),
            "http://127.0.0.1:9093,http://127.0.0.1:9094".to_string(),
        ),
        (
            "tenant-dns".to_string(),
            "dnssrv+http://_http._tcp.am.local".to_string(),
        ),
    ])));

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://mimir.example.com".to_string(),
            Arc::new({
                let tenant_urls = Arc::clone(&tenant_urls);
                move |user| AlertmanagerClientConfig {
                    alertmanager_url: tenant_urls.lock().get(user).cloned().unwrap_or_default(),
                    ..Default::default()
                }
            }),
            Some(&reg),
        )
        .unwrap()
        .with_dns_resolver(Arc::new(|_qtype, _host| {
            Ok(vec!["127.0.0.1:19093".to_string(), "127.0.0.1:19094".to_string()])
        })),
    );
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    ruler.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&notifier)))));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), store, limits);

    // 1. Sync a recording-only static tenant with 2 URLs: assert exact label sets, values & update counts.
    let resp = api
        .create_rule_group(
            "tenant-static",
            "ns-m",
            "name: grp-m
rules:
  - record: foo
    expr: vector(1)
",
            &axum::http::HeaderMap::new(),
        )
        .await;
    assert_eq!(resp.status(), axum::http::StatusCode::ACCEPTED);
    ruler
        .sync_rules(&[], RuleSyncReason::Initial, true)
        .await
        .unwrap();

    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_capacity",
            &[("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        NotifierOptions::default().queue_capacity as f64
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        2.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[("config", "config-0"), ("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        1.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[("config", "config-1"), ("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        1.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_received_updates_total",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        2.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_total",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        2.0
    );
    let ts_before = find_metric(
        &fams,
        "cortex_prometheus_sd_last_update_timestamp_seconds",
        &[("config", "config-0"), ("name", "notify"), ("user", "tenant-static")],
    )
    .unwrap()
    .get_gauge()
    .get_value();
    assert!(ts_before > 0.0);

    // 2. Unrelated rule-only reload must NOT advance discovery timestamp or increment SD update counts (F13/F16).
    tokio::time::sleep(Duration::from_millis(25)).await;
    api.create_rule_group(
        "tenant-static",
        "ns-m",
        "name: grp-m
rules:
  - record: foo
    expr: vector(2)
",
        &axum::http::HeaderMap::new(),
    )
    .await;
    ruler
        .sync_rules(&[], RuleSyncReason::ApiChange, true)
        .await
        .unwrap();

    let fams = reg.gather();
    let ts_after_rule_reload = find_metric(
        &fams,
        "cortex_prometheus_sd_last_update_timestamp_seconds",
        &[("config", "config-0"), ("name", "notify"), ("user", "tenant-static")],
    )
    .unwrap()
    .get_gauge()
    .get_value();
    assert_eq!(
        ts_after_rule_reload, ts_before,
        "rule-only reload must not advance discovery freshness timestamp"
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_received_updates_total",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        2.0
    );

    // 3. Replace tenant-static config from 2 URLs -> 1 URL: config-1 and removed URL metrics must be retired (F36).
    tenant_urls
        .lock()
        .insert("tenant-static".to_string(), "http://127.0.0.1:9093".to_string());
    notifier.ensure_tenant("tenant-static").unwrap();

    let fams = reg.gather();
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[("config", "config-1"), ("name", "notify"), ("user", "tenant-static")]
        )
        .is_none(),
        "removed config-1 must be retired from sd_discovered_targets"
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-static"), ("alertmanager", "http://127.0.0.1:9094/api/v2/alerts")]
        )
        .is_none(),
        "removed alertmanager URL must be retired from queue_length"
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-static"), ("alertmanager", "http://127.0.0.1:9093/api/v2/alerts")]
        )
        .is_some(),
        "surviving alertmanager URL must remain present"
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        1.0
    );

    // 4. DNS-only tenant: DNS refresh populates SD metrics & alertmanagers_discovered=2,
    // and a subsequent rule-only reload preserves discovered count=2 (F13/F16).
    api.create_rule_group(
        "tenant-dns",
        "ns-dns",
        "name: grp-dns
rules:
  - record: d1
    expr: vector(1)
",
        &axum::http::HeaderMap::new(),
    )
    .await;
    ruler
        .sync_rules(&[], RuleSyncReason::ApiChange, true)
        .await
        .unwrap();
    notifier
        .send_notifier_alerts(
            "tenant-dns",
            vec![NotifierAlert {
                labels: std::collections::BTreeMap::from([(
                    "alertname".to_string(),
                    "DnsTest".to_string(),
                )]),
                annotations: std::collections::BTreeMap::new(),
                starts_at_ms: 1_700_000_000_000,
                ends_at_ms: 0,
                generator_url: "http://mimir.example.com".to_string(),
            }],
        )
        .await;

    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-dns")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        2.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[("config", "config-0"), ("name", "notify"), ("user", "tenant-dns")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        2.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_received_updates_total",
            &[("name", "notify"), ("user", "tenant-dns")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        1.0
    );

    // Rule-only reload on tenant-dns must NOT overwrite alertmanagers_discovered with 0.
    api.create_rule_group(
        "tenant-dns",
        "ns-dns",
        "name: grp-dns
rules:
  - record: d1
    expr: vector(2)
",
        &axum::http::HeaderMap::new(),
    )
    .await;
    ruler
        .sync_rules(&[], RuleSyncReason::ApiChange, true)
        .await
        .unwrap();
    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-dns")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        2.0,
        "rule-only reload on DNS tenant must not clobber alertmanagers_discovered back to 0"
    );

    notifier.shutdown(Duration::from_secs(2)).await;
    let _ = mimir_common::services::stop_and_await_terminated(ctx.clone(), ring_svc.as_ref()).await;
    let _ = mimir_common::services::stop_and_await_terminated(ctx, lc_svc.as_ref()).await;
}
