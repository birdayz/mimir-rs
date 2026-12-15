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
    // 1. Valid histogram: projects to float-only 0.0 with histogram timestamp (no histogram slots).
    let valid = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"hist_metric","job":"j"},"histogram":[1797333763.098,{"count":"10","sum":"25.5","buckets":[[3,"-0.001","0.001","2"],[0,"0.5","1","5"]]}]}]}}"#;
    let samples = JsonDecoder.decode(valid).expect("valid JSON histogram vector must decode");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp_ms, 1_797_333_763_098);
    assert_eq!(samples[0].value, 0.0);
    assert!(samples[0].histogram.is_none());
    assert!(samples[0].int_histogram.is_none());
    assert_eq!(samples[0].labels.get("__name__"), "hist_metric");
    assert_eq!(samples[0].labels.get("job"), "j");

    // 2. Both valid "value" and valid "histogram" with distinct timestamps: histogram wins (model/value.go:124-130).
    let both_valid = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"both"},"value":[10,"99"],"histogram":[20.5,{"count":"1","sum":"2"}]}]}}"#;
    let both = JsonDecoder.decode(both_valid).expect("valid dual pair must decode");
    assert_eq!(both.len(), 1);
    assert_eq!(both[0].timestamp_ms, 20_500);
    assert_eq!(both[0].value, 0.0);

    // 3. Go fixed-size array SamplePair semantics: short pairs [], [1] and overlong [1,"5",0] succeed.
    let short_and_overlong = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"empty"},"value":[]},{"metric":{"__name__":"one"},"value":[12.345]},{"metric":{"__name__":"extra"},"value":[1,"5",0,{"ignored":true}]},{"metric":{"__name__":"val_null"},"value":null}]}}"#;
    let parsed = JsonDecoder
        .decode(short_and_overlong)
        .expect("Go-valid short/overlong/null value pairs must decode");
    assert_eq!(parsed.len(), 4);
    assert_eq!((parsed[0].timestamp_ms, parsed[0].value), (0, 0.0));
    assert_eq!((parsed[1].timestamp_ms, parsed[1].value), (12_345, 0.0));
    assert_eq!((parsed[2].timestamp_ms, parsed[2].value), (1_000, 5.0));
    assert_eq!((parsed[3].timestamp_ms, parsed[3].value), (0, 0.0));

    // 4. Scalar overlong pair succeeds (fixed-size [2]any).
    let overlong_scalar =
        br#"{"status":"success","data":{"resultType":"scalar","result":[7.5,"42.25",999]}}"#;
    let sc = JsonDecoder
        .decode(overlong_scalar)
        .expect("overlong scalar pair must decode");
    assert_eq!(sc.len(), 1);
    assert_eq!((sc[0].timestamp_ms, sc[0].value), (7_500, 42.25));

    // 5. Malformed fixtures rejected by Go model.Sample / SamplePair / SampleHistogramPair / Scalar UnmarshalJSON:
    let invalid_cases: &[(&str, &[u8])] = &[
        (
            "explicit histogram null without value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":null}]}}"#,
        ),
        (
            "explicit histogram null with valid value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"value":[1,"5"],"histogram":null}]}}"#,
        ),
        (
            "explicit histogram count null",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":null,"sum":"1"}]}]}}"#,
        ),
        (
            "explicit histogram sum null",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,{"count":"1","sum":null}]}]}}"#,
        ),
        (
            "null histogram object without value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1,null]}]}}"#,
        ),
        (
            "null histogram object with valid value",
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
            "unquoted numeric sample value standalone",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":[1,5]}]}}"#,
        ),
        (
            "unquoted numeric sample value alongside valid histogram",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":[1,5],"histogram":[2,{"count":"1","sum":"1"}]}]}}"#,
        ),
        (
            "quoted timestamp in vector value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":["1","5"]}]}}"#,
        ),
        (
            "quoted timestamp in histogram pair",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":["1",{"count":"1","sum":"1"}]}]}}"#,
        ),
        (
            "unquoted numeric scalar value",
            br#"{"status":"success","data":{"resultType":"scalar","result":[1,5]}}"#,
        ),
        (
            "quoted timestamp in scalar",
            br#"{"status":"success","data":{"resultType":"scalar","result":["1","5"]}}"#,
        ),
        (
            "short scalar pair",
            br#"{"status":"success","data":{"resultType":"scalar","result":[1]}}"#,
        ),
        (
            "null scalar",
            br#"{"status":"success","data":{"resultType":"scalar","result":null}}"#,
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
            "non-string metric label value",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":123},"value":[1,"5"]}]}}"#,
        ),
        (
            "non-object metric field",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":"bad","value":[1,"5"]}]}}"#,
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

#[tokio::test(flavor = "current_thread")]
async fn slow_notifier_setup_does_not_block_other_tenants_and_errors_prevent_install() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let reg = prometheus::Registry::new();
    let store: Arc<dyn RuleStore> = Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(
        object_store::memory::InMemory::new(),
    ))));
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        Some(&reg),
    ));
    let ruler = Arc::new(Ruler::new(
        cfg.clone(),
        Arc::clone(&manager),
        Arc::clone(&store),
        limits.clone(),
    ));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), Arc::clone(&store), limits.clone());

    // Seed tenant-other and tenant-slow in the rule store.
    assert_eq!(
        api.create_rule_group(
            "tenant-other",
            "ns",
            "name: g-other
rules:
  - record: r
    expr: vector(1)
",
            &axum::http::HeaderMap::new(),
        )
        .await
        .status(),
        axum::http::StatusCode::ACCEPTED
    );
    ruler
        .sync_rules(&[], RuleSyncReason::Initial, true)
        .await
        .unwrap();

    // 1. Drive BOTH partial and full production Ruler::sync_rules on a current-thread runtime
    // with a bounded-channel blocking notifier. Independent executor tasks AND get_rules for
    // unrelated tenants must complete while ensure_tenant("tenant-slow") is blocked (F24/F25).
    struct BoundedBlockingNotifier {
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    #[async_trait]
    impl AlertNotifier for BoundedBlockingNotifier {
        async fn send(&self, _user: &str, _expr: &str, _alerts: &[Alert]) {}
        fn ensure_tenant(&self, user: &str) -> Result<(), String> {
            if user == "tenant-slow" {
                if let Some(tx) = self.entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                let _ = self
                    .release_rx
                    .lock()
                    .recv_timeout(Duration::from_secs(5));
            }
            Ok(())
        }
    }

    for (mode, user_ids) in [
        ("partial", vec!["tenant-slow".to_string()]),
        ("full", Vec::<String>::new()),
    ] {
        // Update tenant-slow's rule so each mode executes ensure_tenant on a changed group.
        let expr = if mode == "partial" { "vector(1)" } else { "vector(2)" };
        assert_eq!(
            api.create_rule_group(
                "tenant-slow",
                "ns",
                &format!("name: g-slow
rules:
  - record: r
    expr: {expr}
"),
                &axum::http::HeaderMap::new(),
            )
            .await
            .status(),
            axum::http::StatusCode::ACCEPTED
        );

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        ruler.set_notifier(Some(Arc::new(BoundedBlockingNotifier {
            entered_tx: Mutex::new(Some(entered_tx)),
            release_rx: Mutex::new(release_rx),
        })));

        let r_sync = Arc::clone(&ruler);
        let sync_task = tokio::spawn(async move {
            r_sync
                .sync_rules(&user_ids, RuleSyncReason::ApiChange, true)
                .await
        });

        // Wait (bounded!) until ensure_tenant("tenant-slow") is entered on the blocking pool.
        let entered_res = tokio::task::spawn_blocking(move || {
            entered_rx.recv_timeout(Duration::from_secs(5))
        })
        .await
        .unwrap();

        // While ensure_tenant("tenant-slow") is blocked, BOTH an independent current-thread task
        // AND get_rules("tenant-other") must succeed promptly. Save results before asserting,
        // and unconditionally release + join sync_task first so a regression never hangs teardown.
        let independent_task_ok = if entered_res.is_ok() {
            tokio::time::timeout(Duration::from_secs(2), async {
                let (tx, rx) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    let _ = tx.send(42u32);
                });
                rx.await
            })
            .await
            .ok()
            .and_then(|r| r.ok())
            == Some(42)
        } else {
            false
        };
        let other_groups_res = if entered_res.is_ok() {
            tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking({
                    let mgr = Arc::clone(&manager);
                    move || mgr.get_rules("tenant-other")
                }),
            )
            .await
            .ok()
            .and_then(|r| r.ok())
        } else {
            None
        };

        // Unconditionally release and join BEFORE asserting!
        let _ = release_tx.send(());
        let sync_res = tokio::time::timeout(Duration::from_secs(5), sync_task)
            .await
            .expect("sync task should finish after release")
            .unwrap();

        assert!(entered_res.is_ok(), "{mode} sync never entered ensure_tenant");
        assert!(
            independent_task_ok,
            "{mode} Ruler::sync_rules blocked the current-thread Tokio executor"
        );
        assert_eq!(
            other_groups_res.map(|g| g.len()),
            Some(1),
            "{mode} get_rules for unrelated tenant stalled on global write lock"
        );
        assert!(sync_res.is_ok(), "{mode} sync failed: {sync_res:?}");
    }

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

    let dns_targets = Arc::new(Mutex::new(vec![
        "127.0.0.1:19093".to_string(),
        "127.0.0.1:19094".to_string(),
    ]));
    let notifier_opts = NotifierOptions {
        refresh_interval: Duration::from_millis(40),
        ..Default::default()
    };
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            notifier_opts.clone(),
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
        .with_dns_resolver(Arc::new({
            let dns_targets = Arc::clone(&dns_targets);
            move |_qtype, _host| Ok(dns_targets.lock().clone())
        })),
    );
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    ruler.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&notifier)))));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), store, limits);

    // 1. Sync a recording-only static tenant with 2 URLs: assert ALL 19 ring/lifecycler +
    // notifier/SD families (F26) AND exact provider-receive vs coalesced-dispatch counts (F15).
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
    let names: std::collections::HashSet<String> =
        fams.iter().map(|mf| mf.get_name().to_string()).collect();
    for expected in [
        "cortex_lifecycler_read_only",
        "cortex_ring_member_heartbeats_total",
        "cortex_ring_member_tokens_owned",
        "cortex_ring_member_tokens_to_own",
        "cortex_ring_members",
        "cortex_ring_tokens_total",
        "cortex_ring_oldest_member_timestamp",
        "cortex_prometheus_notifications_alertmanagers_discovered",
        "cortex_prometheus_notifications_dropped_total",
        "cortex_prometheus_notifications_errors_total",
        "cortex_prometheus_notifications_queue_capacity",
        "cortex_prometheus_notifications_queue_length",
        "cortex_prometheus_notifications_sent_total",
        "cortex_prometheus_sd_discovered_targets",
        "cortex_prometheus_sd_failed_configs",
        "cortex_prometheus_sd_last_update_timestamp_seconds",
        "cortex_prometheus_sd_received_updates_total",
        "cortex_prometheus_sd_updates_delayed_total",
        "cortex_prometheus_sd_updates_total",
    ] {
        assert!(
            names.contains(expected),
            "ruler registry missing {expected}; got: {names:?}"
        );
    }
    for url in [
        "http://127.0.0.1:9093/api/v2/alerts",
        "http://127.0.0.1:9094/api/v2/alerts",
    ] {
        for family in [
            "cortex_prometheus_notifications_sent_total",
            "cortex_prometheus_notifications_errors_total",
            "cortex_prometheus_notifications_dropped_total",
            "cortex_prometheus_notifications_queue_length",
        ] {
            assert!(
                find_metric(&fams, family, &[("user", "tenant-static"), ("alertmanager", url)])
                    .is_some(),
                "missing {family} for user=tenant-static alertmanager={url}"
            );
        }
    }
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_failed_configs",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        0.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_delayed_total",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        0.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_capacity",
            &[("user", "tenant-static")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        notifier_opts.queue_capacity as f64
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
    // 2 static providers => 2 target-group receives + 2 channel-close receives = 4 received,
    // coalesced into 1 dispatched target-set update (F15, matching Prometheus discovery.Manager).
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_received_updates_total",
            &[("name", "notify"), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        4.0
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
        1.0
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

    // 2. Unrelated rule-only reload must NOT advance discovery timestamp or increment SD update counts.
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
        4.0
    );

    // 3. Replace tenant-static config from 2 URLs -> 1 URL WITHOUT changing rules and drive
    // through production Ruler::sync_rules (Periodic): config-1 and removed URL metrics MUST retire (F8).
    tenant_urls
        .lock()
        .insert("tenant-static".to_string(), "http://127.0.0.1:9093".to_string());
    ruler
        .sync_rules(&[], RuleSyncReason::Periodic, true)
        .await
        .unwrap();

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

    // 4. DNS-only quiet recording tenant (NO alerts ever sent!): background DNS refresh
    // populates SD metrics & alertmanagers_discovered=2 automatically, updates to 1 when DNS
    // targets shrink (retiring removed URL), and a rule-only reload preserves count (F16).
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

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-dns")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(2.0) {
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
            assert!(
                find_metric(
                    &fams,
                    "cortex_prometheus_sd_last_update_timestamp_seconds",
                    &[("config", "config-0"), ("name", "notify"), ("user", "tenant-dns")]
                )
                .unwrap()
                .get_gauge()
                .get_value()
                    > 0.0
            );
            assert!(
                find_metric(
                    &fams,
                    "cortex_prometheus_sd_received_updates_total",
                    &[("name", "notify"), ("user", "tenant-dns")]
                )
                .unwrap()
                .get_counter()
                .get_value()
                    >= 1.0
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "quiet DNS tenant was never discovered without alert sends; got {discovered:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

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

    // Shrink DNS resolution from 2 -> 1 target while tenant remains completely quiet (no alerts sent).
    *dns_targets.lock() = vec!["127.0.0.1:19093".to_string()];
    let shrink_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-dns")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(1.0) {
            assert!(
                find_metric(
                    &fams,
                    "cortex_prometheus_notifications_queue_length",
                    &[("user", "tenant-dns"), ("alertmanager", "http://127.0.0.1:19094/api/v2/alerts")]
                )
                .is_none(),
                "removed DNS target URL must be retired automatically on background refresh"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < shrink_deadline,
            "quiet DNS tenant did not reflect target shrink without sends; got {discovered:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    notifier.shutdown(Duration::from_secs(2)).await;
    let _ = mimir_common::services::stop_and_await_terminated(ctx.clone(), ring_svc.as_ref()).await;
    let _ = mimir_common::services::stop_and_await_terminated(ctx, lc_svc.as_ref()).await;
}

#[test]
fn alertmanager_url_parse_errors_redact_credentials_at_source() {
    let sentinel_user = "alice-secret-user";
    let sentinel_pass = "s3cr3t-p4ssw0rd";
    let bad_urls = [
        format!("http://{sentinel_user}:{sentinel_pass}@am.local:badport"),
        format!("http://{sentinel_user}:{sentinel_pass}+extra@am.local:badport"),
        format!("{sentinel_user}:{sentinel_pass}@am.local:9093"),
        format!("badprefix+http://{sentinel_user}:{sentinel_pass}@am.local:9093"),
        format!("http://{sentinel_user}:{sentinel_pass}@"),
    ];
    for raw in &bad_urls {
        let err = crate::notifier::parse_alertmanager_urls(raw)
            .expect_err(&format!("expected error for malformed URL {raw}"));
        assert!(
            !err.contains(sentinel_pass) && !err.contains(sentinel_user),
            "parse error leaked credentials for {raw:?}: {err}"
        );
    }

    // Also verify the error surfaced through AlertmanagerNotifier::ensure_tenant omits credentials.
    let bad = format!("http://{sentinel_user}:{sentinel_pass}@am.local:badport");
    let notifier = AlertmanagerNotifier::new(
        NotifierOptions::default(),
        "http://mimir.example.com".to_string(),
        Arc::new(move |_| AlertmanagerClientConfig {
            alertmanager_url: bad.clone(),
            ..Default::default()
        }),
        None,
    )
    .unwrap();
    let err = notifier.ensure_tenant("tenant-cred").unwrap_err();
    assert!(
        !err.contains(sentinel_pass) && !err.contains(sentinel_user),
        "notifier ensure_tenant error leaked credentials: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_sync_races_never_republish_removed_tenant_cancel_replacement_or_restore_stale_rules() {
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

    let real_notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://mimir.example.com".to_string(),
            Arc::new(|_| AlertmanagerClientConfig {
                alertmanager_url: "http://127.0.0.1:9093".to_string(),
                ..Default::default()
            }),
            Some(&reg),
        )
        .unwrap(),
    );

    // Pausing wrapper around the real AlertmanagerNotifier: pauses only the FIRST call to
    // ensure_tenant_versioned for a configured target tenant AFTER the inner notifier prepares.
    struct PauseOnceAfterPrepare {
        inner: Arc<AlertmanagerNotifier>,
        pause_user: Mutex<Option<String>>,
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    #[async_trait]
    impl AlertNotifier for PauseOnceAfterPrepare {
        async fn send(&self, user: &str, expr: &str, alerts: &[Alert]) {
            SharedNotifier(Arc::clone(&self.inner))
                .send(user, expr, alerts)
                .await;
        }
        fn ensure_tenant(&self, user: &str) -> Result<(), String> {
            self.inner.ensure_tenant(user)
        }
        fn ensure_tenant_versioned(&self, user: &str) -> Result<Option<u64>, String> {
            let res = self.inner.ensure_tenant_versioned(user);
            let should_pause = {
                let mut target = self.pause_user.lock();
                if target.as_deref() == Some(user) {
                    *target = None;
                    true
                } else {
                    false
                }
            };
            if should_pause {
                if let Some(tx) = self.entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
            }
            res
        }
        fn remove_tenant(&self, user: &str) {
            self.inner.remove_tenant(user);
        }
        fn remove_tenant_if_version(&self, user: &str, expected_version: u64) {
            self.inner.remove_tenant_if_version(user, expected_version);
        }
    }

    let make_group = |user: &str, expr: &str| -> RuleGroupsByUser {
        HashMap::from([(
            user.to_string(),
            vec![RuleGroupDesc {
                name: "g1".into(),
                namespace: "ns".into(),
                user: user.to_string(),
                rules: vec![RuleDesc {
                    record: "r".into(),
                    expr: expr.into(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        )])
    };

    // Case 1 (F9): Pause setup for tenant-rm, stop_user_manager("tenant-rm"), release setup:
    // neither manager, notifier, nor user registry may be republished.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-rm".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_a = make_group("tenant-rm", "vector(1)");
    let h_a = tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_a));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    manager.stop_user_manager("tenant-rm");
    let _ = release_tx.send(());
    h_a.await.unwrap();

    assert!(manager.get_rules("tenant-rm").is_empty());
    assert!(!real_notifier.has_tenant("tenant-rm"));
    assert!(!manager.manager_metrics.has_user_registry("tenant-rm"));

    // Case 2 (F9 + F12): Pause Sync A after preparing notifier, stop tenant-readd, then re-create
    // with Sync B, then release Sync A: Sync B's manager AND live notifier must survive intact.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-readd".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_old = make_group("tenant-readd", "vector(1)");
    let h_a = tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_old));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    manager.stop_user_manager("tenant-readd");
    let groups_new = make_group("tenant-readd", "vector(2)");
    manager.sync_partial_rule_groups(&groups_new);
    assert!(real_notifier.has_tenant("tenant-readd"));

    let _ = release_tx.send(());
    h_a.await.unwrap();

    assert!(
        real_notifier.has_tenant("tenant-readd"),
        "stale superseded sync cancelled the replacement tenant's notifier (F12)"
    );
    let rules_after = manager.get_rules("tenant-readd");
    assert_eq!(rules_after.len(), 1);
    assert_eq!(rules_after[0].rules[0].query(), "vector(2)");

    // Case 3 (F10): Overlapping same-tenant syncs: Sync A (rules A) pauses after prepare,
    // Sync B (rules B) completes, then Sync A resumes: rules B must stay installed, never overwritten by A!
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-overlap".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_v1 = make_group("tenant-overlap", "vector(10)");
    let h_a = tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_v1));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let groups_v2 = make_group("tenant-overlap", "vector(20)");
    manager.sync_partial_rule_groups(&groups_v2);
    let _ = release_tx.send(());
    h_a.await.unwrap();

    let rules_now = manager.get_rules("tenant-overlap");
    assert_eq!(rules_now.len(), 1);
    assert_eq!(
        rules_now[0].rules[0].query(),
        "vector(20)",
        "stale overlapping sync overwrote newer rules B with older rules A (F10)"
    );
    // Subsequent unchanged sync of B must also keep B.
    manager.sync_partial_rule_groups(&groups_v2);
    assert_eq!(manager.get_rules("tenant-overlap")[0].rules[0].query(), "vector(20)");

    real_notifier.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifier_discovery_delayed_receiver_and_superseded_dns_never_restore_retired_metrics() {
    let reg = prometheus::Registry::new();
    let urls = Arc::new(Mutex::new(HashMap::from([
        (
            "tenant-delay".to_string(),
            "http://127.0.0.1:9093,http://127.0.0.1:9094".to_string(),
        ),
        (
            "tenant-stale-dns".to_string(),
            "dnssrv+http://_http._tcp.stale.local".to_string(),
        ),
    ])));
    let (dns_entered_tx, dns_entered_rx) = std::sync::mpsc::channel();
    let (dns_release_tx, dns_release_rx) = std::sync::mpsc::channel();
    let dns_entered_tx = Arc::new(Mutex::new(Some(dns_entered_tx)));
    let dns_release_rx = Arc::new(Mutex::new(Some(dns_release_rx)));

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                refresh_interval: Duration::from_secs(60),
                ..Default::default()
            },
            "http://mimir.example.com".to_string(),
            Arc::new({
                let urls = Arc::clone(&urls);
                move |user| AlertmanagerClientConfig {
                    alertmanager_url: urls.lock().get(user).cloned().unwrap_or_default(),
                    ..Default::default()
                }
            }),
            Some(&reg),
        )
        .unwrap()
        .with_dns_resolver(Arc::new(move |_qtype, _host| {
            if let Some(tx) = dns_entered_tx.lock().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = dns_release_rx.lock().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            Ok(vec!["127.0.0.1:19093".to_string(), "127.0.0.1:19094".to_string()])
        })),
    );

    // 1. Delayed discovery receiver (F15): when receiver is backpressured, sd_updates_delayed_total
    // increments and alertmanagers_discovered is not updated until receiver unblocks and retries.
    notifier.set_discovery_receiver_blocked(true);
    notifier.ensure_tenant("tenant-delay").unwrap();
    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_received_updates_total",
            &[("name", "notify"), ("user", "tenant-delay")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        4.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_total",
            &[("name", "notify"), ("user", "tenant-delay")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        1.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_delayed_total",
            &[("name", "notify"), ("user", "tenant-delay")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        1.0
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-delay")]
        )
        .is_none()
    );

    notifier.set_discovery_receiver_blocked(false);
    notifier.retry_pending_discovery_dispatch("tenant-delay");
    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_total",
            &[("name", "notify"), ("user", "tenant-delay")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        2.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_updates_delayed_total",
            &[("name", "notify"), ("user", "tenant-delay")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        1.0
    );
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-delay")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        2.0
    );

    // 2. Superseded DNS completion after tenant removal must NOT republish discovery metrics (F14).
    notifier.ensure_tenant("tenant-stale-dns").unwrap();
    dns_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    notifier.remove_tenant("tenant-stale-dns");
    let _ = dns_release_tx.send(());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let fams = reg.gather();
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-stale-dns")]
        )
        .is_none(),
        "stale DNS completion republished alertmanagers_discovered after tenant removal (F14)"
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[("config", "config-0"), ("name", "notify"), ("user", "tenant-stale-dns")]
        )
        .is_none(),
        "stale DNS completion republished sd_discovered_targets after tenant removal (F14)"
    );

    notifier.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ruler_shutdown_fences_in_flight_blocking_sync_from_reinstalling_managers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let store: Arc<dyn RuleStore> = Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(
        object_store::memory::InMemory::new(),
    ))));
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(
        cfg,
        Arc::clone(&manager),
        Arc::clone(&store),
        limits.clone(),
    ));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), Arc::clone(&store), limits.clone());

    for user in ["tenant-a", "tenant-b"] {
        assert_eq!(
            api.create_rule_group(
                user,
                "ns",
                "name: g1
rules:
  - record: r
    expr: vector(1)
",
                &axum::http::HeaderMap::new(),
            )
            .await
            .status(),
            axum::http::StatusCode::ACCEPTED
        );
    }

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    struct SlowShutdownNotifier {
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    #[async_trait]
    impl AlertNotifier for SlowShutdownNotifier {
        async fn send(&self, _user: &str, _expr: &str, _alerts: &[Alert]) {}
        fn ensure_tenant(&self, user: &str) -> Result<(), String> {
            if user == "tenant-a" {
                if let Some(tx) = self.entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().take() {
                    let _ = rx.recv_timeout(Duration::from_secs(5));
                }
            }
            Ok(())
        }
    }
    ruler.set_notifier(Some(Arc::new(SlowShutdownNotifier {
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));

    let r_sync = Arc::clone(&ruler);
    let sync_task = tokio::spawn(async move {
        let _ = r_sync.sync_rules(&[], RuleSyncReason::Periodic, true).await;
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Abort the outer sync task (simulating run_loop abort on service stop) and call shutdown!
    sync_task.abort();
    let shutdown_task = {
        let r = Arc::clone(&ruler);
        tokio::spawn(async move {
            r.shutdown(Duration::from_millis(150)).await;
        })
    };
    shutdown_task.await.unwrap();

    // Now release the still-running spawn_blocking closure after shutdown has returned:
    // it must NOT install tenant-a or map/install tenant-b!
    let _ = release_tx.send(());
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(
        manager.get_rules("tenant-a").is_empty(),
        "blocking sync reinstalled tenant-a after shutdown (F21)"
    );
    assert!(
        manager.get_rules("tenant-b").is_empty(),
        "blocking sync continued and installed tenant-b after shutdown (F21)"
    );
    assert!(
        !dir.path().join("mapped").join("tenant-b").exists(),
        "blocking sync wrote files for tenant-b after shutdown (F21)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn draining_or_cancelled_worker_retires_url_metrics_on_exit_and_never_resurrects_series() {
    // Spawn a slow Alertmanager sink that blocks one POST until released.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let app = axum::Router::new().route(
        "/api/v2/alerts",
        axum::routing::post({
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            move |_body: axum::body::Bytes| {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                async move {
                    entered.notify_waiters();
                    release.notified().await;
                    axum::http::StatusCode::OK
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let reg = prometheus::Registry::new();
    let url1 = format!("http://{addr}");
    let url1_full = format!("http://{addr}/api/v2/alerts");
    let current_url = Arc::new(Mutex::new(url1.clone()));
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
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
        .unwrap(),
    );

    let entered_wait = entered.notified();
    notifier
        .send_notifier_alerts(
            "tenant-drain",
            vec![NotifierAlert {
                labels: std::collections::BTreeMap::from([(
                    "alertname".to_string(),
                    "SlowDrain".to_string(),
                )]),
                annotations: std::collections::BTreeMap::new(),
                starts_at_ms: 1_700_000_000_000,
                ends_at_ms: 0,
                generator_url: "http://mimir.example.com".to_string(),
            }],
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), entered_wait)
        .await
        .expect("worker must start blocked POST");

    // Replace URL with a different target while the first worker is mid-flight draining.
    *current_url.lock() = "http://127.0.0.1:19999".to_string();
    notifier.ensure_tenant("tenant-drain").unwrap();

    // Release the slow HTTP response so the draining worker finishes and exits.
    release.notify_waiters();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let sent_gone = find_metric(
            &fams,
            "cortex_prometheus_notifications_sent_total",
            &[("user", "tenant-drain"), ("alertmanager", &url1_full)],
        )
        .is_none();
        let qlen_gone = find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-drain"), ("alertmanager", &url1_full)],
        )
        .is_none();
        if sent_gone && qlen_gone && notifier.active_send_loops() == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "retired URL metrics were not cleaned up on draining worker exit (F17)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Verify the surviving replacement URL is untouched.
    let fams = reg.gather();
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-drain"), ("alertmanager", "http://127.0.0.1:19999/api/v2/alerts")]
        )
        .is_some()
    );

    notifier.shutdown(Duration::from_secs(2)).await;
    srv.abort();
}
