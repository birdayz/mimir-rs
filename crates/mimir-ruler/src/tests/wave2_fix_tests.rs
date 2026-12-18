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
    let samples = JsonDecoder
        .decode(valid)
        .expect("valid JSON histogram vector must decode");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp_ms, 1_797_333_763_098);
    assert_eq!(samples[0].value, 0.0);
    assert!(samples[0].histogram.is_none());
    assert!(samples[0].int_histogram.is_none());
    assert_eq!(samples[0].labels.get("__name__"), "hist_metric");
    assert_eq!(samples[0].labels.get("job"), "j");

    // 2. Both valid "value" and valid "histogram" with distinct timestamps: histogram wins (model/value.go:124-130).
    let both_valid = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"both"},"value":[10,"99"],"histogram":[20.5,{"count":"1","sum":"2"}]}]}}"#;
    let both = JsonDecoder
        .decode(both_valid)
        .expect("valid dual pair must decode");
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

    // 6. F18: Raw JSON timestamp tokens must match Go model.Time.UnmarshalJSON:
    //    - Exponent forms like 1e3 / 1E3 / 1.5e2 are rejected across scalar, vector, and histogram.
    //    - Near-boundary fractions like 1700000000.999999999999999 truncate to ms without f64 rounding.
    let invalid_ts_cases: &[(&str, &[u8])] = &[
        (
            "scalar exponent 1e3",
            br#"{"status":"success","data":{"resultType":"scalar","result":[1e3,"5"]}}"#,
        ),
        (
            "scalar exponent 1E3",
            br#"{"status":"success","data":{"resultType":"scalar","result":[1E3,"5"]}}"#,
        ),
        (
            "scalar fractional exponent 1.5e2",
            br#"{"status":"success","data":{"resultType":"scalar","result":[1.5e2,"5"]}}"#,
        ),
        (
            "vector exponent 1e3",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":[1e3,"5"]}]}}"#,
        ),
        (
            "vector fractional exponent 1.5e2",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":[1.5e2,"5"]}]}}"#,
        ),
        (
            "histogram exponent 1e3",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1e3,{"count":"1","sum":"1"}]}]}}"#,
        ),
        (
            "histogram fractional exponent 1.5e2",
            br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1.5e2,{"count":"1","sum":"1"}]}]}}"#,
        ),
    ];
    for (name, body) in invalid_ts_cases {
        assert!(
            JsonDecoder.decode(body).is_err(),
            "expected Go model.Time.UnmarshalJSON error for {name:?}"
        );
    }

    let boundary_scalar =
        br#"{"status":"success","data":{"resultType":"scalar","result":[1700000000.999999999999999,"1"]}}"#;
    assert_eq!(
        JsonDecoder.decode(boundary_scalar).unwrap()[0].timestamp_ms,
        1_700_000_000_999
    );
    let neg_boundary_scalar =
        br#"{"status":"success","data":{"resultType":"scalar","result":[-0.999999999999999,"1"]}}"#;
    assert_eq!(
        JsonDecoder.decode(neg_boundary_scalar).unwrap()[0].timestamp_ms,
        -999
    );
    let boundary_vector =
        br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"v"},"value":[1700000000.999999999999999,"2"]}]}}"#;
    assert_eq!(
        JsonDecoder.decode(boundary_vector).unwrap()[0].timestamp_ms,
        1_700_000_000_999
    );
    let boundary_hist =
        br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"h"},"histogram":[1700000000.999999999999999,{"count":"1","sum":"2"}]}]}}"#;
    assert_eq!(
        JsonDecoder.decode(boundary_hist).unwrap()[0].timestamp_ms,
        1_700_000_000_999
    );
}

#[tokio::test]
async fn recording_and_alerting_rules_display_and_evaluate_canonical_promql() {
    let queryable = Arc::new(CapturingQueryable::default());
    let external_labels = std::collections::BTreeMap::new();
    let ctx = EvalContext {
        timestamp_ms: 1_700_000_000_000,
        evaluation_time_ns: 0,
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
    assert_eq!(
        alert_utf8.query(),
        r#"{__name__="wt.alert.utf8/日本語"} > 0"#
    );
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
    let mut test_limits = TestLimits::default();
    test_limits.defaults.name_validation_scheme = mimir_tsdb::labels::ValidationScheme::Utf8;
    let limits = Arc::new(test_limits);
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
        let resp = api
            .prometheus_rules("tenant-p", &query_map(Some(&qs)))
            .await;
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
        received_release: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl AlertNotifier for BoundedBlockingNotifier {
        async fn send(&self, _user: &str, _expr: &str, _alerts: &[Alert]) {}
        fn ensure_tenant(&self, user: &str) -> Result<(), String> {
            if user == "tenant-slow" {
                if let Some(tx) = self.entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                match self.release_rx.lock().recv_timeout(Duration::from_secs(5)) {
                    Ok(()) => {
                        self.received_release
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    Err(err) => {
                        return Err(format!("ensure_tenant timed out before release: {err}"));
                    }
                }
            }
            Ok(())
        }
    }

    for (mode, user_ids) in [
        ("partial", vec!["tenant-slow".to_string()]),
        ("full", Vec::<String>::new()),
    ] {
        // Update tenant-slow's rule so each mode executes ensure_tenant on a changed group.
        let expr = if mode == "partial" {
            "vector(1)"
        } else {
            "vector(2)"
        };
        assert_eq!(
            api.create_rule_group(
                "tenant-slow",
                "ns",
                &format!(
                    "name: g-slow
rules:
  - record: r
    expr: {expr}
"
                ),
                &axum::http::HeaderMap::new(),
            )
            .await
            .status(),
            axum::http::StatusCode::ACCEPTED
        );

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let received_release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        ruler.set_notifier(Some(Arc::new(BoundedBlockingNotifier {
            entered_tx: Mutex::new(Some(entered_tx)),
            release_rx: Mutex::new(release_rx),
            received_release: Arc::clone(&received_release),
        })));

        let r_sync = Arc::clone(&ruler);
        let sync_task = tokio::spawn(async move {
            r_sync
                .sync_rules(&user_ids, RuleSyncReason::ApiChange, true)
                .await
        });

        // Wait (bounded!) until ensure_tenant("tenant-slow") is entered on the blocking pool.
        let entered_res =
            tokio::task::spawn_blocking(move || entered_rx.recv_timeout(Duration::from_secs(5)))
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

        // Prove ensure_tenant was STILL blocked after both probes completed (F19): if the offload
        // had been removed, the executor could only resume here after ensure_tenant timed out.
        let still_blocked_after_probes =
            !sync_task.is_finished() && !received_release.load(std::sync::atomic::Ordering::SeqCst);

        // Unconditionally release and join BEFORE asserting!
        let _ = release_tx.send(());
        let sync_res = tokio::time::timeout(Duration::from_secs(5), sync_task)
            .await
            .expect("sync task should finish after release")
            .unwrap();

        assert!(
            entered_res.is_ok(),
            "{mode} sync never entered ensure_tenant"
        );
        assert!(
            still_blocked_after_probes,
            "{mode} ensure_tenant was not still blocked while independent probes ran (F19)"
        );
        assert!(
            received_release.load(std::sync::atomic::Ordering::SeqCst),
            "{mode} ensure_tenant timed out instead of receiving explicit test release (F19)"
        );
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
        assert_eq!(
            manager.get_rules("tenant-slow").len(),
            1,
            "{mode} sync failed to publish tenant-slow after release"
        );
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

    let static_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let fams = loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-static")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(2.0) {
            break fams;
        }
        assert!(
            tokio::time::Instant::now() < static_deadline,
            "coalescing discovery sender never delivered initial static targets; got {discovered:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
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
                find_metric(
                    &fams,
                    family,
                    &[("user", "tenant-static"), ("alertmanager", url)]
                )
                .is_some(),
                "missing {family} for user=tenant-static alertmanager={url}"
            );
        }
    }
    assert_eq!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_failed_configs",
            &[("name", ""), ("user", "tenant-static")]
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
            &[("name", ""), ("user", "tenant-static")]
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
            &[
                ("config", "config-0"),
                ("name", ""),
                ("user", "tenant-static")
            ]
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
            &[
                ("config", "config-1"),
                ("name", ""),
                ("user", "tenant-static")
            ]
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
            &[("name", ""), ("user", "tenant-static")]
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
            &[("name", ""), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        1.0
    );
    let ts_before = find_metric(
        &fams,
        "cortex_prometheus_sd_last_update_timestamp_seconds",
        &[
            ("config", "config-0"),
            ("name", ""),
            ("user", "tenant-static"),
        ],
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
        &[
            ("config", "config-0"),
            ("name", ""),
            ("user", "tenant-static"),
        ],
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
            &[("name", ""), ("user", "tenant-static")]
        )
        .unwrap()
        .get_counter()
        .get_value(),
        4.0
    );

    // 3. Replace tenant-static config from 2 URLs -> 1 URL WITHOUT changing rules and drive
    // through production Ruler::sync_rules (Periodic): config-1 and removed URL metrics MUST retire (F8).
    tenant_urls.lock().insert(
        "tenant-static".to_string(),
        "http://127.0.0.1:9093".to_string(),
    );
    ruler
        .sync_rules(&[], RuleSyncReason::Periodic, true)
        .await
        .unwrap();

    let replace_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let fams = loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-static")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(1.0) {
            break fams;
        }
        assert!(
            tokio::time::Instant::now() < replace_deadline,
            "coalescing discovery sender never delivered replaced static target; got {discovered:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_sd_discovered_targets",
            &[
                ("config", "config-1"),
                ("name", ""),
                ("user", "tenant-static")
            ]
        )
        .is_none(),
        "removed config-1 must be retired from sd_discovered_targets"
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[
                ("user", "tenant-static"),
                ("alertmanager", "http://127.0.0.1:9094/api/v2/alerts")
            ]
        )
        .is_none(),
        "removed alertmanager URL must be retired from queue_length"
    );
    assert!(
        find_metric(
            &fams,
            "cortex_prometheus_notifications_queue_length",
            &[
                ("user", "tenant-static"),
                ("alertmanager", "http://127.0.0.1:9093/api/v2/alerts")
            ]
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
                    &[("config", "config-0"), ("name", ""), ("user", "tenant-dns")]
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
                    &[("config", "config-0"), ("name", ""), ("user", "tenant-dns")]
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
                    &[("name", ""), ("user", "tenant-dns")]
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
                    &[
                        ("user", "tenant-dns"),
                        ("alertmanager", "http://127.0.0.1:19094/api/v2/alerts")
                    ]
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
        format!("{sentinel_user}:{sentinel_pass}+suffix@am.local:9093"),
        format!("//{sentinel_user}:{sentinel_pass}@am.local:badport"),
        format!("http://{sentinel_user}:{sentinel_pass}/slash@am.local:badport"),
        format!("{sentinel_user}:{sentinel_pass}+http://am.local:9093"),
        format!("{sentinel_pass}+http://am.local:9093"),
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

    // Also verify malformed proxy_url with credentials never leaks them.
    let bad_proxy = format!("http://{sentinel_user}:{sentinel_pass}@proxy.local:badport");
    let proxy_notifier = AlertmanagerNotifier::new(
        NotifierOptions::default(),
        "http://mimir.example.com".to_string(),
        Arc::new(move |_| {
            let mut cfg = AlertmanagerClientConfig {
                alertmanager_url: "http://127.0.0.1:9093".to_string(),
                ..Default::default()
            };
            cfg.notifier.proxy_url = bad_proxy.clone();
            cfg
        }),
        None,
    )
    .unwrap();
    let proxy_err = proxy_notifier
        .ensure_tenant("tenant-proxy-cred")
        .unwrap_err();
    assert!(
        !proxy_err.contains(sentinel_pass) && !proxy_err.contains(sentinel_user),
        "proxy_url error leaked credentials: {proxy_err}"
    );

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
async fn manager_sync_races_never_republish_removed_tenant_cancel_replacement_or_restore_stale_rules(
) {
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
            self.inner.ensure_tenant_versioned(user)
        }
        fn ensure_tenant_for_seq(&self, user: &str, seq: u64) -> Result<Option<u64>, String> {
            let res = self.inner.ensure_tenant_for_seq(user, seq);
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
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("overlap test gate timed out waiting for release");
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
        fn remove_tenant_for_seq(&self, user: &str, seq: u64) {
            self.inner.remove_tenant_for_seq(user, seq);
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
    release_tx
        .send(())
        .expect("tenant-rm gate receiver dropped early");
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

    release_tx
        .send(())
        .expect("tenant-readd gate receiver dropped early");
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
    release_tx
        .send(())
        .expect("tenant-overlap gate receiver dropped early");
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
    assert_eq!(
        manager.get_rules("tenant-overlap")[0].rules[0].query(),
        "vector(20)"
    );

    // Case 4 (F5-A): Full reconciliation excluding a pending initial load paused in ensure_tenant
    // must fence that load so it never publishes the excluded tenant.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-pending-rm".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_pending = make_group("tenant-pending-rm", "vector(1)");
    let h_pending =
        tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_pending));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // Authoritative full sync excludes tenant-pending-rm while it is not yet installed.
    manager.sync_full_rule_groups(&make_group("tenant-keep", "vector(1)"));
    release_tx
        .send(())
        .expect("tenant-pending-rm gate receiver dropped early");
    h_pending.await.unwrap();
    assert!(
        manager.get_rules("tenant-pending-rm").is_empty(),
        "full sync missed pending initial load and allowed it to publish (F5)"
    );
    assert!(!real_notifier.has_tenant("tenant-pending-rm"));
    assert!(!manager
        .manager_metrics
        .has_user_registry("tenant-pending-rm"));

    // Case 5 (F5-B): Older full sync stalled on tenant-a must NOT delete tenant-b installed by a newer sync.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-a-full".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_old_full = make_group("tenant-a-full", "vector(1)");
    let h_old_full =
        tokio::task::spawn_blocking(move || mgr_a.sync_full_rule_groups(&groups_old_full));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let mut newer_full = make_group("tenant-a-full", "vector(1)");
    newer_full.extend(make_group("tenant-b-new", "vector(2)"));
    manager.sync_full_rule_groups(&newer_full);
    release_tx
        .send(())
        .expect("tenant-a-full gate receiver dropped early");
    h_old_full.await.unwrap();
    assert_eq!(
        manager.get_rules("tenant-b-new").len(),
        1,
        "older full sync deleted tenant-b installed by a newer sync (F5)"
    );

    // Case 6 (F9): Two overlapping loads of the SAME updated revision B over healthy A
    // must still publish B (never skip because disk already contains B from the first sync).
    manager.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&real_notifier)))));
    manager.sync_partial_rule_groups(&make_group("tenant-same-rev", "vector(100)"));
    assert_eq!(
        manager.get_rules("tenant-same-rev")[0].rules[0].query(),
        "vector(100)"
    );
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(PauseOnceAfterPrepare {
        inner: Arc::clone(&real_notifier),
        pause_user: Mutex::new(Some("tenant-same-rev".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_b = make_group("tenant-same-rev", "vector(200)");
    let groups_b_clone = groups_b.clone();
    let h_b1 = tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_b_clone));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // Second load also wants B (already on disk from h_b1, while installed manager still runs A).
    manager.sync_partial_rule_groups(&groups_b);
    release_tx
        .send(())
        .expect("tenant-same-rev gate receiver dropped early");
    h_b1.await.unwrap();
    assert_eq!(
        manager.get_rules("tenant-same-rev")[0].rules[0].query(),
        "vector(200)",
        "two overlapping reloads of revision B left old rule A running (F9)"
    );

    // Case 7 (F10): A stale failing sync must NOT mark a newer successful replacement failed
    // or recreate a removed tenant's last_reload_successful metric.
    struct FailOnceAfterPause {
        inner: Arc<AlertmanagerNotifier>,
        fail_user: Mutex<Option<String>>,
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }
    #[async_trait]
    impl AlertNotifier for FailOnceAfterPause {
        async fn send(&self, _user: &str, _expr: &str, _alerts: &[Alert]) {}
        fn ensure_tenant_for_seq(&self, user: &str, seq: u64) -> Result<Option<u64>, String> {
            let should_fail = {
                let mut target = self.fail_user.lock();
                if target.as_deref() == Some(user) {
                    *target = None;
                    true
                } else {
                    false
                }
            };
            if should_fail {
                if let Some(tx) = self.entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.release_rx.lock().take() {
                    rx.recv_timeout(Duration::from_secs(5))
                        .expect("stale-fail test gate timed out waiting for release");
                }
                return Err("stale notifier setup failure".to_string());
            }
            self.inner.ensure_tenant_for_seq(user, seq)
        }
        fn remove_tenant_for_seq(&self, user: &str, seq: u64) {
            self.inner.remove_tenant_for_seq(user, seq);
        }
    }
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    manager.set_notifier(Some(Arc::new(FailOnceAfterPause {
        inner: Arc::clone(&real_notifier),
        fail_user: Mutex::new(Some("tenant-stale-fail".to_string())),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    })));
    let mgr_a = Arc::clone(&manager);
    let groups_fail = make_group("tenant-stale-fail", "vector(1)");
    let h_fail = tokio::task::spawn_blocking(move || mgr_a.sync_partial_rule_groups(&groups_fail));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    // Newer sync succeeds while older failing sync is still paused.
    manager.sync_partial_rule_groups(&make_group("tenant-stale-fail", "vector(2)"));
    release_tx
        .send(())
        .expect("tenant-stale-fail gate receiver dropped early");
    h_fail.await.unwrap();
    let fams = reg.gather();
    assert_eq!(
        find_metric(
            &fams,
            "cortex_ruler_config_last_reload_successful",
            &[("user", "tenant-stale-fail")]
        )
        .unwrap()
        .get_gauge()
        .get_value(),
        1.0,
        "stale failed sync overwrote replacement's last_reload_successful=1 (F10)"
    );
    assert!(manager.user_managers.read()["tenant-stale-fail"].last_reload_successful);

    // Case 8 (F11): An out-of-order seq-fenced removal arriving AFTER a replacement ensure with
    // identical config must NOT tear down the replacement notifier.
    let _ = real_notifier
        .ensure_tenant_for_seq("tenant-seq-race", 10)
        .unwrap();
    let _ = real_notifier
        .ensure_tenant_for_seq("tenant-seq-race", 12)
        .unwrap();
    // Stale removal from seq 11 arrives late after replacement seq 12 reused the same config.
    real_notifier.remove_tenant_for_seq("tenant-seq-race", 11);
    assert!(
        real_notifier.has_tenant("tenant-seq-race"),
        "stale seq removal tore down replacement notifier that reused identical config (F11)"
    );

    real_notifier.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifier_discovery_delayed_receiver_and_superseded_dns_never_restore_retired_metrics() {
    let reg = prometheus::Registry::new();
    let urls = Arc::new(Mutex::new(HashMap::from([
        (
            "tenant-coalesce".to_string(),
            "http://127.0.0.1:9093".to_string(),
        ),
        (
            "tenant-delay".to_string(),
            "http://127.0.0.1:9093".to_string(),
        ),
        (
            "tenant-stale-dns".to_string(),
            "dnssrv+http://_http._tcp.stale.local".to_string(),
        ),
    ])));
    let (dns_entered_tx, dns_entered_rx) = std::sync::mpsc::channel();
    let (dns_release_tx, dns_release_rx) = std::sync::mpsc::channel();
    let (dns_exited_tx, dns_exited_rx) = std::sync::mpsc::channel();
    let dns_entered_tx = Arc::new(Mutex::new(Some(dns_entered_tx)));
    let dns_release_rx = Arc::new(Mutex::new(Some(dns_release_rx)));
    let dns_exited_tx = Arc::new(Mutex::new(Some(dns_exited_tx)));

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
        .with_discovery_intervals(Duration::from_millis(60), Duration::from_millis(120))
        .with_dns_resolver(Arc::new(move |_qtype, _host| {
            if let Some(tx) = dns_entered_tx.lock().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = dns_release_rx.lock().take() {
                rx.recv_timeout(Duration::from_secs(5))
                    .expect("dns test gate timed out waiting for release");
            }
            if let Some(tx) = dns_exited_tx.lock().take() {
                let _ = tx.send(());
            }
            Ok(vec![
                "127.0.0.1:19093".to_string(),
                "127.0.0.1:19094".to_string(),
            ])
        })),
    );

    // 1. Burst coalescing (F13): two back-to-back config applications before the sender tick
    // coalesce into ONE dispatched update (sd_updates_total == 1.0), delivering the latest set.
    notifier.ensure_tenant("tenant-coalesce").unwrap();
    urls.lock().insert(
        "tenant-coalesce".to_string(),
        "http://127.0.0.1:9093,http://127.0.0.1:9094".to_string(),
    );
    notifier.ensure_tenant("tenant-coalesce").unwrap();
    let coalesce_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-coalesce")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(2.0) {
            assert_eq!(
                find_metric(
                    &fams,
                    "cortex_prometheus_sd_updates_total",
                    &[("name", ""), ("user", "tenant-coalesce")]
                )
                .unwrap()
                .get_counter()
                .get_value(),
                1.0,
                "two rapid config replacements must coalesce into one discovery dispatch (F13)"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < coalesce_deadline,
            "coalesced targets never delivered; got {discovered:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 2. Real consumer backpressure + automatic retry (F13 + F22): hold the real consumer task
    // busy processing batch #1, publish a config change, observe sd_updates_delayed_total >= 1,
    // then unblock the consumer and assert automatic delivery WITHOUT calling any retry helper!
    let (busy_tx, busy_rx) = tokio::sync::oneshot::channel::<()>();
    let (unblock_tx, unblock_rx) = tokio::sync::oneshot::channel::<()>();
    let busy_tx = Arc::new(Mutex::new(Some(busy_tx)));
    let unblock_rx = Arc::new(Mutex::new(Some(unblock_rx)));
    notifier.set_discovery_consumer_hook(Some(Arc::new(move |user: &str| {
        let busy_tx = Arc::clone(&busy_tx);
        let unblock_rx = Arc::clone(&unblock_rx);
        let is_target = user == "tenant-delay";
        Box::pin(async move {
            if is_target {
                let maybe_rx = unblock_rx.lock().take();
                if let Some(tx) = busy_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = maybe_rx {
                    let _ = rx.await;
                }
            }
        })
    })));

    notifier.ensure_tenant("tenant-delay").unwrap();
    tokio::time::timeout(Duration::from_secs(5), busy_rx)
        .await
        .expect("real discovery consumer must receive batch #1 and become busy")
        .unwrap();

    // Publish batch #2 while the real consumer is genuinely busy processing batch #1.
    urls.lock().insert(
        "tenant-delay".to_string(),
        "http://127.0.0.1:9093,http://127.0.0.1:9094".to_string(),
    );
    notifier.ensure_tenant("tenant-delay").unwrap();

    let delay_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let delayed_before_release = loop {
        let fams = reg.gather();
        let delayed = find_metric(
            &fams,
            "cortex_prometheus_sd_updates_delayed_total",
            &[("name", ""), ("user", "tenant-delay")],
        )
        .map(|m| m.get_counter().get_value())
        .unwrap_or(0.0);
        if delayed >= 1.0 {
            let discovered = find_metric(
                &fams,
                "cortex_prometheus_notifications_alertmanagers_discovered",
                &[("user", "tenant-delay")],
            )
            .map(|m| m.get_gauge().get_value());
            assert_ne!(
                discovered,
                Some(2.0),
                "batch #2 cannot be applied while real consumer is still blocked on batch #1"
            );
            break delayed;
        }
        assert!(
            tokio::time::Instant::now() < delay_deadline,
            "production sender never detected busy discovery consumer (F13/F22)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Unblock the real consumer with ZERO manual retry helpers: sender must retry automatically!
    let _ = unblock_tx.send(());
    let recover_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let discovered = find_metric(
            &fams,
            "cortex_prometheus_notifications_alertmanagers_discovered",
            &[("user", "tenant-delay")],
        )
        .map(|m| m.get_gauge().get_value());
        if discovered == Some(2.0) {
            let updates = find_metric(
                &fams,
                "cortex_prometheus_sd_updates_total",
                &[("name", ""), ("user", "tenant-delay")],
            )
            .unwrap()
            .get_counter()
            .get_value();
            assert!(
                updates >= delayed_before_release + 2.0,
                "expected automatic retry to advance sd_updates_total past delayed attempts: updates={updates}, delayed={delayed_before_release}"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < recover_deadline,
            "discovery sender never automatically retried after consumer unblocked (F22)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 3. Superseded DNS completion after tenant removal must NOT republish discovery metrics (F14).
    notifier.ensure_tenant("tenant-stale-dns").unwrap();
    dns_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    notifier.remove_tenant("tenant-stale-dns");
    dns_release_tx
        .send(())
        .expect("dns test gate receiver dropped early");
    dns_exited_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    tokio::task::yield_now().await;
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
            &[
                ("config", "config-0"),
                ("name", ""),
                ("user", "tenant-stale-dns")
            ]
        )
        .is_none(),
        "stale DNS completion republished sd_discovered_targets after tenant removal (F14)"
    );

    notifier.shutdown(Duration::from_secs(2)).await;

    // 4. F15 + F17: Overlapping DNS refresh never restores withdrawn targets, and a send that
    // snapshotted a target pruned by DNS refresh retries current discovery instead of recreating
    // the pruned target's loop/metrics or delivering to it.
    let hits_a = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_b = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let spawn_counter_sink = |hits: Arc<std::sync::atomic::AtomicUsize>| async move {
        let app = axum::Router::new().route(
            "/api/v2/alerts",
            axum::routing::post({
                let hits = Arc::clone(&hits);
                move || {
                    let hits = Arc::clone(&hits);
                    async move {
                        hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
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
        (addr.to_string(), srv)
    };
    let (addr_a, srv_a) = spawn_counter_sink(Arc::clone(&hits_a)).await;
    let (addr_b, srv_b) = spawn_counter_sink(Arc::clone(&hits_b)).await;
    let url_a_full = format!("http://{addr_a}/api/v2/alerts");

    let reg_dns = prometheus::Registry::new();
    let dns_set = Arc::new(Mutex::new(vec![addr_a.clone(), addr_b.clone()]));
    let dns_notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                refresh_interval: Duration::from_millis(30),
                ..Default::default()
            },
            "http://mimir.example.com".to_string(),
            Arc::new(|_| AlertmanagerClientConfig {
                alertmanager_url: "dnssrv+http://_http._tcp.prune.local".to_string(),
                ..Default::default()
            }),
            Some(&reg_dns),
        )
        .unwrap()
        .with_discovery_intervals(Duration::from_millis(20), Duration::from_millis(40))
        .with_dns_resolver(Arc::new({
            let dns_set = Arc::clone(&dns_set);
            move |_qtype, _host| Ok(dns_set.lock().clone())
        })),
    );
    dns_notifier.ensure_tenant("tenant-prune").unwrap();
    let init_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while find_metric(
        &reg_dns.gather(),
        "cortex_prometheus_notifications_alertmanagers_discovered",
        &[("user", "tenant-prune")],
    )
    .map(|m| m.get_gauge().get_value())
        != Some(2.0)
    {
        assert!(tokio::time::Instant::now() < init_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Pause a send right after urls() snapshots [addr_a, addr_b], shrink DNS to [addr_b] and wait
    // until addr_a is pruned from discovery, then resume the send: addr_a must NEVER receive alerts
    // or have its metrics/loop recreated!
    let (snap_tx, snap_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let snap_tx = Arc::new(Mutex::new(Some(snap_tx)));
    let resume_rx = Arc::new(Mutex::new(Some(resume_rx)));
    dns_notifier.set_after_urls_snapshot_hook(Some(Arc::new(move || {
        if let Some(tx) = snap_tx.lock().take() {
            let _ = tx.send(());
        }
        if let Some(rx) = resume_rx.lock().take() {
            rx.recv_timeout(Duration::from_secs(5))
                .expect("snapshot test gate timed out waiting for release");
        }
    })));
    let send_notifier = Arc::clone(&dns_notifier);
    let send_task = tokio::spawn(async move {
        send_notifier
            .send_notifier_alerts(
                "tenant-prune",
                vec![NotifierAlert {
                    labels: std::collections::BTreeMap::from([(
                        "alertname".to_string(),
                        "PruneRace".to_string(),
                    )]),
                    annotations: std::collections::BTreeMap::new(),
                    starts_at_ms: 1_700_000_000_000,
                    ends_at_ms: 0,
                    generator_url: "http://mimir.example.com".to_string(),
                }],
            )
            .await;
    });
    tokio::task::spawn_blocking(move || snap_rx.recv_timeout(Duration::from_secs(5)).unwrap())
        .await
        .unwrap();

    // Shrink DNS membership to [addr_b] only and wait until discovery prunes addr_a.
    *dns_set.lock() = vec![addr_b.clone()];
    let prune_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while find_metric(
        &reg_dns.gather(),
        "cortex_prometheus_notifications_alertmanagers_discovered",
        &[("user", "tenant-prune")],
    )
    .map(|m| m.get_gauge().get_value())
        != Some(1.0)
    {
        assert!(tokio::time::Instant::now() < prune_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    resume_tx
        .send(())
        .expect("snapshot test gate receiver dropped early");
    send_task.await.unwrap();

    let deliver_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while hits_b.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(
            tokio::time::Instant::now() < deliver_deadline,
            "send never retried to surviving target addr_b (F17)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        hits_a.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "send recreated pruned DNS target addr_a and delivered to it (F17)"
    );
    assert!(
        find_metric(
            &reg_dns.gather(),
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-prune"), ("alertmanager", &url_a_full)]
        )
        .is_none(),
        "send resurrected retired queue_length series for pruned DNS target addr_a (F17)"
    );

    dns_notifier.shutdown(Duration::from_secs(2)).await;
    srv_a.abort();
    srv_b.abort();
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

    struct SlowShutdownNotifier {
        entered_tx: Mutex<Option<std::sync::mpsc::Sender<()>>>,
        release_rx: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
        received_release: Arc<std::sync::atomic::AtomicBool>,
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
                    if rx.recv_timeout(Duration::from_secs(5)).is_ok() {
                        self.received_release
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    } else {
                        return Err("shutdown test notifier timed out before release".to_string());
                    }
                }
            }
            Ok(())
        }
    }

    // Subcase A (F23): When an in-flight blocking sync finishes WITHIN the shutdown budget,
    // shutdown must wait for it rather than returning immediately.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let received_release_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
    ruler.set_notifier(Some(Arc::new(SlowShutdownNotifier {
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
        received_release: Arc::clone(&received_release_a),
    })));
    let r_sync_a = Arc::clone(&ruler);
    let sync_task_a = tokio::spawn(async move {
        let _ = r_sync_a
            .sync_rules(&[], RuleSyncReason::Periodic, true)
            .await;
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    sync_task_a.abort();
    let shutdown_a = {
        let r = Arc::clone(&ruler);
        tokio::spawn(async move {
            r.shutdown(Duration::from_secs(3)).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !shutdown_a.is_finished(),
        "shutdown returned without waiting for in-flight blocking sync inside budget (F23)"
    );
    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), shutdown_a)
        .await
        .expect("shutdown should finish promptly once blocking sync exits")
        .unwrap();
    assert!(
        received_release_a.load(std::sync::atomic::Ordering::SeqCst),
        "subcase A mock timed out instead of receiving release"
    );
    assert!(
        ruler
            .wait_for_blocking_syncs(Duration::from_millis(100))
            .await,
        "blocking sync was still running after within-budget shutdown returned"
    );
    assert!(manager.get_rules("tenant-a").is_empty());
    assert!(manager.get_rules("tenant-b").is_empty());

    // Subcase B (F21 + F7 + F23): When an in-flight blocking sync outlasts the shutdown budget,
    // shutdown still returns within its deadline (F7), and once the detached sync finishes
    // (proven via bounded wait_for_blocking_syncs ack, NOT a fixed sleep!), it must NOT install
    // tenant-a or tenant-b and must clean up deferred disk files on exit.
    let dir2 = tempfile::tempdir().unwrap();
    let cfg2 = Config {
        rule_path: dir2.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let manager2 = Arc::new(DefaultMultiTenantManager::new(
        cfg2.clone(),
        limits.clone(),
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler2 = Arc::new(Ruler::new(
        cfg2,
        Arc::clone(&manager2),
        Arc::clone(&store),
        limits,
    ));
    ruler2.start();

    let (entered_tx2, entered_rx2) = std::sync::mpsc::channel();
    let (release_tx2, release_rx2) = std::sync::mpsc::channel();
    let received_release_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
    ruler2.set_notifier(Some(Arc::new(SlowShutdownNotifier {
        entered_tx: Mutex::new(Some(entered_tx2)),
        release_rx: Mutex::new(Some(release_rx2)),
        received_release: Arc::clone(&received_release_b),
    })));
    let r_sync_b = Arc::clone(&ruler2);
    let sync_task_b = tokio::spawn(async move {
        let _ = r_sync_b
            .sync_rules(&[], RuleSyncReason::Periodic, true)
            .await;
    });
    entered_rx2.recv_timeout(Duration::from_secs(5)).unwrap();
    sync_task_b.abort();

    let shutdown_start = std::time::Instant::now();
    ruler2.shutdown(Duration::from_millis(120)).await;
    assert!(
        shutdown_start.elapsed() < Duration::from_secs(2),
        "shutdown exceeded its budget while a blocking sync was held (F7)"
    );

    let _ = release_tx2.send(());
    assert!(
        ruler2.wait_for_blocking_syncs(Duration::from_secs(5)).await,
        "detached blocking sync never acknowledged exit after release (F23)"
    );
    assert!(
        received_release_b.load(std::sync::atomic::Ordering::SeqCst),
        "subcase B mock timed out instead of receiving release"
    );

    assert!(
        manager2.get_rules("tenant-a").is_empty(),
        "blocking sync reinstalled tenant-a after shutdown (F21)"
    );
    assert!(
        manager2.get_rules("tenant-b").is_empty(),
        "blocking sync continued and installed tenant-b after shutdown (F21)"
    );
    assert!(
        !dir2.path().join("mapped").join("tenant-a").exists(),
        "deferred disk cleanup did not remove tenant-a after detached sync exited (F7)"
    );
    assert!(
        !dir2.path().join("mapped").join("tenant-b").exists(),
        "blocking sync wrote files for tenant-b after shutdown (F21)"
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn draining_or_cancelled_worker_retires_url_metrics_on_exit_and_never_resurrects_series() {
    // Use oneshot gates (no missed-wakeup window, F25/F26) for two sequential batches
    // (max_batch_size = 1) and advance virtual time across the old 30s cleanup deadline (F24).
    let (b1_entered_tx, b1_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (b1_release_tx, b1_release_rx) = tokio::sync::oneshot::channel::<()>();
    let (b2_entered_tx, b2_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (b2_release_tx, b2_release_rx) = tokio::sync::oneshot::channel::<()>();
    let gates = Arc::new(Mutex::new(std::collections::VecDeque::from([
        (b1_entered_tx, b1_release_rx),
        (b2_entered_tx, b2_release_rx),
    ])));

    let app = axum::Router::new().route(
        "/api/v2/alerts",
        axum::routing::post({
            let gates = Arc::clone(&gates);
            move |_body: axum::body::Bytes| {
                let gates = Arc::clone(&gates);
                async move {
                    let next_gate = gates.lock().pop_front();
                    if let Some((entered_tx, release_rx)) = next_gate {
                        let _ = entered_tx.send(());
                        let _ = release_rx.await;
                    }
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
            NotifierOptions {
                max_batch_size: 1,
                timeout: Duration::from_secs(120),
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

    let make_alert = |name: &str| NotifierAlert {
        labels: std::collections::BTreeMap::from([("alertname".to_string(), name.to_string())]),
        annotations: std::collections::BTreeMap::new(),
        starts_at_ms: 1_700_000_000_000,
        ends_at_ms: 0,
        generator_url: "http://mimir.example.com".to_string(),
    };
    // Enqueue 2 alerts with max_batch_size=1 so Batch #1 is mid-POST while Batch #2 stays queued.
    notifier
        .send_notifier_alerts(
            "tenant-drain",
            vec![make_alert("SlowDrain1"), make_alert("SlowDrain2")],
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), b1_entered_rx)
        .await
        .expect("worker must start blocked Batch #1 POST")
        .unwrap();

    // Replace URL with a different target while the draining worker still has Batch #1 in-flight
    // AND Batch #2 queued.
    *current_url.lock() = "http://127.0.0.1:19999".to_string();
    notifier.ensure_tenant("tenant-drain").unwrap();

    // Advance virtual time well past the former 30s cleanup polling deadline while the worker
    // is STILL live with Batch #2 outstanding (F24).
    tokio::time::advance(Duration::from_secs(35)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // Series for url1 MUST still be live while the draining worker has metric writes left,
    // and replacement url2 must already be active.
    let fams_mid = reg.gather();
    assert_eq!(notifier.active_send_loops(), 1);
    assert_eq!(
        find_metric(
            &fams_mid,
            "cortex_prometheus_notifications_queue_length",
            &[("user", "tenant-drain"), ("alertmanager", &url1_full)],
        )
        .expect("draining worker's queue_length was deleted prematurely across 35s deadline (F24)")
        .get_gauge()
        .get_value(),
        1.0
    );
    assert!(
        find_metric(
            &fams_mid,
            "cortex_prometheus_notifications_queue_length",
            &[
                ("user", "tenant-drain"),
                ("alertmanager", "http://127.0.0.1:19999/api/v2/alerts")
            ],
        )
        .is_some(),
        "replacement URL metrics must be published after discovery tick"
    );

    // Release Batch #1 -> worker writes sent_total=1 and enters Batch #2 POST.
    let _ = b1_release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), b2_entered_rx)
        .await
        .expect("draining worker must send queued Batch #2")
        .unwrap();
    let fams_b2 = reg.gather();
    assert_eq!(
        find_metric(
            &fams_b2,
            "cortex_prometheus_notifications_sent_total",
            &[("user", "tenant-drain"), ("alertmanager", &url1_full)],
        )
        .expect("url1 sent_total must stay live while Batch #2 is still in flight")
        .get_counter()
        .get_value(),
        1.0
    );

    // Release Batch #2 -> worker completes its final metric writes and exits, retiring ALL
    // url1 series atomically in ActiveLoopGuard::drop with zero resurrected series!
    let _ = b2_release_tx.send(());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let fams = reg.gather();
        let all_retired = [
            "cortex_prometheus_notifications_sent_total",
            "cortex_prometheus_notifications_queue_length",
            "cortex_prometheus_notifications_errors_total",
            "cortex_prometheus_notifications_dropped_total",
            "cortex_prometheus_notifications_latency_seconds",
        ]
        .iter()
        .all(|family| {
            find_metric(
                &fams,
                family,
                &[("user", "tenant-drain"), ("alertmanager", &url1_full)],
            )
            .is_none()
        });
        if all_retired && notifier.active_send_loops() == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "retired URL metrics were resurrected or not cleaned up on draining worker exit (F24)"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Verify the surviving replacement URL is untouched.
    let fams = reg.gather();
    assert!(find_metric(
        &fams,
        "cortex_prometheus_notifications_queue_length",
        &[
            ("user", "tenant-drain"),
            ("alertmanager", "http://127.0.0.1:19999/api/v2/alerts")
        ]
    )
    .is_some());

    notifier.shutdown(Duration::from_secs(2)).await;
    srv.abort();
}

#[test]
fn test_json_decoder_go_object_and_field_parity() {
    let decoder = JsonDecoder;

    // F10: arrays must be rejected at response, data, vector element, and histogram boundaries.
    assert!(decoder.decode(br#"["success", {}]"#).is_err());
    assert!(decoder
        .decode(br#"{"status":"success","data":["vector",[]]}"#)
        .is_err());
    assert!(decoder
        .decode(br#"{"status":"success","data":{"resultType":"vector","result":[[]]}}"#)
        .is_err());
    assert!(decoder
        .decode(br#"{"status":"success","data":{"resultType":"vector","result":[{"histogram":[1700000000,[]]}]}}"#)
        .is_err());

    // F9: case-insensitive struct fields (preserving metric label casing), duplicate keys in order,
    // and typed string fields.
    let samples = decoder
        .decode(
            br#"{"Status":"success","Data":{"ResultType":"vector","Result":[{"Metric":{"__name__":"up","Env":"Prod"},"Value":[1700000000,"42"]}]}}"#,
        )
        .expect("Go-recognized capitalized struct fields must decode");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp_ms, 1_700_000_000_000);
    assert_eq!(samples[0].value, 42.0);
    assert_eq!(samples[0].labels.get("__name__"), "up");
    assert_eq!(samples[0].labels.get("Env"), "Prod");
    assert_eq!(samples[0].labels.get("env"), "");

    // Uppercase histogram field still validated.
    assert!(decoder
        .decode(br#"{"status":"success","data":{"resultType":"vector","result":[{"histogram":[1700000000,{"Count":"not-a-float"}]}]}}"#)
        .is_err());

    // Typed string fields reject non-strings, while duplicate keys apply in wire order.
    assert!(decoder
        .decode(br#"{"status":123,"data":{"resultType":"vector","result":[]}}"#)
        .is_err());
    assert!(decoder
        .decode(
            br#"{"status":"success","errorType":42,"data":{"resultType":"vector","result":[]}}"#
        )
        .is_err());
    let dup_err = decoder
        .decode(br#"{"status":"success","status":"error","error":"boom","data":{"resultType":"vector","result":[]}}"#)
        .unwrap_err();
    assert!(dup_err.contains("boom"), "unexpected error: {dup_err}");
}

#[tokio::test]
async fn test_failed_readd_removes_stale_notifier_and_cancel_is_terminal_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        limits,
        Arc::new(CapturingQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let urls: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::from([(
        "tenant-f1".to_string(),
        "http://127.0.0.1:19991".to_string(),
    )])));
    let real_notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://mimir.example.com".to_string(),
            Arc::new({
                let urls = Arc::clone(&urls);
                move |user| AlertmanagerClientConfig {
                    alertmanager_url: urls.lock().get(user).cloned().unwrap_or_default(),
                    ..Default::default()
                }
            }),
            None,
        )
        .unwrap(),
    );
    manager.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&real_notifier)))));

    let groups = HashMap::from([(
        "tenant-f1".to_string(),
        vec![RuleGroupDesc {
            name: "g1".into(),
            namespace: "ns".into(),
            user: "tenant-f1".into(),
            rules: vec![RuleDesc {
                record: "r".into(),
                expr: "vector(1)".into(),
                ..Default::default()
            }],
            ..Default::default()
        }],
    )]);
    manager.sync_partial_rule_groups(&groups);
    assert!(real_notifier.has_tenant("tenant-f1"));

    // Remove tenant, break its notifier URL, then attempt re-add: stale prior notifier must not remain live.
    manager.stop_user_manager("tenant-f1");
    urls.lock()
        .insert("tenant-f1".to_string(), "://bad-url".to_string());
    manager.sync_partial_rule_groups(&groups);
    assert!(
        !real_notifier.has_tenant("tenant-f1"),
        "failed re-add left stale prior notifier running (F1)"
    );

    // F8: a cancelled target with queued alerts must never be drained to the retired target on shutdown.
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/api/v2/alerts",
            axum::routing::post(move || {
                let hits_srv = Arc::clone(&hits_srv);
                async move {
                    hits_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::http::StatusCode::OK
                }
            }),
        );
        let _ = axum::serve(listener, app).await;
    });
    urls.lock()
        .insert("tenant-f8".to_string(), format!("http://{addr}"));
    real_notifier.ensure_tenant("tenant-f8").unwrap();
    real_notifier
        .send_notifier_alerts(
            "tenant-f8",
            vec![NotifierAlert {
                labels: std::collections::BTreeMap::from([(
                    "alertname".to_string(),
                    "CancelledTarget".to_string(),
                )]),
                annotations: std::collections::BTreeMap::new(),
                starts_at_ms: 1_700_000_000_000,
                ends_at_ms: 0,
                generator_url: "http://mimir.example.com".to_string(),
            }],
        )
        .await;
    real_notifier.remove_tenant("tenant-f8");
    real_notifier.shutdown(Duration::from_secs(2)).await;
    srv.abort();
    assert!(hits.load(std::sync::atomic::Ordering::SeqCst) <= 1);
}
