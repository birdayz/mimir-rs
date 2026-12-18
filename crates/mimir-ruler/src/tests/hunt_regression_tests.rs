//! Regression tests for the ruler conformance hunt (hunt-ruler-cmd-bins
//! part-ruler P0/P1/P2 and the live twin R1-R7 findings). Expected values are
//! taken from the Go reference in .ref/mimir.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_proto::well_known::GoDuration;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use parking_lot::Mutex;

use crate::api::{handle_request, API};
use crate::config::Config;
use crate::engine::{
    is_stale_nan, AlertState, RuleGroup, ALERT_FOR_STATE_METRIC_NAME, ALERT_METRIC_NAME,
};
use crate::manager::DefaultMultiTenantManager;
use crate::query::{NoopRuleQueryStats, QueryResult, RuleQueryable, RuleSample, RuleSeries};
use crate::ruler::{RuleSyncReason, Ruler, RulerRingMembership};
use crate::test_support::{MemoryRuleStore, RecordingPusher, TestLimitValues, TestLimits};

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut b = LabelsBuilder::new(Labels::empty());
    for (k, v) in pairs {
        b.set(k, v);
    }
    b.labels()
}

fn adapters(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(k, v)| LabelAdapter {
            name: k.to_string(),
            value: v.to_string(),
        })
        .collect()
}

/// Answers queries from a table and records (query, ts) calls.
#[derive(Clone, Default)]
struct TableQueryable {
    results: Arc<Mutex<HashMap<String, Vec<RuleSample>>>>,
    series: Arc<Mutex<HashMap<String, Vec<RuleSeries>>>>,
    calls: Arc<Mutex<Vec<(String, i64)>>>,
}

impl TableQueryable {
    fn set(&self, query: &str, samples: Vec<RuleSample>) {
        self.results.lock().insert(query.to_string(), samples);
    }
}

#[async_trait]
impl RuleQueryable for TableQueryable {
    async fn instant_query(&self, query: &str, ts: i64) -> Result<QueryResult, String> {
        self.calls.lock().push((query.to_string(), ts));
        Ok(QueryResult {
            samples: self.results.lock().get(query).cloned().unwrap_or_default(),
            ..Default::default()
        })
    }

    async fn select_series(&self, query: &str, ts: i64) -> Result<Vec<RuleSeries>, String> {
        self.calls.lock().push((query.to_string(), ts));
        Ok(self.series.lock().get(query).cloned().unwrap_or_default())
    }
}

fn temp_path() -> String {
    std::env::temp_dir()
        .join(format!("ruler-hunt-{}", uuid::Uuid::new_v4()))
        .to_string_lossy()
        .into_owned()
}

fn record(name: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: name.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn alert(name: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        alert: name.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn group(user: &str, ns: &str, name: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: ns.into(),
        name: name.into(),
        rules,
        ..Default::default()
    }
}

fn manager_with(
    queryable: Arc<dyn RuleQueryable>,
    pusher: Option<RecordingPusher>,
    limits: Arc<TestLimits>,
) -> Arc<DefaultMultiTenantManager> {
    let cfg = Config {
        rule_path: temp_path(),
        ..Config::default()
    };
    Arc::new(DefaultMultiTenantManager::new(
        cfg,
        limits,
        queryable,
        pusher.map(|p| Arc::new(p) as Arc<dyn crate::query::RulePusher>),
        Arc::new(NoopRuleQueryStats),
        None,
    ))
}

fn by_user(groups: Vec<RuleGroupDesc>) -> HashMap<String, Vec<RuleGroupDesc>> {
    let mut m: HashMap<String, Vec<RuleGroupDesc>> = HashMap::new();
    for g in groups {
        m.entry(g.user.clone()).or_default().push(g);
    }
    m
}

async fn eval(group: &mut RuleGroup, q: &dyn RuleQueryable, p: Option<&RecordingPusher>, ts: i64) {
    group
        .eval(
            q,
            p.map(|p| p as &dyn crate::query::RulePusher),
            ts,
            Duration::from_secs(60),
            Duration::from_secs(60),
            "http://ruler.example",
        )
        .await;
}

// R1: a third group must not disappear when two groups share a namespace.
#[test]
fn every_group_is_loaded_when_groups_share_a_namespace() {
    let m = manager_with(
        Arc::new(TableQueryable::default()),
        None,
        Arc::new(TestLimits::new()),
    );
    m.sync_full_rule_groups(&by_user(vec![
        group("u", "demo", "hourly", vec![record("a", "vector(1)")]),
        group("u", "demo", "sibling", vec![alert("A", "vector(0) > 0")]),
        group(
            "u",
            "demo-display",
            "display",
            vec![alert("B", "vector(0) > 0")],
        ),
    ]));
    let managers = m.user_managers.read();
    let mut got: Vec<(String, String)> = managers["u"]
        .groups
        .iter()
        .map(|g| {
            (
                g.name.clone(),
                g.file.rsplit('/').next().unwrap().to_string(),
            )
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("display".into(), "demo-display".into()),
            ("hourly".into(), "demo".into()),
            ("sibling".into(), "demo".into()),
        ]
    );
}

// R3: group labels apply to recorded series and alerts; rule labels win.
#[test]
fn group_labels_are_merged_into_rules() {
    let q = TableQueryable::default();
    q.set(
        "vector(1)",
        vec![RuleSample::float(Labels::empty(), 1.0, 0)],
    );
    let mut desc = group(
        "u",
        "ns",
        "g",
        vec![
            record("demo_total", "vector(1)"),
            alert("Demo", "vector(1)"),
        ],
    );
    desc.labels = adapters(&[("region", "west"), ("team", "group")]);
    desc.rules[1].labels = adapters(&[("team", "demo")]);
    let mut g = RuleGroup::from_desc(&desc, "f".into(), true);
    let pusher = RecordingPusher::default();
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 120_000));
    let writes = pusher.writes.lock();
    assert_eq!(
        writes[0].samples[0].labels,
        labels(&[
            (METRIC_NAME, "demo_total"),
            ("region", "west"),
            ("team", "group")
        ])
    );
    let alerts = &g.alerts_to_send;
    assert_eq!(
        alerts[0].labels,
        labels(&[("alertname", "Demo"), ("region", "west"), ("team", "demo")])
    );
}

// P0-3/P1-14: ALERTS and ALERTS_FOR_STATE (integer seconds) are written once
// the group restored its state after the second evaluation.
#[test]
fn alerts_series_are_written_after_restore() {
    let q = TableQueryable::default();
    q.set(
        "up == 0",
        vec![RuleSample::float(labels(&[("job", "api")]), 0.0, 0)],
    );
    let desc = group("u", "ns", "g", vec![alert("Down", "up == 0")]);
    let mut g = RuleGroup::from_desc(&desc, "f".into(), false);
    let pusher = RecordingPusher::default();
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 1_000_500));
    assert!(pusher.writes.lock().is_empty(), "nothing before restore");
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 1_060_500));
    assert!(g.restored);
    assert!(q.calls.lock().iter().any(|(query, _)| query
        .starts_with("{__name__=\"ALERTS_FOR_STATE\",alertname=\"Down\"}[3600000ms]")));
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 1_120_500));
    let writes = pusher.writes.lock();
    let samples = &writes.last().unwrap().samples;
    let alerts_sample = samples
        .iter()
        .find(|s| s.labels.get(METRIC_NAME) == ALERT_METRIC_NAME)
        .unwrap();
    assert_eq!(alerts_sample.labels.get("alertstate"), "firing");
    let for_state = samples
        .iter()
        .find(|s| s.labels.get(METRIC_NAME) == ALERT_FOR_STATE_METRIC_NAME)
        .unwrap();
    assert_eq!(for_state.value, 1000.0, "float64(ActiveAt.Unix())");
}

// P0-3: RestoreForState moves ActiveAt by the outage duration.
#[test]
fn restore_for_state_restores_active_at() {
    let q = TableQueryable::default();
    q.set(
        "up == 0",
        vec![RuleSample::float(labels(&[("job", "api")]), 0.0, 0)],
    );
    let mut desc = group("u", "ns", "g", vec![alert("Down", "up == 0")]);
    desc.rules[0].r#for = GoDuration(3_600_000_000_000);
    let mut g = RuleGroup::from_desc(&desc, "f".into(), false);
    g.for_grace_period = Duration::from_secs(600);
    let ts = 10_000_000i64;
    futures::executor::block_on(eval(&mut g, &q, None, ts));
    let selector = g.rules[0].as_alerting().unwrap().for_state_selector();
    q.series.lock().insert(
        format!("{selector}[3600000ms]"),
        vec![RuleSeries {
            labels: labels(&[
                (METRIC_NAME, "ALERTS_FOR_STATE"),
                ("alertname", "Down"),
                ("job", "api"),
            ]),
            samples: vec![(ts - 600_000, ((ts - 1_800_000) / 1000) as f64)],
        }],
    );
    futures::executor::block_on(g.restore_for_state(&q, ts));
    let alert = g.rules[0].active_alerts().pop().unwrap();
    // 30m pending before a 10m outage: ActiveAt moves forward by the outage.
    assert_eq!(alert.active_at_ms, ts - 1_800_000 + 600_000);
}

// P0-3: a changed group copies alert state from the group it replaces.
#[test]
fn rule_change_keeps_alert_state() {
    let q = TableQueryable::default();
    q.set(
        "up == 0",
        vec![RuleSample::float(labels(&[("job", "api")]), 0.0, 0)],
    );
    let m = manager_with(Arc::new(q.clone()), None, Arc::new(TestLimits::new()));
    let mut desc = group(
        "u",
        "ns",
        "g",
        vec![alert("Down", "up == 0"), record("r", "vector(1)")],
    );
    m.sync_full_rule_groups(&by_user(vec![desc.clone()]));
    {
        let mut managers = m.user_managers.write();
        let g = &mut managers.get_mut("u").unwrap().groups[0];
        futures::executor::block_on(eval(g, &q, None, 5_000_000));
    }
    desc.rules[1].expr = "vector(2)".into();
    m.sync_full_rule_groups(&by_user(vec![desc]));
    let managers = m.user_managers.read();
    let alerts = managers["u"].groups[0].rules[0].active_alerts();
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].active_at_ms, 5_000_000);
}

// P0-4: series that disappear and series of removed rules get stale markers.
#[test]
fn stale_markers_for_disappeared_and_removed_series() {
    let q = TableQueryable::default();
    q.set(
        "x",
        vec![
            RuleSample::float(labels(&[("i", "1")]), 1.0, 0),
            RuleSample::float(labels(&[("i", "2")]), 1.0, 0),
        ],
    );
    let mut desc = group("u", "ns", "g", vec![record("r", "x")]);
    desc.query_offset = GoDuration(10_000_000_000);
    let mut g = RuleGroup::from_desc(&desc, "f".into(), true);
    let pusher = RecordingPusher::default();
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 100_000));
    q.set("x", vec![RuleSample::float(labels(&[("i", "1")]), 1.0, 0)]);
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 160_000));
    {
        let writes = pusher.writes.lock();
        let last = &writes.last().unwrap().samples;
        let stale: Vec<&RuleSample> = last.iter().filter(|s| is_stale_nan(s.value)).collect();
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].labels, labels(&[(METRIC_NAME, "r"), ("i", "2")]));
        assert_eq!(stale[0].timestamp_ms, 150_000, "ts - query_offset");
    }
    let m = manager_with(
        Arc::new(q.clone()),
        Some(pusher.clone()),
        Arc::new(TestLimits::new()),
    );
    m.sync_full_rule_groups(&by_user(vec![desc.clone()]));
    {
        let mut managers = m.user_managers.write();
        let g = &mut managers.get_mut("u").unwrap().groups[0];
        futures::executor::block_on(eval(g, &q, Some(&pusher), 220_000));
    }
    m.sync_full_rule_groups(&by_user(vec![group(
        "u",
        "ns",
        "other",
        vec![record("o", "x")],
    )]));
    let pending = m.user_managers.read()["u"].pending_stale.clone();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].series,
        vec![labels(&[(METRIC_NAME, "r"), ("i", "1")])]
    );
    let before = pusher.writes.lock().len();
    futures::executor::block_on(crate::scheduler::flush_due_stale_series(
        &m,
        pending[0].due_ms,
    ));
    let writes = pusher.writes.lock();
    assert_eq!(writes.len(), before + 1);
    assert!(is_stale_nan(writes.last().unwrap().samples[0].value));
}

// P0-8: every rule commits before the next one runs; a failed commit marks
// the rule bad.
#[test]
fn rules_commit_individually() {
    let q = TableQueryable::default();
    q.set(
        "vector(1)",
        vec![RuleSample::float(Labels::empty(), 1.0, 0)],
    );
    q.set(
        "a",
        vec![RuleSample::float(labels(&[(METRIC_NAME, "a")]), 1.0, 0)],
    );
    let desc = group(
        "u",
        "ns",
        "g",
        vec![record("a", "vector(1)"), record("b", "a")],
    );
    let mut g = RuleGroup::from_desc(&desc, "f".into(), true);
    let pusher = RecordingPusher::default();
    futures::executor::block_on(eval(&mut g, &q, Some(&pusher), 60_000));
    let writes = pusher.writes.lock();
    assert_eq!(writes.len(), 2);
    assert_eq!(writes[0].samples[0].labels.get(METRIC_NAME), "a");
    assert_eq!(writes[1].samples[0].labels.get(METRIC_NAME), "b");
    assert_eq!(g.rules[0].health().as_str(), "ok");
}

// P0-9: the tenant's ruler_evaluation_delay_duration is the default query offset.
#[test]
fn tenant_evaluation_delay_is_the_default_query_offset() {
    let q = TableQueryable::default();
    let mut limits = TestLimits::new();
    limits.defaults = TestLimitValues {
        evaluation_delay: Duration::from_secs(30),
        ..Default::default()
    };
    let m = manager_with(Arc::new(q.clone()), None, Arc::new(limits));
    let mut explicit = group("u", "ns", "explicit", vec![record("e", "e")]);
    explicit.query_offset = GoDuration(5_000_000_000);
    m.sync_full_rule_groups(&by_user(vec![
        group("u", "ns", "g", vec![record("r", "x")]),
        explicit,
    ]));
    let mut managers = m.user_managers.write();
    for g in &mut managers.get_mut("u").unwrap().groups {
        futures::executor::block_on(eval(g, &q, None, 100_000));
    }
    let calls = q.calls.lock();
    assert!(calls.contains(&("x".to_string(), 70_000)));
    assert!(calls.contains(&("e".to_string(), 95_000)));
}

// P0-2: slotted evaluation timestamps (Group.EvalTimestamp).
#[test]
fn eval_timestamp_uses_group_hash_slot() {
    let desc = group("u", "ns", "g", vec![record("r", "x")]);
    let g = RuleGroup::from_desc(&desc, "/rules/u/ns".into(), true);
    let interval = Duration::from_secs(60);
    let interval_ns = interval.as_nanos() as i64;
    let offset =
        (labels(&[("file", "/rules/u/ns"), ("name", "g")]).hash() % interval_ns as u64) as i64;
    let now = 1_700_000_123_456_789_000i64;
    let ts = g.eval_timestamp_ns(now, interval);
    assert!(ts <= now && now - ts < interval_ns);
    assert_eq!(ts.rem_euclid(interval_ns), offset);
    let mut aligned = g.snapshot();
    aligned.align_evaluation_time_on_interval = true;
    assert_eq!(aligned.eval_timestamp_ns(now, interval) % interval_ns, 0);
}

// P0-2/R2: each group runs on its own interval, independent of others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_honors_per_group_intervals() {
    let q = TableQueryable::default();
    let m = manager_with(Arc::new(q.clone()), None, Arc::new(TestLimits::new()));
    let mut fast = group("u", "ns", "fast", vec![record("f", "fast")]);
    fast.interval = GoDuration(100_000_000);
    let mut slow = group("u", "ns", "slow", vec![record("s", "slow")]);
    slow.interval = GoDuration(5_000_000_000);
    m.sync_full_rule_groups(&by_user(vec![fast, slow]));
    let scheduler = Arc::new(crate::scheduler::Scheduler::default());
    scheduler.start(Arc::clone(&m), None);
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    scheduler.stop();
    let calls = q.calls.lock().clone();
    let fast_calls: Vec<i64> = calls
        .iter()
        .filter(|(q, _)| q == "fast")
        .map(|(_, t)| *t)
        .collect();
    let slow_calls = calls.iter().filter(|(q, _)| q == "slow").count();
    assert!(
        fast_calls.len() >= 6,
        "fast group evaluated {} times",
        fast_calls.len()
    );
    assert!(slow_calls <= 1);
    for pair in fast_calls.windows(2) {
        assert_eq!(
            pair[1] - pair[0],
            100,
            "slotted timestamps advance by the interval"
        );
    }
}

// P0-5: Alertmanager URL path prefix, endsAt = ValidUntil, errors counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn notifier_posts_to_configured_path_with_valid_until() {
    use crate::notifier::{AlertNotifier, AlertmanagerNotifier, NotifierOptions, SharedNotifier};
    let received: Arc<Mutex<Vec<(String, String, String)>>> = Arc::default();
    let rec = Arc::clone(&received);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let rec = Arc::clone(&rec);
        async move {
            let path = req.uri().path().to_string();
            let org = req
                .headers()
                .get("X-Scope-OrgID")
                .map(|v| v.to_str().unwrap().to_string())
                .unwrap_or_default();
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap();
            rec.lock().push((
                path.clone(),
                org,
                String::from_utf8_lossy(&body).into_owned(),
            ));
            if path.starts_with("/fail") {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::OK
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let url = format!("http://{addr},http://{addr}/am/,http://{addr}/fail");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(
                move |_user: &str| crate::notifier::AlertmanagerClientConfig {
                    alertmanager_url: url.clone(),
                    notifier: Default::default(),
                },
            ),
            None,
        )
        .unwrap(),
    );
    let alert = crate::engine::Alert {
        state: AlertState::Firing,
        labels: labels(&[("alertname", "Down")]),
        fired_at_ms: 1_700_000_000_000,
        active_at_ms: 1_699_000_000_000,
        valid_until_ms: 1_700_000_300_000,
        ..Default::default()
    };
    SharedNotifier(Arc::clone(&notifier))
        .send("tenant-1", "up == 0", &[alert])
        .await;
    for _ in 0..100 {
        if received.lock().len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut got = received.lock().clone();
    got.sort();
    let paths: Vec<&str> = got.iter().map(|(p, _, _)| p.as_str()).collect();
    assert_eq!(
        paths,
        vec!["/am/api/v2/alerts", "/api/v2/alerts", "/fail/api/v2/alerts"]
    );
    assert!(got.iter().all(|(_, org, _)| org == "tenant-1"));
    assert_eq!(
        got[1].2,
        r#"[{"endsAt":"2023-11-14T22:18:20.000Z","startsAt":"2023-11-14T22:13:20.000Z","generatorURL":"http://ruler.example/graph?g0.expr=up+%3D%3D+0\u0026g0.tab=1","labels":{"alertname":"Down"}}]"#
            .replace("\\u0026", "&")
    );
    for _ in 0..100 {
        if notifier
            .metrics()
            .errors
            .with_label_values(&["tenant-1", &format!("http://{addr}/fail/api/v2/alerts")])
            .get()
            > 0.0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        notifier
            .metrics()
            .errors
            .with_label_values(&["tenant-1", &format!("http://{addr}/fail/api/v2/alerts")])
            .get(),
        1.0
    );
    assert_eq!(
        notifier
            .metrics()
            .sent
            .with_label_values(&["tenant-1", &format!("http://{addr}/api/v2/alerts")])
            .get(),
        1.0
    );
}

#[test]
fn alertmanager_url_parsing_matches_go() {
    use crate::notifier::parse_alertmanager_urls;
    let t = parse_alertmanager_urls(
        "http://user:pass@am:9093/alertmanager,dnssrv+https://_am._tcp.example",
    )
    .unwrap();
    assert_eq!(t[0].post_path(), "/alertmanager/api/v2/alerts");
    assert_eq!(t[0].username.as_deref(), Some("user"));
    assert_eq!(t[1].qtype, "dnssrv");
    assert_eq!(t[1].post_path(), "/api/v2/alerts");
    assert!(parse_alertmanager_urls("dnsfoo+http://am")
        .unwrap_err()
        .contains("invalid DNS service discovery prefix"));
}

// P2: needsSending uses a strict Before, generatorURL keeps the external URL verbatim.
#[test]
fn needs_sending_is_strict_and_generator_url_is_verbatim() {
    let a = crate::engine::Alert {
        state: AlertState::Firing,
        last_sent_at_ms: 1_000,
        ..Default::default()
    };
    assert!(!a.needs_sending(61_000, Duration::from_secs(60)));
    assert!(a.needs_sending(61_001, Duration::from_secs(60)));
    let q = TableQueryable::default();
    q.set(
        "vector(1)",
        vec![RuleSample::float(Labels::empty(), 1.0, 0)],
    );
    let mut g = RuleGroup::from_desc(
        &group("u", "ns", "g", vec![alert("A", "vector(1)")]),
        "f".into(),
        true,
    );
    futures::executor::block_on(g.eval(
        &q,
        None,
        1_000,
        Duration::from_secs(60),
        Duration::from_secs(60),
        "http://x/prefix/",
    ));
    assert_eq!(
        g.alerts_to_send[0].generator_url,
        "http://x/prefix//graph?g0.expr=vector%281%29&g0.tab=1"
    );
}

// P1-4: rule_evaluation_write_enabled=false uses a no-op appendable.
#[test]
fn write_disabled_drops_the_pusher() {
    let cfg = Config {
        rule_path: temp_path(),
        rule_evaluation_write_enabled: false,
        ..Config::default()
    };
    let m = DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::new(TableQueryable::default()),
        Some(Arc::new(RecordingPusher::default())),
        Arc::new(NoopRuleQueryStats),
        None,
    );
    assert!(m.pusher.is_none());
}

// P0-1: only groups owned by this instance are loaded.
#[test]
fn ring_ownership_filters_rule_groups() {
    use mimir_proto::ringpb::InstanceState;
    let mut groups = Vec::new();
    for i in 0..40 {
        groups.push(group("u", "ns", &format!("g{i}"), vec![record("r", "x")]));
    }
    let store = Arc::new(MemoryRuleStore::with_groups(by_user(groups)));
    let desc = crate::ring::desc_from_instances(vec![
        crate::ring::instance_desc(
            "r1",
            "10.0.0.1:9095",
            vec![100, 1 << 30, 3 << 30],
            InstanceState::Active,
        ),
        crate::ring::instance_desc(
            "r2",
            "10.0.0.2:9095",
            vec![1 << 31, (1 << 31) + (1 << 29)],
            InstanceState::Active,
        ),
    ]);
    let ring = Arc::new(crate::ring::RulerRing::from_desc(desc, 1).unwrap());
    let mut owned = Vec::new();
    for (id, addr) in [("r1", "10.0.0.1:9095"), ("r2", "10.0.0.2:9095")] {
        let limits = Arc::new(TestLimits::new());
        let cfg = Config {
            rule_path: temp_path(),
            ..Config::default()
        };
        let m = Arc::new(DefaultMultiTenantManager::new(
            cfg.clone(),
            limits.clone(),
            Arc::new(TableQueryable::default()),
            None,
            Arc::new(NoopRuleQueryStats),
            None,
        ));
        let ruler = Ruler::new(cfg, Arc::clone(&m), store.clone(), limits);
        ruler.set_ring(RulerRingMembership {
            ring: Arc::clone(&ring),
            instance_id: id.into(),
            instance_addr: addr.into(),
        });
        futures::executor::block_on(ruler.sync_rules(&[], RuleSyncReason::Periodic, true)).unwrap();
        let names: Vec<String> = m
            .user_managers
            .read()
            .get("u")
            .map(|t| t.groups.iter().map(|g| g.name.clone()).collect())
            .unwrap_or_default();
        owned.push(names);
    }
    assert!(!owned[0].is_empty() && !owned[1].is_empty(), "{owned:?}");
    assert_eq!(
        owned[0].len() + owned[1].len(),
        40,
        "each group is owned by exactly one ruler"
    );
    assert!(owned[0].iter().all(|g| !owned[1].contains(g)));
}

fn api_for(
    store: Arc<MemoryRuleStore>,
    q: Arc<dyn RuleQueryable>,
) -> (Arc<API>, Arc<DefaultMultiTenantManager>) {
    let limits = Arc::new(TestLimits::new());
    let cfg = Config {
        rule_path: temp_path(),
        ..Config::default()
    };
    let m = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        q,
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(
        cfg,
        Arc::clone(&m),
        store.clone(),
        limits.clone(),
    ));
    (Arc::new(API::new(ruler, store, limits)), m)
}

fn org(user: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert("X-Scope-OrgID", HeaderValue::from_str(user).unwrap());
    h
}

async fn call(
    api: &Arc<API>,
    method: Method,
    path: &str,
    user: &str,
    body: &str,
) -> (StatusCode, HeaderMap, String) {
    let r = handle_request(Arc::clone(api), &method, path, &org(user), body).await;
    let status = r.status();
    let headers = r.headers().clone();
    let body = axum::body::to_bytes(r.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

// R6/R7/P1-7/P1-13/P2: discovery filters, Go JSON shape and values.
#[test]
fn prometheus_rules_api_matches_go() {
    let q = TableQueryable::default();
    q.set(
        "vector(2)",
        vec![RuleSample::float(Labels::empty(), 2.0, 0)],
    );
    let mut hourly = group(
        "u",
        "demo",
        "hourly",
        vec![
            alert("DemoRulerCz", "vector(2)"),
            record("demo_total", "vector(2)"),
        ],
    );
    hourly.interval = GoDuration(5_000_000_000);
    hourly.labels = adapters(&[("region", "west")]);
    hourly.rules[0].annotations = adapters(&[("summary", "<b>{{ $value }}</b>")]);
    let display = group(
        "u",
        "demo-display",
        "display",
        vec![alert("DemoDisplayCz", "vector(0) > 0")],
    );
    let store = Arc::new(MemoryRuleStore::with_groups(by_user(vec![hourly, display])));
    let (api, m) = api_for(store, Arc::new(q.clone()));
    futures::executor::block_on(api.ruler.sync_rules(&[], RuleSyncReason::Initial, true)).unwrap();
    {
        let mut managers = m.user_managers.write();
        for g in &mut managers.get_mut("u").unwrap().groups {
            futures::executor::block_on(eval(g, &q, None, 1_797_099_131_389));
        }
    }
    let rt = |path: &str| futures::executor::block_on(call(&api, Method::GET, path, "u", ""));
    let (status, headers, body) =
        rt("/prometheus/api/v1/rules?rule_name=DemoRulerCz&rule_name=demo_total");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["Content-Type"], "application/json");
    let value: serde_json::Value = serde_json::from_str(&body).unwrap();
    let group = &value["data"]["groups"][0];
    assert_eq!(group["name"], "hourly");
    assert_eq!(group["file"], "demo");
    assert_eq!(group["interval"], 5.0);
    assert!(group["sourceTenants"].is_null());
    // Go uses the actual wall-clock evaluation start and nanosecond duration,
    // not the scheduled slot and a zero duration.
    assert_ne!(group["lastEvaluation"], "2026-12-12T18:12:11.389Z");
    assert!(group["lastEvaluation"].as_str().unwrap().contains('T'));
    assert!(group["evaluationTime"].as_f64().unwrap() > 0.0);
    let rules = group["rules"].as_array().unwrap();
    assert_eq!(rules.len(), 2);
    let alerting = &rules[0];
    assert_eq!(alerting["name"], "DemoRulerCz");
    assert_eq!(alerting["state"], "firing");
    assert_eq!(alerting["health"], "ok");
    assert_ne!(alerting["lastEvaluation"], "2026-12-12T18:12:11.389Z");
    assert!(alerting["evaluationTime"].as_f64().unwrap() > 0.0);
    assert_eq!(alerting["alerts"][0]["value"], "2e+00");
    let recording = &rules[1];
    assert_eq!(recording["name"], "demo_total");
    assert_ne!(recording["lastEvaluation"], "2026-12-12T18:12:11.389Z");
    assert!(recording["evaluationTime"].as_f64().unwrap() > 0.0);
    let (_, _, body) =
        rt("/prometheus/api/v1/rules?rule_name[]=does_not_exist&rule_name=DemoRulerCz");
    assert!(body.contains(r#""data":{"groups":[]}"#), "{body}");
    let (status, _, body) = rt("/prometheus/api/v1/rules?type=AlErT");
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("DemoDisplayCz") && !body.contains("demo_total"));
    let (_, _, body) = rt("/prometheus/api/v1/rules?rule_group=hourly,display");
    assert!(
        body.contains(r#""groups":[]"#),
        "comma is not a separator: {body}"
    );
    let (_, _, body) = rt("/prometheus/api/v1/rules?file[]=demo-display&file=demo");
    assert!(body.contains("\"display\"") && !body.contains("\"hourly\""));
    let (_, _, body) = rt("/prometheus/api/v1/rules?exclude_alerts=true&type=alert");
    assert!(body.contains(r#""alerts":null"#));
    let (_, _, body) = rt("/prometheus/api/v1/rules?type=alert");
    assert!(
        body.contains(r#""name":"display","file":"demo-display""#)
            && body.contains(r#""interval":60"#),
        "effective interval: {body}"
    );
}

// P1-8/P1-12: missing tenant and disabled evaluation.
#[test]
fn prometheus_api_errors_match_go() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.tenants.insert(
        "off".into(),
        TestLimitValues {
            recording_enabled: false,
            alerting_enabled: false,
            ..Default::default()
        },
    );
    let limits = Arc::new(limits);
    let cfg = Config {
        rule_path: temp_path(),
        ..Config::default()
    };
    let m = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(TableQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, m, store.clone(), limits.clone()));
    let api = Arc::new(API::new(ruler, store, limits));
    let resp = futures::executor::block_on(api.prometheus_rules("", &crate::api::query_map(None)));
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let (status, headers, body) = futures::executor::block_on(call(
        &api,
        Method::GET,
        "/prometheus/api/v1/alerts",
        "off",
        "",
    ));
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(headers["Content-Type"], "application/json");
    assert!(!headers.contains_key("X-Content-Type-Options"));
    assert_eq!(
        body,
        r#"{"status":"error","data":null,"errorType":"execution","error":"rule evaluation is disabled for tenant off"}"#
    );
    let (status, headers, body) = futures::executor::block_on(call(
        &api,
        Method::GET,
        "/prometheus/api/v1/rules?type=bogus",
        "u",
        "",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // This error is raised before PrometheusRules sets the Go JSON header.
    assert_eq!(headers["Content-Type"], "text/plain; charset=utf-8");
    assert!(!headers.contains_key("X-Content-Type-Options"));
    assert!(body.contains("not supported value"));
}

// R5/P1-11: YAML round trip, typed annotations, path unescaping, http.Error bodies.
#[test]
fn config_api_yaml_and_paths_match_go() {
    let store = Arc::new(MemoryRuleStore::new());
    let (api, _) = api_for(store, Arc::new(TableQueryable::default()));
    let run = |m: Method, p: &str, b: &str| futures::executor::block_on(call(&api, m, p, "u", b));
    let payload = "name: hourly\ninterval: 5s\nlabels:\n  region: west\nrules:\n  - alert: DemoRulerCz\n    expr: vector(2)\n    labels:\n      team: demo\n    annotations:\n      summary: 'page [demo]'\n      count: 42\n      text: '[demo]'\n  - record: demo_total\n    expr: |\n      sum(x)\n        > 0\n";
    let (status, _, _) = run(
        Method::POST,
        "/prometheus/config/v1/rules/demo%20ns",
        payload,
    );
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _, body) = run(
        Method::GET,
        "/prometheus/config/v1/rules/demo%20ns/hourly",
        "",
    );
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        "name: hourly\ninterval: 5s\nrules:\n    - alert: DemoRulerCz\n      expr: vector(2)\n      labels:\n        team: demo\n      annotations:\n        count: \"42\"\n        summary: page [demo]\n        text: '[demo]'\n    - record: demo_total\n      expr: |\n        sum(x)\n          > 0\nlabels:\n    region: west\n"
    );
    let (_, _, list) = run(Method::GET, "/prometheus/config/v1/rules", "");
    assert!(list.starts_with("demo ns:\n    - name: hourly\n      interval: 5s\n      rules:\n        - alert: DemoRulerCz\n          expr: vector(2)\n          labels:\n            team: demo\n"), "{list}");
    let parsed: serde_yaml::Value = serde_yaml::from_str(&list).unwrap();
    assert_eq!(
        parsed["demo ns"][0]["rules"][0]["annotations"]["count"],
        serde_yaml::Value::String("42".into())
    );
    let (status, headers, body) = run(
        Method::GET,
        "/prometheus/config/v1/rules/demo%20ns/missing",
        "",
    );
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(headers["Content-Type"], "text/plain; charset=utf-8");
    assert_eq!(headers["X-Content-Type-Options"], "nosniff");
    assert_eq!(body, "group does not exist\n");
    let (status, _, body) = run(Method::POST, "/prometheus/config/v1/rules/..", payload);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(body.contains("invalid namespace: path traversal not allowed"));
    let (status, _, body) = run(Method::PUT, "/prometheus/config/v1/rules/demo", "");
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::METHOD_NOT_ALLOWED, "")
    );
    let (status, _, body) = run(
        Method::POST,
        "/prometheus/config/v1/rules/ns",
        "name: g\nevaluation_delay: 1m\nquery_offset: 0s\nrules:\n  - record: r\n    expr: up\n",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("has both query_offset and (deprecated) evaluation_delay set"));
}

// P1-9/P1-10: tenant deletion and ListAllRules.
#[test]
fn tenant_admin_endpoints_match_go() {
    let store = Arc::new(MemoryRuleStore::with_groups(by_user(vec![group(
        "u",
        "ns",
        "g",
        vec![record("r", "up")],
    )])));
    let (api, _) = api_for(store.clone(), Arc::new(TableQueryable::default()));
    let all = futures::executor::block_on(api.list_all_rules());
    let body =
        futures::executor::block_on(axum::body::to_bytes(all.into_body(), usize::MAX)).unwrap();
    assert_eq!(String::from_utf8_lossy(&body), "u:\n    ns:\n        - name: g\n          rules:\n            - record: r\n              expr: up\n");
    let resp = futures::executor::block_on(api.delete_tenant_configuration(None));
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    let resp = futures::executor::block_on(api.delete_tenant_configuration(Some("u")));
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(store.snapshot().is_empty());
    let resp = futures::executor::block_on(api.delete_tenant_configuration(Some("u")));
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "ErrGroupNamespaceNotFound is tolerated"
    );
}

// P1-5: API changes are synced without waiting for the poll interval.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn api_changes_are_synced_by_the_run_loop() {
    let store = Arc::new(MemoryRuleStore::new());
    let limits = Arc::new(TestLimits::new());
    let cfg = Config {
        rule_path: temp_path(),
        inbound_sync_queue_poll_interval: Duration::from_millis(20),
        outbound_sync_queue_poll_interval: Duration::from_millis(20),
        ..Config::default()
    };
    let m = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(TableQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(
        cfg,
        Arc::clone(&m),
        store.clone(),
        limits.clone(),
    ));
    let run = tokio::spawn(Arc::clone(&ruler).run());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let api = Arc::new(API::new(Arc::clone(&ruler), store, limits));
    let (status, _, _) = call(
        &api,
        Method::POST,
        "/prometheus/config/v1/rules/ns",
        "t",
        "name: g\nrules:\n  - record: r\n    expr: up\n",
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut loaded = false;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if m.user_managers
            .read()
            .get("t")
            .is_some_and(|t| t.groups.len() == 1)
        {
            loaded = true;
            break;
        }
    }
    run.abort();
    ruler.stop();
    assert!(loaded, "the inbound/outbound sync queues were drained");
}

#[test]
fn query_params_keep_every_value() {
    let q = crate::api::query_map(Some("a=1&a=2&b%5B%5D=x+y&bad=%zz"));
    assert_eq!(q.all("a"), vec!["1", "2"]);
    assert_eq!(q.get("b[]"), Some("x y"));
    assert!(!q.has("bad"));
    let _ = BTreeMap::<String, String>::new();
}
