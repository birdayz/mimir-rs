//! Regression tests for the PR 87 review findings.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_proto::well_known::GoDuration;
use mimir_tsdb::labels::{Labels, LabelsBuilder};
use parking_lot::Mutex;
use prometheus::proto::{Metric, MetricFamily};

use crate::engine::{
    classify_eval_failure, expand_template, is_stale_nan, parse_alert_template_test,
    AlertTemplateData, ERR_DUPLICATE_ALERT_LABEL_SET, ERR_DUPLICATE_RECORDING_LABEL_SET,
};
use crate::manager::{DefaultMultiTenantManager, GroupMetrics, ManagerMetrics, RuleGroupsByUser, RulesLimits};
use crate::query::{
    NoopRuleQueryStats, QueryResult, RulePusher, RuleQueryable, RuleSample, RuleWrite,
    RuleWriteResponse,
};
use crate::query_utils::remote_querier::{
    HttpRequest, HttpResponse, HttpRoundTripper, RemoteQuerier, RemoteRuleQueryable, FORMAT_JSON,
};
use crate::scheduler::{flush_due_stale_series, Scheduler};
use crate::test_support::TestLimits;
use crate::Config;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for (k, v) in pairs {
        builder.set(k, v);
    }
    builder.labels()
}

fn rule(record: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: record.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn group(name: &str, namespace: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        name: name.into(),
        namespace: namespace.into(),
        user: "u".into(),
        rules,
        ..Default::default()
    }
}

fn single_user(groups: Vec<RuleGroupDesc>) -> RuleGroupsByUser {
    let mut out = RuleGroupsByUser::new();
    out.insert("u".to_string(), groups);
    out
}

fn config_for(dir: &std::path::Path) -> Config {
    Config {
        rule_path: dir.to_string_lossy().into_owned(),
        ..Config::default()
    }
}

struct UpQueryable;

#[async_trait]
impl RuleQueryable for UpQueryable {
    async fn instant_query(&self, _query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        Ok(QueryResult {
            samples: vec![RuleSample::float(labels(&[("job", "a")]), 1.0, timestamp_ms)],
            ..Default::default()
        })
    }
}

fn manager_with(
    cfg: Config,
    registry: Option<&prometheus::Registry>,
    pusher: Option<Arc<dyn RulePusher>>,
    queryable: Arc<dyn RuleQueryable>,
) -> Arc<DefaultMultiTenantManager> {
    Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        queryable,
        pusher,
        Arc::new(NoopRuleQueryStats),
        registry,
    ))
}

fn tenant_families(manager: &DefaultMultiTenantManager, user: &str) -> HashMap<String, MetricFamily> {
    manager.user_managers.read()[user]
        .registry
        .gather()
        .into_iter()
        .map(|family| (family.get_name().to_string(), family))
        .collect()
}

fn label<'a>(metric: &'a Metric, name: &str) -> Option<&'a str> {
    metric
        .get_label()
        .iter()
        .find(|pair| pair.get_name() == name)
        .map(|pair| pair.get_value())
}

fn child<'a>(
    families: &'a HashMap<String, MetricFamily>,
    name: &str,
    key: &str,
    reason: Option<&str>,
) -> Option<&'a Metric> {
    families.get(name)?.get_metric().iter().find(|metric| {
        label(metric, "rule_group") == Some(key) && label(metric, "reason") == reason
    })
}

fn counter(families: &HashMap<String, MetricFamily>, name: &str, key: &str, reason: Option<&str>) -> f64 {
    child(families, name, key, reason)
        .unwrap_or_else(|| panic!("missing child {name} {key} {reason:?}"))
        .get_counter()
        .get_value()
}

fn gauge(families: &HashMap<String, MetricFamily>, name: &str, key: &str) -> f64 {
    child(families, name, key, None)
        .unwrap_or_else(|| panic!("missing child {name} {key}"))
        .get_gauge()
        .get_value()
}

// F1
#[test]
fn deeply_nested_templates_are_rejected_instead_of_overflowing_the_stack() {
    let blocks = "{{if 1}}".repeat(20_000);
    let err = parse_alert_template_test(&blocks, "A").unwrap_err().to_string();
    assert!(err.contains("exceeded maximum template depth"), "{err}");

    let parens = format!("{{{{ {}1{} }}}}", "(".repeat(20_000), ")".repeat(20_000));
    let err = parse_alert_template_test(&parens, "A").unwrap_err().to_string();
    assert!(err.contains("exceeded maximum template depth"), "{err}");

    let chain = format!("{}x{}", "{{if 1}}".repeat(5_000), "{{else if 1}}".repeat(5_000));
    assert!(parse_alert_template_test(&chain, "A").is_err());

    let err = expand_template(&blocks, &AlertTemplateData::default(), "A").unwrap_err();
    assert!(err.to_string().contains("exceeded maximum template depth"), "{err}");

    let moderate = format!("{}x{}", "{{if 1}}".repeat(50), "{{end}}".repeat(50));
    assert!(parse_alert_template_test(&moderate, "A").is_ok());
}

// F6
#[test]
fn non_executable_pipeline_stages_are_rejected() {
    for text in [
        "{{ $value | 1 }}",
        "{{ $value | \"x\" }}",
        "{{ $value | . }}",
        "{{ $value | nil }}",
        "{{ $value | true }}",
        "{{ ($value | 1) }}",
        "{{ $value | humanize | 2 }}",
    ] {
        let err = parse_alert_template_test(text, "A").unwrap_err().to_string();
        assert!(err.contains("non executable command in pipeline stage"), "{text}: {err}");
    }
    assert!(parse_alert_template_test("{{ $value | humanize | printf \"%s\" }}", "A").is_ok());
    assert!(parse_alert_template_test("{{ 1 }}{{ \"a\" }}{{ . }}", "A").is_ok());
    let err = parse_alert_template_test("{{ $value | humanize | 2 }}", "A").unwrap_err().to_string();
    assert!(err.contains("stage 3"), "{err}");
}

fn data() -> AlertTemplateData {
    AlertTemplateData {
        labels: BTreeMap::from([("instance".to_string(), "a".to_string())]),
        value: 3.0,
        ..Default::default()
    }
}

// F8
#[test]
fn named_templates_define_template_and_block_are_supported() {
    let text = "{{define \"msg\"}}firing {{.}}{{end}}{{template \"msg\" $value}}";
    assert!(parse_alert_template_test(text, "A").is_ok());
    assert_eq!(expand_template(text, &data(), "A").unwrap(), "firing 3");

    let block = "{{block \"b\" $labels.instance}}<{{.}}>{{end}}|{{template \"b\" \"z\"}}";
    assert_eq!(expand_template(block, &data(), "A").unwrap(), "<a>|<z>");

    let late = "{{template \"later\" 7}}{{define \"later\"}}n={{.}}{{end}}";
    assert_eq!(expand_template(late, &data(), "A").unwrap(), "n=7");

    let no_arg = "{{define \"x\"}}[{{.}}]{{end}}{{template \"x\"}}";
    assert_eq!(expand_template(no_arg, &data(), "A").unwrap(), "[<no value>]");

    let root_vars = "{{define \"x\"}}{{$labels}}{{end}}";
    let err = parse_alert_template_test(root_vars, "A").unwrap_err().to_string();
    assert!(err.contains("undefined variable"), "{err}");

    let undefined = "{{template \"nope\" .}}";
    assert!(parse_alert_template_test(undefined, "A").is_ok());
    let err = expand_template(undefined, &data(), "A").unwrap_err().to_string();
    assert!(err.contains("template \"nope\" not defined"), "{err}");

    let nested = "{{if 1}}{{define \"x\"}}a{{end}}{{end}}";
    let err = parse_alert_template_test(nested, "A").unwrap_err().to_string();
    assert!(err.contains("unexpected <define> in command"), "{err}");

    let twice = "{{define \"x\"}}a{{end}}{{define \"x\"}}b{{end}}";
    let err = parse_alert_template_test(twice, "A").unwrap_err().to_string();
    assert!(err.contains("multiple definition of template \"x\""), "{err}");

    let recursive = "{{define \"r\"}}{{template \"r\" .}}{{end}}{{template \"r\" .}}";
    assert!(parse_alert_template_test(recursive, "A").is_ok());
    let err = expand_template(recursive, &data(), "A").unwrap_err().to_string();
    assert!(err.contains("exceeded maximum template depth"), "{err}");

    let failing = "{{define \"f\"}}{{index . 1}}{{end}}{{template \"f\" \"s\"}}";
    let err = expand_template(failing, &data(), "A").unwrap_err().to_string();
    assert!(err.contains("executing \"f\""), "{err}");
}

struct RemoteLike;

#[async_trait]
impl RuleQueryable for RemoteLike {
    async fn instant_query(&self, _query: &str, _timestamp_ms: i64) -> Result<QueryResult, String> {
        Err("unused".into())
    }
}

struct LocalLike;

#[async_trait]
impl RuleQueryable for LocalLike {
    async fn instant_query(&self, _query: &str, _timestamp_ms: i64) -> Result<QueryResult, String> {
        Err("unused".into())
    }

    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        err.contains("storage").then_some(crate::query::FAILURE_REASON_SERVER_ERROR)
    }
}

// F5: TestRulerErrorClassifier_IsOperatorControllable
#[test]
fn eval_failure_classifier_matches_upstream_case_table() {
    type Case<'a> = (&'a str, &'a str, bool, Option<&'a str>, Option<&'a str>);
    let cases: &[Case] = &[
        ("500", "rpc error: code = Code(500) desc = internal error", false, Some("operator"), Some("operator")),
        ("503", "rpc error: code = Code(503) desc = unavailable", false, Some("operator"), Some("operator")),
        ("429", "rpc error: code = Code(429) desc = rate limited", false, Some("operator"), Some("operator")),
        ("400", "rpc error: code = Code(400) desc = bad request", false, Some("user"), Some("user")),
        ("422", "rpc error: code = Code(422) desc = unprocessable", false, Some("user"), Some("user")),
        ("canceled", "context canceled", false, Some("user"), Some("user")),
        ("generic", "some generic error", false, Some("user"), Some("operator")),
        ("storage", "storage unavailable", false, Some("operator"), Some("operator")),
        ("bad data", "rpc error: code = FailedPrecondition desc = bad data", true, Some("user"), Some("user")),
        ("method not allowed", "rpc error: code = Unimplemented desc = nope", false, Some("operator"), Some("operator")),
        ("tsdb unavailable", "rpc error: code = FailedPrecondition desc = tsdb", false, Some("operator"), Some("operator")),
        ("internal", "rpc error: code = Internal desc = codes.Internal", false, Some("operator"), Some("operator")),
        ("429 flagged client", "rpc error: code = Code(429) desc = rate limited", true, Some("operator"), Some("operator")),
        ("dup alert", ERR_DUPLICATE_ALERT_LABEL_SET, false, Some("user"), Some("user")),
        ("dup recording", ERR_DUPLICATE_RECORDING_LABEL_SET, false, Some("user"), Some("user")),
    ];
    for (name, err, client_error, local, remote) in cases {
        assert_eq!(
            Some(classify_eval_failure(&LocalLike, err, *client_error)),
            *local,
            "local: {name}"
        );
        assert_eq!(
            Some(classify_eval_failure(&RemoteLike, err, *client_error)),
            *remote,
            "remote: {name}"
        );
    }
}

struct FailingQueryable(&'static str);

#[async_trait]
impl RuleQueryable for FailingQueryable {
    async fn instant_query(&self, _query: &str, _timestamp_ms: i64) -> Result<QueryResult, String> {
        Err(self.0.into())
    }
}

// F5, F10: the emitted failure counter, scraped from the tenant registry.
#[tokio::test]
async fn failure_counter_reason_follows_the_upstream_classifier() {
    for (error, reason, other) in [
        ("rpc error: code = Code(400) desc = bad", "user", "operator"),
        ("rpc error: code = Code(503) desc = down", "operator", "user"),
        ("rpc error: code = Code(429) desc = slow down", "operator", "user"),
        ("rpc error: code = FailedPrecondition desc = no details", "operator", "user"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let manager = manager_with(config_for(dir.path()), None, None, Arc::new(FailingQueryable(error)));
        manager.sync_full_rule_groups(&single_user(vec![group("g", "ns", vec![rule("r", "up")])]));
        let mut evaluated = manager.user_managers.read()["u"].groups[0].snapshot();
        let key = evaluated.key();
        evaluated
            .eval(&FailingQueryable(error), None, 10_000, Duration::from_secs(60), Duration::from_secs(60), "http://r")
            .await;
        let families = tenant_families(&manager, "u");
        let name = "prometheus_rule_evaluation_failures_total";
        assert_eq!(counter(&families, name, &key, Some(reason)), 1.0, "{error}");
        assert_eq!(counter(&families, name, &key, Some(other)), 0.0, "{error}");
    }
}

struct PushFailure {
    error: String,
    client: bool,
}

#[async_trait]
impl RulePusher for PushFailure {
    async fn push(&self, _write: RuleWrite) -> Result<RuleWriteResponse, String> {
        Err(self.error.clone())
    }

    async fn push_for_tenant(&self, _tenant: &str, _write: RuleWrite) -> Result<RuleWriteResponse, String> {
        Err(self.error.clone())
    }

    async fn push_classified(&self, _write: RuleWrite) -> Result<RuleWriteResponse, (String, bool)> {
        Err((self.error.clone(), self.client))
    }
}

#[tokio::test]
async fn push_failure_counter_uses_the_client_error_classification() {
    for (error, client, reason) in [
        ("rpc error: code = FailedPrecondition desc = bad data", true, "user"),
        ("rpc error: code = Unimplemented desc = not allowed", false, "operator"),
        ("rpc error: code = Code(500) desc = boom", false, "operator"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let manager = manager_with(config_for(dir.path()), None, None, Arc::new(UpQueryable));
        manager.sync_full_rule_groups(&single_user(vec![group("g", "ns", vec![rule("r", "up")])]));
        let mut evaluated = manager.user_managers.read()["u"].groups[0].snapshot();
        let key = evaluated.key();
        let pusher = PushFailure { error: error.into(), client };
        evaluated
            .eval(&UpQueryable, Some(&pusher), 10_000, Duration::from_secs(60), Duration::from_secs(60), "http://r")
            .await;
        let families = tenant_families(&manager, "u");
        let name = "prometheus_rule_evaluation_failures_total";
        assert_eq!(counter(&families, name, &key, Some(reason)), 1.0, "{error}");
    }
}

// F10
#[test]
fn new_group_materializes_every_zero_valued_series() {
    let dir = tempfile::tempdir().unwrap();
    let manager = manager_with(config_for(dir.path()), None, None, Arc::new(UpQueryable));
    let mut desc = group("g", "ns", vec![rule("r", "up"), rule("s", "up")]);
    desc.interval = GoDuration(10_000_000_000);
    manager.sync_full_rule_groups(&single_user(vec![desc]));
    let key = manager.user_managers.read()["u"].groups[0].key();
    let families = tenant_families(&manager, "u");

    for name in [
        "prometheus_rule_group_iterations_missed_total",
        "prometheus_rule_group_iterations_total",
        "prometheus_rule_evaluations_total",
    ] {
        assert_eq!(counter(&families, name, &key, None), 0.0, "{name}");
    }
    for reason in ["user", "operator"] {
        assert_eq!(
            counter(&families, "prometheus_rule_evaluation_failures_total", &key, Some(reason)),
            0.0
        );
    }
    for name in [
        "prometheus_rule_group_last_evaluation_timestamp_seconds",
        "prometheus_rule_group_last_duration_seconds",
        "prometheus_rule_group_last_rule_duration_sum_seconds",
        "prometheus_rule_group_last_evaluation_samples",
    ] {
        assert_eq!(gauge(&families, name, &key), 0.0, "{name}");
    }
    assert_eq!(gauge(&families, "prometheus_rule_group_rules", &key), 2.0);
    assert_eq!(gauge(&families, "prometheus_rule_group_interval_seconds", &key), 10.0);
    assert!(child(&families, "prometheus_rule_group_last_restore_duration_seconds", &key, None).is_none());

    manager.sync_full_rule_groups(&single_user(vec![group(
        "g",
        "ns",
        vec![rule("r", "up"), rule("s", "up"), rule("t", "up")],
    )]));
    let families = tenant_families(&manager, "u");
    assert_eq!(gauge(&families, "prometheus_rule_group_rules", &key), 3.0);
    assert_eq!(counter(&families, "prometheus_rule_evaluations_total", &key, None), 0.0);
}

// F15
#[test]
fn retired_generation_cannot_recreate_or_delete_metric_children() {
    let dir = tempfile::tempdir().unwrap();
    let manager = manager_with(config_for(dir.path()), None, None, Arc::new(UpQueryable));
    manager.sync_full_rule_groups(&single_user(vec![group("g", "ns", vec![rule("r", "up")])]));
    let (key, old) = {
        let managers = manager.user_managers.read();
        let g = &managers["u"].groups[0];
        (g.key(), g.metrics.clone().unwrap())
    };

    manager.sync_full_rule_groups(&single_user(vec![group("other", "ns", vec![rule("o", "up")])]));
    let families = tenant_families(&manager, "u");
    assert!(child(&families, "prometheus_rule_evaluations_total", &key, None).is_none());

    old.eval_total.inc();
    old.iterations_scheduled.inc();
    old.group_rules.set(9.0);
    old.set_restore_duration(2.0);
    let families = tenant_families(&manager, "u");
    for name in [
        "prometheus_rule_evaluations_total",
        "prometheus_rule_group_iterations_total",
        "prometheus_rule_group_rules",
        "prometheus_rule_group_last_restore_duration_seconds",
    ] {
        assert!(child(&families, name, &key, None).is_none(), "{name} was resurrected");
    }

    manager.sync_full_rule_groups(&single_user(vec![
        group("g", "ns", vec![rule("r", "up")]),
        group("other", "ns", vec![rule("o", "up")]),
    ]));
    old.eval_total.inc();
    old.group_rules.set(9.0);
    old.set_restore_duration(2.0);
    let families = tenant_families(&manager, "u");
    assert_eq!(counter(&families, "prometheus_rule_evaluations_total", &key, None), 0.0);
    assert_eq!(gauge(&families, "prometheus_rule_group_rules", &key), 1.0);
    assert!(child(&families, "prometheus_rule_group_last_restore_duration_seconds", &key, None).is_none());
}

struct GatedPusher {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    first: AtomicBool,
    writes: Mutex<Vec<RuleWrite>>,
}

#[async_trait]
impl RulePusher for GatedPusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        self.push_for_tenant("", write).await
    }

    async fn push_for_tenant(&self, _tenant: &str, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        if self.first.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.writes.lock().push(write);
        Ok(RuleWriteResponse::default())
    }
}

async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// F11
#[tokio::test]
async fn removal_during_in_flight_push_marks_the_final_series_stale() {
    let dir = tempfile::tempdir().unwrap();
    let pusher = Arc::new(GatedPusher {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        first: AtomicBool::new(true),
        writes: Mutex::new(Vec::new()),
    });
    let manager = manager_with(
        config_for(dir.path()),
        None,
        Some(Arc::clone(&pusher) as Arc<dyn RulePusher>),
        Arc::new(UpQueryable),
    );
    let mut desc = group("g", "ns", vec![rule("r", "up")]);
    desc.interval = GoDuration(1_000_000_000);
    let mut other = group("other", "ns", vec![rule("o", "up")]);
    other.interval = GoDuration(3_600_000_000_000);
    manager.sync_full_rule_groups(&single_user(vec![desc, other.clone()]));

    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), None);
    scheduler.notify_sync();
    tokio::time::timeout(Duration::from_secs(20), pusher.entered.notified())
        .await
        .expect("the first evaluation never reached the push");

    manager.sync_full_rule_groups(&single_user(vec![other]));
    let pending = manager.user_managers.read()["u"].pending_stale.clone();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].awaiting_final);
    assert!(pending[0].series.is_empty(), "the snapshot predates the in-flight push");

    pusher.release.notify_one();
    wait_for("the retiring generation to report its series", || {
        manager.user_managers.read()["u"]
            .pending_stale
            .iter()
            .all(|p| !p.awaiting_final)
    })
    .await;
    let pending = manager.user_managers.read()["u"].pending_stale.clone();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].series.len(), 1);
    let series = &pending[0].series[0];
    assert_eq!(series.get("__name__"), "r");
    assert_eq!(series.get("job"), "a");
    assert!(pending[0].due_ms >= pending[0].stopped_ms + 2_000);

    flush_due_stale_series(&manager, i64::MAX / 2).await;
    let writes = pusher.writes.lock();
    let stale = writes
        .iter()
        .flat_map(|w| w.samples.iter())
        .filter(|s| is_stale_nan(s.value) && s.labels.get("__name__") == "r")
        .count();
    assert_eq!(stale, 1);
    scheduler.stop();
}

fn reload_values(registry: &prometheus::Registry) -> HashMap<String, f64> {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == "cortex_ruler_config_last_reload_successful")
        .flat_map(|family| family.get_metric().to_vec())
        .map(|metric| {
            (
                label(&metric, "user").unwrap_or_default().to_string(),
                metric.get_gauge().get_value(),
            )
        })
        .collect()
}

#[derive(Default, Clone)]
struct EventLog(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={:?} ", field.name(), value));
    }
}

impl tracing::Subscriber for EventLog {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().push(format!("{} {}", event.metadata().level(), fields.0));
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

// F12, F18
#[test]
fn failed_reload_keeps_old_rules_and_a_retry_applies_the_update() {
    let dir = tempfile::tempdir().unwrap();
    let registry = prometheus::Registry::new();
    let manager = manager_with(config_for(dir.path()), Some(&registry), None, Arc::new(UpQueryable));
    let log = EventLog::default();
    let _guard = tracing::subscriber::set_default(log.clone());

    manager.sync_full_rule_groups(&single_user(vec![group("g", "a", vec![rule("r", "up")])]));
    assert_eq!(reload_values(&registry).get("u"), Some(&1.0));
    assert_eq!(manager.get_rules("u")[0].rules[0].query().to_string(), "up");

    let bad_namespace = "b".repeat(300);
    manager.sync_full_rule_groups(&single_user(vec![
        group("g", "a", vec![rule("r", "up + 1")]),
        group("bad", &bad_namespace, vec![rule("r", "up")]),
    ]));
    assert_eq!(reload_values(&registry).get("u"), Some(&0.0));
    let rules = manager.get_rules("u");
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].rules[0].query().to_string(), "up", "the old rules keep running");
    let events = log.0.lock().clone();
    assert!(
        events.iter().any(|e| e.starts_with("ERROR") && e.contains("user=") && e.contains("unable to map rule files")),
        "{events:?}"
    );

    manager.sync_full_rule_groups(&single_user(vec![group("g", "a", vec![rule("r", "up + 1")])]));
    assert_eq!(reload_values(&registry).get("u"), Some(&1.0));
    let rules = manager.get_rules("u");
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].rules[0].query().to_string(), "up + 1");
}

// F16
#[test]
fn collector_exports_every_tenant_with_identical_group_keys() {
    let registry = prometheus::Registry::new();
    let metrics = ManagerMetrics::new(Some(&registry));
    let mut tenant_registries = Vec::new();
    for (i, user) in ["u1", "u2", "u3", "u4"].iter().enumerate() {
        let tenant = Arc::new(prometheus::Registry::new());
        let gm = GroupMetrics::new(Some(&tenant));
        let value = (i + 1) as f64;
        gm.group_rules.with_label_values(&["f;g"]).set(value);
        gm.eval_total.with_label_values(&["f;g"]).inc_by(value * 10.0);
        gm.iterations_missed.with_label_values(&["f;g"]).inc_by(value * 100.0);
        metrics.add_user_registry(user, Arc::clone(&tenant));
        tenant_registries.push((tenant, gm));
    }

    let scrape = |registry: &prometheus::Registry| -> HashMap<String, HashMap<String, f64>> {
        let mut out: HashMap<String, HashMap<String, f64>> = HashMap::new();
        for family in registry.gather() {
            for metric in family.get_metric() {
                let value = match family.get_name() {
                    "cortex_prometheus_rule_group_rules" => metric.get_gauge().get_value(),
                    "cortex_prometheus_rule_evaluations_total"
                    | "cortex_prometheus_rule_group_iterations_missed_total" => {
                        metric.get_counter().get_value()
                    }
                    _ => continue,
                };
                assert_eq!(label(metric, "rule_group"), Some("f;g"));
                out.entry(family.get_name().to_string())
                    .or_default()
                    .insert(label(metric, "user").unwrap().to_string(), value);
            }
        }
        out
    };

    let all = scrape(&registry);
    let expected = |factor: f64, users: &[(&str, f64)]| -> HashMap<String, f64> {
        users.iter().map(|(u, i)| (u.to_string(), i * factor)).collect()
    };
    let users = [("u1", 1.0), ("u2", 2.0), ("u3", 3.0), ("u4", 4.0)];
    assert_eq!(all["cortex_prometheus_rule_group_rules"], expected(1.0, &users));
    assert_eq!(all["cortex_prometheus_rule_evaluations_total"], expected(10.0, &users));
    assert_eq!(all["cortex_prometheus_rule_group_iterations_missed_total"], expected(100.0, &users));

    metrics.remove_user_registry("u2");
    let remaining = [("u1", 1.0), ("u3", 3.0), ("u4", 4.0)];
    let after = scrape(&registry);
    assert_eq!(after["cortex_prometheus_rule_group_rules"], expected(1.0, &remaining));
    assert_eq!(after["cortex_prometheus_rule_evaluations_total"], expected(10.0, &remaining));
    assert_eq!(after["cortex_prometheus_rule_group_iterations_missed_total"], expected(100.0, &remaining));
}

struct SlowFirstQueryable {
    slow: AtomicBool,
}

#[async_trait]
impl RuleQueryable for SlowFirstQueryable {
    async fn instant_query(&self, _query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        if self.slow.swap(false, Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(2_600)).await;
        }
        Ok(QueryResult {
            samples: vec![RuleSample::float(labels(&[("job", "a")]), 1.0, timestamp_ms)],
            ..Default::default()
        })
    }
}

// F17
#[tokio::test]
async fn scheduler_counts_missed_slots_without_test_help() {
    let dir = tempfile::tempdir().unwrap();
    let registry = prometheus::Registry::new();
    let manager = manager_with(
        config_for(dir.path()),
        Some(&registry),
        None,
        Arc::new(SlowFirstQueryable { slow: AtomicBool::new(true) }),
    );
    let mut desc = group("g", "ns", vec![rule("r", "up")]);
    desc.interval = GoDuration(1_000_000_000);
    manager.sync_full_rule_groups(&single_user(vec![desc]));
    let key = manager.user_managers.read()["u"].groups[0].key();

    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), None);
    scheduler.notify_sync();
    let read = |name: &str| -> f64 {
        tenant_families(&manager, "u")
            .get(name)
            .and_then(|f| f.get_metric().iter().find(|m| label(m, "rule_group") == Some(key.as_str())))
            .map(|m| m.get_counter().get_value())
            .unwrap_or(0.0)
    };
    wait_for("a missed slot", || {
        read("prometheus_rule_group_iterations_missed_total") >= 1.0
            && read("prometheus_rule_evaluations_total") >= 2.0
    })
    .await;
    scheduler.stop();

    let evaluated = read("prometheus_rule_evaluations_total");
    let missed = read("prometheus_rule_group_iterations_missed_total");
    let scheduled = read("prometheus_rule_group_iterations_total");
    assert!(missed >= 1.0);
    assert!(scheduled >= missed + evaluated, "scheduled {scheduled} missed {missed} evaluated {evaluated}");
}

struct WireRecorder {
    seen: Arc<Mutex<Vec<HttpRequest>>>,
}

impl HttpRoundTripper for WireRecorder {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.seen.lock().push(request);
        Ok(HttpResponse {
            status: 200,
            headers: [("Content-Type".to_string(), "application/json".to_string())].into(),
            body: br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec(),
        })
    }
}

fn header<'a>(request: &'a HttpRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

struct ConsistencyLimits(Duration);

impl RulesLimits for ConsistencyLimits {
    fn ruler_evaluation_consistency_max_delay(&self, _user: &str) -> Duration {
        self.0
    }
}

// F19, F20: a scheduled group through the production tenant and consistency adapters into the
// remote querier, observed on the wire with literal header names.
#[tokio::test]
async fn scheduled_evaluation_sends_consistency_headers_for_the_tenant_on_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let querier = Arc::new(RemoteQuerier::new(
        WireRecorder { seen: Arc::clone(&seen) },
        Duration::from_secs(5),
        0.0,
        FORMAT_JSON,
        "http://frontend",
    ));
    let mut cfg = config_for(dir.path());
    cfg.tenant_federation.enabled = true;
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(ConsistencyLimits(Duration::from_secs(7))),
        Arc::new(RemoteRuleQueryable { querier }),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let mut desc = group(
        "g",
        "ns",
        vec![
            rule("rec_a", "up"),
            rule("rec_b", "rec_a + 1"),
            RuleDesc {
                alert: "HighA".into(),
                expr: "up == 0".into(),
                r#for: GoDuration(60_000_000_000),
                ..Default::default()
            },
        ],
    );
    desc.interval = GoDuration(1_000_000_000);
    desc.source_tenants = vec!["t2".into(), "t1".into()];
    manager.sync_full_rule_groups(&single_user(vec![desc]));

    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), None);
    scheduler.notify_sync();
    wait_for("two evaluations and the restore query", || {
        let requests = seen.lock();
        requests.len() >= 7
            && requests.iter().any(|r| r.url.ends_with("/api/v1/read"))
    })
    .await;
    scheduler.stop();

    let requests = seen.lock().clone();
    let queries: Vec<&HttpRequest> = requests.iter().filter(|r| r.url.ends_with("/api/v1/query")).collect();
    let body = |r: &HttpRequest| String::from_utf8_lossy(&r.body).into_owned();
    for request in &queries {
        assert_eq!(header(request, "X-Scope-OrgID"), Some("t1|t2"));
    }
    let independent: Vec<_> = queries.iter().filter(|r| body(r).starts_with("query=up")).collect();
    let dependent: Vec<_> = queries.iter().filter(|r| body(r).starts_with("query=rec_a")).collect();
    assert!(!independent.is_empty() && !dependent.is_empty());
    for request in independent {
        assert_eq!(header(request, "X-Read-Consistency-Max-Delay"), Some("7s"));
        assert_eq!(header(request, "X-Read-Consistency"), None);
    }
    for request in dependent {
        assert_eq!(header(request, "X-Read-Consistency"), Some("strong"));
        assert_eq!(header(request, "X-Read-Consistency-Max-Delay"), None);
    }
    let reads: Vec<&HttpRequest> = requests.iter().filter(|r| r.url.ends_with("/api/v1/read")).collect();
    assert!(!reads.is_empty());
    for request in reads {
        assert_eq!(header(request, "X-Read-Consistency"), Some("strong"));
        assert_eq!(header(request, "X-Scope-OrgID"), Some("u"));
        let decoded = snap::raw::Decoder::new().decompress_vec(&request.body).unwrap();
        assert!(
            String::from_utf8_lossy(&decoded).contains("ALERTS_FOR_STATE"),
            "restore must select ALERTS_FOR_STATE"
        );
    }
}

// =========================================================================
// PR #97 Wiretap Wave 2 Ruler Regression Tests (Items 2, 3, 6, 7a, 7d)
// =========================================================================

#[test]
fn pr97_json_decoder_handles_native_histogram_vector_element_like_go() {
    use crate::query_utils::remote_querier_decoder::{JsonDecoder, QueryDecoder};

    let body = br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"hist_metric","job":"j"},"histogram":[1797333763.098,{"count":"10","sum":"25.5","buckets":[[3,"-0.001","0.001","2"],[0,"0.5","1","5"]]}]}]}}"#;
    let samples = JsonDecoder.decode(body).expect("JSON histogram vector must not fail");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].timestamp_ms, 1_797_333_763_098);
    assert_eq!(samples[0].value, 0.0);
    assert_eq!(samples[0].labels.get("__name__"), "hist_metric");
    assert_eq!(samples[0].labels.get("job"), "j");
}

#[tokio::test]
async fn pr97_config_api_accepts_unknown_yaml_fields_and_invalid_group_next_token_returns_empty() {
    use crate::api::API;
    use crate::ruler::{RuleSyncReason, Ruler};
    use crate::rulestore::{BucketRuleStore, LocalBucket};

    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn crate::rulestore::RuleStore> =
        Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(object_store::memory::InMemory::new()))));
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(UpQueryable),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    ruler.start();
    let api = API::new(Arc::clone(&ruler), store, limits);

    // Item 3: unknown YAML field in POST /prometheus/config/v1/rules/{ns} must return 202 Accepted.
    let yaml = r#"
name: grp_unk
unknown_extra_field: 123
rules:
  - record: wt.rec.utf8/日本語
    expr: '{"wt.src.utf8/日本語"}'
"#;
    let resp = api
        .create_rule_group("tenant-unk", "ns-unk", yaml, &axum::http::HeaderMap::new())
        .await;
    assert_eq!(resp.status(), axum::http::StatusCode::ACCEPTED);

    ruler
        .sync_rules(&[], RuleSyncReason::Initial, true)
        .await
        .unwrap();

    // Item 7d: GET /prometheus/api/v1/rules canonicalizes UTF-8 recording rule query via PromQL AST.
    let list_resp = api
        .prometheus_rules("tenant-unk", &crate::api::QueryParams::default())
        .await;
    assert_eq!(list_resp.status(), axum::http::StatusCode::OK);
    let list_bytes = axum::body::to_bytes(list_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let list_json: serde_json::Value = serde_json::from_slice(&list_bytes).unwrap();
    let query_str = list_json["data"]["groups"][0]["rules"][0]["query"]
        .as_str()
        .unwrap();
    assert_eq!(query_str, r#"{__name__="wt.src.utf8/日本語"}"#);

    // Item 6: invalid group_next_token must return empty {"groups":[]} instead of restarting from page 1.
    let q = crate::api::query_map(Some("group_limit=1&group_next_token=invalid_token"));
    let page_resp = api.prometheus_rules("tenant-unk", &q).await;
    assert_eq!(page_resp.status(), axum::http::StatusCode::OK);
    let page_bytes = axum::body::to_bytes(page_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let page_json: serde_json::Value = serde_json::from_slice(&page_bytes).unwrap();
    assert_eq!(page_json["data"]["groups"], serde_json::json!([]));
    assert!(page_json["data"].get("groupNextToken").is_none());
}

#[tokio::test]
async fn pr97_ruler_ring_lifecycler_and_notifier_sd_metrics_registered() {
    use crate::config::RingConfig as RulerRingConfig;
    use crate::notifier::{AlertmanagerClientConfig, AlertmanagerNotifier, NotifierOptions, SharedNotifier};
    use crate::ring::RulerRing;
    use crate::ruler::{RuleSyncReason, Ruler};
    use crate::rulestore::{BucketRuleStore, LocalBucket};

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
    let store: Arc<dyn crate::rulestore::RuleStore> =
        Arc::new(BucketRuleStore::new(LocalBucket::new(Arc::new(object_store::memory::InMemory::new()))));
    let cfg = Config {
        rule_path: dir.path().join("mapped").to_string_lossy().into_owned(),
        ..Default::default()
    };
    let limits = Arc::new(TestLimits::default());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(UpQueryable),
        None,
        Arc::new(NoopRuleQueryStats),
        Some(&reg),
    ));
    let notifier = Arc::new(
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
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    ruler.set_notifier(Some(Arc::new(SharedNotifier(Arc::clone(&notifier)))));
    ruler.start();
    let api = crate::api::API::new(Arc::clone(&ruler), store, limits);
    let resp = api
        .create_rule_group(
            "tenant-m",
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

    let names: std::collections::HashSet<String> = reg
        .gather()
        .into_iter()
        .map(|mf| mf.get_name().to_string())
        .collect();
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
    let _ = mimir_common::services::stop_and_await_terminated(ctx.clone(), ring_svc.as_ref()).await;
    let _ = mimir_common::services::stop_and_await_terminated(ctx, lc_svc.as_ref()).await;
}
