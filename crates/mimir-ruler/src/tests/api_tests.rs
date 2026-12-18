//! Ported from github.com/grafana/mimir/pkg/ruler/api_test.go.

use std::collections::HashMap;
use std::sync::Arc;

use crate::api::{handle_request, API};
use crate::config::Config;
use crate::manager::ConfigLimits;
use crate::manager::DefaultMultiTenantManager;
use crate::query::NoopRuleQueryStats;
use crate::ruler::Ruler;
use crate::test_support::{MemoryRuleStore, ScriptedQueryable, TestLimits};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};

fn test_api(store: Arc<MemoryRuleStore>, limits: Arc<TestLimits>) -> Arc<API> {
    test_api_with_queryable(store, limits, Arc::new(ScriptedQueryable::new(Vec::new())))
}

fn test_api_with_queryable(
    store: Arc<MemoryRuleStore>,
    limits: Arc<TestLimits>,
    queryable: Arc<ScriptedQueryable>,
) -> Arc<API> {
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-test-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        queryable,
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    Arc::new(API::new(ruler, store, limits))
}

fn headers(user: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Scope-OrgID",
        HeaderValue::from_str(user).unwrap_or_else(|_| HeaderValue::from_static("")),
    );
    headers
}

async fn request(
    api: Arc<API>,
    method: Method,
    path: &str,
    user: &str,
    body: &str,
) -> (StatusCode, String) {
    let response = handle_request(api, &method, path, &headers(user), body).await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

fn chr_status_success() -> &'static str {
    "\"status\":\"success\""
}

fn rule(record: &str, alert: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: record.into(),
        alert: alert.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

#[test]
fn api_create_rule_group_with_valid_payload_returns_202() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = test_api(store, Arc::new(TestLimits::new()));
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: group1
interval: 15s
rules:
- record: up_rule
  expr: up
",
    ));
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(body.contains(chr_status_success()));
}

#[test]
fn api_create_rule_group_with_empty_payload_returns_400() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = test_api(store, Arc::new(TestLimits::new()));
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("rule group name must not be empty"));
}

#[test]
fn api_create_rule_group_with_no_rules_returns_400() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = test_api(store, Arc::new(TestLimits::new()));
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: rg_name
interval: 15s
",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("has no rules"));
}

#[test]
fn api_federated_rules_rejected_when_disabled() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = test_api(store, Arc::new(TestLimits::new()));
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        "name: test
source_tenants: [t1, t2]
rules:
- record: up_rule
  expr: up{}
",
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("rules federation is disabled"));
}

#[test]
fn api_rejects_invalid_tenant_id() {
    let store = Arc::new(MemoryRuleStore::new());
    let api = test_api(store, Arc::new(TestLimits::new()));
    let response = futures::executor::block_on(handle_request(
        api,
        &Method::GET,
        "/prometheus/api/v1/rules",
        &HeaderMap::new(),
        "",
    ));
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn api_get_rule_group_returns_yaml() {
    let mut groups = HashMap::new();
    let mut group = RuleGroupDesc {
        name: "group1".into(),
        namespace: "namespace1".into(),
        user: "user1".into(),
        rules: vec![rule("UP_RULE", "", "up")],
        ..Default::default()
    };
    group.interval.0 = 60_000_000_000;
    groups.insert("user1".into(), vec![group]);
    let store = Arc::new(MemoryRuleStore::with_groups(groups));
    let api = test_api(store, Arc::new(TestLimits::new()));
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::GET,
        "/prometheus/config/v1/rules/namespace1/group1",
        "user1",
        "",
    ));
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("name: group1"));
    assert!(body.contains("record: UP_RULE"));
}

#[test]
fn api_rules_per_group_limit() {
    let store = Arc::new(MemoryRuleStore::new());
    let mut limits = TestLimits::new();
    limits.defaults.max_rules = 1;
    let api = test_api(store, Arc::new(limits));
    let payload = "name: test
interval: 15s
rules:
- record: up_rule
  expr: up{}
- alert: up_alert
  expr: up{} > 1
";
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/ns",
        "user1",
        payload,
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("per-user rules per rule group limit"));
}

#[test]
fn api_gcs_rate_limit_error_returns_429() {
    let store = Arc::new(MemoryRuleStore::new());
    *store.fail_set_rule_group.lock() = Some(
        "429: The object /rules/user1/test-namespace/test-group exceeded the rate limit for object mutation operations"
            .into(),
    );
    let api = test_api(store, Arc::new(TestLimits::new()));
    let payload = "name: test-group
rules:
- record: up_rule
  expr: up
";
    let (status, body) = futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/test-namespace",
        "user1",
        payload,
    ));
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert!(body.contains("per-rule group rate limit exceeded"));
}

fn legacy_test_api() -> Arc<API> {
    let mut limits = ConfigLimits::default();
    limits.defaults.name_validation_scheme = mimir_config::NameValidationScheme::Legacy;
    let limits = Arc::new(limits);
    let store = Arc::new(MemoryRuleStore::new());
    let cfg = Config {
        rule_path: std::env::temp_dir()
            .join(format!("ruler-test-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        limits.clone(),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(cfg, manager, store.clone(), limits.clone()));
    Arc::new(API::new(ruler, store, limits))
}

fn post_rules(api: Arc<API>, payload: &str) -> (StatusCode, String) {
    futures::executor::block_on(request(
        api,
        Method::POST,
        "/prometheus/config/v1/rules/namespace",
        "user1",
        payload,
    ))
}

fn default_post_rules(payload: &str) -> (StatusCode, String) {
    post_rules(
        test_api(
            Arc::new(MemoryRuleStore::new()),
            Arc::new(TestLimits::new()),
        ),
        payload,
    )
}

// Mimir's default `-validation.name-validation-scheme` is legacy: names that are only valid
// UTF-8 must be rejected, otherwise a mixed Go + Rust ruler ring loads groups Go cannot evaluate.
#[test]
fn api_rejects_non_legacy_recording_rule_and_label_names_by_default() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- record: 1bad name
  expr: vector(1)
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("invalid recording rule name: 1bad name"),
        "{body}"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- record: a
  expr: vector(1)
  labels:
    bad label: x
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("invalid label name: bad label"), "{body}");
}

// dskit middleware.AuthenticateUser answers a missing org id with `401 no org id` before any
// ruler handler runs.
#[test]
fn api_validation_errors_include_rulefmt_positions() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- expr: up
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        "0:0: 0:0: group \"g\", rule 0, \"\": one of 'record' or 'alert' must be set\n"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        "0:0: group \"g\", rule 0, \"A\": field 'expr' must be set in rule\n"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- record: r
  expr: 'sum('
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.starts_with("4:9: group \"g\", rule 0, \"r\": could not parse expression: "),
        "{body}"
    );

    // Label/template validation errors carry no yaml.Node in rulefmt, so they
    // must not gain a position prefix.
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  labels:
    bad-label: x
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        "group \"g\", rule 0, \"A\": invalid label name: bad-label\n"
    );
}

#[test]
fn missing_org_id_is_rejected_with_401_text() {
    use crate::api::missing_org_id_response;
    let response = missing_org_id_response(&HeaderMap::new()).expect("missing header is rejected");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers().get("Content-Type").unwrap(),
        "text/plain; charset=utf-8"
    );
    let body = futures::executor::block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
        .unwrap();
    assert_eq!(&body[..], b"no org id\n");

    let mut empty = HeaderMap::new();
    empty.insert("X-Scope-OrgID", HeaderValue::from_static(""));
    assert!(missing_org_id_response(&empty).is_some());
    assert!(missing_org_id_response(&headers("tenant")).is_none());
}

#[test]
fn api_create_rule_group_rejects_invalid_annotation_template() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  annotations:
    summary: '{{ $labels.instance '
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("group \"g\", rule 0, \"A\": annotation \"summary\": error parsing template __alert_A: template: __alert_A:1:"),
        "{body}"
    );
}

#[test]
fn api_create_rule_group_rejects_invalid_label_template() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  labels:
    sev: '{{ nope . }}'
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("group \"g\", rule 0, \"A\": label \"sev\": error parsing template __alert_A: template: __alert_A:1: function \"nope\" not defined"),
        "{body}"
    );
}

#[test]
fn api_create_rule_group_accepts_valid_alert_templates() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  labels:
    sev: '{{ $labels.severity }}'
  annotations:
    summary: 'instance {{ $labels.instance }} value {{ $value | humanize }}'
",
    );
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[test]
fn api_create_rule_group_rejects_invalid_annotation_name_with_legacy_scheme() {
    let (status, body) = post_rules(
        legacy_test_api(),
        "name: g
rules:
- alert: A
  expr: up
  annotations:
    run-book: x
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("group \"g\", rule 0, \"A\": invalid annotation name: run-book"),
        "{body}"
    );
}

#[test]
fn api_create_rule_group_rejects_braces_in_recording_rule_name() {
    let payload = "name: g
rules:
- record: 'foo{bar=\"baz\"}'
  expr: up
";
    let (status, body) = default_post_rules(payload);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("braces present in the recording rule name; should it be in expr?:"),
        "{body}"
    );
    let (status, body) = post_rules(legacy_test_api(), payload);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("braces present in the recording rule name; should it be in expr?:"),
        "{body}"
    );
}

#[test]
fn api_create_rule_group_does_not_parse_templates_of_recording_rules() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- record: r
  expr: up
  labels:
    foo: '{{ $labels.instance '
",
    );
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[test]
fn api_create_rule_group_validates_rule_metadata() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  metadata:
    type: counter
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("group \"g\", rule 0, \"A\": invalid field 'metadata' in alerting rule"),
        "{body}"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- record: r
  expr: up
  metadata:
    type: bogus
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains(
            "group \"g\", rule 0, \"r\": invalid metric type \"bogus\" in recording rule"
        ),
        "{body}"
    );

    for metadata in [
        "type: counter",
        "type: gaugehistogram\n    help: some help\n    unit: seconds",
        "{}",
    ] {
        let (status, body) = default_post_rules(&format!(
            "name: g
rules:
- record: r
  expr: up
  metadata:
    {metadata}
"
        ));
        assert_eq!(status, StatusCode::ACCEPTED, "{metadata}: {body}");
    }
}

#[test]
fn api_create_rule_group_validates_template_pipelines_and_named_templates() {
    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  annotations:
    summary: '{{ $value | 1 }}'
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("non executable command in pipeline stage 2"),
        "{body}"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  labels:
    sev: '{{ $value | \"x\" }}'
",
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("non executable command in pipeline stage 2"),
        "{body}"
    );

    let (status, body) = default_post_rules(
        "name: g
rules:
- alert: A
  expr: up
  annotations:
    summary: '{{define \"msg\"}}firing{{end}}{{template \"msg\" .}}'
",
    );
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let nested = "{{if 1}}".repeat(20_000);
    let (status, body) = default_post_rules(&format!(
        "name: g
rules:
- alert: A
  expr: up
  annotations:
    summary: '{nested}'
"
    ));
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("exceeded maximum template depth"), "{body}");
}
