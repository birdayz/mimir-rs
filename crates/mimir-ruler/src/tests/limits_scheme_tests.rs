//! Name-validation scheme resolution through the production `ConfigLimits` adapter and the
//! config API (Go `Overrides.NameValidationScheme`: tenant, then the configured default, then
//! Legacy).

use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use mimir_config::{LimitsConfig, NameValidationScheme};
use mimir_tsdb::labels::ValidationScheme;

use crate::api::{handle_request, API};
use crate::config::Config;
use crate::manager::{ConfigLimits, DefaultMultiTenantManager, RulesLimits};
use crate::query::NoopRuleQueryStats;
use crate::ruler::Ruler;
use crate::test_support::{MemoryRuleStore, ScriptedQueryable};

const UTF8_ONLY_GROUP: &str = "name: g
rules:
- record: wt.rec.utf8/日本語
  expr: '{\"wt.src.utf8/日本語\"}'
";

fn limits(
    default_scheme: NameValidationScheme,
    tenant_scheme: Option<NameValidationScheme>,
) -> Arc<ConfigLimits> {
    let mut limits = ConfigLimits::default();
    limits.defaults.name_validation_scheme = default_scheme;
    if let Some(scheme) = tenant_scheme {
        // A runtime override that touches another limit and leaves the scheme at its own value.
        limits.tenants.insert(
            "user1".to_string(),
            LimitsConfig {
                ruler_max_rule_evaluation_results: 7,
                name_validation_scheme: scheme,
                ..LimitsConfig::default()
            },
        );
    }
    Arc::new(limits)
}

fn api(limits: Arc<ConfigLimits>) -> Arc<API> {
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

async fn post_utf8_group(api: Arc<API>) -> (StatusCode, String) {
    let mut headers = HeaderMap::new();
    headers.insert("X-Scope-OrgID", HeaderValue::from_static("user1"));
    let response = handle_request(
        api,
        &Method::POST,
        "/prometheus/config/v1/rules/namespace",
        &headers,
        UTF8_ONLY_GROUP,
    )
    .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[test]
fn unset_tenant_scheme_inherits_the_global_scheme_before_legacy() {
    use NameValidationScheme::{Legacy, Unset, Utf8};
    let scheme = |default, tenant| limits(default, tenant).name_validation_scheme("user1");
    assert_eq!(scheme(Utf8, Some(Unset)), ValidationScheme::Utf8);
    assert_eq!(scheme(Legacy, Some(Unset)), ValidationScheme::Legacy);
    assert_eq!(scheme(Unset, Some(Unset)), ValidationScheme::Legacy);
    assert_eq!(scheme(Utf8, Some(Legacy)), ValidationScheme::Legacy);
    assert_eq!(scheme(Legacy, Some(Utf8)), ValidationScheme::Utf8);
    assert_eq!(scheme(Utf8, None), ValidationScheme::Utf8);
    assert_eq!(scheme(Unset, None), ValidationScheme::Legacy);
    // Other tenants keep following the default.
    assert_eq!(
        limits(Utf8, Some(Legacy)).name_validation_scheme("user2"),
        ValidationScheme::Utf8
    );
}

#[tokio::test]
async fn api_accepts_utf8_names_when_global_utf8_and_tenant_override_leaves_scheme_unset() {
    use NameValidationScheme::{Legacy, Unset, Utf8};
    let (status, body) = post_utf8_group(api(limits(Utf8, Some(Unset)))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = post_utf8_group(api(limits(Legacy, Some(Utf8)))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test]
async fn api_rejects_utf8_names_for_legacy_resolution() {
    use NameValidationScheme::{Legacy, Unset, Utf8};
    for (default, tenant) in [
        (Unset, Some(Unset)),
        (Legacy, Some(Unset)),
        (Utf8, Some(Legacy)),
        (Legacy, None),
    ] {
        let (status, body) = post_utf8_group(api(limits(default, tenant))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{default:?}/{tenant:?}: {body}");
        assert!(body.contains("invalid recording rule name"), "{body}");
    }
}
