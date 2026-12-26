//! HTTP API for ruler configuration and Prometheus-compatible discovery.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/api.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode};
use base64::Engine as _;
use mimir_config::format_model_duration;
use mimir_proto::rulespb::FormattedRuleGroup;
use serde::Serialize;
use serde_json::Value;

use crate::manager::{RuleGroupsByUser, RulesLimits};
use crate::mapper::path_unescape;
use crate::model::{format_rule_group, parse_rule_group, RuleGroupDescExt, RuleGroupListExt};
use crate::ruler::Ruler;
use crate::rulestore::{Options, RuleStoreError};

pub const STATUS_CLIENT_CLOSED_REQUEST: u16 = 499;
pub const ERR_NO_VALID_ORG_ID: &str = "no valid org id found";
pub const ERR_NO_ORG_ID: &str = "no org id";
pub const ERR_TENANT_RULE_EVALUATION_DISABLED: &str = "all rule evaluation is disabled for user";
pub const ERR_RULES_EVALUATION_DISABLED: &str = "rules evaluation is disabled for user";
pub const ERR_ALERTING_RULES_EVALUATION_DISABLED: &str =
    "alerting rules evaluation is disabled for user";

#[derive(Clone, Debug, Serialize)]
pub struct APIResponse {
    pub status: String,
    pub data: Value,
    #[serde(rename = "errorType")]
    pub error_type: String,
    pub error: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct AlertDiscovery {
    pub alerts: Vec<Alert>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Alert {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub state: String,
    #[serde(rename = "activeAt", skip_serializing_if = "Option::is_none")]
    pub active_at: Option<String>,
    #[serde(rename = "keepFiringSince", skip_serializing_if = "Option::is_none")]
    pub keep_firing_since: Option<String>,
    pub value: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RuleDiscovery {
    pub groups: Vec<RuleGroup>,
    #[serde(rename = "groupNextToken", skip_serializing_if = "String::is_empty")]
    pub next_token: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct RuleGroup {
    pub name: String,
    pub file: String,
    pub rules: Vec<Value>,
    pub interval: f64,
    #[serde(rename = "lastEvaluation")]
    pub last_evaluation: String,
    #[serde(rename = "evaluationTime")]
    pub evaluation_time: f64,
    #[serde(rename = "sourceTenants")]
    pub source_tenants: Vec<String>,
}

pub struct API {
    pub ruler: Arc<Ruler>,
    pub store: Arc<dyn crate::rulestore::RuleStore>,
    pub limits: Arc<dyn RulesLimits>,
}

impl API {
    pub fn new(
        ruler: Arc<Ruler>,
        store: Arc<dyn crate::rulestore::RuleStore>,
        limits: Arc<dyn RulesLimits>,
    ) -> Self {
        Self {
            ruler,
            store,
            limits,
        }
    }

    pub async fn list_rules(
        &self,
        user: &str,
        namespace: &str,
        _headers: &HeaderMap,
    ) -> Response<Body> {
        let groups = match self
            .store
            .list_rule_groups_for_user_and_namespace(
                user,
                namespace,
                Options {
                    disable_cache: true,
                },
            )
            .await
        {
            Ok(groups) => groups,
            Err(error) => return http_error(StatusCode::BAD_REQUEST, &error.to_string()),
        };
        if groups.is_empty() {
            return yaml_response(
                "{}
",
                HeaderMap::new(),
            );
        }
        let mut map = RuleGroupsByUser::new();
        map.insert(user.to_string(), groups);
        if let Err(error) = self
            .store
            .load_rule_groups(&mut map, Options::default())
            .await
        {
            return http_error(StatusCode::BAD_REQUEST, &error.to_string());
        }
        let groups = map.remove(user).unwrap_or_default();
        let mut protected: Vec<String> = groups
            .iter()
            .filter(|g| {
                self.limits
                    .ruler_protected_namespaces(user)
                    .iter()
                    .any(|ns| ns == &g.namespace)
            })
            .map(|g| g.namespace.clone())
            .collect();
        protected.sort();
        protected.dedup();
        let mut headers = HeaderMap::new();
        if !protected.is_empty() {
            if let Ok(value) = HeaderValue::from_str(&protected.join(",")) {
                headers.insert("X-Mimir-Ruler-Protected-Namespaces", value);
            }
        }
        yaml_response(&groups.to_vec().to_yaml_by_namespace(), headers)
    }
}

impl API {
    pub async fn get_rule_group(&self, user: &str, namespace: &str, group: &str) -> Response<Body> {
        match self
            .store
            .get_rule_group(user, namespace, group, Options::default())
            .await
        {
            Ok(group) => {
                let formatted = FormattedRuleGroup::from_proto(&group);
                let mut headers = HeaderMap::new();
                if self
                    .limits
                    .ruler_protected_namespaces(user)
                    .iter()
                    .any(|ns| ns == namespace)
                {
                    if let Ok(value) = HeaderValue::from_str(namespace) {
                        headers.insert("X-Mimir-Ruler-Protected-Namespaces", value);
                    }
                }
                yaml_response(&format_rule_group(&formatted), headers)
            }
            Err(RuleStoreError::GroupNotFound) => http_error(
                StatusCode::NOT_FOUND,
                &RuleStoreError::GroupNotFound.to_string(),
            ),
            Err(error) => http_error(StatusCode::BAD_REQUEST, &error.to_string()),
        }
    }

    pub async fn create_rule_group(
        &self,
        user: &str,
        namespace: &str,
        payload: &str,
        headers: &HeaderMap,
    ) -> Response<Body> {
        if self.is_protected(user, namespace) {
            if let Err(response) = allow_protection_override(headers, namespace) {
                return response;
            }
        }
        let parsed = match parse_rule_group(payload) {
            Ok(parsed) => parsed,
            Err(_) => return http_error(StatusCode::BAD_REQUEST, "unable to decode rule group"),
        };
        if let (Some(delay), Some(offset)) = (parsed.evaluation_delay, parsed.query_offset) {
            if delay != offset {
                return http_error(StatusCode::BAD_REQUEST, &format!(
                    "invalid rules configuration: rule group '{}' has both query_offset and (deprecated) evaluation_delay set, but to different values; please remove the deprecated evaluation_delay and use query_offset instead",
                    parsed.group.name
                ));
            }
        }
        let proto = mimir_proto::rulespb::to_proto(user, namespace, &parsed.group);
        let errors = proto.validation_errors_with_metadata_and_positions(
            self.ruler.cfg.tenant_federation.enabled,
            self.limits.name_validation_scheme(user),
            &parsed.rule_metadata,
            &parsed.rule_positions,
        );
        if !errors.is_empty() {
            return http_error(StatusCode::BAD_REQUEST, &errors.join(", "));
        }
        if let Err(error) = self.assert_max_rules(user, namespace, proto.rules.len() as i64) {
            return http_error(StatusCode::BAD_REQUEST, &error.to_string());
        }
        if let Err(error) = self.assert_min_interval(user, parsed.group.interval_nanos) {
            return http_error(StatusCode::BAD_REQUEST, &error.to_string());
        }
        if self
            .limits
            .ruler_max_rule_groups_per_tenant(user, namespace)
            > 0
        {
            let namespace_to_query = if self
                .limits
                .ruler_max_rule_groups_per_tenant_by_namespace_configured(user, namespace)
            {
                namespace
            } else {
                ""
            };
            let groups = match self
                .store
                .list_rule_groups_for_user_and_namespace(
                    user,
                    namespace_to_query,
                    Options {
                        disable_cache: true,
                    },
                )
                .await
            {
                Ok(groups) => groups,
                Err(error) => {
                    return http_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string())
                }
            };
            if let Err(error) = self.assert_max_groups(user, namespace, groups.len() as i64 + 1) {
                return http_error(StatusCode::BAD_REQUEST, &error.to_string());
            }
        }
        match self.store.set_rule_group(user, namespace, &proto).await {
            Ok(()) => {
                self.ruler.notify_sync_rules_async(user).await;
                accepted_response()
            }
            Err(error) if is_gcs_rate_limit_error(&error.to_string()) => json_error(
                StatusCode::TOO_MANY_REQUESTS,
                "server_error",
                "per-rule group rate limit exceeded",
            ),
            Err(error) => http_error(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
        }
    }

    pub async fn delete_namespace(
        &self,
        user: &str,
        namespace: &str,
        headers: &HeaderMap,
    ) -> Response<Body> {
        if self.is_protected(user, namespace) {
            if let Err(response) = allow_protection_override(headers, namespace) {
                return response;
            }
        }
        match self.store.delete_namespace(user, namespace).await {
            Ok(()) => {
                self.ruler.notify_sync_rules_async(user).await;
                accepted_response()
            }
            Err(RuleStoreError::NamespaceNotFound) => http_error(
                StatusCode::NOT_FOUND,
                &RuleStoreError::NamespaceNotFound.to_string(),
            ),
            Err(error) => json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                &error.to_string(),
            ),
        }
    }

    pub async fn delete_rule_group(
        &self,
        user: &str,
        namespace: &str,
        group: &str,
        headers: &HeaderMap,
    ) -> Response<Body> {
        if self.is_protected(user, namespace) {
            if let Err(response) = allow_protection_override(headers, namespace) {
                return response;
            }
        }
        match self.store.delete_rule_group(user, namespace, group).await {
            Ok(()) => {
                self.ruler.notify_sync_rules_async(user).await;
                accepted_response()
            }
            Err(RuleStoreError::GroupNotFound) => http_error(
                StatusCode::NOT_FOUND,
                &RuleStoreError::GroupNotFound.to_string(),
            ),
            Err(error) => json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                &error.to_string(),
            ),
        }
    }

    fn is_protected(&self, user: &str, namespace: &str) -> bool {
        self.limits
            .ruler_protected_namespaces(user)
            .iter()
            .any(|ns| ns == namespace)
    }

    fn assert_max_groups(&self, user: &str, namespace: &str, count: i64) -> Result<(), String> {
        let limit = self
            .limits
            .ruler_max_rule_groups_per_tenant(user, namespace);
        if limit > 0 && count > limit {
            return Err(format!(
                "per-user rule groups limit (limit: {limit} actual: {count}) exceeded"
            ));
        }
        Ok(())
    }

    fn assert_max_rules(&self, user: &str, namespace: &str, count: i64) -> Result<(), String> {
        let limit = self.limits.ruler_max_rules_per_rule_group(user, namespace);
        if limit > 0 && count > limit {
            return Err(format!(
                "per-user rules per rule group limit (limit: {limit} actual: {count}) exceeded"
            ));
        }
        Ok(())
    }

    fn assert_min_interval(&self, user: &str, interval_ns: i64) -> Result<(), String> {
        let limit = self.limits.ruler_min_rule_evaluation_interval(user);
        if limit.is_zero() || interval_ns == 0 {
            return Ok(());
        }
        if Duration::from_nanos(interval_ns as u64) < limit {
            return Err(format!(
                "per-user minimum rule evaluation interval limit (limit: {} actual: {}) exceeded",
                format_model_duration(limit.as_nanos() as i64),
                format_model_duration(interval_ns),
            ));
        }
        Ok(())
    }
}

/// url.Values: every key keeps all of its values, in request order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct QueryParams(pub Vec<(String, String)>);

impl QueryParams {
    /// url.Values.Get: the first value, or "".
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub fn all(&self, key: &str) -> Vec<String> {
        self.0
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
            .collect()
    }

    pub fn has(&self, key: &str) -> bool {
        self.0.iter().any(|(k, _)| k == key)
    }
}

impl API {
    /// GET /prometheus/api/v1/rules (API.PrometheusRules).
    pub async fn prometheus_rules(&self, user: &str, query: &QueryParams) -> Response<Body> {
        if user.is_empty() {
            return json_error(StatusCode::BAD_REQUEST, "bad_data", ERR_NO_VALID_ORG_ID);
        }
        let exclude_alerts = match query.get("exclude_alerts").unwrap_or("") {
            "" => false,
            v => match parse_go_bool(v) {
                Some(b) => b,
                None => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        "invalid exclude_alerts parameter",
                    )
                }
            },
        };
        let mut max_groups = 0i32;
        if let Some(v) = query.get("group_limit").filter(|v| !v.is_empty()) {
            match v.parse::<i32>() {
                Ok(n) if n >= 0 => max_groups = n,
                _ => {
                    return json_error(
                        StatusCode::BAD_REQUEST,
                        "bad_data",
                        "invalid group limit value",
                    )
                }
            }
        }
        let mut req = mimir_proto::rulerpb::RulesRequest {
            filter: 0,
            rule_name: query.all("rule_name"),
            rule_group: query.all("rule_group"),
            file: query.all("file"),
            exclude_alerts,
            next_token: query.get("group_next_token").unwrap_or("").to_string(),
            max_groups,
        };
        if query.has("rule_name[]") {
            req.rule_name = query.all("rule_name[]");
        }
        if query.has("rule_group[]") {
            req.rule_group = query.all("rule_group[]");
        }
        if query.has("file[]") {
            req.file = query.all("file[]");
        }
        let rule_type = query.get("type").unwrap_or("").to_lowercase();
        match rule_type.as_str() {
            "" => {}
            "alert" => req.filter = 1,
            "record" => req.filter = 2,
            other => {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "bad_data",
                    &format!("not supported value {other:?}"),
                )
            }
        }
        let (resp, token) = match self.ruler.get_rules_distributed(user, req).await {
            Ok(r) => r,
            Err(e) if e == ERR_TENANT_RULE_EVALUATION_DISABLED => {
                return json_error_with_content_type(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "execution",
                    &format!("rule evaluation is disabled for tenant {user}"),
                    "application/json",
                )
            }
            Err(e) => {
                return json_error_with_content_type(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    &e,
                    "application/json",
                )
            }
        };
        let mut data = String::from("{\"groups\":[");
        for (gi, g) in resp.groups.iter().enumerate() {
            if gi > 0 {
                data.push(',');
            }
            let desc = g.group.clone().unwrap_or_default();
            data.push_str(&format!(
                "{{\"name\":{},\"file\":{},\"rules\":[",
                gojson::string(&desc.name),
                gojson::string(&desc.namespace)
            ));
            for (ri, rule) in g.active_rules.iter().enumerate() {
                if ri > 0 {
                    data.push(',');
                }
                data.push_str(&rule_state_json(rule, exclude_alerts));
            }
            data.push_str(&format!(
                "],\"interval\":{},\"lastEvaluation\":{},\"evaluationTime\":{},\"sourceTenants\":{}}}",
                gojson::float(nanos_to_seconds(desc.interval.0)),
                gojson::time(crate::model::go_timestamp_unix_nanos(&g.evaluation_timestamp)),
                gojson::float(nanos_to_seconds(g.evaluation_duration.0)),
                gojson::string_slice_or_null(&desc.source_tenants)
            ));
        }
        data.push(']');
        if !token.is_empty() {
            data.push_str(&format!(",\"groupNextToken\":{}", gojson::string(&token)));
        }
        data.push('}');
        success_json(&data, &resp.warnings)
    }

    /// GET /prometheus/api/v1/alerts (API.PrometheusAlerts).
    pub async fn prometheus_alerts(&self, user: &str) -> Response<Body> {
        if user.is_empty() {
            return json_error(StatusCode::BAD_REQUEST, "bad_data", ERR_NO_VALID_ORG_ID);
        }
        let req = mimir_proto::rulerpb::RulesRequest {
            filter: 1,
            ..Default::default()
        };
        let (resp, _) = match self.ruler.get_rules_distributed(user, req).await {
            Ok(r) => r,
            Err(e) if e == ERR_TENANT_RULE_EVALUATION_DISABLED => {
                return json_error_with_content_type(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "execution",
                    &format!("rule evaluation is disabled for tenant {user}"),
                    "application/json",
                )
            }
            Err(e) => {
                return json_error_with_content_type(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    &e,
                    "application/json",
                )
            }
        };
        let mut alerts = Vec::new();
        for g in &resp.groups {
            for rule in &g.active_rules {
                if rule.rule.as_ref().is_some_and(|r| !r.alert.is_empty()) {
                    for a in &rule.alerts {
                        alerts.push(alert_json(a));
                    }
                }
            }
        }
        success_json(
            &format!("{{\"alerts\":[{}]}}", alerts.join(",")),
            &resp.warnings,
        )
    }

    /// POST /ruler/delete_tenant_config (Ruler.DeleteTenantConfiguration).
    pub async fn delete_tenant_configuration(&self, user: Option<&str>) -> Response<Body> {
        let Some(user) = user.filter(|u| !u.is_empty()) else {
            return http_error(StatusCode::UNAUTHORIZED, "no org id");
        };
        match self.store.delete_namespace(user, "").await {
            Ok(()) | Err(RuleStoreError::NamespaceNotFound) => {}
            Err(e) => {
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "server_error",
                    &e.to_string(),
                )
            }
        }
        self.ruler.notify_sync_rules_async(user).await;
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::OK;
        response
    }

    /// GET /ruler/rule_groups (Ruler.ListAllRules): one YAML document per
    /// tenant, \`{user: {namespace: [groups]}}\`, streamed back to back.
    pub async fn list_all_rules(&self) -> Response<Body> {
        let opts = Options {
            disable_cache: true,
        };
        let users = match self.store.list_all_users(opts).await {
            Ok(u) => u,
            Err(e) => {
                return http_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("unable to list all users of ruler: {e}"),
                )
            }
        };
        let mut body = String::new();
        for user in users {
            let groups = match self
                .store
                .list_rule_groups_for_user_and_namespace(&user, "", opts)
                .await
            {
                Ok(g) => g,
                Err(e) => {
                    tracing::error!(err = %format!("failed to fetch ruler config for user {user}: {e}"), "failed to list all ruler configs");
                    break;
                }
            };
            let mut map = RuleGroupsByUser::new();
            map.insert(user.clone(), groups);
            match self.store.load_rule_groups(&mut map, opts).await {
                Ok(missing) if !missing.is_empty() => {
                    tracing::error!(err = %format!("an error occurred while loading {} rule groups", missing.len()), "failed to list all ruler configs");
                    break;
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::error!(err = %format!("failed to load ruler config for user {user}: {e}"), "failed to list all ruler configs");
                    break;
                }
            }
            let groups = map.remove(&user).unwrap_or_default();
            let ns = crate::model::namespaces_node(&groups.formatted_by_namespace());
            body.push_str(&crate::model::yaml_marshal(&crate::model::YamlNode::Map(
                vec![(user, ns)],
            )));
        }
        let mut response = Response::new(Body::from(body));
        response
            .headers_mut()
            .insert("Content-Type", HeaderValue::from_static("application/yaml"));
        response
    }
}

/// strconv.ParseBool.
fn parse_go_bool(v: &str) -> Option<bool> {
    match v {
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
        "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
        _ => None,
    }
}

fn success_json(data: &str, warnings: &[String]) -> Response<Body> {
    let mut body =
        format!("{{\"status\":\"success\",\"data\":{data},\"errorType\":\"\",\"error\":\"\"");
    if !warnings.is_empty() {
        let w: Vec<String> = warnings.iter().map(|w| gojson::string(w)).collect();
        body.push_str(&format!(",\"warnings\":[{}]", w.join(",")));
    }
    body.push('}');
    let mut response = Response::new(Body::from(body));
    response
        .headers_mut()
        .insert("Content-Type", HeaderValue::from_static("application/json"));
    response
}

fn adapters_json(labels: &[mimir_proto::compat::LabelAdapter]) -> String {
    let map: BTreeMap<&str, &str> = labels
        .iter()
        .map(|l| (l.name.as_str(), l.value.as_str()))
        .collect();
    let parts: Vec<String> = map
        .iter()
        .map(|(k, v)| format!("{}:{}", gojson::string(k), gojson::string(v)))
        .collect();
    format!("{{{}}}", parts.join(","))
}

fn alert_json(a: &mimir_proto::rulerpb::AlertStateDesc) -> String {
    let mut out = format!(
        "{{\"labels\":{},\"annotations\":{},\"state\":{},\"activeAt\":{}",
        adapters_json(&a.labels),
        adapters_json(&a.annotations),
        gojson::string(&a.state),
        gojson::time(crate::model::go_timestamp_unix_nanos(&a.active_at))
    );
    if crate::model::go_timestamp_unix_nanos(&a.keep_firing_since) != 0 {
        out.push_str(&format!(
            ",\"keepFiringSince\":{}",
            gojson::time(crate::model::go_timestamp_unix_nanos(&a.keep_firing_since))
        ));
    }
    out.push_str(&format!(
        ",\"value\":{}}}",
        gojson::string(&format_go_e(a.value))
    ));
    out
}

fn rule_state_json(rule: &mimir_proto::rulerpb::RuleStateDesc, exclude_alerts: bool) -> String {
    let desc = rule.rule.clone().unwrap_or_default();
    if !desc.alert.is_empty() {
        let alerts = if exclude_alerts {
            "null".to_string()
        } else {
            let a: Vec<String> = rule.alerts.iter().map(alert_json).collect();
            format!("[{}]", a.join(","))
        };
        format!(
            "{{\"state\":{},\"name\":{},\"query\":{},\"duration\":{},\"keepFiringFor\":{},\"labels\":{},\"annotations\":{},\"alerts\":{},\"health\":{},\"lastError\":{},\"type\":\"alerting\",\"lastEvaluation\":{},\"evaluationTime\":{}}}",
            gojson::string(&rule.state),
            gojson::string(&desc.alert),
            gojson::string(&desc.expr),
            gojson::float(nanos_to_seconds(desc.r#for.0)),
            gojson::float(nanos_to_seconds(desc.keep_firing_for.0)),
            adapters_json(&desc.labels),
            adapters_json(&desc.annotations),
            alerts,
            gojson::string(&rule.health),
            gojson::string(&rule.last_error),
            gojson::time(crate::model::go_timestamp_unix_nanos(&rule.evaluation_timestamp)),
            gojson::float(nanos_to_seconds(rule.evaluation_duration.0)),
        )
    } else {
        format!(
            "{{\"name\":{},\"query\":{},\"labels\":{},\"health\":{},\"lastError\":{},\"type\":\"recording\",\"lastEvaluation\":{},\"evaluationTime\":{}}}",
            gojson::string(&desc.record),
            gojson::string(&desc.expr),
            adapters_json(&desc.labels),
            gojson::string(&rule.health),
            gojson::string(&rule.last_error),
            gojson::time(crate::model::go_timestamp_unix_nanos(&rule.evaluation_timestamp)),
            gojson::float(nanos_to_seconds(rule.evaluation_duration.0)),
        )
    }
}

/// Go encoding/json primitives.
pub mod gojson {
    /// A JSON string with Go's escaping (HTML-safe, U+2028/U+2029 escaped).
    pub fn string(s: &str) -> String {
        let mut out = String::with_capacity(s.len() + 2);
        out.push('"');
        for c in s.chars() {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                '<' => out.push_str("\\u003c"),
                '>' => out.push_str("\\u003e"),
                '&' => out.push_str("\\u0026"),
                '\u{2028}' => out.push_str("\\u2028"),
                '\u{2029}' => out.push_str("\\u2029"),
                c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    pub fn float(f: f64) -> String {
        mimir_common::logging::go_format_float_json(f).unwrap_or_else(|| "null".into())
    }

    /// time.Time JSON (RFC3339Nano); 0 is Go's zero time.
    pub fn time(unix_nanos: i64) -> String {
        format!("\"{}\"", super::format_time_nanos(unix_nanos))
    }

    pub fn string_slice_or_null(v: &[String]) -> String {
        if v.is_empty() {
            return "null".into();
        }
        let parts: Vec<String> = v.iter().map(|s| string(s)).collect();
        format!("[{}]", parts.join(","))
    }
}

pub fn parse_namespace(params: &HashMap<String, String>) -> Result<String, String> {
    let value = params
        .get("namespace")
        .ok_or_else(|| "a namespace must be provided in the request".to_string())?;
    let decoded = path_unescape(value)?;
    if !is_local_path(&decoded) {
        return Err("invalid namespace: path traversal not allowed".into());
    }
    Ok(decoded)
}

pub fn parse_group_name(params: &HashMap<String, String>) -> Result<String, String> {
    let value = params
        .get("groupName")
        .ok_or_else(|| "a matching group name must be provided in the request".to_string())?;
    let decoded = path_unescape(value)?;
    if !is_local_path(&decoded) {
        return Err("invalid groupname: path traversal not allowed".into());
    }
    Ok(decoded)
}

/// filepath.IsLocal (Unix).
fn is_local_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') {
        return false;
    }
    let has_dots = path.split('/').any(|p| p == "." || p == "..");
    let cleaned = if has_dots {
        clean_path(path)
    } else {
        path.to_string()
    };
    !(cleaned == ".." || cleaned.starts_with("../"))
}

/// path.Clean for relative paths.
fn clean_path(path: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if matches!(out.last(), Some(&p) if p != "..") {
                    out.pop();
                } else {
                    out.push("..");
                }
            }
            p => out.push(p),
        }
    }
    if out.is_empty() {
        ".".into()
    } else {
        out.join("/")
    }
}

#[allow(clippy::result_large_err)]
pub fn allow_protection_override(
    headers: &HeaderMap,
    namespace: &str,
) -> Result<(), Response<Body>> {
    let Some(value) = headers
        .get("X-Mimir-Ruler-Override-Namespace-Protection")
        .and_then(|v| v.to_str().ok())
    else {
        return Err(http_error(
            StatusCode::FORBIDDEN,
            "namespace is protected, no modification allowed",
        ));
    };
    if value.split(',').any(|candidate| candidate == namespace) {
        Ok(())
    } else {
        Err(http_error(
            StatusCode::FORBIDDEN,
            "namespace is protected, no modification allowed",
        ))
    }
}

pub fn alert_state_to_alert(desc: &mimir_proto::rulerpb::AlertStateDesc) -> Alert {
    Alert {
        labels: labels_to_map(&desc.labels),
        annotations: labels_to_map(&desc.annotations),
        state: desc.state.clone(),
        active_at: Some(format_time_nanos(crate::model::go_timestamp_unix_nanos(
            &desc.active_at,
        ))),
        keep_firing_since: if crate::model::go_timestamp_unix_nanos(&desc.keep_firing_since) == 0 {
            None
        } else {
            Some(format_time_nanos(crate::model::go_timestamp_unix_nanos(
                &desc.keep_firing_since,
            )))
        },
        value: format_go_e(desc.value),
    }
}

fn format_go_e(value: f64) -> String {
    if value.is_nan() {
        return "NaN".into();
    }
    if value.is_infinite() {
        return if value.is_sign_negative() {
            "-Inf".into()
        } else {
            "+Inf".into()
        };
    }
    let formatted = mimir_common::go_float::shortest_exp(value);
    let Some((mantissa, exponent)) = formatted.split_once('e') else {
        return formatted;
    };
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if exponent < 0 {
        format!("{mantissa}e-{:02}", exponent.unsigned_abs())
    } else {
        format!("{mantissa}e+{exponent:02}")
    }
}

fn labels_to_map(labels: &[mimir_proto::compat::LabelAdapter]) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|label| (label.name.clone(), label.value.clone()))
        .collect()
}

fn nanos_to_seconds(nanos: i64) -> f64 {
    nanos as f64 / 1_000_000_000.0
}

pub fn format_time_ms(ms: i64) -> String {
    format_time_nanos(ms.saturating_mul(1_000_000))
}

/// time.Time.MarshalJSON / Format(RFC3339Nano): trailing zero fraction digits
/// are trimmed. 0 is the Go zero time (unset).
pub fn format_time_nanos(nanos: i64) -> String {
    if nanos == 0 {
        return "0001-01-01T00:00:00Z".into();
    }
    let secs = nanos.div_euclid(1_000_000_000);
    let frac = nanos.rem_euclid(1_000_000_000) as u32;
    let Some(time) = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, frac) else {
        return "0001-01-01T00:00:00Z".into();
    };
    let mut out = time.format("%Y-%m-%dT%H:%M:%S").to_string();
    if frac > 0 {
        let mut f = format!("{frac:09}");
        while f.ends_with('0') {
            f.pop();
        }
        out.push('.');
        out.push_str(&f);
    }
    out.push('Z');
    out
}

pub fn is_gcs_rate_limit_error(error: &str) -> bool {
    error.contains("429")
        && error.contains("exceeded the rate limit for object mutation operations")
}

pub fn accepted_response() -> Response<Body> {
    json_response(
        StatusCode::ACCEPTED,
        &APIResponse {
            status: "success".into(),
            data: Value::Null,
            error_type: String::new(),
            error: String::new(),
            warnings: Vec::new(),
        },
    )
}

pub fn json_response<T: Serialize>(status: StatusCode, body: &T) -> Response<Body> {
    let bytes = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert("Content-Type", HeaderValue::from_static("application/json"));
    response
}

pub fn json_error(status: StatusCode, error_type: &str, message: &str) -> Response<Body> {
    json_error_with_content_type(status, error_type, message, "text/plain; charset=utf-8")
}

fn json_error_with_content_type(
    status: StatusCode,
    error_type: &str,
    message: &str,
    content_type: &'static str,
) -> Response<Body> {
    // Go's respondError writes the JSON body without setting Content-Type or
    // X-Content-Type-Options; net/http then sniffs text/plain unless the caller
    // already set Content-Type before invoking the handler.
    let bytes = serde_json::to_vec(&APIResponse {
        status: "error".into(),
        data: Value::Null,
        error_type: error_type.to_string(),
        error: message.to_string(),
        warnings: Vec::new(),
    })
    .unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert("Content-Type", HeaderValue::from_static(content_type));
    response
}

pub fn yaml_response(body: &str, headers: HeaderMap) -> Response<Body> {
    let mut response = Response::new(Body::from(body.to_string()));
    *response.status_mut() = StatusCode::OK;
    response
        .headers_mut()
        .insert("Content-Type", HeaderValue::from_static("application/yaml"));
    for (key, value) in headers {
        if let Some(key) = key {
            response.headers_mut().insert(key, value);
        }
    }
    response
}

pub fn text_response(status: StatusCode, body: String) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        "Content-Type",
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response.headers_mut().insert(
        "X-Content-Type-Options",
        HeaderValue::from_static("nosniff"),
    );
    response
}

/// net/http.Error.
pub fn http_error(status: StatusCode, message: &str) -> Response<Body> {
    text_response(status, format!("{message}\n"))
}

/// dskit tenant.ValidTenantID.
pub fn validate_tenant_id(id: &str) -> Result<(), String> {
    if id.len() > 150 {
        return Err("tenant ID is too long: max 150 characters".into());
    }
    if id == "." || id == ".." {
        return Err("tenant ID is '.' or '..'".into());
    }
    for c in id.chars() {
        if !(c.is_ascii_alphanumeric()
            || matches!(c, '!' | '-' | '_' | '.' | '*' | '\'' | '(' | ')'))
        {
            return Err(format!(
                "tenant ID '{id}' contains unsupported character '{c}'"
            ));
        }
    }
    Ok(())
}

/// dskit middleware.AuthenticateUser: a missing or empty `X-Scope-OrgID` is rejected with
/// `401 no org id` once a route matched, before its handler runs.
pub fn missing_org_id_response(headers: &HeaderMap) -> Option<Response<Body>> {
    match headers.get("X-Scope-OrgID") {
        Some(v) if !v.as_bytes().is_empty() => None,
        _ => Some(http_error(StatusCode::UNAUTHORIZED, ERR_NO_ORG_ID)),
    }
}

/// tenant.TenantID on the X-Scope-OrgID header: a single, valid tenant
/// (metadata after ':' trimmed). None when the header is absent or invalid.
/// Whether `path` (without query) and `method` select one of the config API handlers, i.e. the
/// routes Go registers per path and method; only those run behind the authentication middleware.
pub fn config_route_matches(method: &axum::http::Method, path: &str) -> bool {
    use axum::http::Method;
    let Some(rest) = path
        .strip_prefix("/prometheus/config/v1/rules")
        .or_else(|| path.strip_prefix("/config/v1/rules"))
    else {
        return false;
    };
    let segments: Vec<&str> = if rest.is_empty() {
        Vec::new()
    } else if let Some(r) = rest.strip_prefix('/') {
        r.split('/').collect()
    } else {
        return false;
    };
    if segments.iter().any(|s| s.is_empty()) || segments.len() > 2 {
        return false;
    }
    match segments.len() {
        0 => *method == Method::GET,
        1 => [Method::GET, Method::POST, Method::DELETE].contains(method),
        _ => [Method::GET, Method::DELETE].contains(method),
    }
}

pub fn request_user(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("X-Scope-OrgID").and_then(|v| v.to_str().ok())?;
    if raw.is_empty() || raw.contains('|') {
        return None;
    }
    let id = raw.split(':').next().unwrap_or(raw);
    validate_tenant_id(id).ok()?;
    Some(id.to_string())
}

/// url.ParseQuery: pairs with invalid escapes or ';' are dropped.
pub fn query_map(query: Option<&str>) -> QueryParams {
    let mut out = Vec::new();
    if let Some(query) = query {
        for pair in query.split('&') {
            if pair.is_empty() || pair.contains(';') {
                continue;
            }
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let (Some(key), Some(value)) = (query_unescape(k), query_unescape(v)) else {
                continue;
            };
            out.push((key, value));
        }
    }
    QueryParams(out)
}

/// url.QueryUnescape.
fn query_unescape(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let hex = value.get(i + 1..i + 3)?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

pub fn next_token(namespace: &str, group: &str) -> String {
    base64::engine::general_purpose::URL_SAFE.encode(format!("{namespace}/{group}"))
}

/// Decodes URL-safe padded base64 returning the exact prefix of decoded bytes
/// produced by Go's `encoding/base64.URLEncoding.DecodeString` even when an
/// error is encountered (matching Go `pkg/ruler/ruler.go:1442-1447`).
fn go_url_base64_decode_partial(input: &str) -> Vec<u8> {
    fn decode_char(b: u8) -> u8 {
        match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => 0xff,
        }
    }

    let src = input.as_bytes();
    let mut dst = Vec::with_capacity(src.len() / 4 * 3 + 3);
    let mut si = 0usize;
    while si < src.len() {
        let mut dbuf = [0u8; 4];
        let mut dlen = 4usize;
        let mut j = 0usize;
        let mut had_err = false;
        while j < 4 {
            if si == src.len() {
                if j == 0 {
                    return dst;
                }
                // URLEncoding uses StdPadding ('='), so unpadded short tail errors with 0 bytes.
                return dst;
            }
            let ch = src[si];
            si += 1;
            let val = decode_char(ch);
            if val != 0xff {
                dbuf[j] = val;
                j += 1;
                continue;
            }
            if ch == b'\n' || ch == b'\r' {
                continue;
            }
            if ch != b'=' {
                return dst;
            }
            match j {
                0 | 1 => return dst,
                2 => {
                    while si < src.len() && (src[si] == b'\n' || src[si] == b'\r') {
                        si += 1;
                    }
                    if si == src.len() || src[si] != b'=' {
                        return dst;
                    }
                    si += 1;
                }
                _ => {}
            }
            while si < src.len() && (src[si] == b'\n' || src[si] == b'\r') {
                si += 1;
            }
            if si < src.len() {
                had_err = true;
            }
            dlen = j;
            break;
        }
        let val = (u32::from(dbuf[0]) << 18)
            | (u32::from(dbuf[1]) << 12)
            | (u32::from(dbuf[2]) << 6)
            | u32::from(dbuf[3]);
        match dlen {
            4 => {
                dst.push((val >> 16) as u8);
                dst.push((val >> 8) as u8);
                dst.push(val as u8);
            }
            3 => {
                dst.push((val >> 16) as u8);
                dst.push((val >> 8) as u8);
            }
            2 => {
                dst.push((val >> 16) as u8);
            }
            _ => {}
        }
        if had_err {
            return dst;
        }
    }
    dst
}

pub fn token_greater_than_or_equal(a: &str, b: &str) -> bool {
    let decoded_a = go_url_base64_decode_partial(a);
    let decoded_b = go_url_base64_decode_partial(b);
    decoded_a.as_slice() >= decoded_b.as_slice()
}

pub fn parse_rule_group_payload(payload: &str) -> Result<FormattedRuleGroup, String> {
    parse_rule_group(payload)
        .map(|p| p.group)
        .map_err(|e| e.to_string())
}

fn not_found() -> Response<Body> {
    http_error(StatusCode::NOT_FOUND, "404 page not found")
}

fn method_not_allowed() -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
    response
}

/// Routes the ruler's HTTP API like Mimir's gorilla/mux router with
/// UseEncodedPath: path segments are matched encoded and unescaped by
/// parseNamespace / parseGroupName.
pub async fn handle_request(
    api: Arc<API>,
    method: &axum::http::Method,
    path: &str,
    headers: &HeaderMap,
    body: &str,
) -> Response<Body> {
    use axum::http::Method;
    let (path, raw_query) = path.split_once('?').unwrap_or((path, ""));
    let user = request_user(headers);
    let invalid_org = || json_error(StatusCode::BAD_REQUEST, "bad_data", ERR_NO_VALID_ORG_ID);
    match path {
        "/api/v1/rules" | "/prometheus/api/v1/rules" => {
            if *method != Method::GET {
                return method_not_allowed();
            }
            let Some(user) = user else {
                return invalid_org();
            };
            return api
                .prometheus_rules(&user, &query_map(Some(raw_query)))
                .await;
        }
        "/api/v1/alerts" | "/prometheus/api/v1/alerts" => {
            if *method != Method::GET {
                return method_not_allowed();
            }
            let Some(user) = user else {
                return invalid_org();
            };
            return api.prometheus_alerts(&user).await;
        }
        _ => {}
    }
    let rest = if let Some(rest) = path.strip_prefix("/prometheus/config/v1/rules") {
        rest
    } else if let Some(rest) = path.strip_prefix("/config/v1/rules") {
        rest
    } else {
        return not_found();
    };
    let segments: Vec<&str> = if rest.is_empty() {
        Vec::new()
    } else if let Some(r) = rest.strip_prefix('/') {
        r.split('/').collect()
    } else {
        return not_found();
    };
    if segments.iter().any(|s| s.is_empty()) || segments.len() > 2 {
        return not_found();
    }
    let allowed: &[Method] = match segments.len() {
        0 => &[Method::GET],
        1 => &[Method::GET, Method::POST, Method::DELETE],
        _ => &[Method::GET, Method::DELETE],
    };
    if !allowed.contains(method) {
        return method_not_allowed();
    }
    let Some(user) = user else {
        return invalid_org();
    };
    let mut params = HashMap::new();
    if let Some(ns) = segments.first() {
        params.insert("namespace".to_string(), ns.to_string());
    }
    if let Some(g) = segments.get(1) {
        params.insert("groupName".to_string(), g.to_string());
    }
    let namespace = match segments.first() {
        Some(_) => match parse_namespace(&params) {
            Ok(ns) => ns,
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", &e),
        },
        None => String::new(),
    };
    let group = match segments.get(1) {
        Some(_) => match parse_group_name(&params) {
            Ok(g) => g,
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, "server_error", &e),
        },
        None => String::new(),
    };
    match (method, segments.len()) {
        (&Method::GET, 0) | (&Method::GET, 1) => api.list_rules(&user, &namespace, headers).await,
        (&Method::GET, _) => api.get_rule_group(&user, &namespace, &group).await,
        (&Method::POST, _) => {
            api.create_rule_group(&user, &namespace, body, headers)
                .await
        }
        (&Method::DELETE, 1) => api.delete_namespace(&user, &namespace, headers).await,
        _ => {
            api.delete_rule_group(&user, &namespace, &group, headers)
                .await
        }
    }
}

#[cfg(test)]
mod alert_value_format_tests {
    use super::format_go_e;

    #[test]
    fn format_go_e_matches_go_strconv_e_format() {
        assert_eq!(format_go_e(1.0), "1e+00");
        assert_eq!(format_go_e(0.0), "0e+00");
        assert_eq!(format_go_e(-0.0), "-0e+00");
        assert_eq!(format_go_e(1.5), "1.5e+00");
        assert_eq!(format_go_e(1e20), "1e+20");
        assert_eq!(format_go_e(1e-9), "1e-09");
        assert_eq!(format_go_e(1e300), "1e+300");
        assert_eq!(format_go_e(123.456), "1.23456e+02");
        assert_eq!(format_go_e(2f64.powi(-25)), "2.9802322387695312e-08");
        assert_eq!(format_go_e(f64::INFINITY), "+Inf");
        assert_eq!(format_go_e(f64::NEG_INFINITY), "-Inf");
        assert_eq!(format_go_e(f64::NAN), "NaN");
    }
}
