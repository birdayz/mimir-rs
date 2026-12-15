//! Headers identifying the rule being evaluated.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rule_detail_headers.go.

use http::{HeaderMap, HeaderName, HeaderValue};

use crate::query_utils::{RuleDetail, RuleGroupOrigin};

pub const RULE_NAME_HEADER: &str = "X-Rule-Name";
pub const RULE_TYPE_HEADER: &str = "X-Rule-Type";
pub const RULE_SOURCE_HEADER: &str = "X-Rule-Source";
pub const RULE_NAMESPACE_HEADER: &str = "X-Rule-Namespace";
pub const RULE_GROUP_HEADER: &str = "X-Rule-Group";
pub const RULE_SOURCE_MIMIR_RULER: &str = "mimir-ruler";
pub const MAX_RULE_DETAIL_HEADER_VALUE_LEN: usize = 128;
pub const RULE_DETAIL_HEADERS: [&str; 5] = [
    RULE_NAME_HEADER,
    RULE_TYPE_HEADER,
    RULE_SOURCE_HEADER,
    RULE_NAMESPACE_HEADER,
    RULE_GROUP_HEADER,
];

pub fn sanitize_rule_detail_header_value(value: &str) -> Option<String> {
    let mut cleaned: String = value
        .chars()
        .filter(|ch| *ch >= ' ' && *ch != '\x7f')
        .collect();
    if cleaned.len() > MAX_RULE_DETAIL_HEADER_VALUE_LEN {
        let mut end = MAX_RULE_DETAIL_HEADER_VALUE_LEN;
        while !cleaned.is_char_boundary(end) {
            end -= 1;
        }
        cleaned.truncate(end);
    }
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

pub fn set_rule_detail_header(
    headers: &mut HeaderMap,
    name: &'static str,
    value: &str,
) -> Result<(), String> {
    let Some(cleaned) = sanitize_rule_detail_header_value(value) else {
        return Ok(());
    };
    let name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| e.to_string())?;
    headers.insert(
        name,
        HeaderValue::from_bytes(cleaned.as_bytes()).map_err(|e| e.to_string())?,
    );
    Ok(())
}

pub fn with_rule_detail_middleware(
    rule: &RuleDetail,
    group: Option<&RuleGroupOrigin>,
    headers: &mut HeaderMap,
) -> Result<(), String> {
    if rule.name.is_empty() {
        return Ok(());
    }
    set_rule_detail_header(headers, RULE_NAME_HEADER, &rule.name)?;
    set_rule_detail_header(headers, RULE_TYPE_HEADER, &rule.kind)?;
    set_rule_detail_header(headers, RULE_SOURCE_HEADER, RULE_SOURCE_MIMIR_RULER)?;
    if let Some(group) = group {
        if let Some(namespace) = group.namespace_from_rule_file() {
            set_rule_detail_header(headers, RULE_NAMESPACE_HEADER, &namespace)?;
        }
        set_rule_detail_header(headers, RULE_GROUP_HEADER, &group.name)?;
    }
    Ok(())
}

pub fn inject_rule_detail_headers(
    ctx: &crate::query_utils::QueryContext,
    headers: &mut std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
    if ctx.rule_detail.name.is_empty() {
        return Ok(());
    }
    let mut put = |name: &'static str, value: &str| {
        if let Some(cleaned) = sanitize_rule_detail_header_value(value) {
            headers.insert(name.to_string(), cleaned);
        }
    };
    put(RULE_NAME_HEADER, &ctx.rule_detail.name);
    put(RULE_TYPE_HEADER, &ctx.rule_detail.kind);
    put(RULE_SOURCE_HEADER, RULE_SOURCE_MIMIR_RULER);
    if let Some(group) = ctx.rule_group.as_ref() {
        if let Some(namespace) = group.namespace_from_rule_file() {
            put(RULE_NAMESPACE_HEADER, &namespace);
        }
        put(RULE_GROUP_HEADER, &group.name);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_utils::RuleDetail;

    fn context() -> (RuleDetail, RuleGroupOrigin) {
        (
            RuleDetail::new("HighErrorRate", "alerting"),
            RuleGroupOrigin {
                file: "/data/ruler/user-1/team%20a%2Fservice%25x".into(),
                name: "service-x".into(),
            },
        )
    }

    // Upstream: pkg/ruler/rule_detail_headers_test.go::TestWithRuleDetailMiddleware
    #[test]
    fn adds_rule_and_group_headers() {
        let (rule, group) = context();
        let mut headers = HeaderMap::new();
        assert!(with_rule_detail_middleware(&rule, Some(&group), &mut headers).is_ok());
        assert_eq!(headers[RULE_NAME_HEADER], "HighErrorRate");
        assert_eq!(headers[RULE_TYPE_HEADER], "alerting");
        assert_eq!(headers[RULE_SOURCE_HEADER], "mimir-ruler");
        assert_eq!(headers[RULE_NAMESPACE_HEADER], "team a/service%x");
        assert_eq!(headers[RULE_GROUP_HEADER], "service-x");
    }

    // Upstream: pkg/ruler/rule_detail_headers_test.go::TestWithRuleDetailMiddleware
    #[test]
    fn sanitizes_control_characters_and_truncates_utf8() {
        let nul = char::from(0);
        let rule = RuleDetail::new("High\nX-Injected: yes\u{7f}", "alerting");
        let group = RuleGroupOrigin {
            file: "/data/ruler/user-1/team	a".into(),
            name: format!("service{nul}x"),
        };
        let mut headers = HeaderMap::new();
        assert!(with_rule_detail_middleware(&rule, Some(&group), &mut headers).is_ok());
        assert_eq!(headers[RULE_NAME_HEADER], "HighX-Injected: yes");
        assert_eq!(headers[RULE_GROUP_HEADER], "servicex");
        let long_name = format!("a{}", "ü".repeat(200));
        let expected_truncated = format!("a{}", "ü".repeat(63));
        assert_eq!(expected_truncated.len(), 127);
        let rule = RuleDetail::new(long_name.clone(), "recording");
        let mut headers = HeaderMap::new();
        assert!(with_rule_detail_middleware(&rule, None, &mut headers).is_ok());
        let value = std::str::from_utf8(headers[RULE_NAME_HEADER].as_bytes())
            .expect("header value must remain valid UTF-8");
        assert_eq!(value, expected_truncated);

        // Also verify inject_rule_detail_headers preserves non-ASCII UTF-8 rule/group/namespace.
        let ctx = crate::query_utils::QueryContext::default()
            .with_rule_detail(RuleDetail::new("日本語ルール", "alerting"))
            .with_rule_group(RuleGroupOrigin {
                file: "/data/ruler/user-1/%E5%90%8D%E5%89%8D%E7%A9%BA%E9%96%93".into(),
                name: "グループ-α".into(),
            });
        let mut map = std::collections::BTreeMap::new();
        inject_rule_detail_headers(&ctx, &mut map).unwrap();
        assert_eq!(map.get(RULE_NAME_HEADER).map(String::as_str), Some("日本語ルール"));
        assert_eq!(map.get(RULE_TYPE_HEADER).map(String::as_str), Some("alerting"));
        assert_eq!(map.get(RULE_SOURCE_HEADER).map(String::as_str), Some(RULE_SOURCE_MIMIR_RULER));
        assert_eq!(map.get(RULE_NAMESPACE_HEADER).map(String::as_str), Some("名前空間"));
        assert_eq!(map.get(RULE_GROUP_HEADER).map(String::as_str), Some("グループ-α"));

        let overlong_ctx = crate::query_utils::QueryContext::default()
            .with_rule_detail(RuleDetail::new(long_name, "recording"));
        let mut overlong_map = std::collections::BTreeMap::new();
        inject_rule_detail_headers(&overlong_ctx, &mut overlong_map).unwrap();
        assert_eq!(
            overlong_map.get(RULE_NAME_HEADER).map(String::as_str),
            Some(expected_truncated.as_str())
        );
    }
}
