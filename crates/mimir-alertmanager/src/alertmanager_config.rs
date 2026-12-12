//! Alertmanager config validation helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_config.go

use serde::Deserialize;

use crate::alertspb::AlertConfigDesc;

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MatchersConfig {
    #[serde(default)]
    pub route: Option<MatchersRoute>,
    #[serde(default)]
    pub inhibit_rules: Vec<MatchersInhibitionRule>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MatchersRoute {
    #[serde(default)]
    pub matchers: Vec<String>,
    #[serde(default)]
    pub routes: Vec<MatchersRoute>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MatchersInhibitionRule {
    #[serde(default)]
    pub source_matchers: Vec<String>,
    #[serde(default)]
    pub target_matchers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MatcherIssue {
    InvalidRoute(String),
    InvalidInhibitionSource(String),
    InvalidInhibitionTarget(String),
}

pub fn validate_matchers_in_config_desc(
    cfg: &AlertConfigDesc,
    _origin: &str,
    mut parse: impl FnMut(&str) -> Result<(), String>,
) -> Vec<MatcherIssue> {
    let Ok(matchers_cfg) = serde_yaml::from_str::<MatchersConfig>(&cfg.raw_config) else {
        return Vec::new();
    };
    let mut issues = Vec::new();
    if let Some(route) = &matchers_cfg.route {
        validate_route(route, &mut parse, &mut issues);
    }
    for rule in &matchers_cfg.inhibit_rules {
        for matcher in &rule.source_matchers {
            if parse(matcher).is_err() {
                issues.push(MatcherIssue::InvalidInhibitionSource(matcher.clone()));
            }
        }
        for matcher in &rule.target_matchers {
            if parse(matcher).is_err() {
                issues.push(MatcherIssue::InvalidInhibitionTarget(matcher.clone()));
            }
        }
    }
    issues
}

fn validate_route(
    route: &MatchersRoute,
    parse: &mut impl FnMut(&str) -> Result<(), String>,
    issues: &mut Vec<MatcherIssue>,
) {
    for matcher in &route.matchers {
        if parse(matcher).is_err() {
            issues.push(MatcherIssue::InvalidRoute(matcher.clone()));
        }
    }
    for child in &route.routes {
        validate_route(child, parse, issues);
    }
}

pub fn validate_route_matchers(
    route: &MatchersRoute,
    parse: impl FnMut(&str) -> Result<(), String>,
) -> Vec<String> {
    let mut issues = Vec::new();
    validate_route(route, &mut { parse }, &mut issues);
    issues
        .into_iter()
        .filter_map(|issue| match issue {
            MatcherIssue::InvalidRoute(m) => Some(m),
            _ => None,
        })
        .collect()
}

pub fn validate_inhibition_rules(
    rules: &[MatchersInhibitionRule],
    mut parse: impl FnMut(&str) -> Result<(), String>,
) -> (Vec<String>, Vec<String>) {
    let mut sources = Vec::new();
    let mut targets = Vec::new();
    for rule in rules {
        for matcher in &rule.source_matchers {
            if parse(matcher).is_err() {
                sources.push(matcher.clone());
            }
        }
        for matcher in &rule.target_matchers {
            if parse(matcher).is_err() {
                targets.push(matcher.clone());
            }
        }
    }
    (sources, targets)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/alertmanager/alertmanager_config_test.go::TestValidateMatchersInConfigDesc
    #[test]
    fn test_validate_matchers_in_config_desc() {
        let cfg = AlertConfigDesc {
            user: "1".into(),
            raw_config: "route:\n  routes:\n    - matchers: ['foo=bar']\ninhibit_rules:\n  - source_matchers: ['bar=baz']\n    target_matchers: ['baz=qux']".into(),
            templates: vec![],
        };
        let issues = validate_matchers_in_config_desc(&cfg, "test", |_| Ok(()));
        assert!(issues.is_empty());

        let cfg = AlertConfigDesc {
            user: "2".into(),
            raw_config: "route:\n  routes:\n    - matchers: ['foo!bar']\ninhibit_rules:\n  - source_matchers: ['bar!baz']\n    target_matchers: ['baz!qux']".into(),
            templates: vec![],
        };
        let issues = validate_matchers_in_config_desc(&cfg, "test", |_| Err("bad".into()));
        assert_eq!(issues.len(), 3);
    }
}
