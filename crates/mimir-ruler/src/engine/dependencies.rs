//! Ported from github.com/prometheus/prometheus/rules/group.go and manager.go.

use mimir_promql::ast::{inspect, Expr};
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::{Rule, ALERT_FOR_STATE_METRIC_NAME, ALERT_METRIC_NAME, ALERT_NAME_LABEL};

/// Per rule index: true when the rule depends on no earlier rule in the group. Mirrors
/// `buildDependencyMap` + `AnalyseRules`; an indeterminate group yields `false` for every rule.
pub fn analyse_rule_dependencies(rules: &[Box<dyn Rule>]) -> Vec<bool> {
    if rules.len() <= 1 {
        return vec![true; rules.len()];
    }

    let mut has_dep = vec![false; rules.len()];
    let mut indeterminate = false;

    for (i, rule) in rules.iter().enumerate() {
        if indeterminate {
            break;
        }
        let (expr, parse_result) = mimir_promql::promqlext::parse_expr(rule.query());
        let expr = match (expr, parse_result) {
            (Some(expr), Ok(())) => expr,
            _ => {
                indeterminate = true;
                break;
            }
        };

        inspect(&expr, |node, _path| {
            let Expr::VectorSelector(vs) = node else {
                return Ok(());
            };

            let name_matcher: Option<LabelMatcher> = if !vs.name.is_empty() {
                LabelMatcher::new(MatchType::Equal, METRIC_NAME, vs.name.as_str()).ok()
            } else {
                vs.label_matchers
                    .iter()
                    .find(|m| m.name == METRIC_NAME)
                    .cloned()
            };

            let Some(name_matcher) = name_matcher else {
                indeterminate = true;
                return Ok(());
            };

            let name_matches_alerts = name_matcher.matches(ALERT_METRIC_NAME)
                || name_matcher.matches(ALERT_FOR_STATE_METRIC_NAME);
            let alerts_name_matcher = if name_matches_alerts {
                vs.label_matchers.iter().find(|m| m.name == ALERT_NAME_LABEL)
            } else {
                None
            };

            for other in rules.iter().take(i) {
                let other_name = other.name();
                if name_matcher.matches(other_name) {
                    has_dep[i] = true;
                    continue;
                }
                if name_matches_alerts
                    && other.is_alerting()
                    && alerts_name_matcher.is_none_or(|m| m.matches(other_name))
                {
                    has_dep[i] = true;
                }
            }
            Ok(())
        });
    }

    if indeterminate {
        return vec![false; rules.len()];
    }

    has_dep.into_iter().map(|d| !d).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{AlertingRule, RecordingRule};
    use mimir_tsdb::labels::Labels;

    fn rec(name: &str, q: &str) -> Box<dyn Rule> {
        Box::new(RecordingRule::new(name.into(), q.into(), Labels::empty()))
    }

    fn alert(name: &str, q: &str) -> Box<dyn Rule> {
        Box::new(AlertingRule::new(
            name.into(),
            q.into(),
            0,
            0,
            Labels::empty(),
            Labels::empty(),
        ))
    }

    #[test]
    fn single_rule_has_no_dependencies() {
        assert_eq!(analyse_rule_dependencies(&[rec("a", "up")]), vec![true]);
        assert!(analyse_rule_dependencies(&[]).is_empty());
    }

    #[test]
    fn detects_dependency_on_earlier_rule() {
        let rules = vec![rec("a", "up"), rec("b", "a + 1"), rec("c", "up")];
        assert_eq!(analyse_rule_dependencies(&rules), vec![true, false, true]);
    }

    #[test]
    fn later_rule_is_not_a_dependency() {
        let rules = vec![rec("a", "b + 1"), rec("b", "up")];
        assert_eq!(analyse_rule_dependencies(&rules), vec![true, true]);
    }

    #[test]
    fn wildcard_selector_is_indeterminate() {
        let rules = vec![rec("a", "up"), rec("b", "{cluster=\"prod1\"}")];
        assert_eq!(analyse_rule_dependencies(&rules), vec![false, false]);
    }

    #[test]
    fn alerts_selector_depends_on_matching_alerting_rule() {
        let rules = vec![
            alert("HighErrors", "up == 0"),
            rec("x", "ALERTS{alertname=\"Other\"}"),
            rec("y", "ALERTS_FOR_STATE{alertname=\"HighErrors\"}"),
            rec("z", "ALERTS"),
        ];
        assert_eq!(
            analyse_rule_dependencies(&rules),
            vec![true, true, false, false]
        );
    }

    #[test]
    fn invalid_query_is_indeterminate() {
        let rules = vec![rec("a", "up"), rec("b", "sum(")];
        assert_eq!(analyse_rule_dependencies(&rules), vec![false, false]);
    }
}
