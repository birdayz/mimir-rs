//! Ported from github.com/grafana/mimir/pkg/ruler/compat_test.go and
//! github.com/prometheus/prometheus/rules.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::engine::{EvalContext, RecordingRule, Rule};
use crate::query::{QueryResult, RuleSample};
use crate::test_support::ScriptedQueryable;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut builder = LabelsBuilder::new(Labels::empty());
    for (name, value) in pairs {
        builder.set(name, value);
    }
    builder.labels()
}

fn sample(pairs: &[(&str, &str)], value: f64, timestamp_ms: i64) -> RuleSample {
    RuleSample::float(labels(pairs), value, timestamp_ms)
}

fn ctx<'a>(
    queryable: &'a dyn crate::RuleQueryable,
    timestamp_ms: i64,
    limit: usize,
) -> EvalContext<'a> {
    static EMPTY: std::sync::OnceLock<BTreeMap<String, String>> = std::sync::OnceLock::new();
    EvalContext {
        queryable,
        timestamp_ms,
        evaluation_time_ns: 0,
        query_offset_ms: 0,
        resend_delay: Duration::from_secs(300),
        interval: Duration::from_secs(60),
        external_url: "http://localhost:9090",
        external_labels: EMPTY.get_or_init(BTreeMap::new),
        limit,
        query_context: crate::query_utils::QueryContext::default(),
    }
}

#[test]
fn recording_rule_sets_metric_name_and_labels() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.5, 1000)],
        warnings: vec![],
        stats: Default::default(),
    })]);
    let mut rule = RecordingRule::new(
        "job:up:sum".into(),
        "sum(up)".into(),
        labels(&[("source", "rule")]),
    );
    let result = futures::executor::block_on(rule.eval(&ctx(&queryable, 1000, 0)));
    assert!(result.error.is_none());
    assert_eq!(result.samples.len(), 1);
    assert_eq!(result.samples[0].labels.get(METRIC_NAME), "job:up:sum");
    assert_eq!(result.samples[0].labels.get("source"), "rule");
}
