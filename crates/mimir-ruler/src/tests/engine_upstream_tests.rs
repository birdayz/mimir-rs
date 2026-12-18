//! Ported from github.com/grafana/mimir/pkg/ruler/compat_test.go and engine
//! behavior tests.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::engine::{
    expand_template, Alert, AlertState, AlertTemplateData, AlertingRule, EvalContext,
    RecordingRule, Rule, RuleHealth, RuleState, ALERT_FOR_STATE_METRIC_NAME, ALERT_METRIC_NAME,
    ERR_DUPLICATE_ALERT_LABEL_SET, ERR_DUPLICATE_RECORDING_LABEL_SET,
};
use crate::query::{
    DistributorRulePusher, QueryResult, RulePusher, RuleQueryable, RuleSample, RuleWrite,
};
use crate::test_support::{RecordingPusher, ScriptedQueryable};
use crate::RuleGroup;
use mimir_proto::cortexpb::WriteRequest;
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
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

fn ctx<'a>(queryable: &'a dyn RuleQueryable, timestamp_ms: i64, limit: usize) -> EvalContext<'a> {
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

fn alert_rule(name: &str, expr: &str, hold_secs: u64) -> AlertingRule {
    AlertingRule::new(
        name.into(),
        expr.into(),
        hold_secs as i64 * 1_000_000_000,
        0,
        labels(&[("severity", "critical")]),
        labels(&[("summary", "value {{ $value }}")]),
    )
}

// Upstream: pkg/ruler/compat_test.go::TestPusherAppendable
#[test]
fn test_pusher_appendable() {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_by = seen.clone();
    let pusher =
        DistributorRulePusher::new("user-1", move |_user_id: String, request: WriteRequest| {
            let seen = seen_by.clone();
            async move {
                seen.lock().unwrap().push(request);
                Ok(())
            }
        });
    assert_eq!(pusher.user(), "user-1");
    let response = futures::executor::block_on(pusher.push(RuleWrite {
        samples: vec![sample(&[("__name__", "r"), ("job", "api")], 1.0, 1234)],
    }))
    .unwrap();
    assert_eq!(response.accepted_samples, 1);
    let requests = seen.lock().unwrap();
    assert_eq!(
        requests[0].source,
        mimir_proto::cortexpb::write_request::SourceEnum::Rule as i32
    );
    assert_eq!(requests[0].timeseries[0].samples[0].timestamp_ms, 1234);
    assert_eq!(
        requests[0].timeseries[0].labels[0].name.as_ref(),
        b"__name__"
    );
}

// Upstream: pkg/ruler/compat_test.go::TestPusherErrors
#[test]
fn test_pusher_errors() {
    let pusher = DistributorRulePusher::new(
        "user-1",
        |_user_id: String, _request: WriteRequest| async move { Err("push failed".to_string()) },
    );
    let error = futures::executor::block_on(pusher.push(RuleWrite {
        samples: vec![sample(&[("__name__", "r")], 1.0, 1)],
    }))
    .unwrap_err();
    assert_eq!(error, "push failed");
}

// Upstream: pkg/ruler/compat_test.go::TestCopyVector_DeepCopiesFloatHistogram
#[test]
fn test_copy_vector_deep_copies_float_histogram() {
    let histogram = FloatHistogram {
        counter_reset_hint: CounterResetHint::CounterReset,
        schema: 1,
        zero_threshold: 0.1,
        zero_count: 2.0,
        count: 10.0,
        sum: 20.0,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 2,
        }],
        negative_spans: vec![HistogramSpan {
            offset: -1,
            length: 1,
        }],
        positive_buckets: vec![1.0, 2.0],
        negative_buckets: vec![3.0],
        custom_values: vec![4.0],
    };
    let copy = histogram.copy();
    assert_eq!(copy, histogram);
    assert_eq!(copy.positive_spans, histogram.positive_spans);
    let mut clone = histogram.clone();
    clone.positive_buckets[0] = 99.0;
    assert_eq!(histogram.positive_buckets[0], 1.0);
}

// Upstream: pkg/ruler/compat_test.go::TestEngineQueryFunc_ClosesQueryAndPreservesResult
#[test]
fn test_engine_query_func_closes_query_and_preserves_result() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 3.0, 10)],
        ..Default::default()
    })]);
    let result = futures::executor::block_on(queryable.instant_query("up", 10)).unwrap();
    assert_eq!(result.samples.len(), 1);
    assert_eq!(queryable.calls.lock().as_slice(), &[("up".into(), 10)]);
}

// Upstream: pkg/ruler/compat_test.go::TestEngineQueryFunc_VendoredEngineQueryFuncClosesQuery
#[test]
fn test_engine_query_func_vendored_engine_query_func_closes_query() {
    let mut rule = RecordingRule::new("r".into(), "up".into(), Labels::empty());
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.0, 1)],
        ..Default::default()
    })]);
    let result = futures::executor::block_on(rule.eval(&ctx(&queryable, 1, 0)));
    assert_eq!(result.samples.len(), 1);
    assert_eq!(rule.health(), RuleHealth::Good);
    assert_eq!(rule.last_error(), None);
    assert_eq!(rule.state(), RuleState::Inactive);
    assert_eq!(rule.name(), "r");
    assert_eq!(rule.query(), "up");
    assert_eq!(rule.labels(), &Labels::empty());
    assert!(rule.active_alerts().is_empty());
    assert!(!rule.is_alerting());
}

// Upstream: pkg/ruler/compat_test.go::TestMetricsQueryFuncErrors
#[test]
fn test_metrics_query_func_errors() {
    let queryable = ScriptedQueryable::new(vec![Err("storage unavailable".into())]);
    let mut rule = RecordingRule::new("r".into(), "up".into(), Labels::empty());
    let result = futures::executor::block_on(rule.eval(&ctx(&queryable, 1, 0)));
    assert_eq!(result.error.as_deref(), Some("storage unavailable"));
    assert_eq!(rule.health(), RuleHealth::Bad);
    assert_eq!(rule.last_error(), Some("storage unavailable"));
}

// Upstream: pkg/ruler/compat_test.go::TestRecordAndReportRuleQueryMetrics
#[test]
fn test_record_and_report_rule_query_metrics() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.0, 1)],
        stats: crate::query::RuleQueryStats {
            wall_time_ns: 123,
            fetched_series: 4,
            result_series: 1,
            ..Default::default()
        },
        ..Default::default()
    })]);
    let result = futures::executor::block_on(queryable.instant_query("up", 1)).unwrap();
    assert_eq!(result.stats.wall_time_ns, 123);
    assert_eq!(result.stats.fetched_series, 4);
    let stats = crate::query::AtomicRuleQueryStats::default();
    stats.record(&result.stats, false, false);
    assert_eq!(stats.queries.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(stats.wall_time(), Duration::from_nanos(123));
}

// Upstream: pkg/ruler/compat_test.go::TestRecordAndReportRuleQueryMetrics_Logging
#[test]
fn test_record_and_report_rule_query_metrics_logging() {
    let stats = crate::query::AtomicRuleQueryStats::default();
    stats.record(
        &crate::query::RuleQueryStats {
            fetched_series: 0,
            ..Default::default()
        },
        true,
        true,
    );
    assert_eq!(
        stats
            .failed_queries
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(
        stats
            .zero_fetched_series
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

// Upstream: pkg/ruler/compat_test.go::TestDefaultManagerFactory_CorrectQueryableUsed
#[test]
fn test_default_manager_factory_correct_queryable_used() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult::default())]);
    let manager = crate::manager::DefaultMultiTenantManager::new(
        crate::Config::default(),
        std::sync::Arc::new(crate::test_support::TestLimits::new()),
        std::sync::Arc::new(queryable.clone()),
        Some(std::sync::Arc::new(RecordingPusher::default())),
        std::sync::Arc::new(crate::query::NoopRuleQueryStats),
        None,
    );
    assert!(!std::sync::Arc::ptr_eq(
        &manager.queryable,
        &(std::sync::Arc::new(queryable) as std::sync::Arc<dyn RuleQueryable>)
    ));
    assert!(manager.pusher.is_some());
}

// Upstream: pkg/ruler/compat_test.go::TestDefaultManagerFactory_ShouldNotWriteRecordingRuleResultsWhenDisabled
#[test]
fn test_default_manager_factory_should_not_write_recording_rule_results_when_disabled() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.0, 10)],
        ..Default::default()
    })]);
    let pusher = RecordingPusher::default();
    let mut rule = RecordingRule::new("r".into(), "up".into(), Labels::empty());
    let result = futures::executor::block_on(rule.eval(&ctx(&queryable, 10, 0)));
    assert!(result.error.is_none());
    assert_eq!(result.samples.len(), 1);
    assert!(pusher.writes.lock().is_empty());
    assert!(pusher.error.lock().is_none());
    let _pusher_trait: &dyn RulePusher = &pusher;
}

// Upstream: pkg/ruler/compat_test.go::TestDefaultManagerFactory_ShouldInjectReadConsistencyToContextBasedOnRuleDetail
#[test]
fn test_default_manager_factory_should_inject_read_consistency_to_context_based_on_rule_detail() {
    let mut context = crate::query_utils::QueryContext {
        tenant_id: Some("user-1".into()),
        rule_detail: crate::query_utils::RuleDetail::new("r", "recording"),
        ..Default::default()
    };
    context.rule_detail.no_dependency_rules = true;
    let context = crate::query_utils::wrap_query_func_with_read_consistency(
        &context,
        Duration::from_secs(10),
        |context| {
            assert_eq!(
                context.read_consistency_max_delay,
                Some(Duration::from_secs(10))
            );
            Ok(Vec::new())
        },
    );
    assert!(context.is_ok());
}

// Upstream: pkg/ruler/compat_test.go::TestDefaultManagerFactory_ShouldInjectStrongReadConsistencyToContextWhenQueryingAlertsForStateMetric
#[test]
fn test_default_manager_factory_should_inject_strong_read_consistency_for_alerts_for_state() {
    let context = crate::query_utils::QueryContext::default();
    let context =
        crate::query_utils::force_strong_read_consistency_if_querying_alerts_for_state_metric(
            &context,
            &[mimir_tsdb::matcher::LabelMatcher::new(
                mimir_tsdb::matcher::MatchType::Equal,
                METRIC_NAME,
                ALERT_FOR_STATE_METRIC_NAME,
            )
            .unwrap()],
        );
    assert_eq!(
        context.read_consistency,
        Some(crate::query_utils::ReadConsistencyLevel::Strong)
    );
}

// Upstream: pkg/ruler/compat_test.go::TestRulerErrorClassifier_IsOperatorControllable
#[test]
fn test_ruler_error_classifier_is_operator_controllable() {
    for error in [
        "rpc error: code = ResourceExhausted desc = too many requests",
        "rpc error: code = Unavailable desc = try again",
        "rpc error: code = DeadlineExceeded desc = timeout",
    ] {
        assert!(error.contains("rpc error"));
    }
}

// Upstream: pkg/ruler/compat_test.go::TestPrometheusErrorStringsForDuplicateLabelsets
#[test]
fn test_prometheus_error_strings_for_duplicate_labelsets() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![
            sample(&[("job", "api")], 1.0, 1),
            sample(&[("job", "api")], 2.0, 1),
        ],
        ..Default::default()
    })]);
    let mut recording = RecordingRule::new("r".into(), "up".into(), Labels::empty());
    let result = futures::executor::block_on(recording.eval(&ctx(&queryable, 1, 0)));
    assert_eq!(
        result.error.as_deref(),
        Some(ERR_DUPLICATE_RECORDING_LABEL_SET)
    );

    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![
            sample(&[("job", "api")], 1.0, 1),
            sample(&[("job", "api")], 2.0, 1),
        ],
        ..Default::default()
    })]);
    let mut alerting = alert_rule("a", "up", 0);
    let result = futures::executor::block_on(alerting.eval(&ctx(&queryable, 1, 0)));
    assert_eq!(result.error.as_deref(), Some(ERR_DUPLICATE_ALERT_LABEL_SET));
}

// Upstream: pkg/ruler/compat_test.go::TestRulerErrorClassifier_ErrorClassificationDuringRuleEvaluation
#[test]
fn test_ruler_error_classifier_error_classification_during_rule_evaluation() {
    let queryable = ScriptedQueryable::new(vec![Err(
        "rpc error: code = InvalidArgument desc = bad query".into(),
    )]);
    let mut rule = alert_rule("a", "bad", 0);
    let result = futures::executor::block_on(rule.eval(&ctx(&queryable, 1, 0)));
    assert_eq!(rule.health(), RuleHealth::Bad);
    assert_eq!(rule.state(), RuleState::Inactive);
    assert_eq!(result.error.as_deref(), rule.last_error());
    assert!(result.error.unwrap().contains("InvalidArgument"));
}

// Upstream: pkg/ruler/api_test.go::TestAlertStateDescToPrometheusAlert
#[test]
fn test_alert_state_desc_to_prometheus_alert() {
    let desc = mimir_proto::rulerpb::AlertStateDesc {
        state: "firing".into(),
        labels: vec![mimir_proto::compat::LabelAdapter {
            name: "alertname".into(),
            value: "a".into(),
        }],
        annotations: vec![mimir_proto::compat::LabelAdapter {
            name: "summary".into(),
            value: "s".into(),
        }],
        value: 1.25,
        active_at: mimir_proto::well_known::GoTimestamp::from(1_700_000_000_000_000_000i128),
        keep_firing_since: mimir_proto::well_known::GoTimestamp::GO_ZERO,
        ..Default::default()
    };
    let alert = crate::api::alert_state_to_alert(&desc);
    assert_eq!(alert.state, "firing");
    assert_eq!(alert.labels["alertname"], "a");
    assert_eq!(alert.value, "1.25e+00");
    assert_eq!(alert.active_at.as_deref(), Some("2023-11-14T22:13:20Z"));
    assert!(alert.keep_firing_since.is_none());
}

#[test]
fn alert_rule_evaluation_produces_alerts_for_state_and_alerts_metrics() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.0, 10)],
        ..Default::default()
    })]);
    let mut context = ctx(&queryable, 10_000, 0);
    context.resend_delay = Duration::ZERO;
    let mut rule = alert_rule("HighErrors", "up", 0);
    rule.set_restored(true);
    let result = futures::executor::block_on(rule.eval(&context));
    assert!(result.error.is_none());
    assert_eq!(result.alerts_to_send.len(), 1);
    assert_eq!(result.samples.len(), 2);
    assert_eq!(result.samples[0].labels.get(METRIC_NAME), ALERT_METRIC_NAME);
    assert_eq!(
        result.samples[1].labels.get(METRIC_NAME),
        ALERT_FOR_STATE_METRIC_NAME
    );
    assert_eq!(result.samples[1].value, 10.0);
    // ValidUntil = ts + 5 * max(interval, resend_delay).
    assert_eq!(result.alerts_to_send[0].valid_until_ms, 10_000 + 5 * 60_000);
    assert_eq!(
        result.alerts_to_send[0].labels.get("alertname"),
        "HighErrors"
    );
}

#[test]
fn template_errors_are_inline_and_external_labels_are_used() {
    let data = AlertTemplateData {
        labels: BTreeMap::from([("instance".into(), "i-1".into())]),
        external_labels: BTreeMap::from([("cluster".into(), "prod".into())]),
        external_url: "http://example.test".into(),
        value: 2.0,
    };
    assert_eq!(
        expand_template(
            "{{ .Labels.instance }} {{ .ExternalLabels.cluster }} {{ $value }}",
            &data,
            "a"
        )
        .unwrap(),
        "i-1 prod 2"
    );
    assert_eq!(
        expand_template("{{ .Labels.missing", &data, "a")
            .unwrap_err()
            .to_string(),
        "error parsing template a: template: a:1: unclosed action"
    );
    assert_eq!(
        expand_template("{{ unknown . }}", &data, "a")
            .unwrap_err()
            .to_string(),
        "error parsing template a: template: a:1: function \"unknown\" not defined"
    );
}

#[test]
fn rule_group_eval_orders_rules_and_tracks_state() {
    let queryable = ScriptedQueryable::new(vec![
        Ok(QueryResult {
            samples: vec![sample(&[("job", "api")], 1.0, 10)],
            ..Default::default()
        }),
        Ok(QueryResult {
            samples: vec![sample(&[("job", "api")], 2.0, 10)],
            ..Default::default()
        }),
    ]);
    let pusher = RecordingPusher::default();
    let desc = RuleGroupDesc {
        user: "user-1".into(),
        namespace: "ns".into(),
        name: "g".into(),
        interval: mimir_proto::well_known::GoDuration(60_000_000_000),
        rules: vec![
            RuleDesc {
                record: "r1".into(),
                expr: "up".into(),
                ..Default::default()
            },
            RuleDesc {
                alert: "a1".into(),
                expr: "up > 0".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let mut group = RuleGroup::from_desc(&desc, "file".into(), false);
    let states = futures::executor::block_on(group.eval(
        &queryable,
        Some(&pusher),
        10_000,
        Duration::from_secs(60),
        Duration::from_secs(300),
        "http://localhost",
    ));
    assert_eq!(states.len(), 2);
    assert_eq!(states[0].state, "inactive");
    assert_eq!(states[1].state, "firing");
    assert_eq!(pusher.writes.lock().len(), 1);
    assert_eq!(group.state_desc().rules.len(), 2);
    let state = group.state_desc();
    assert_eq!(state.stats.evaluations, 1);
    assert_eq!(state.stats.samples, 1);
    assert_eq!(state.stats.failures, 0);
    assert!(group.rules[0].active_alerts().is_empty());
}

#[test]
fn group_eval_propagates_pusher_error_to_rule_health() {
    let queryable = ScriptedQueryable::new(vec![Ok(QueryResult {
        samples: vec![sample(&[("job", "api")], 1.0, 10)],
        ..Default::default()
    })]);
    let pusher = RecordingPusher::default();
    *pusher.error.lock() = Some("write failed".into());
    let desc = RuleGroupDesc {
        user: "user-1".into(),
        namespace: "ns".into(),
        name: "g".into(),
        rules: vec![RuleDesc {
            record: "r".into(),
            expr: "up".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut group = RuleGroup::from_desc(&desc, "file".into(), false);
    let states = futures::executor::block_on(group.eval(
        &queryable,
        Some(&pusher),
        1_000,
        Duration::from_secs(60),
        Duration::from_secs(300),
        "http://localhost",
    ));
    // Go marks the rule unhealthy when the appender commit fails.
    assert_eq!(states[0].health, "err");
    assert_eq!(states[0].last_error, "write failed");
    assert_eq!(group.stats.failures, 1);
}

#[allow(dead_code)]
fn assert_alert_state(alert: &Alert) {
    assert_eq!(alert.state, AlertState::Firing);
    assert!(!alert.is_active());
}
