//! Ported upstream tests for `pkg/ruler/rulespb`.

use mimir_proto::compat::{LabelAdapter, PromLabel, PromLabels};
use mimir_proto::rulespb::{
    from_proto, to_proto, FormattedRule, FormattedRuleGroup, RuleDesc, RuleGroupDesc, RuleGroupList,
};
use mimir_proto::well_known::GoDuration;

const NANOS_PER_SEC: i64 = 1_000_000_000;

fn empty_group(name: &str, interval_secs: i64) -> FormattedRuleGroup {
    FormattedRuleGroup {
        name: name.to_string(),
        interval_nanos: interval_secs * NANOS_PER_SEC,
        labels: Vec::new(),
        rules: Vec::new(),
        ..Default::default()
    }
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestProtoConversionShouldBeIdempotent
#[test]
fn upstream_rulespb_test_proto_conversion_should_be_idempotent() {
    let cases = vec![
        (
            "no evaluation delay and no query offset",
            FormattedRuleGroup {
                rules: vec![
                    FormattedRule {
                        record: "test_metric:sum:rate1m".to_string(),
                        expr: "sum(rate(test_metric[1m]))".to_string(),
                        ..Default::default()
                    },
                    FormattedRule {
                        alert: "ThisIsBad".to_string(),
                        expr: "sum(rate(test_metric[2m]))".to_string(),
                        for_nanos: 10 * 60 * NANOS_PER_SEC,
                        ..Default::default()
                    },
                ],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with evaluation delay",
            FormattedRuleGroup {
                evaluation_delay_nanos: 3 * 60 * NANOS_PER_SEC,
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with query offset",
            FormattedRuleGroup {
                query_offset_nanos: 2 * 60 * NANOS_PER_SEC,
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with evaluation delay and source tenants",
            FormattedRuleGroup {
                evaluation_delay_nanos: 3 * 60 * NANOS_PER_SEC,
                source_tenants: vec!["a".to_string(), "b".to_string()],
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with query offset and source tenants",
            FormattedRuleGroup {
                query_offset_nanos: 2 * 60 * NANOS_PER_SEC,
                source_tenants: vec!["a".to_string(), "b".to_string()],
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with evaluation delay and query offset",
            FormattedRuleGroup {
                evaluation_delay_nanos: 3 * 60 * NANOS_PER_SEC,
                query_offset_nanos: 2 * 60 * NANOS_PER_SEC,
                source_tenants: vec!["a".to_string(), "b".to_string()],
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
        (
            "with evaluation delay and source tenants and align of execution time",
            FormattedRuleGroup {
                evaluation_delay_nanos: 3 * 60 * NANOS_PER_SEC,
                align_evaluation_time_on_interval: true,
                source_tenants: vec!["a".to_string(), "b".to_string()],
                rules: vec![FormattedRule {
                    record: "test_metric:sum:rate1m".to_string(),
                    expr: "sum(rate(test_metric[1m]))".to_string(),
                    ..Default::default()
                }],
                ..empty_group("testrules", 0)
            },
        ),
    ];

    for (name, group) in cases {
        let desc = to_proto("user", "namespace", &group);
        let round_tripped = from_proto(&desc);
        let mut expected = group.clone();
        expected.user = "user".to_string();
        expected.namespace = "namespace".to_string();
        assert_eq!(round_tripped, expected, "case {name}");
        let desc2 = to_proto("user", "namespace", &round_tripped);
        assert_eq!(desc2, desc, "case {name} second conversion");
    }
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestToProto
#[test]
fn upstream_rulespb_test_to_proto() {
    const USER: &str = "user-1";
    const NAMESPACE: &str = "namespace";

    let mut group = empty_group("group", 60);
    group.evaluation_delay_nanos = 5 * NANOS_PER_SEC;
    group.query_offset_nanos = 2 * NANOS_PER_SEC;
    group.limit = 10;
    group.labels = vec![
        PromLabel {
            name: "groupKey".to_string(),
            value: "groupValue".to_string(),
        },
        PromLabel {
            name: "groupKey2".to_string(),
            value: "groupValue2".to_string(),
        },
    ];
    group.rules = vec![
        FormattedRule {
            record: "test_metric:sum:rate1m".to_string(),
            expr: "sum(rate(test_metric[1m]))".to_string(),
            labels: vec![PromLabel {
                name: "recordKey".to_string(),
                value: "recordValue".to_string(),
            }],
            annotations: Vec::new(),
            ..Default::default()
        },
        FormattedRule {
            alert: "alert_name".to_string(),
            expr: "test_metric > 0".to_string(),
            labels: vec![PromLabel {
                name: "alertKey".to_string(),
                value: "alertValue".to_string(),
            }],
            annotations: Vec::new(),
            ..Default::default()
        },
    ];

    let actual = to_proto(USER, NAMESPACE, &group);
    let expected = RuleGroupDesc {
        name: "group".to_string(),
        namespace: NAMESPACE.to_string(),
        user: USER.to_string(),
        interval: GoDuration(60 * NANOS_PER_SEC),
        evaluation_delay: GoDuration(5 * NANOS_PER_SEC),
        query_offset: GoDuration(2 * NANOS_PER_SEC),
        source_tenants: Vec::new(),
        align_evaluation_time_on_interval: false,
        labels: vec![
            LabelAdapter::new("groupKey", "groupValue"),
            LabelAdapter::new("groupKey2", "groupValue2"),
        ],
        limit: 10,
        rules: vec![
            RuleDesc {
                record: "test_metric:sum:rate1m".to_string(),
                expr: "sum(rate(test_metric[1m]))".to_string(),
                labels: vec![LabelAdapter::new("recordKey", "recordValue")],
                annotations: Vec::new(),
                ..Default::default()
            },
            RuleDesc {
                alert: "alert_name".to_string(),
                expr: "test_metric > 0".to_string(),
                labels: vec![LabelAdapter::new("alertKey", "alertValue")],
                annotations: Vec::new(),
                ..Default::default()
            },
        ],
        options: Vec::new(),
    };
    assert_eq!(actual, expected);
    let mut expected_round_trip = group.clone();
    expected_round_trip.user = USER.to_string();
    expected_round_trip.namespace = NAMESPACE.to_string();
    assert_eq!(from_proto(&actual), expected_round_trip);

    let mut no_extra = empty_group("group", 60);
    no_extra.limit = 0;
    let actual = to_proto(USER, NAMESPACE, &no_extra);
    assert_eq!(actual.evaluation_delay, GoDuration(0));
    assert_eq!(actual.query_offset, GoDuration(0));
    let mut expected_round_trip = no_extra.clone();
    expected_round_trip.user = USER.to_string();
    expected_round_trip.namespace = NAMESPACE.to_string();
    assert_eq!(from_proto(&actual), expected_round_trip);
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestFromProto
#[test]
fn upstream_rulespb_test_from_proto() {
    const USER: &str = "user-1";
    const NAMESPACE: &str = "namespace";

    let desc = RuleGroupDesc {
        name: "group".to_string(),
        namespace: NAMESPACE.to_string(),
        user: USER.to_string(),
        interval: GoDuration(60 * NANOS_PER_SEC),
        rules: vec![
            RuleDesc {
                record: "test_metric:sum:rate1m".to_string(),
                expr: "sum(rate(test_metric[1m]))".to_string(),
                labels: vec![LabelAdapter::new("recordKey", "recordValue")],
                annotations: Vec::new(),
                ..Default::default()
            },
            RuleDesc {
                alert: "alert_name".to_string(),
                expr: "test_metric > 0".to_string(),
                labels: vec![LabelAdapter::new("alertKey", "alertValue")],
                annotations: Vec::new(),
                ..Default::default()
            },
        ],
        labels: vec![LabelAdapter::new("groupKey", "groupValue")],
        limit: 10,
        ..Default::default()
    };
    let expected = FormattedRuleGroup {
        name: "group".to_string(),
        namespace: NAMESPACE.to_string(),
        user: USER.to_string(),
        interval_nanos: 60 * NANOS_PER_SEC,
        limit: 10,
        labels: vec![PromLabel {
            name: "groupKey".to_string(),
            value: "groupValue".to_string(),
        }],
        rules: vec![
            FormattedRule {
                record: "test_metric:sum:rate1m".to_string(),
                expr: "sum(rate(test_metric[1m]))".to_string(),
                labels: vec![PromLabel {
                    name: "recordKey".to_string(),
                    value: "recordValue".to_string(),
                }],
                annotations: Vec::new(),
                ..Default::default()
            },
            FormattedRule {
                alert: "alert_name".to_string(),
                expr: "test_metric > 0".to_string(),
                labels: vec![PromLabel {
                    name: "alertKey".to_string(),
                    value: "alertValue".to_string(),
                }],
                annotations: Vec::new(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    assert_eq!(from_proto(&desc), expected);
    assert_eq!(to_proto(USER, NAMESPACE, &expected), desc);
}

// Upstream: pkg/ruler/rulespb/compat_test.go::TestFromProto_ZeroEvaluationDelayOrQueryOffsetIsIgnored
#[test]
fn upstream_rulespb_test_from_proto_zero_evaluation_delay_or_query_offset_is_ignored() {
    let zero_delay = RuleGroupDesc {
        name: "testrules".to_string(),
        namespace: "namespace".to_string(),
        user: "user".to_string(),
        evaluation_delay: GoDuration(0),
        rules: vec![RuleDesc {
            record: "test_metric:sum:rate1m".to_string(),
            expr: "sum(rate(test_metric[1m]))".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let group = from_proto(&zero_delay);
    assert_eq!(group.evaluation_delay_nanos, 0);
    assert_eq!(group.query_offset_nanos, 0);
    let round_tripped = to_proto("user", "namespace", &group);
    assert_eq!(round_tripped.evaluation_delay, GoDuration(0));
    assert_eq!(round_tripped.query_offset, GoDuration(0));
}

// Upstream: pkg/ruler/rulespb/custom.go::RuleGroupList.Formatted (custom helper coverage)
#[test]
fn upstream_rulespb_custom_rule_group_list_formatted() {
    let mut first = empty_group("first", 60);
    first.namespace = "ns-a".to_string();
    let mut second = empty_group("second", 30);
    second.namespace = "ns-b".to_string();
    let mut third = empty_group("third", 15);
    third.namespace = "ns-a".to_string();

    let list = RuleGroupList(vec![first.to_proto(), second.to_proto(), third.to_proto()]);
    let formatted = list.formatted();
    assert_eq!(formatted.len(), 2);
    assert_eq!(formatted[0].0, "ns-a");
    assert_eq!(formatted[0].1.len(), 2);
    assert_eq!(formatted[0].1[0].name, "first");
    assert_eq!(formatted[0].1[1].name, "third");
    assert_eq!(formatted[1].0, "ns-b");
    assert_eq!(formatted[1].1.len(), 1);
    assert_eq!(formatted[1].1[0].name, "second");

    let labels = vec![LabelAdapter::new("a", "b")];
    let prom: PromLabels = mimir_proto::compat::from_label_adapters_to_labels(&labels);
    assert_eq!(prom.labels[0].name, "a");
}
