#![allow(unused_imports)]

//! Ported from github.com/grafana/mimir/pkg/distributor/validate_test.go.

use std::collections::HashMap;

use mimir_config::{
    LabelValueLengthOverLimitStrategy, LimitsConfig, NameValidationScheme, Overrides,
};
use mimir_distributor::validate::{
    clean_and_validate_metadata, discarded_exemplars_counter, discarded_metadata_counter,
    hash_label_value_into, new_blocked_label_names, new_exemplar_validation_metrics,
    new_metadata_validation_metrics, new_sample_validation_metrics, new_validation_config,
    validate_exemplar, validate_labels, BlockedLabelValueBytesError, LabelValidationConfig,
    LabelValueTooLongError, LabelValueTooLongSummaries, MetadataValidationConfig, ValidationResult,
    LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT,
};
use mimir_proto::compat::{from_label_adapters_to_string, LabelAdapter};
use mimir_proto::cortexpb::{
    self, metric_metadata::MetricType, Exemplar, LabelPair, MetricMetadata,
};
use prometheus::Registry;

const DEFAULT_USER_ID: &str = "testUserDefault";
const UTF8_USER_ID: &str = "testUserUTF8";
const TRUNCATING_USER_ID: &str = "truncatingUserID";
const DROPPING_USER_ID: &str = "droppingUserID";

fn labels(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(name, value)| LabelAdapter::new(*name, *value))
        .collect()
}

fn default_limits() -> LimitsConfig {
    LimitsConfig {
        max_label_value_length: 25,
        max_label_name_length: 25,
        max_label_names_per_series: 4,
        max_label_names_per_info_series: 5,
        separate_metrics_group_label: "group".to_string(),
        name_validation_scheme: NameValidationScheme::Legacy,
        ..LimitsConfig::default()
    }
}

fn overrides_for(defaults: LimitsConfig, tenants: HashMap<String, LimitsConfig>) -> Overrides {
    Overrides::with_static_map(defaults, tenants)
}

fn test_overrides() -> Overrides {
    let base = default_limits();
    let mut tenants = HashMap::new();
    for user in [
        DEFAULT_USER_ID,
        UTF8_USER_ID,
        TRUNCATING_USER_ID,
        DROPPING_USER_ID,
    ] {
        let mut limits = base.clone();
        match user {
            UTF8_USER_ID => limits.name_validation_scheme = NameValidationScheme::Utf8,
            TRUNCATING_USER_ID => {
                limits.label_value_length_over_limit_strategy =
                    LabelValueLengthOverLimitStrategy::Truncate;
                limits.max_label_value_length = 75;
            }
            DROPPING_USER_ID => {
                limits.label_value_length_over_limit_strategy =
                    LabelValueLengthOverLimitStrategy::Drop;
                limits.max_label_value_length = 75;
            }
            _ => {}
        }
        tenants.insert(user.to_string(), limits);
    }
    overrides_for(base, tenants)
}

fn cfg_for(overrides: &Overrides, user: &str) -> LabelValidationConfig {
    new_validation_config(user, user, overrides).labels
}

fn validate_labels_err(
    cfg: &LabelValidationConfig,
    ls: &mut [LabelAdapter],
    skip_label_validation: bool,
    skip_label_count_validation: bool,
) -> Option<Box<dyn std::error::Error + Send + Sync>> {
    let mut res = ValidationResult::default();
    validate_labels(
        &mut res,
        cfg,
        ls,
        skip_label_validation,
        skip_label_count_validation,
        None,
        1,
    );
    res.into_error()
}

fn err_text(err: &(dyn std::error::Error + Send + Sync)) -> String {
    err.to_string()
}

fn metric_family(registry: &Registry, name: &str) -> Vec<prometheus::proto::MetricFamily> {
    registry
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == name)
        .collect()
}

fn counter(registry: &Registry, metric: &str, labels: &[(&str, &str)]) -> f64 {
    for family in metric_family(registry, metric) {
        for item in family.get_metric() {
            let mut matched = true;
            for (name, value) in labels {
                if !item
                    .get_label()
                    .iter()
                    .any(|pair| pair.get_name() == *name && pair.get_value() == *value)
                {
                    matched = false;
                    break;
                }
            }
            if matched {
                return item.get_counter().get_value();
            }
        }
    }
    0.0
}

// Upstream: pkg/distributor/validate_test.go::TestValidateLabels
#[test]
fn test_validate_labels() {
    let overrides = test_overrides();
    for scheme in [NameValidationScheme::Legacy, NameValidationScheme::Utf8] {
        let user = match scheme {
            NameValidationScheme::Legacy => DEFAULT_USER_ID,
            NameValidationScheme::Utf8 => UTF8_USER_ID,
            NameValidationScheme::Unset => continue,
        };
        let cfg = cfg_for(&overrides, user);

        let mut ls = labels(&[("team", "a")]);
        assert_eq!(
            err_text(
                validate_labels_err(&cfg, &mut ls, false, false)
                    .as_deref()
                    .unwrap()
            ),
            "received series has no metric name (err-mimir-missing-metric-name)"
        );

        let mut ls = labels(&[("__name__", " "), ("team", "a")]);
        let err = validate_labels_err(&cfg, &mut ls, false, false);
        if scheme == NameValidationScheme::Legacy {
            assert_eq!(
                err_text(err.as_deref().unwrap()),
                "received a series with invalid metric name: ' ' (err-mimir-metric-name-invalid)"
            );
        } else {
            assert!(err.is_none());
        }

        let mut ls = labels(&[("team", "a")]);
        ls[0].name = String::from_utf8_lossy(b"team").into_owned();
        ls[0].value = String::from_utf8_lossy(b"a").into_owned();
        assert!(validate_labels_err(&cfg, &mut ls, false, false).is_some());

        let mut ls = labels(&[("__name__", "valid"), ("foo ", "bar"), ("team", "a")]);
        let err = validate_labels_err(&cfg, &mut ls, false, false);
        if scheme == NameValidationScheme::Legacy {
            assert!(err_text(err.as_deref().unwrap()).contains("invalid label: 'foo '"));
        } else {
            assert!(err.is_none());
        }

        let mut ls = labels(&[("__name__", "valid"), ("team", "c")]);
        assert!(validate_labels_err(&cfg, &mut ls, false, false).is_none());

        let mut ls = labels(&[
            ("__name__", "badLabelName"),
            (
                "this_is_a_really_really_long_name_that_should_cause_an_error",
                "test_value_please_ignore",
            ),
            ("team", "biz"),
        ]);
        let err = err_text(
            validate_labels_err(&cfg, &mut ls, false, false)
                .as_deref()
                .unwrap(),
        );
        assert!(err.contains("label name length exceeds the limit"));
        assert!(err.contains("this_is_a_really_really_long_name_that_should_cause_an_error"));

        let mut ls = labels(&[
            ("__name__", "badLabelValue"),
            (
                "much_shorter_name",
                "test_value_please_ignore_no_really_nothing_to_see_here",
            ),
            ("team", "biz"),
        ]);
        let err = validate_labels_err(&cfg, &mut ls, false, false).unwrap();
        let length_err = err.downcast_ref::<LabelValueTooLongError>().unwrap();
        assert_eq!(length_err.limit, 25);
        assert_eq!(
            length_err.label.value,
            "test_value_please_ignore_no_really_nothing_to_see_here"
        );

        let mut ls = labels(&[
            ("__name__", "foo"),
            ("bar", "baz"),
            ("blip", "blop"),
            ("team", "plof"),
            ("group", "custom label"),
        ]);
        let err = validate_labels_err(&cfg, &mut ls, false, false);
        let text = err_text(err.as_deref().unwrap());
        assert!(text.contains("number of labels exceeds the limit (actual: 5, limit: 4)"));
        assert!(text.contains("max-label-names-per-series"));

        let mut ls = labels(&[
            ("__name__", "foo_info"),
            ("bar", "baz"),
            ("blip", "blop"),
            ("team", "a"),
            ("group", "custom label"),
        ]);
        assert!(validate_labels_err(&cfg, &mut ls, false, false).is_none());

        let mut ls = labels(&[
            ("__name__", "foo_info"),
            ("bar", "baz"),
            ("blip", "blop"),
            ("blap", "blup"),
            ("team", "a"),
            ("group", "custom label"),
            ("extra", "label"),
        ]);
        let text = err_text(
            validate_labels_err(&cfg, &mut ls, false, false)
                .as_deref()
                .unwrap(),
        );
        assert!(text.contains("info series whose number of labels exceeds the limit"));
        assert!(text.contains("max-label-names-per-info-series"));

        let mut ls = labels(&[
            ("__name__", "foo"),
            ("bar", "baz"),
            ("blip", "blop"),
            ("team", "a"),
        ]);
        assert!(validate_labels_err(&cfg, &mut ls, false, true).is_none());

        let mut ls = labels(&[
            ("__name__", "foo"),
            ("invalid%label&name", "bar"),
            ("team", "biz"),
        ]);
        assert!(validate_labels_err(&cfg, &mut ls, true, false).is_none());

        let mut ls = labels(&[("__name__", "foo"), ("label1", "你好"), ("team", "plof")]);
        assert!(validate_labels_err(&cfg, &mut ls, false, false).is_none());

        let mut ls = labels(&[("__name__", "foo"), ("label1", "abc"), ("team", "plof")]);
        assert!(validate_labels_err(&cfg, &mut ls, true, false).is_none());

        let mut ls = labels(&[("__name__", "foo"), ("name😀", "value"), ("team", "b")]);
        let err = validate_labels_err(&cfg, &mut ls, false, false);
        if scheme == NameValidationScheme::Legacy {
            assert!(err_text(err.as_deref().unwrap()).contains("invalid label: 'name😀'"));
        } else {
            assert!(err.is_none());
        }

        let mut ls = labels(&[("__name__", "name😀"), ("team", "b")]);
        let err = validate_labels_err(&cfg, &mut ls, false, false);
        if scheme == NameValidationScheme::Legacy {
            assert_eq!(
                err_text(err.as_deref().unwrap()),
                "received a series with invalid metric name: 'name (non-ascii characters removed)' (err-mimir-metric-name-invalid)"
            );
        } else {
            assert!(err.is_none());
        }
    }

    let trunc_cfg = cfg_for(&overrides, TRUNCATING_USER_ID);
    let mut ls = labels(&[
        ("__name__", "badLabelValueToTruncate"),
        ("much_shorter_name", &"x".repeat(80)),
        ("team", "biz"),
    ]);
    let mut summaries = LabelValueTooLongSummaries::default();
    let mut res = ValidationResult::default();
    assert!(validate_labels(
        &mut res,
        &trunc_cfg,
        &mut ls,
        false,
        false,
        Some(&mut summaries),
        1
    ));
    assert_eq!(
        ls[1].value,
        "xxxx(hash:bd28a84572ce022f806b2cdc3942ce1aaf094d36062b83dc0f7557e0f995b359)"
    );
    assert_eq!(summaries.global_count, 1);

    let drop_cfg = cfg_for(&overrides, DROPPING_USER_ID);
    let mut ls = labels(&[
        ("__name__", "badLabelValueToDrop"),
        ("much_shorter_name", &"x".repeat(80)),
        ("team", "biz"),
    ]);
    let mut summaries = LabelValueTooLongSummaries::default();
    let mut res = ValidationResult::default();
    assert!(validate_labels(
        &mut res,
        &drop_cfg,
        &mut ls,
        false,
        false,
        Some(&mut summaries),
        1
    ));
    assert_eq!(
        ls[1].value,
        "(hash:bd28a84572ce022f806b2cdc3942ce1aaf094d36062b83dc0f7557e0f995b359)"
    );
}

// Upstream: pkg/distributor/validate_test.go::TestLabelValueTooLongSummaries
#[test]
fn test_label_value_too_long_summaries() {
    for strategy in [
        LabelValueLengthOverLimitStrategy::Truncate,
        LabelValueLengthOverLimitStrategy::Drop,
    ] {
        let cfg = LabelValidationConfig {
            max_label_name_length: 1024,
            max_label_names_per_series: 30,
            max_label_names_per_info_series: 80,
            max_label_value_length: 75,
            label_value_length_over_limit_strategy: strategy,
            name_validation_scheme: NameValidationScheme::Legacy,
            blocked_label_names_for_label_value_bytes: Default::default(),
        };
        let mut summaries = LabelValueTooLongSummaries::default();
        for (metric, label_name, value) in [
            ("truncate1", "longvalue1", "x".repeat(100)),
            ("truncate1", "longvalue1", "y".repeat(100)),
            ("truncate1", "longvalue2", "z".repeat(120)),
            ("truncate2", "longvalue2", "w".repeat(90)),
        ] {
            let mut ls = labels(&[("__name__", metric), (label_name, &value)]);
            let mut res = ValidationResult::default();
            assert!(validate_labels(
                &mut res,
                &cfg,
                &mut ls,
                false,
                false,
                Some(&mut summaries),
                1
            ));
        }
        assert_eq!(summaries.global_count, 4);
        assert_eq!(summaries.summaries.len(), 3);
        assert_eq!(summaries.summaries[0].metric, "truncate1");
        assert_eq!(summaries.summaries[0].label, "longvalue1");
        assert_eq!(summaries.summaries[0].count, 2);
        assert_eq!(summaries.summaries[0].sample_value_length, 100);
        assert_eq!(summaries.summaries[1].count, 1);
        assert_eq!(summaries.summaries[1].sample_value_length, 120);
        assert_eq!(summaries.summaries[2].metric, "truncate2");
        assert_eq!(summaries.summaries[2].sample_value_length, 90);
    }

    let mut summaries = LabelValueTooLongSummaries::default();
    for i in 0..(LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT + 5) {
        summaries.measure("metric", &format!("label{i}"), "value");
    }
    assert_eq!(
        summaries.global_count,
        (LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT + 5) as i64
    );
    assert_eq!(
        summaries.summaries.len(),
        LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT
    );
}

// Upstream: pkg/distributor/validate_test.go::TestValidateExemplars
#[test]
fn test_validate_exemplars() {
    let registry = Registry::new();
    let metrics = new_exemplar_validation_metrics(&registry).unwrap();
    let user = "testUser";

    let exemplar = |labels: Vec<LabelPair>, timestamp_ms| Exemplar {
        labels,
        value: 0.0,
        timestamp_ms,
    };
    let pair = |name: &str, value: &str| LabelPair::from_strs(name, value);
    let invalid = vec![
        exemplar(vec![], 0),
        exemplar(vec![pair("", "")], 1000),
        exemplar(vec![pair("foo", "")], 1000),
        exemplar(vec![pair("foo", "bar")], 0),
        exemplar(vec![pair("foo", &"0".repeat(126))], 1000),
    ];
    for item in &invalid {
        assert!(validate_exemplar(&metrics, user, &[], item).is_some());
    }
    let valid = vec![
        exemplar(vec![pair("foo", "bar")], 1000),
        exemplar(vec![pair("foo", ""), pair("traceID", "123abc")], 1000),
    ];
    for item in &valid {
        assert!(validate_exemplar(&metrics, user, &[], item).is_none());
    }

    discarded_exemplars_counter(&registry, "random reason")
        .unwrap()
        .with_label_values(&["different user"])
        .inc();
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_exemplars_total",
            &[("reason", "exemplar_labels_blank"), ("user", user)]
        ),
        2.0
    );
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_exemplars_total",
            &[("reason", "exemplar_labels_missing"), ("user", user)]
        ),
        1.0
    );
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_exemplars_total",
            &[("reason", "exemplar_labels_too_long"), ("user", user)]
        ),
        1.0
    );
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_exemplars_total",
            &[("reason", "exemplar_timestamp_invalid"), ("user", user)]
        ),
        1.0
    );
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_exemplars_total",
            &[("reason", "random reason"), ("user", "different user")]
        ),
        1.0
    );

    metrics.delete_user_metrics(user);
    assert!(metric_family(&registry, "cortex_discarded_exemplars_total")
        .iter()
        .flat_map(|family| family.get_metric())
        .all(|metric| metric
            .get_label()
            .iter()
            .any(|label| label.get_name() == "user" && label.get_value() == "different user")));
}

// Upstream: pkg/distributor/validate_test.go::TestValidateMetadata
#[test]
fn test_validate_metadata() {
    let registry = Registry::new();
    let metrics = new_metadata_validation_metrics(&registry).unwrap();
    let user = "testUser";
    let cfg = MetadataValidationConfig {
        enforce_metadata_metric_name: true,
        max_metadata_length: 22,
    };
    let metadata = |name: &str, help: &str, unit: &str| MetricMetadata {
        r#type: MetricType::Counter as i32,
        metric_family_name: name.to_string(),
        help: help.to_string(),
        unit: unit.to_string(),
    };

    let cases = vec![
        (
            "with a valid config",
            metadata("go_goroutines", "Number of goroutines.", ""),
            None,
            Some(metadata("go_goroutines", "Number of goroutines.", "")),
        ),
        (
            "with no metric name",
            metadata("", "Number of goroutines.", ""),
            Some("received a metric metadata with no metric name"),
            None,
        ),
        (
            "with a long metric name",
            metadata(
                "go_goroutines_and_routines_and_routines",
                "Number of goroutines.",
                "",
            ),
            Some("received a metric metadata whose metric name length exceeds the limit"),
            None,
        ),
        (
            "with a long help",
            metadata(
                "go_goroutines",
                "Number of goroutines that currently exist.",
                "",
            ),
            None,
            Some(metadata("go_goroutines", "Number of goroutines t", "")),
        ),
        (
            "with a long UTF-8 help",
            metadata("go_goroutines", "This help has wchar:日日日", ""),
            None,
            Some(metadata("go_goroutines", "This help has wchar:", "")),
        ),
        (
            "with a long unit",
            metadata(
                "go_goroutines",
                "Number of goroutines.",
                "a_made_up_unit_that_is_really_long",
            ),
            Some("received a metric metadata whose unit name length exceeds the limit"),
            None,
        ),
    ];

    for (_, mut actual, expected_err, expected_metadata) in cases {
        let err = clean_and_validate_metadata(&metrics, &cfg, user, &mut actual);
        match expected_err {
            Some(expected) => assert!(err_text(err.as_deref().unwrap()).contains(expected)),
            None => {
                assert!(err.is_none());
                assert_eq!(Some(actual.clone()), expected_metadata);
            }
        }
    }

    discarded_metadata_counter(&registry, "random reason")
        .unwrap()
        .with_label_values(&["different user"])
        .inc();
    for reason in [
        "metric_name_too_long",
        "missing_metric_name",
        "unit_too_long",
    ] {
        assert_eq!(
            counter(
                &registry,
                "cortex_discarded_metadata_total",
                &[("reason", reason), ("user", user)]
            ),
            1.0
        );
    }
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_metadata_total",
            &[("reason", "random reason"), ("user", "different user")]
        ),
        1.0
    );

    metrics.delete_user_metrics(user);
    assert!(metric_family(&registry, "cortex_discarded_metadata_total")
        .iter()
        .flat_map(|family| family.get_metric())
        .all(|metric| metric
            .get_label()
            .iter()
            .any(|label| label.get_name() == "user" && label.get_value() == "different user")));
}

// Upstream: pkg/distributor/validate_test.go::TestValidateLabelDuplication
#[test]
fn test_validate_label_duplication() {
    let cfg = LabelValidationConfig {
        max_label_name_length: 10,
        max_label_names_per_series: 10,
        max_label_value_length: 10,
        name_validation_scheme: NameValidationScheme::Legacy,
        ..Default::default()
    };
    let mut ls = labels(&[("__name__", "a"), ("__name__", "b")]);
    let expected = format!(
        "received a series with duplicate label name, label: '__name__' series: '{}' (err-mimir-duplicate-label-names)",
        from_label_adapters_to_string(&ls)
    );
    assert_eq!(
        err_text(
            validate_labels_err(&cfg, &mut ls, false, false)
                .as_deref()
                .unwrap()
        ),
        expected
    );

    let mut ls = labels(&[("__name__", "a"), ("a", "a"), ("a", "a")]);
    let expected = format!(
        "received a series with duplicate label name, label: 'a' series: '{}' (err-mimir-duplicate-label-names)",
        from_label_adapters_to_string(&ls)
    );
    assert_eq!(
        err_text(
            validate_labels_err(&cfg, &mut ls, false, false)
                .as_deref()
                .unwrap()
        ),
        expected
    );

    for strategy in [
        LabelValueLengthOverLimitStrategy::Truncate,
        LabelValueLengthOverLimitStrategy::Drop,
    ] {
        let cfg = LabelValidationConfig {
            max_label_name_length: 100,
            max_label_names_per_series: 10,
            max_label_names_per_info_series: 0,
            max_label_value_length: 75,
            name_validation_scheme: NameValidationScheme::Legacy,
            label_value_length_over_limit_strategy: strategy,
            blocked_label_names_for_label_value_bytes: Default::default(),
        };
        let mut ls = labels(&[("__name__", "a"), ("foo", "bar"), ("foo", &"x".repeat(100))]);
        let err = validate_labels_err(&cfg, &mut ls, false, false).unwrap();
        let text = err_text(err.as_ref());
        assert!(text.contains("duplicate label name"));
        assert!(text.contains("foo"));
    }
}

fn blocked_cfg(blocked: &[&str]) -> LabelValidationConfig {
    LabelValidationConfig {
        max_label_name_length: 100,
        max_label_names_per_series: 10,
        max_label_value_length: 100,
        name_validation_scheme: NameValidationScheme::Legacy,
        blocked_label_names_for_label_value_bytes: new_blocked_label_names(
            &blocked
                .iter()
                .map(|name| (*name).to_string())
                .collect::<Vec<_>>(),
        ),
        ..Default::default()
    }
}

// Upstream: pkg/distributor/validate_test.go::TestValidateLabels_BlockedLabelNamesForLabelValueBytes
#[test]
fn test_validate_labels_blocked_label_names_for_label_value_bytes() {
    let user = "testUser";
    let registry = Registry::new();
    let metrics = new_sample_validation_metrics(&registry).unwrap();
    let cfg = blocked_cfg(&["logs"]);
    let mut ls = labels(&[("__name__", "foo"), ("logs", "some log line")]);

    let mut res = ValidationResult::default();
    assert!(!validate_labels(
        &mut res, &cfg, &mut ls, false, false, None, 1
    ));
    metrics.update(&res.discarded_samples_by_reason, user, "");
    assert_eq!(
        res.error()
            .unwrap()
            .downcast_ref::<BlockedLabelValueBytesError>()
            .unwrap(),
        &BlockedLabelValueBytesError {
            label_name: "logs".to_string(),
            series: from_label_adapters_to_string(&ls),
        }
    );
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_samples_total",
            &[
                ("reason", "label_value_bytes_blocked_label"),
                ("user", user),
                ("group", "")
            ]
        ),
        1.0
    );

    let cfg = blocked_cfg(&["logs"]);
    let mut ls = labels(&[("__name__", "foo"), ("team", "a")]);
    assert!(validate_labels_err(&cfg, &mut ls, false, false).is_none());

    let cfg = blocked_cfg(&[]);
    let mut ls = labels(&[("__name__", "foo"), ("logs", "some log line")]);
    assert!(validate_labels_err(&cfg, &mut ls, false, false).is_none());

    let mut cfg = blocked_cfg(&["logs"]);
    cfg.max_label_value_length = 5;
    let mut ls = labels(&[
        ("__name__", "foo"),
        ("logs", "a value that is definitely too long"),
    ]);
    let err = validate_labels_err(&cfg, &mut ls, false, false).unwrap();
    assert_eq!(
        err.downcast_ref::<BlockedLabelValueBytesError>().unwrap(),
        &BlockedLabelValueBytesError {
            label_name: "logs".to_string(),
            series: from_label_adapters_to_string(&ls),
        }
    );
}

// Upstream: pkg/distributor/validate_test.go::TestNewBlockedLabelNames
#[test]
fn test_new_blocked_label_names() {
    assert!(new_blocked_label_names(&[]).is_empty());
    let names = vec!["logs".to_string(), "message".to_string()];
    let set = new_blocked_label_names(&names);
    assert!(set.contains("logs"));
    assert!(set.contains("message"));
    assert!(!set.contains("other"));
}

// Upstream: pkg/distributor/validate_test.go::TestValidateLabel_UseAfterRelease
#[test]
fn test_validate_label_use_after_release() {
    let mut ls = labels(&[("__name__", "value_longer_than_maxLabelValueLength")]);
    let cfg = LabelValidationConfig {
        max_label_name_length: 25,
        max_label_value_length: 5,
        name_validation_scheme: NameValidationScheme::Utf8,
        ..Default::default()
    };
    let err = validate_labels_err(&cfg, &mut ls, true, true).unwrap();
    let length_err = err
        .downcast_ref::<LabelValueTooLongError>()
        .unwrap()
        .clone();
    let rendered = length_err.to_string();

    ls[0].value = "forbidden_value".to_string();
    ls[0].name = "forbidden_name".to_string();

    assert_eq!(
        rendered,
        "received a series whose label value length of 37 exceeds the limit of 5, label: '__name__', value: 'value_longer_than_maxLabelValueLength' (truncated) series: 'value_longer_than_maxLabelValueLength' (err-mimir-label-value-too-long). To adjust the related per-tenant limit, configure -validation.max-length-label-value, or contact your service administrator."
    );
}
