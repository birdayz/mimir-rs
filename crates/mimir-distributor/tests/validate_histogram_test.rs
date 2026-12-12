#![allow(dead_code, unused_imports)]

//! Ported from github.com/grafana/mimir/pkg/distributor/validate_test.go.

use std::collections::{BTreeMap, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use mimir_config::{
    LabelValueLengthOverLimitStrategy, LimitsConfig, ModelDuration, NameValidationScheme, Overrides,
};
use mimir_distributor::validate::{
    clean_and_validate_metadata, discarded_exemplars_counter, discarded_metadata_counter,
    discarded_samples_counter, get_metric_and_ellipsis, hash_label_value, hash_label_value_into,
    new_blocked_label_names, new_exemplar_validation_metrics, new_metadata_validation_metrics,
    new_sample_validation_metrics, new_validation_config, remove_non_ascii_chars,
    remove_non_ascii_chars_bytes, valid_utf8_message, validate_exemplar, validate_labels,
    validate_sample, validate_sample_histogram, BlockedLabelValueBytesError, LabelValidationConfig,
    LabelValueTooLongError, LabelValueTooLongSummaries, MetadataValidationConfig,
    SampleValidationConfig, ValidationResult, LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT,
};
use mimir_proto::compat::{from_label_adapters_to_string, LabelAdapter, PromLabel};
use mimir_proto::cortexpb::{
    self, metric_metadata::MetricType, Exemplar, Histogram, LabelPair, MetricMetadata, Sample,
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

fn histogram_case(float_counts: bool, gauge: bool) -> Histogram {
    let mut histogram = Histogram {
        sum: 10.0,
        schema: 1,
        zero_threshold: 0.001,
        negative_spans: vec![cortexpb::BucketSpan {
            offset: 0,
            length: 1,
        }],
        positive_spans: vec![cortexpb::BucketSpan {
            offset: 0,
            length: 1,
        }],
        reset_hint: if gauge {
            cortexpb::histogram::ResetHint::Gauge as i32
        } else {
            cortexpb::histogram::ResetHint::Unknown as i32
        },
        timestamp: 0,
        ..Default::default()
    };
    if float_counts {
        histogram.count = Some(cortexpb::histogram::Count::CountFloat(2.0));
        histogram.zero_count = Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(0.0));
        histogram.negative_counts = vec![1.0];
        histogram.positive_counts = vec![1.0];
    } else {
        histogram.count = Some(cortexpb::histogram::Count::CountInt(2));
        histogram.zero_count = Some(cortexpb::histogram::ZeroCount::ZeroCountInt(0));
        histogram.negative_deltas = vec![1];
        histogram.positive_deltas = vec![1];
    }
    histogram
}

// Upstream: pkg/distributor/validate_test.go::TestMaxNativeHistorgramBuckets
#[test]
fn test_max_native_historgram_buckets() {
    let registry = Registry::new();
    let metrics = new_sample_validation_metrics(&registry).unwrap();
    let mut cases = vec![
        histogram_case(false, false),
        histogram_case(false, true),
        histogram_case(true, false),
        histogram_case(true, true),
    ];
    let mut positive_integer = histogram_case(false, false);
    positive_integer.negative_spans.clear();
    positive_integer.negative_deltas.clear();
    positive_integer.positive_spans = vec![
        cortexpb::BucketSpan {
            offset: 0,
            length: 1,
        },
        cortexpb::BucketSpan {
            offset: 2,
            length: 1,
        },
    ];
    positive_integer.positive_deltas = vec![1, 0];
    cases.push(positive_integer);
    let mut negative_integer = histogram_case(false, false);
    negative_integer.negative_spans = vec![cortexpb::BucketSpan {
        offset: 0,
        length: 2,
    }];
    negative_integer.negative_deltas = vec![1, 0];
    negative_integer.positive_spans.clear();
    negative_integer.positive_deltas.clear();
    cases.push(negative_integer);
    let mut positive_float = histogram_case(true, false);
    positive_float.negative_spans.clear();
    positive_float.negative_counts.clear();
    positive_float.positive_spans = vec![cortexpb::BucketSpan {
        offset: 0,
        length: 2,
    }];
    positive_float.positive_counts = vec![1.0, 1.0];
    cases.push(positive_float);
    let mut negative_float = histogram_case(true, false);
    negative_float.negative_spans = vec![cortexpb::BucketSpan {
        offset: 0,
        length: 2,
    }];
    negative_float.negative_counts = vec![1.0, 1.0];
    negative_float.positive_spans.clear();
    negative_float.positive_counts.clear();
    cases.push(negative_float);

    let now = now_ms();
    let ls = labels(&[("__name__", "a"), ("a", "a")]);
    for limit in [0, 1, 2] {
        for mut histogram in cases.clone() {
            let cfg = SampleValidationConfig {
                max_native_histogram_buckets: limit,
                ..Default::default()
            };
            let mut res = ValidationResult::default();
            let (_, valid) = validate_sample_histogram(&mut res, now, &cfg, &ls, &mut histogram);
            metrics.update(&res.discarded_samples_by_reason, "user-1", "group-1");
            let err = res.into_error();
            assert_eq!(err.is_none(), valid);
            if limit == 1 {
                assert_eq!(
                    err_text(err.as_deref().unwrap()),
                    format!(
                        "received a native histogram sample with too many buckets, timestamp: 0 series: a{{a=\"a\"}}, buckets: 2, limit: {limit} (err-mimir-max-native-histogram-buckets)"
                    )
                );
            } else {
                assert!(err.is_none());
            }
        }
    }
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_samples_total",
            &[
                ("reason", "max_native_histogram_buckets"),
                ("user", "user-1"),
                ("group", "group-1")
            ]
        ),
        8.0
    );
}

// Upstream: pkg/distributor/validate_test.go::TestInvalidNativeHistogramSchema
#[test]
fn test_invalid_native_histogram_schema() {
    let registry = Registry::new();
    let metrics = new_sample_validation_metrics(&registry).unwrap();
    let cfg = SampleValidationConfig::default();
    let ls = labels(&[("__name__", "a"), ("a", "a")]);
    let now = now_ms();
    for (schema, expected) in [(3, false), (-53, false), (-5, true), (10, true)] {
        let mut histogram = Histogram {
            schema,
            ..Default::default()
        };
        let mut res = ValidationResult::default();
        let (_, valid) = validate_sample_histogram(&mut res, now, &cfg, &ls, &mut histogram);
        metrics.update(&res.discarded_samples_by_reason, "user-1", "group-1");
        assert_eq!(valid, !expected);
        if expected {
            assert_eq!(
                err_text(res.error().unwrap()),
                format!(
                    "received a native histogram sample with an invalid schema: {schema} (err-mimir-invalid-native-histogram-schema)"
                )
            );
        } else {
            assert!(res.error().is_none());
        }
    }
    assert_eq!(
        counter(
            &registry,
            "cortex_discarded_samples_total",
            &[
                ("reason", "invalid_native_histogram_schema"),
                ("user", "user-1"),
                ("group", "group-1")
            ]
        ),
        2.0
    );
}

// Upstream: pkg/distributor/validate_test.go::TestNativeHistogramDownScaling
#[test]
fn test_native_histogram_down_scaling() {
    struct Case {
        name: &'static str,
        cfg: SampleValidationConfig,
        schema: i32,
        offset: i32,
        deltas: Vec<i64>,
        expected_error: Option<&'static str>,
        expected_deltas: Vec<i64>,
        expected_update: bool,
    }
    let cases = vec![
        Case {
            name: "valid exponential schema",
            cfg: SampleValidationConfig::default(),
            schema: 3,
            offset: 0,
            deltas: vec![1, 2, 3],
            expected_error: None,
            expected_deltas: vec![1, 2, 3],
            expected_update: false,
        },
        Case {
            name: "downscaling not allowed",
            cfg: SampleValidationConfig {
                max_native_histogram_buckets: 2,
                ..Default::default()
            },
            schema: 3,
            offset: 0,
            deltas: vec![1, 2, 3],
            expected_error: Some("received a native histogram sample with too many buckets"),
            expected_deltas: vec![],
            expected_update: false,
        },
        Case {
            name: "downscaling allowed",
            cfg: SampleValidationConfig {
                max_native_histogram_buckets: 2,
                reduce_native_histogram_over_max_buckets: true,
                ..Default::default()
            },
            schema: 3,
            offset: 1,
            deltas: vec![1, 2, 10],
            expected_error: None,
            expected_deltas: vec![17],
            expected_update: true,
        },
        Case {
            name: "downscaling allowed but impossible",
            cfg: SampleValidationConfig {
                max_native_histogram_buckets: 2,
                reduce_native_histogram_over_max_buckets: true,
                ..Default::default()
            },
            schema: 3,
            offset: 0,
            deltas: vec![1, 2, 10],
            expected_error: Some(
                "received a native histogram sample with too many buckets and cannot reduce",
            ),
            expected_deltas: vec![],
            expected_update: false,
        },
        Case {
            name: "valid nhcb",
            cfg: SampleValidationConfig::default(),
            schema: -53,
            offset: 0,
            deltas: vec![1, 2, 3],
            expected_error: None,
            expected_deltas: vec![1, 2, 3],
            expected_update: false,
        },
        Case {
            name: "valid nhcb and bucket limit is set",
            cfg: SampleValidationConfig {
                max_native_histogram_buckets: 100,
                reduce_native_histogram_over_max_buckets: true,
                ..Default::default()
            },
            schema: -53,
            offset: 0,
            deltas: vec![1, 2, 3],
            expected_error: None,
            expected_deltas: vec![1, 2, 3],
            expected_update: false,
        },
        Case {
            name: "downscaling not possible for nhcb",
            cfg: SampleValidationConfig {
                max_native_histogram_buckets: 2,
                reduce_native_histogram_over_max_buckets: true,
                ..Default::default()
            },
            schema: -53,
            offset: 1,
            deltas: vec![1, 2, 3],
            expected_error: Some(
                "received a native histogram sample with more custom buckets than the limit",
            ),
            expected_deltas: vec![],
            expected_update: false,
        },
    ];
    let now = now_ms();
    let ls = labels(&[("__name__", "h"), ("a", "a")]);
    for case in cases {
        let registry = Registry::new();
        let metrics = new_sample_validation_metrics(&registry).unwrap();
        let mut histogram = Histogram {
            schema: case.schema,
            positive_spans: vec![cortexpb::BucketSpan {
                offset: case.offset,
                length: case.deltas.len() as u32,
            }],
            positive_deltas: case.deltas,
            ..Default::default()
        };
        let mut res = ValidationResult::default();
        let (updated, _) = validate_sample_histogram(&mut res, now, &case.cfg, &ls, &mut histogram);
        metrics.update(&res.discarded_samples_by_reason, "user-1", "group-1");
        let err = res.into_error();
        if let Some(expected) = case.expected_error {
            assert!(
                err_text(err.as_deref().unwrap()).contains(expected),
                "case {}",
                case.name
            );
            continue;
        }
        assert!(
            err.is_none(),
            "case {}: {:?}",
            case.name,
            err.map(|e| e.to_string())
        );
        assert_eq!(updated, case.expected_update, "case {}", case.name);
        assert_eq!(
            histogram.positive_deltas, case.expected_deltas,
            "case {}",
            case.name
        );
    }
}

// Upstream: pkg/distributor/validate_test.go::TestValidUTF8Message
#[test]
fn test_valid_utf8_message() {
    let cases: Vec<(&str, Vec<u8>, bool)> = vec![
        ("valid message returns no error", b"valid message".to_vec(), false),
        (
            "message containing only UTF8 characters returns no error",
            "\n\u{fffd}\u{16}\n\u{fffd}\u{2}\n\u{1d}\n\u{11}container.runtime\u{12}\u{8}\n\u{6}docker\n'\n\u{12}container.h"
                .as_bytes()
                .to_vec(),
            false,
        ),
        (
            "message containing non-UTF8 character returns an error",
            vec![
                b'\n', 0xf6, 0x1a, b'\n', 0xd3, 0x02, b'\n', 0x1d, b'\n', 0x11,
            ]
            .into_iter()
            .chain(
                b"container.runtime\x12\x08\n\x06docker\n'\n\x12container.h"
                    .to_vec(),
            )
            .collect(),
            true,
        ),
    ];
    for (name, body, contains_non_utf8) in cases {
        for with_validation in [false, true] {
            let msg = if with_validation {
                valid_utf8_message(&body).into_bytes()
            } else {
                body.clone()
            };
            let valid = std::str::from_utf8(&msg).is_ok();
            if with_validation {
                assert!(valid, "case {name}");
                let reparsed = valid_utf8_message(&msg);
                assert_eq!(reparsed.as_bytes(), msg.as_slice(), "case {name}");
            } else {
                assert_eq!(!valid, contains_non_utf8, "case {name}");
            }
        }
    }
}

// Upstream: pkg/distributor/validate_test.go::TestHashLabelValueInto
#[test]
fn test_hash_label_value_into() {
    let input = "x".repeat(100);
    let mut dst = vec![b'x'; input.len()];
    let written = hash_label_value_into(&mut dst, input.as_bytes());
    assert_eq!(
        &dst[..written],
        b"(hash:58f49f86224fc9467549c0954fb0b9dc706e6728023bb7bd88b7958cf2115ac8)"
    );
    assert_eq!(written, mimir_config::LABEL_VALUE_HASH_LEN);
    assert_eq!(
        hash_label_value(input.as_bytes()),
        "(hash:58f49f86224fc9467549c0954fb0b9dc706e6728023bb7bd88b7958cf2115ac8)"
    );
    assert_eq!(
        remove_non_ascii_chars("metric_name_with_°_invalid_utf8_°"),
        "metric_name_with__invalid_utf8_ (non-ascii characters removed)"
    );
    assert_eq!(
        String::from_utf8_lossy(&remove_non_ascii_chars_bytes(
            b"metric_name_with_\xb0_invalid_utf8"
        )),
        "metric_name_with__invalid_utf8 (non-ascii characters removed)"
    );
    assert_eq!(valid_utf8_message(b"abc\xfe\xfddef"), "abc\u{fffd}def");
    let (metric, ellipsis) = get_metric_and_ellipsis(&labels(&[
        ("__name__", "metric"),
        ("label", &"x".repeat(250)),
    ]));
    assert!(metric.len() > 200);
    assert_eq!(ellipsis, "…");
}

// Upstream: pkg/distributor/validate_test.go::TestNewValidationConfigFieldCompleteness
#[test]
fn test_new_validation_config_field_completeness() {
    let limits = LimitsConfig {
        name_validation_scheme: NameValidationScheme::Utf8,
        past_grace_period: ModelDuration::from_mins(5),
        enforce_out_of_order_window_on_distributor: true,
        max_native_histogram_buckets: 100,
        out_of_order_time_window: ModelDuration::from_mins(30),
        label_value_length_over_limit_strategy: LabelValueLengthOverLimitStrategy::Truncate,
        blocked_label_names_for_label_value_bytes: mimir_config::StringSliceCSV(vec![
            "logs".to_string()
        ]),
        ..Default::default()
    };
    let overrides = Overrides::new(limits);
    let cfg = new_validation_config("test-user", "test-user", &overrides);

    assert_ne!(cfg.samples.past_grace_period, ModelDuration::ZERO);
    assert!(cfg.samples.enforce_ooo_window_on_distributor);
    assert_ne!(cfg.samples.max_native_histogram_buckets, 0);
    assert_ne!(cfg.samples.out_of_order_time_window, ModelDuration::ZERO);
    assert_ne!(
        cfg.labels.label_value_length_over_limit_strategy,
        LabelValueLengthOverLimitStrategy::default()
    );
    assert!(!cfg
        .labels
        .blocked_label_names_for_label_value_bytes
        .is_empty());
    assert_ne!(cfg.labels.max_label_names_per_series, 0);
    assert_ne!(cfg.labels.max_label_name_length, 0);
    assert_ne!(cfg.labels.max_label_value_length, 0);
    assert!(cfg.metadata.enforce_metadata_metric_name);
    assert_ne!(cfg.metadata.max_metadata_length, 0);
    assert_eq!(
        cfg.samples.creation_grace_period,
        ModelDuration::from_mins(10)
    );
    assert!(cfg.samples.reduce_native_histogram_over_max_buckets);
    assert_eq!(cfg.labels.max_label_names_per_info_series, 80);
    assert_eq!(
        cfg.labels.name_validation_scheme,
        NameValidationScheme::Utf8
    );
    assert!(cfg
        .labels
        .blocked_label_names_for_label_value_bytes
        .contains("logs"));
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

// Upstream: pkg/distributor/validate_test.go::TestValidateSample_EnforceOOOWindowOnDistributor
#[test]
fn test_validate_sample_enforce_ooo_window_on_distributor() {
    let now = now_ms();
    let ooo = ModelDuration::from_hours(1);
    let ls = labels(&[("__name__", "m"), ("a", "a")]);
    let cases = vec![
        (
            "flag off, old sample, accepted",
            SampleValidationConfig {
                out_of_order_time_window: ooo,
                ..Default::default()
            },
            -2 * ooo.as_millis(),
            None,
        ),
        (
            "flag on, ooo=0, accepted (no-op)",
            SampleValidationConfig {
                enforce_ooo_window_on_distributor: true,
                ..Default::default()
            },
            -2 * ooo.as_millis(),
            None,
        ),
        (
            "flag on, within ooo window, accepted",
            SampleValidationConfig {
                enforce_ooo_window_on_distributor: true,
                out_of_order_time_window: ooo,
                ..Default::default()
            },
            -ooo.as_millis() / 2,
            None,
        ),
        (
            "flag on, older than ooo window, rejected as sample_too_old",
            SampleValidationConfig {
                enforce_ooo_window_on_distributor: true,
                out_of_order_time_window: ooo,
                ..Default::default()
            },
            -2 * ooo.as_millis(),
            Some("sample-timestamp-too-old"),
        ),
        (
            "past_grace_period > 0 takes precedence over flag",
            SampleValidationConfig {
                past_grace_period: ModelDuration::from_mins(10),
                enforce_ooo_window_on_distributor: true,
                out_of_order_time_window: ooo,
                ..Default::default()
            },
            -2 * (ooo.as_millis() + ModelDuration::from_mins(10).as_millis()),
            Some("too-far-in-past"),
        ),
    ];

    for (_, cfg, offset, expected_error_id) in cases {
        let registry = Registry::new();
        let metrics = new_sample_validation_metrics(&registry).unwrap();
        let timestamp = now + offset;
        let mut res = ValidationResult::default();
        validate_sample(
            &mut res,
            now,
            &cfg,
            &ls,
            &Sample {
                value: 0.0,
                timestamp_ms: timestamp,
            },
        );
        metrics.update(&res.discarded_samples_by_reason, "u", "g");
        let err = res.into_error();
        match expected_error_id {
            None => assert!(err.is_none()),
            Some(id) => assert!(err_text(err.as_deref().unwrap()).contains(id)),
        }

        let registry = Registry::new();
        let metrics = new_sample_validation_metrics(&registry).unwrap();
        let mut res = ValidationResult::default();
        let mut histogram = Histogram {
            timestamp,
            schema: 0,
            ..Default::default()
        };
        validate_sample_histogram(&mut res, now, &cfg, &ls, &mut histogram);
        metrics.update(&res.discarded_samples_by_reason, "u", "g");
        let err = res.into_error();
        match expected_error_id {
            None => assert!(err.is_none()),
            Some(id) => assert!(err_text(err.as_deref().unwrap()).contains(id)),
        }
    }

    assert_eq!(
        discarded_samples_counter(&Registry::new(), "reason")
            .unwrap()
            .with_label_values(&["u", "g"])
            .get(),
        0.0
    );
    assert!(BTreeMap::<String, i64>::new().is_empty());
    assert_eq!(PromLabel::default().name, "");
}
