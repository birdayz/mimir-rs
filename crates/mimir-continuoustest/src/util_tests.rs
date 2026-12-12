use std::sync::Arc;

use mimir_proto::compat::PromSampleHistogram;

use super::*;

// Upstream: pkg/continuoustest/util_test.go::TestAlignTimestampToInterval
#[test]
fn test_align_timestamp_to_interval() {
    assert_eq!(30_000, align_timestamp_to_interval(30_000, 10_000));
    assert_eq!(30_000, align_timestamp_to_interval(31_000, 10_000));
    assert_eq!(30_000, align_timestamp_to_interval(39_000, 10_000));
    assert_eq!(40_000, align_timestamp_to_interval(40_000, 10_000));
}

// Upstream: pkg/continuoustest/util_test.go::TestQuerySumWrapsSelectorInOverTimeWindow
#[test]
fn test_query_sum_wraps_selector_in_over_time_window() {
    let metric = "test_metric";
    assert_eq!(
        "sum(max_over_time(test_metric[1s]))",
        query_sum_float(metric)
    );
    assert_eq!(
        "sum(last_over_time(test_metric[1s]))",
        query_sum_hist(metric)
    );
    assert_eq!(
        r#"sum(max_over_time({__name__=~"test_metric.*"}[1s]))"#,
        query_sum_float_fan_out(metric)
    );
    assert_eq!(
        r#"sum(last_over_time({__name__=~"test_metric.*"}[1s]))"#,
        query_sum_hist_fan_out(metric)
    );
}

// Upstream: pkg/continuoustest/util_test.go::TestGetQueryStep
#[test]
fn test_get_query_step() {
    assert_eq!(10_000, get_query_step(0, 3600 * 1000, 10_000));
    assert_eq!(90_000, get_query_step(0, 86400 * 1000, 10_000));
}

fn new_sample_pair(ts: i64, value: f64) -> SamplePair {
    SamplePair {
        timestamp_ms: ts,
        value,
    }
}

fn new_sample_histogram_pair(ts: i64, hist: PromSampleHistogram) -> SampleHistogramPair {
    SampleHistogramPair {
        timestamp_ms: ts,
        histogram: Some(hist),
    }
}

fn test_verify_samples_sum_floats(test_label: &str, now: i64, generate_value: &GenerateValueFunc) {
    struct Case {
        name: &'static str,
        samples: Vec<SamplePair>,
        expected_series: i64,
        expected_step: i64,
        expected_last_matching_idx: i64,
        expected_err: &'static str,
    }
    let cases = vec![
        Case {
            name: "all samples value and timestamp match (1 series)",
            samples: vec![
                new_sample_pair(now + 10_000, generate_value(now + 10_000)),
                new_sample_pair(now + 20_000, generate_value(now + 20_000)),
                new_sample_pair(now + 30_000, generate_value(now + 30_000)),
            ],
            expected_series: 1,
            expected_step: 10_000,
            expected_last_matching_idx: 0,
            expected_err: "",
        },
        Case {
            name: "all samples value and timestamp match (multiple series)",
            samples: vec![
                new_sample_pair(now + 10_000, 5.0 * generate_value(now + 10_000)),
                new_sample_pair(now + 20_000, 5.0 * generate_value(now + 20_000)),
                new_sample_pair(now + 30_000, 5.0 * generate_value(now + 30_000)),
            ],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 0,
            expected_err: "",
        },
        Case {
            name: "missing series",
            samples: vec![
                new_sample_pair(now + 10_000, 4.0 * generate_value(now + 10_000)),
                new_sample_pair(now + 20_000, 4.0 * generate_value(now + 20_000)),
                new_sample_pair(now + 30_000, 4.0 * generate_value(now + 30_000)),
            ],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: -1,
            expected_err: "sample at timestamp .* has value .* while was expecting .*",
        },
        Case {
            name: "missing sample",
            samples: vec![
                new_sample_pair(now + 10_000, 5.0 * generate_value(now + 10_000)),
                new_sample_pair(now + 30_000, 5.0 * generate_value(now + 30_000)),
            ],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 1,
            expected_err: "sample at timestamp .* was expected to have timestamp .*",
        },
        Case {
            name: "2nd last sample unexpected timestamp",
            samples: vec![
                new_sample_pair(now + 10_000, 5.0 * generate_value(now + 10_000)),
                new_sample_pair(now + 21_000, 5.0 * generate_value(now + 21_000)),
                new_sample_pair(now + 30_000, 5.0 * generate_value(now + 30_000)),
            ],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 2,
            expected_err: "sample at timestamp .* was expected to have timestamp .*",
        },
    ];
    for case in cases {
        let matrix = vec![SampleStream {
            values: case.samples,
            ..Default::default()
        }];
        let (idx, err) = verify_samples_sum(
            &matrix,
            case.expected_series,
            case.expected_step,
            generate_value,
            None,
            None,
        );
        assert_eq!(
            case.expected_last_matching_idx, idx,
            "{test_label}: {}",
            case.name
        );
        if case.expected_err.is_empty() {
            assert!(err.is_ok(), "{test_label}: {}: {err:?}", case.name);
        } else {
            let err = err.expect_err("expected error");
            let re = regex_lite(case.expected_err);
            assert!(re.is_match(&err), "{test_label}: {}: {err}", case.name);
        }
    }
}

fn regex_lite(pattern: &str) -> RegexLite {
    // The upstream tests use regexp; implement the three patterns they use.
    RegexLite {
        kind: if pattern.starts_with("sample at timestamp") && pattern.contains("has value") {
            0
        } else if pattern.starts_with("sample at timestamp") {
            1
        } else if pattern.starts_with("histogram at timestamp") && pattern.contains("has sum") {
            2
        } else {
            3
        },
    }
}

struct RegexLite {
    kind: u8,
}

impl RegexLite {
    fn is_match(&self, value: &str) -> bool {
        match self.kind {
            0 => value.contains("sample at timestamp ") && value.contains(" has value "),
            1 => {
                value.contains("sample at timestamp ")
                    && value.contains(" was expected to have timestamp ")
            }
            2 => value.contains("histogram at timestamp ") && value.contains(" has sum "),
            _ => {
                value.contains("histogram at timestamp ")
                    && value.contains(" was expected to have timestamp ")
            }
        }
    }
}

fn test_verify_samples_sum_histograms(
    test_label: &str,
    mut now: i64,
    generate_sample_histogram: &GenerateSampleHistogramFunc,
) {
    if test_label.ends_with("histogram_int_gauge") {
        while generate_histogram_int_value(now + 30_000, true) == 0 {
            now += 1000;
        }
    }
    struct Case {
        name: &'static str,
        histograms: Vec<SampleHistogramPair>,
        expected_series: i64,
        expected_step: i64,
        expected_last_matching_idx: i64,
        expected_err: &'static str,
    }
    let g = |offset: i64, series: i64| {
        new_sample_histogram_pair(
            now + offset,
            generate_sample_histogram(now + offset, series).expect("histogram"),
        )
    };
    let cases = vec![
        Case {
            name: "all histograms match (1 series)",
            histograms: vec![g(10_000, 1), g(20_000, 1), g(30_000, 1)],
            expected_series: 1,
            expected_step: 10_000,
            expected_last_matching_idx: 0,
            expected_err: "",
        },
        Case {
            name: "all histograms match (multiple series)",
            histograms: vec![g(10_000, 5), g(20_000, 5), g(30_000, 5)],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 0,
            expected_err: "",
        },
        Case {
            name: "missing series",
            histograms: vec![g(10_000, 4), g(20_000, 4), g(30_000, 4)],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: -1,
            expected_err: "histogram at timestamp .* has sum .* while was expecting .*",
        },
        Case {
            name: "missing histogram",
            histograms: vec![g(10_000, 5), g(30_000, 5)],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 1,
            expected_err: "histogram at timestamp .* was expected to have timestamp .*",
        },
        Case {
            name: "2nd last histogram unexpected timestamp",
            histograms: vec![g(10_000, 5), g(21_000, 5), g(30_000, 5)],
            expected_series: 5,
            expected_step: 10_000,
            expected_last_matching_idx: 2,
            expected_err: "histogram at timestamp .* was expected to have timestamp .*",
        },
    ];
    for case in cases {
        let matrix = vec![SampleStream {
            histograms: case.histograms,
            ..Default::default()
        }];
        let zero_value: GenerateValueFunc = Box::new(|_| 0.0);
        let (idx, err) = verify_samples_sum(
            &matrix,
            case.expected_series,
            case.expected_step,
            &zero_value,
            Some(generate_sample_histogram),
            None,
        );
        assert_eq!(
            case.expected_last_matching_idx, idx,
            "{test_label}: {}",
            case.name
        );
        if case.expected_err.is_empty() {
            assert!(err.is_ok(), "{test_label}: {}: {err:?}", case.name);
        } else {
            let err = err.expect_err("expected error");
            let re = regex_lite(case.expected_err);
            assert!(re.is_match(&err), "{test_label}: {}: {err}", case.name);
        }
    }
}

// Upstream: pkg/continuoustest/util_test.go::TestVerifySamplesSum
#[test]
fn test_verify_samples_sum() {
    let now = (crate::time::now_millis() / 1000) * 1000;
    let sine: GenerateValueFunc = Box::new(generate_sine_wave_value);
    test_verify_samples_sum_floats("generateSineWaveValue", now, &sine);
    for profile in histogram_profiles_for_write_protocol(&WriteProtocol::Prometheus) {
        let label = format!("generateHistogramValue for {}", profile.type_label);
        test_verify_samples_sum_histograms(&label, now, &profile.generate_sample_histogram);
    }
}

// Upstream: pkg/continuoustest/util_test.go::TestMinTime
#[test]
fn test_min_time() {
    let first = 1_700_000_000_000i64;
    let second = first + 1000;
    assert_eq!(first, min_time(first, second));
    assert_eq!(first, min_time(second, first));
}

// Upstream: pkg/continuoustest/util_test.go::TestMaxTime
#[test]
fn test_max_time() {
    let first = 1_700_000_000_000i64;
    let second = first + 1000;
    assert_eq!(second, max_time(first, second));
    assert_eq!(second, max_time(second, first));
}

// Upstream: pkg/continuoustest/util_test.go::TestRandTime
#[test]
fn test_rand_time() {
    let min = 1_000_000i64;
    let max = 10_000_000i64;
    for _ in 0..100 {
        let actual = rand_time(min, max);
        assert!((min / 1000..=(max / 1000)).contains(&(actual / 1000)));
    }
}

// Upstream: pkg/continuoustest/util_test.go::TestCompareSampleValues
#[test]
fn test_compare_sample_values() {
    assert!(!compare_float_values(
        336157191.999972,
        336157192.000000,
        MAX_COMPARISON_DELTA_FLOAT
    ));
    assert!(compare_float_values(
        336157191.999972,
        336157192.000000,
        MAX_COMPARISON_DELTA_HISTOGRAM
    ));
}

// Upstream: pkg/continuoustest/util_test.go::TestFormatExpectedAndActualValuesComparison
#[test]
fn test_format_expected_and_actual_values_comparison() {
    let now = 1701142000000i64;
    let sine: GenerateValueFunc = Box::new(generate_sine_wave_value);
    let samples = vec![
        new_sample_pair(now + 10_000, generate_sine_wave_value(now + 10_000)),
        new_sample_pair(now + 20_000, generate_sine_wave_value(now + 20_000)),
        new_sample_pair(now + 30_000, generate_sine_wave_value(now + 30_000)),
    ];
    let matrix = vec![SampleStream {
        values: samples,
        ..Default::default()
    }];
    let output = format_expected_and_actual_values_comparison(&matrix, 1, &sine);
    assert_eq!(
        "Timestamp      Expected  Actual
1701142010000 (2023-11-28T03:26:50Z)  1.0865  1.0865
1701142020000 (2023-11-28T03:27:00Z)  1.0489  1.0489
1701142030000 (2023-11-28T03:27:10Z)  1.0219  1.0219
",
        output
    );

    let samples = vec![
        new_sample_pair(now + 10_000, 3.0 * generate_sine_wave_value(now + 10_000)),
        new_sample_pair(
            now + 20_000,
            3.0 * generate_sine_wave_value(now + 20_000) + 1.0,
        ),
        new_sample_pair(now + 30_000, 3.0 * generate_sine_wave_value(now + 30_000)),
    ];
    let matrix = vec![SampleStream {
        values: samples,
        ..Default::default()
    }];
    let output = format_expected_and_actual_values_comparison(&matrix, 3, &sine);
    assert_eq!(
        "Timestamp      Expected  Actual
1701142010000 (2023-11-28T03:26:50Z)  3.2594  3.2594
1701142020000 (2023-11-28T03:27:00Z)  3.1468  4.1468  (value differs!)
1701142030000 (2023-11-28T03:27:10Z)  3.0656  3.0656
",
        output
    );

    let _ = Arc::<()>::new(());
}
