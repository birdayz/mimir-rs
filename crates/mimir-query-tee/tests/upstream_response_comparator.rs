//! Ported from github.com/grafana/mimir/tools/querytee/response_comparator_test.go

use std::time::Duration;

use chrono::TimeZone;
use mimir_query_tee::comparator::*;
use mimir_query_tee::ComparisonResult;

fn include_cases(file: &str) -> &'static str {
    match file {
        "matrix" => include_str!("data/response_comparator/TestCompareMatrix.jsonl"),
        "vector" => include_str!("data/response_comparator/TestCompareVector.jsonl"),
        "scalar" => include_str!("data/response_comparator/TestCompareScalar.jsonl"),
        "response" => include_str!("data/response_comparator/TestCompareSamplesResponse.jsonl"),
        _ => "",
    }
}

#[derive(Debug, serde::Deserialize)]
struct V {
    #[allow(dead_code)]
    kind: String,
    str: Option<String>,
    num: Option<f64>,
    int: Option<i64>,
    bool: Option<bool>,
}

#[derive(Debug, serde::Deserialize)]
struct Case {
    name: Option<V>,
    expected: Option<V>,
    actual: Option<V>,
    err: Option<V>,
    tolerance: Option<V>,
    #[serde(rename = "useRelativeError")]
    use_relative_error: Option<V>,
    #[serde(rename = "skipRecentSamples")]
    skip_recent_samples: Option<V>,
    #[serde(rename = "skipSamplesBefore")]
    skip_samples_before: Option<V>,
}

fn cases(file: &str) -> Vec<Case> {
    include_cases(file)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn text(v: &Option<V>) -> String {
    v.as_ref().and_then(|v| v.str.clone()).unwrap_or_default()
}

fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc.with_ymd_and_hms(2099, 1, 2, 3, 4, 5).unwrap() + chrono::Duration::nanoseconds(6)
}

// Upstream: tools/querytee/response_comparator_test.go::TestCompareMatrix
#[test]
fn test_compare_matrix() {
    for case in cases("matrix") {
        let opts = SampleComparisonOptions::default();
        let result = compare_matrix_for_test(
            text(&case.expected).as_bytes(),
            text(&case.actual).as_bytes(),
            now(),
            &opts,
        );
        assert_case(&case, result);
    }
}

// Upstream: tools/querytee/response_comparator_test.go::TestCompareVector
#[test]
fn test_compare_vector() {
    for case in cases("vector") {
        let opts = SampleComparisonOptions::default();
        let result = compare_vector_for_test(
            text(&case.expected).as_bytes(),
            text(&case.actual).as_bytes(),
            now(),
            &opts,
        );
        assert_case(&case, result);
    }
}

// Upstream: tools/querytee/response_comparator_test.go::TestCompareScalar
#[test]
fn test_compare_scalar() {
    for case in cases("scalar") {
        let opts = SampleComparisonOptions::default();
        let result = compare_scalar_for_test(
            text(&case.expected).as_bytes(),
            text(&case.actual).as_bytes(),
            now(),
            &opts,
        );
        assert_case(&case, result);
    }
}

// Upstream: tools/querytee/response_comparator_test.go::TestCompareSamplesResponse
#[test]
fn test_compare_samples_response() {
    let now_t = now();
    for case in cases("response") {
        let opts = SampleComparisonOptions {
            tolerance: case.tolerance.as_ref().and_then(|v| v.num).unwrap_or(0.0),
            use_relative_error: case
                .use_relative_error
                .as_ref()
                .and_then(|v| v.bool)
                .unwrap_or(false),
            skip_recent_samples: Duration::from_nanos(
                case.skip_recent_samples
                    .as_ref()
                    .and_then(|v| v.int)
                    .unwrap_or(0)
                    .max(0) as u64,
            ),
            skip_samples_before: ModelTime(
                case.skip_samples_before
                    .as_ref()
                    .and_then(|v| v.int)
                    .unwrap_or(0),
            ),
            require_exact_error_match: false,
        };
        let comparator = SamplesComparator::new(opts);
        let (result, err) = comparator.compare(
            text(&case.expected).as_bytes(),
            text(&case.actual).as_bytes(),
            now_t,
        );
        match text(&case.err) {
            expected if expected.is_empty() => {
                assert_eq!(
                    result,
                    ComparisonResult::Success,
                    "{}: {:?}",
                    text(&case.name),
                    err
                );
                assert!(err.is_ok(), "{}: {:?}", text(&case.name), err);
            }
            expected => {
                assert_eq!(result, ComparisonResult::Failed, "{}", text(&case.name));
                assert_eq!(
                    err.err().unwrap_or_default(),
                    expected,
                    "{}",
                    text(&case.name)
                );
            }
        }
    }
}

fn assert_case(case: &Case, result: Result<(), String>) {
    let expected = text(&case.err);
    if expected.is_empty() {
        assert!(result.is_ok(), "{}: {:?}", text(&case.name), result);
    } else {
        assert_eq!(
            result.err().unwrap_or_default(),
            expected,
            "{}",
            text(&case.name)
        );
    }
}

// Upstream: tools/querytee/response_comparator_test.go::TestCompareSampleHistogramPair
#[test]
fn test_compare_sample_histogram_pair() {
    let base = SampleHistogramPair {
        timestamp: ModelTime(2),
        histogram: SampleHistogram {
            count: 3.0,
            sum: 4.0,
            buckets: vec![HistogramBucket {
                boundaries: 1,
                lower: 5.0,
                upper: 6.0,
                count: 7.0,
            }],
        },
    };
    type Field = (&'static str, fn(&mut SampleHistogram, f64), &'static str);
    let fields: &[Field] = &[
        ("sum", |h, v| h.sum = v, "sum"),
        ("count", |h, v| h.count = v, "count"),
        (
            "bucket lower boundary",
            |h, v| h.buckets[0].lower = v,
            "buckets",
        ),
        (
            "bucket upper boundary",
            |h, v| h.buckets[0].upper = v,
            "buckets",
        ),
        ("bucket count", |h, v| h.buckets[0].count = v, "buckets"),
    ];
    let cases = &[
        (0.0, false, 123.4, 123.4, false),
        (0.0, false, 123.4, 123.5, true),
        (0.0, false, f64::NAN, f64::NAN, false),
        (0.0, false, f64::INFINITY, f64::INFINITY, false),
        (0.0, false, f64::NEG_INFINITY, f64::NEG_INFINITY, false),
        (0.1, false, 1.2, 1.2999999, false),
        (0.1, false, 1.2, 1.3000001, true),
        (0.1, false, f64::NAN, f64::NAN, false),
        (0.1, false, f64::INFINITY, f64::INFINITY, false),
        (0.1, false, f64::NEG_INFINITY, f64::NEG_INFINITY, false),
        (0.1, true, 1.31, 1.2, false),
        (0.1, true, 0.551, 0.5, true),
    ];
    for &(tolerance, use_relative_error, expected, actual, should_fail) in cases {
        let opts = SampleComparisonOptions {
            tolerance,
            use_relative_error,
            ..Default::default()
        };
        for (name, mutate, kind) in fields {
            let mut exp = base.clone();
            let mut act = base.clone();
            mutate(&mut exp.histogram, expected);
            mutate(&mut act.histogram, actual);
            let result = compare_sample_histogram_pair_for_test(&exp, &act, now(), &opts);
            if should_fail {
                let err = result.err().unwrap_or_default();
                assert!(err.contains(kind), "{name}: {err}");
            } else {
                assert!(result.is_ok(), "{name}: {result:?}");
            }
        }
    }
}
