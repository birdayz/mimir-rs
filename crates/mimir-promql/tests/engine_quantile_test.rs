//! Ported from github.com/prometheus/prometheus/promql/quantile_test.go

#![allow(clippy::excessive_precision)]

use mimir_promql::engine::quantile::{bucket_fraction, bucket_quantile, Bucket};
use mimir_tsdb::chunkenc::{FloatHistogram, HistogramSpan, CUSTOM_BUCKETS_SCHEMA};

fn b(upper_bound: f64, count: f64) -> Bucket {
    Bucket { upper_bound, count }
}

fn close(want: f64, got: f64, epsilon: f64) {
    assert!(
        (want - got).abs() <= epsilon * want.abs().max(got.abs()),
        "want {want}, got {got}"
    );
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/quantile_test.go::TestBucketQuantile_ForcedMonotonicity
fn test_bucket_quantile_forced_monotonicity() {
    for (name, buckets) in [("nil", Vec::new()), ("empty", Vec::new())] {
        for (case_name, q, want) in [
            ("zero", 0.0, f64::NAN),
            ("middle", 0.5, f64::NAN),
            ("one", 1.0, f64::NAN),
            ("NaN", f64::NAN, f64::NAN),
            ("below zero", -1.0, f64::NEG_INFINITY),
            ("above one", 2.0, f64::INFINITY),
        ] {
            let (got, forced, fixed, min_bucket, max_bucket, max_diff) =
                bucket_quantile(q, &mut buckets.clone());
            if want.is_nan() {
                assert!(got.is_nan(), "{name}/{case_name}: got {got}");
            } else {
                assert_eq!(want, got, "{name}/{case_name}");
            }
            assert!(!forced, "{name}/{case_name}");
            assert!(!fixed, "{name}/{case_name}");
            assert_eq!(0.0, min_bucket, "{name}/{case_name}");
            assert_eq!(0.0, max_bucket, "{name}/{case_name}");
            assert_eq!(0.0, max_diff, "{name}/{case_name}");
        }
    }

    struct Case {
        name: &'static str,
        input: Vec<Bucket>,
        expected_forced: bool,
        expected_fixed: bool,
        expected_values: Vec<(f64, f64)>,
    }
    let cases = vec![
        Case {
            name: "simple - monotonic",
            input: vec![
                b(10.0, 10.0),
                b(15.0, 15.0),
                b(20.0, 15.0),
                b(30.0, 15.0),
                b(f64::INFINITY, 15.0),
            ],
            expected_forced: false,
            expected_fixed: false,
            expected_values: vec![(1.0, 15.0), (0.99, 14.85), (0.9, 13.5), (0.5, 7.5)],
        },
        Case {
            name: "simple - non-monotonic middle",
            input: vec![
                b(10.0, 10.0),
                b(15.0, 15.0),
                b(20.0, 15.00000000001), // Simulate the case there's a small imprecision in float64.
                b(30.0, 15.0),
                b(f64::INFINITY, 15.0),
            ],
            expected_forced: false,
            expected_fixed: true,
            expected_values: vec![(1.0, 15.0), (0.99, 14.85), (0.9, 13.5), (0.5, 7.5)],
        },
        Case {
            name: "real example - monotonic",
            input: vec![
                b(1.0, 6454661.3014166197),
                b(5.0, 8339611.2001912938),
                b(10.0, 14118319.2444762159),
                b(25.0, 14130031.5272856522),
                b(50.0, 46001270.3030008152),
                b(64.0, 46008473.8585563600),
                b(80.0, 46008473.8585563600),
                b(100.0, 46008473.8585563600),
                b(250.0, 46008473.8585563600),
                b(1000.0, 46008473.8585563600),
                b(f64::INFINITY, 46008473.8585563600),
            ],
            expected_forced: false,
            expected_fixed: false,
            expected_values: vec![
                (1.0, 64.0),
                (0.99, 49.64475715376406),
                (0.9, 46.39671690938454),
                (0.5, 31.96098248992002),
            ],
        },
        Case {
            name: "real example - non-monotonic",
            input: vec![
                b(1.0, 6454661.3014166225),
                b(5.0, 8339611.2001912957),
                b(10.0, 14118319.2444762159),
                b(25.0, 14130031.5272856504),
                b(50.0, 46001270.3030008227),
                b(64.0, 46008473.8585563824),
                b(80.0, 46008473.8585563898),
                b(100.0, 46008473.8585563824),
                b(250.0, 46008473.8585563824),
                b(1000.0, 46008473.8585563898),
                b(f64::INFINITY, 46008473.8585563824),
            ],
            expected_forced: false,
            expected_fixed: true,
            expected_values: vec![
                (1.0, 64.0),
                (0.99, 49.64475715376406),
                (0.9, 46.39671690938454),
                (0.5, 31.96098248992002),
            ],
        },
        Case {
            name: "real example 2 - monotonic",
            input: vec![
                b(0.005, 9.6),
                b(0.01, 9.688888889),
                b(0.025, 9.755555556),
                b(0.05, 9.844444444),
                b(0.1, 9.888888889),
                b(0.25, 9.888888889),
                b(0.5, 9.888888889),
                b(1.0, 9.888888889),
                b(2.5, 9.888888889),
                b(5.0, 9.888888889),
                b(10.0, 9.888888889),
                b(25.0, 9.888888889),
                b(50.0, 9.888888889),
                b(100.0, 9.888888889),
                b(f64::INFINITY, 9.888888889),
            ],
            expected_forced: false,
            expected_fixed: false,
            expected_values: vec![
                (1.0, 0.1),
                (0.99, 0.03468750000281261),
                (0.9, 0.00463541666671875),
                (0.5, 0.0025752314815104174),
            ],
        },
        Case {
            name: "real example 2 - non-monotonic",
            input: vec![
                b(0.005, 9.6),
                b(0.01, 9.688888889),
                b(0.025, 9.755555556),
                b(0.05, 9.844444444),
                b(0.1, 9.888888889),
                b(0.25, 9.888888889),
                b(0.5, 9.888888889),
                b(1.0, 9.888888889),
                b(2.5, 9.888888889),
                b(5.0, 9.888888889),
                b(10.0, 9.888888889001), // Simulate the case there's a small imprecision in float64.
                b(25.0, 9.888888889),
                b(50.0, 9.888888888999), // Simulate the case there's a small imprecision in float64.
                b(100.0, 9.888888889),
                b(f64::INFINITY, 9.888888889),
            ],
            expected_forced: false,
            expected_fixed: true,
            expected_values: vec![
                (1.0, 0.1),
                (0.99, 0.03468750000281261),
                (0.9, 0.00463541666671875),
                (0.5, 0.0025752314815104174),
            ],
        },
    ];

    for tc in cases {
        for &(q, want) in &tc.expected_values {
            let (got, forced, fixed, _, _, _) = bucket_quantile(q, &mut tc.input.clone());
            assert_eq!(tc.expected_forced, forced, "{}: q={q}", tc.name);
            assert_eq!(tc.expected_fixed, fixed, "{}: q={q}", tc.name);
            close(want, got, 1e-12);
        }
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/quantile_test.go::TestBucketFraction
fn test_bucket_fraction() {
    // Counts are cumulative, with all observations above zero.
    let buckets = vec![b(1.0, 10.0), b(f64::INFINITY, 30.0)];

    let cases: Vec<(&str, Vec<Bucket>, f64, f64, f64)> = vec![
        ("nil/finite bounds", vec![], 0.0, 1.0, f64::NAN),
        ("nil/reversed bounds", vec![], 1.0, 0.0, f64::NAN),
        (
            "nil/infinite bounds",
            vec![],
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::NAN,
        ),
        ("nil/NaN lower bound", vec![], f64::NAN, 1.0, f64::NAN),
        ("nil/NaN upper bound", vec![], 0.0, f64::NAN, f64::NAN),
        ("empty/finite bounds", vec![], 0.0, 1.0, f64::NAN),
        ("empty/reversed bounds", vec![], 1.0, 0.0, f64::NAN),
        (
            "empty/infinite bounds",
            vec![],
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::NAN,
        ),
        ("empty/NaN lower bound", vec![], f64::NAN, 1.0, f64::NAN),
        ("empty/NaN upper bound", vec![], 0.0, f64::NAN, f64::NAN),
        (
            "zero count",
            vec![b(f64::INFINITY, 0.0)],
            0.0,
            1.0,
            f64::NAN,
        ),
        // Interpolation in the first bucket gives 10 * (0.5 - 0) / (1 - 0) = 5
        // out of 30 observations.
        (
            "interpolated fraction",
            buckets.clone(),
            0.0,
            0.5,
            5.0 / 30.0,
        ),
        ("full range", buckets.clone(), 0.0, f64::INFINITY, 1.0),
        ("reversed bounds", buckets, 1.0, 0.0, 0.0),
    ];

    for (name, buckets, lower, upper, want) in cases {
        let got = bucket_fraction(lower, upper, &buckets);
        if want.is_nan() {
            assert!(got.is_nan(), "{name}: got {got}");
        } else if want == 0.0 {
            assert_eq!(0.0, got, "{name}");
        } else {
            close(want, got, 1e-12);
        }
    }
}

fn span(offset: i32, length: u32) -> HistogramSpan {
    HistogramSpan { offset, length }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/quantile_test.go::TestTrimBuckets_HistogramFractionCrossCheck
fn test_trim_buckets_histogram_fraction_cross_check() {
    struct Case {
        name: &'static str,
        h: FloatHistogram,
        thresholds: Vec<f64>,
    }
    let cases = vec![
        Case {
            // Bucket bounds: (-64,-32] (-32,-16] (-16,-8] (-4,-2] (-2,-1] (-0.5,0.5] (0.5,1] (1,2] (2,4] (16,32] (32,64] (64,128].
            name: "exponential, positive and negative buckets, zero bucket, multiple spans, empty buckets",
            h: FloatHistogram {
                schema: 0,
                count: 56.0,
                sum: 113.0,
                zero_threshold: 0.5,
                zero_count: 7.0,
                positive_spans: vec![span(0, 3), span(2, 3)],
                positive_buckets: vec![3.0, 11.0, 2.0, 9.0, 0.0, 6.0],
                negative_spans: vec![span(1, 2), span(1, 3)],
                negative_buckets: vec![4.0, 1.0, 8.0, 0.0, 5.0],
                ..Default::default()
            },
            thresholds: vec![
                f64::NEG_INFINITY,
                -100.0,
                -64.0,
                -32.0,
                -16.0,
                -8.0,
                -4.0,
                -2.0,
                -1.0,
                -0.5,
                -48.0,
                -12.0,
                -6.0,
                -3.0,
                -0.75,
                -0.3,
                0.0,
                0.3,
                0.73,
                1.87,
                3.3,
                12.0,
                100.0,
                0.5,
                1.0,
                2.0,
                4.0,
                16.0,
                32.0,
                64.0,
                128.0,
                200.0,
                f64::INFINITY,
            ],
        },
        Case {
            // Bucket bounds: (-Inf,1] (1,2] (2,4] (8,16] (16,+Inf].
            name: "custom buckets (NHCB), underflow bucket to -Inf and overflow bucket to +Inf",
            h: FloatHistogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                count: 36.0,
                sum: 181.0,
                positive_spans: vec![span(0, 3), span(1, 2)],
                positive_buckets: vec![2.0, 7.0, 5.0, 13.0, 9.0],
                custom_values: vec![1.0, 2.0, 4.0, 8.0, 16.0],
                ..Default::default()
            },
            // Finite negative thresholds fall inside the underflow bucket (-Inf, 1] and are covered by the known divergences below, not here.
            thresholds: vec![
                f64::NEG_INFINITY,
                0.0,
                1.0,
                2.0,
                4.0,
                8.0,
                16.0,
                0.3,
                0.73,
                1.87,
                3.3,
                6.0,
                12.0,
                20.0,
                f64::INFINITY,
            ],
        },
        Case {
            // Bucket bounds: (0.5,0.5946] (0.5946,0.7071] (0.7071,0.8409] (0.8409,1] (1.6818,2] (2,2.3784] (2.3784,2.8284].
            name: "only positive buckets, no zero bucket, multiple spans, empty bucket",
            h: FloatHistogram {
                schema: 2,
                count: 36.0,
                sum: 49.0,
                positive_spans: vec![span(-3, 4), span(3, 3)],
                positive_buckets: vec![1.0, 6.0, 0.0, 9.0, 4.0, 11.0, 5.0],
                ..Default::default()
            },
            thresholds: vec![
                f64::NEG_INFINITY,
                -12.0,
                -1.7,
                0.0,
                0.5,
                1.0,
                2.0,
                0.6,
                0.9,
                1.5,
                2.5,
                3.0,
                f64::INFINITY,
            ],
        },
        Case {
            // Bucket bounds: (-8,-5.6569] (-5.6569,-4] (-2,-1.4142] (-1.4142,-1] (-1,-0.7071].
            name: "only negative buckets, no zero bucket, multiple spans",
            h: FloatHistogram {
                schema: 1,
                count: 29.0,
                sum: -87.0,
                negative_spans: vec![span(0, 3), span(2, 2)],
                negative_buckets: vec![4.0, 9.0, 3.0, 8.0, 5.0],
                ..Default::default()
            },
            thresholds: vec![
                f64::NEG_INFINITY,
                -20.0,
                -8.0,
                -4.0,
                -2.0,
                -1.0,
                -6.0,
                -3.0,
                -1.7,
                -0.9,
                -0.5,
                0.0,
                0.5,
                f64::INFINITY,
            ],
        },
        Case {
            name: "zero bucket only",
            h: FloatHistogram {
                schema: 0,
                count: 9.0,
                sum: 0.4,
                zero_threshold: 0.25,
                zero_count: 9.0,
                ..Default::default()
            },
            thresholds: vec![
                f64::NEG_INFINITY,
                -1.0,
                -0.25,
                0.25,
                -0.1,
                0.0,
                0.1,
                1.0,
                f64::INFINITY,
            ],
        },
    ];

    for tc in cases {
        let total = tc.h.count;
        // Guard against a fixture whose Count does not match its buckets, which
        // would make every comparison below meaningless.
        let bucket_count: f64 = tc.h.all_bucket_iter().map(|b| b.count).sum();
        assert_eq!(total, bucket_count, "test case has an inconsistent Count");

        for x in tc.thresholds {
            let mut lower_hist = tc.h.copy();
            lower_hist.trim_buckets(x, true); // h </ x
            let (fraction_below, annos) = mimir_promql::engine::quantile::histogram_fraction(
                f64::NEG_INFINITY,
                x,
                &tc.h,
                "",
                Default::default(),
            );
            assert!(annos.is_empty(), "{}: x={x}", tc.name);
            if fraction_below == 0.0 {
                assert_eq!(0.0, lower_hist.count, "{}: x={x}", tc.name);
            } else {
                close(fraction_below * total, lower_hist.count, 1e-9);
            }

            let mut upper_hist = tc.h.copy();
            upper_hist.trim_buckets(x, false); // h >/ x
            let (fraction_above, annos) = mimir_promql::engine::quantile::histogram_fraction(
                x,
                f64::INFINITY,
                &tc.h,
                "",
                Default::default(),
            );
            assert!(annos.is_empty(), "{}: x={x}", tc.name);
            if fraction_above == 0.0 {
                assert_eq!(0.0, upper_hist.count, "{}: x={x}", tc.name);
            } else {
                close(fraction_above * total, upper_hist.count, 1e-9);
            }
        }
    }

    let h = FloatHistogram::default();
    let (fraction, annos) = mimir_promql::engine::quantile::histogram_fraction(
        f64::NEG_INFINITY,
        0.5,
        &h,
        "",
        Default::default(),
    );
    assert!(annos.is_empty());
    assert!(fraction.is_nan());
    let mut trimmed = h.copy();
    trimmed.trim_buckets(0.5, true);
    assert_eq!(0.0, trimmed.count);

    // Known, pre-existing divergences between the two operations, asserted here
    // so that a future change to either side fails the test instead of silently
    // changing behaviour.
    struct Divergence {
        name: &'static str,
        h: FloatHistogram,
        x: f64,
        is_upper_trim: bool,
        expected_count: f64,
        expected_fraction: f64,
    }
    let divergences = vec![
        Divergence {
            // TrimBuckets conservatively drops a bucket with an infinite bound,
            // while HistogramFraction credits it to one side, since it treats
            // any bucket straddling zero as having an effective bound of 0.
            name: "threshold inside an infinite-bound bucket (underflow bucket)",
            h: FloatHistogram {
                schema: CUSTOM_BUCKETS_SCHEMA,
                count: 20.0,
                sum: 50.0,
                positive_spans: vec![span(0, 5)],
                positive_buckets: vec![2.0, 3.0, 5.0, 4.0, 6.0],
                custom_values: vec![1.0, 2.0, 4.0, 8.0, 16.0],
                ..Default::default()
            },
            x: -6.0,
            is_upper_trim: false,
            expected_count: 18.0,
            expected_fraction: 1.0,
        },
        Divergence {
            // TrimBuckets decides whether the zero bucket is one-sided from the
            // bucket counts, so an all-empty positive span makes it treat the
            // zero bucket as ending at 0, while HistogramFraction decides from
            // the length of the bucket slices, so the empty span still counts as
            // having positive buckets and the zero bucket keeps straddling 0.
            name: "empty positive bucket, non-empty negative bucket, non-empty zero bucket",
            h: FloatHistogram {
                schema: 0,
                zero_threshold: 0.001,
                zero_count: 3.0,
                count: 8.0,
                sum: -10.0,
                negative_spans: vec![span(0, 1)],
                negative_buckets: vec![5.0],
                positive_spans: vec![span(0, 1)],
                positive_buckets: vec![0.0],
                ..Default::default()
            },
            x: 0.0,
            is_upper_trim: true,
            expected_count: 8.0,
            expected_fraction: 0.8125,
        },
    ];

    for tc in divergences {
        let mut trimmed = tc.h.copy();
        trimmed.trim_buckets(tc.x, tc.is_upper_trim);
        assert_eq!(tc.expected_count, trimmed.count, "{}", tc.name);

        let (lower, upper) = if tc.is_upper_trim {
            (f64::NEG_INFINITY, tc.x)
        } else {
            (tc.x, f64::INFINITY)
        };
        let (fraction, annos) = mimir_promql::engine::quantile::histogram_fraction(
            lower,
            upper,
            &tc.h,
            "",
            Default::default(),
        );
        assert!(annos.is_empty(), "{}", tc.name);
        assert_eq!(tc.expected_fraction, fraction, "{}", tc.name);
    }
}
