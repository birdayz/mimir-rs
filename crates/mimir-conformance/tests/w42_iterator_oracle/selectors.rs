//! Instant/range selector cases, including MemoryConsumptionTracker parity.

use super::*;
use mimir_conformance::oracle::ensure_go_oracle_built;
use mimir_querier::batch::new_chunk_merge_iterator_owned;

fn instant_cases() -> Vec<InstantCase> {
    let dense = SeriesJson {
        labels: metric_labels(),
        samples: vec![sample(0, 1.0), sample(1_000, 2.0), sample(2_000, 3.0)],
        histograms: Vec::new(),
    };
    let sparse = SeriesJson {
        labels: metric_labels(),
        samples: vec![sample(0, 1.0), sample(15_000, 2.0)],
        histograms: Vec::new(),
    };
    let mixed = vec![
        SeriesJson {
            labels: metric_labels(),
            samples: vec![sample(0, 1.0), sample(1_000, 2.0)],
            histograms: Vec::new(),
        },
        SeriesJson {
            labels: labels("metric", "b"),
            samples: Vec::new(),
            histograms: vec![hist(0, 0, 1.0, 1.0), hist(1_000, 0, 2.0, 3.0)],
        },
    ];
    let smooth_schema = vec![SeriesJson {
        labels: metric_labels(),
        samples: Vec::new(),
        histograms: vec![
            hist(0, 0, 1.0, 1.0),
            HistJson {
                t: 1_000,
                schema: -53,
                count_bits: bits(1.0),
                sum_bits: bits(1.0),
                positive_spans: vec![SpanJson {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets_bits: vec![bits(1.0)],
                custom_values_bits: vec![bits(5.0), bits(10.0)],
                ..Default::default()
            },
        ],
    }];
    vec![
        InstantCase {
            name: "dense".into(),
            series: vec![dense.clone()],
            start_t: 0,
            end_t: 2_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "sparse".into(),
            series: vec![sparse.clone()],
            start_t: 0,
            end_t: 20_000,
            interval: 10_000,
            lookback: 1_000,
            ..Default::default()
        },
        InstantCase {
            name: "lookback0".into(),
            series: vec![dense.clone()],
            start_t: 0,
            end_t: 2_000,
            interval: 1_000,
            lookback: 0,
            ..Default::default()
        },
        InstantCase {
            name: "instant".into(),
            series: vec![dense.clone()],
            start_t: 1_000,
            end_t: 1_000,
            interval: 1,
            instant: true,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "specials".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: vec![
                    sample(0, -0.0),
                    sample(1_000, f64::NAN),
                    sample(2_000, f64::INFINITY),
                ],
                histograms: Vec::new(),
            }],
            start_t: 0,
            end_t: 3_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "offset_at".into(),
            series: vec![dense],
            start_t: 0,
            end_t: 2_000,
            interval: 1_000,
            lookback: 5_000,
            offset: 500,
            timestamp: Some(1_000),
            ..Default::default()
        },
        InstantCase {
            name: "return_ts".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: vec![sample(0, 1.0), sample(1_000, 2.0)],
                histograms: Vec::new(),
            }],
            start_t: 0,
            end_t: 1_000,
            interval: 1_000,
            lookback: 5_000,
            return_sample_timestamps: true,
            ..Default::default()
        },
        InstantCase {
            name: "mixed".into(),
            series: mixed,
            start_t: 0,
            end_t: 1_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "smoothed_stale_right".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: vec![
                    sample(0, 10.0),
                    sample(1_000, f64::from_bits(0x7ff0000000000002)),
                ],
                histograms: Vec::new(),
            }],
            start_t: 500,
            end_t: 500,
            interval: 1,
            lookback: 5_000,
            smoothed: true,
            ..Default::default()
        },
        InstantCase {
            name: "smoothed_schema".into(),
            series: smooth_schema,
            start_t: 500,
            end_t: 500,
            interval: 1,
            lookback: 5_000,
            smoothed: true,
            ..Default::default()
        },
        InstantCase {
            name: "stale_left".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: vec![
                    sample(0, f64::from_bits(0x7ff0000000000002)),
                    sample(2_000, 2.0),
                ],
                histograms: Vec::new(),
            }],
            start_t: 1_000,
            end_t: 1_000,
            interval: 1,
            instant: true,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "stale_exact".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: vec![
                    sample(0, f64::from_bits(0x7ff0000000000002)),
                    sample(2_000, 2.0),
                ],
                histograms: Vec::new(),
            }],
            start_t: 0,
            end_t: 0,
            interval: 1,
            instant: true,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "histogram_sum_stale".into(),
            series: vec![SeriesJson {
                labels: metric_labels(),
                samples: Vec::new(),
                histograms: vec![
                    HistJson {
                        t: 0,
                        schema: 0,
                        count_bits: bits(1.0),
                        sum_bits: bits(f64::from_bits(0x7ff0000000000002)),
                        positive_spans: vec![SpanJson {
                            offset: 0,
                            length: 1,
                        }],
                        positive_buckets_bits: vec![bits(1.0)],
                        ..Default::default()
                    },
                    hist(1_000, 0, 2.0, 3.0),
                ],
            }],
            start_t: 500,
            end_t: 500,
            interval: 1,
            instant: true,
            lookback: 5_000,
            ..Default::default()
        },
    ]
}

impl Default for InstantCase {
    fn default() -> Self {
        Self {
            name: String::new(),
            series: Vec::new(),
            start_t: 0,
            end_t: 0,
            interval: 1,
            instant: false,
            lookback: 0,
            offset: 0,
            timestamp: None,
            return_sample_timestamps: false,
            return_sample_timestamps_preserve_histograms: false,
            smoothed: false,
            memory_limit: 0,
        }
    }
}

#[test]
fn w42_instant_vector_selector_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    let cases = instant_cases();
    let expected = oracle_instant(&cases);
    let mut actual = Vec::new();
    for case in &cases {
        actual.push(instant_rust(case, case.memory_limit));
    }
    assert_eq!(actual, expected);
}

fn range_cases() -> Vec<RangeCase> {
    let dense = SeriesJson {
        labels: metric_labels(),
        samples: (0..10).map(|i| sample(i * 1_000, i as f64 + 1.0)).collect(),
        histograms: Vec::new(),
    };
    let sparse = SeriesJson {
        labels: metric_labels(),
        samples: vec![sample(0, 1.0), sample(15_000, 2.0)],
        histograms: Vec::new(),
    };
    let mixed = vec![
        SeriesJson {
            labels: metric_labels(),
            samples: vec![sample(0, 1.0), sample(1_000, 2.0)],
            histograms: Vec::new(),
        },
        SeriesJson {
            labels: labels("metric", "b"),
            samples: Vec::new(),
            histograms: vec![hist(0, 0, 1.0, 1.0), hist(1_000, 0, 2.0, 3.0)],
        },
    ];
    let funcs = [
        "rate",
        "increase",
        "delta",
        "count_over_time",
        "sum_over_time",
        "avg_over_time",
        "min_over_time",
        "max_over_time",
    ];
    let mut cases = Vec::new();
    for func in funcs {
        cases.push(RangeCase {
            name: format!("dense_{func}"),
            series: vec![dense.clone()],
            start_t: 5_000,
            end_t: 9_000,
            interval: 1_000,
            range: 4_000,
            lookback: 5_000,
            func: func.into(),
            bisect: true,
            ..Default::default()
        });
    }
    cases.push(RangeCase {
        name: "sparse_sum".into(),
        series: vec![sparse],
        start_t: 0,
        end_t: 20_000,
        interval: 10_000,
        range: 1_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "mixed_rate".into(),
        series: mixed,
        start_t: 500,
        end_t: 500,
        interval: 1,
        range: 1_000,
        lookback: 5_000,
        func: "rate".into(),
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "large_count".into(),
        series: vec![SeriesJson {
            labels: metric_labels(),
            samples: (0..5_000)
                .map(|i| sample(i * 1_000, (i % 97) as f64))
                .collect(),
            histograms: Vec::new(),
        }],
        start_t: 4_100_000,
        end_t: 4_100_000,
        interval: 1,
        instant: true,
        range: 4_200_000,
        lookback: 5_000,
        func: "count_over_time".into(),
        bisect: true,
        ..Default::default()
    });

    // Counter reset, NaN, and stale markers exercise the range function's float path.
    let counter_reset = vec![SeriesJson {
        labels: metric_labels(),
        samples: vec![
            sample(0, 10.0),
            sample(1_000, 20.0),
            sample(2_000, 5.0),
            sample(3_000, 15.0),
        ],
        histograms: Vec::new(),
    }];
    for func in ["rate", "increase", "delta"] {
        cases.push(RangeCase {
            name: format!("counter_reset_{func}"),
            series: counter_reset.clone(),
            start_t: 3_000,
            end_t: 3_000,
            interval: 1,
            instant: true,
            range: 3_000,
            lookback: 5_000,
            func: func.into(),
            ..Default::default()
        });
    }
    cases.push(RangeCase {
        name: "nan_sum_over_time".into(),
        series: vec![SeriesJson {
            labels: metric_labels(),
            samples: vec![sample(0, 1.0), sample(1_000, f64::NAN), sample(2_000, 3.0)],
            histograms: Vec::new(),
        }],
        start_t: 2_000,
        end_t: 2_000,
        interval: 1,
        instant: true,
        range: 2_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "stale_sum_over_time".into(),
        series: vec![SeriesJson {
            labels: metric_labels(),
            samples: vec![
                sample(0, 1.0),
                sample(1_000, f64::from_bits(0x7ff0000000000002)),
                sample(2_000, 3.0),
            ],
            histograms: Vec::new(),
        }],
        start_t: 2_000,
        end_t: 2_000,
        interval: 1,
        instant: true,
        range: 2_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "histogram_sum_stale".into(),
        series: vec![SeriesJson {
            labels: metric_labels(),
            samples: Vec::new(),
            histograms: vec![
                hist(0, 0, 1.0, 1.0),
                HistJson {
                    t: 1_000,
                    schema: 0,
                    count_bits: bits(1.0),
                    sum_bits: bits(f64::from_bits(0x7ff0000000000002)),
                    positive_spans: vec![SpanJson {
                        offset: 0,
                        length: 1,
                    }],
                    positive_buckets_bits: vec![bits(1.0)],
                    ..Default::default()
                },
                hist(2_000, 0, 2.0, 3.0),
            ],
        }],
        start_t: 2_000,
        end_t: 2_000,
        interval: 1,
        instant: true,
        range: 2_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        ..Default::default()
    });
    cases
}

impl Default for RangeCase {
    fn default() -> Self {
        Self {
            name: String::new(),
            series: Vec::new(),
            start_t: 0,
            end_t: 0,
            interval: 1,
            instant: false,
            range: 1,
            lookback: 0,
            offset: 0,
            timestamp: None,
            func: String::new(),
            smoothed: false,
            anchored: false,
            counter_aware: false,
            bisect: false,
        }
    }
}

#[test]
fn w42_range_vector_function_matches_go_oracle_including_memory_limits() {
    ensure_go_oracle_built().expect("go-oracle");
    let cases = range_cases();
    let expected = oracle_range(&cases);
    let mut actual = Vec::new();
    for (case, want) in cases.iter().zip(&expected) {
        let mut got = range_rust(case, 0, true);
        if case.bisect && !want.limits.is_empty() {
            for limit in &want.limits {
                let run = range_rust(case, limit.limit, false);
                assert_eq!(
                    run.rejected, limit.rejected,
                    "rejection counter for limit {}",
                    limit.limit
                );
                assert_eq!(run.err.is_empty(), limit.ok, "ok for limit {}", limit.limit);
                got.limits.push(LimitRun {
                    limit: limit.limit,
                    ok: run.err.is_empty(),
                    err: run.err,
                    rejected: run.rejected,
                    peak: run.peak,
                    current: run.current,
                    by_source: run.by_source,
                });
            }
        }
        actual.push(got);
    }
    assert_eq!(actual, expected);
}

#[test]
fn w42_batch_bulk_matches_go_oracle_flattened_replay() {
    ensure_go_oracle_built().expect("go-oracle");
    let xor = chunk(
        "xor",
        0,
        20_000,
        (0..20).map(|i| sample(i * 1_000, i as f64)).collect(),
    );
    let cases = vec![BatchCase {
        labels: metric_labels(),
        chunks: vec![xor],
        ops: vec![
            op("next"),
            batch(3),
            op("next"),
            batch_st(5),
            seek(10_000),
            batch(4),
        ],
    }];
    let expected = oracle_batch_results(&cases);
    let mut got = Vec::new();
    for case in &cases {
        let mut iterator = new_chunk_merge_iterator_owned(
            labels_from_json(&case.labels),
            case.chunks.iter().map(build_chunk).collect(),
        );
        got.push(BatchResultJson {
            ops: run_ops(iterator.as_mut(), &case.ops),
        });
    }
    let flatten = |results: &[BatchResultJson]| -> Vec<ValueJson> {
        results[0]
            .ops
            .iter()
            .flat_map(|op| op.samples.clone())
            .collect()
    };
    assert_eq!(flatten(&got), flatten(&expected));
}
