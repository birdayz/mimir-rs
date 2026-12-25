//! Regression tests for divergences found by the Go-oracle fuzz suite
//! (crates/mimir-conformance/tests/w5_fuzz_promql_frontend.rs). The expectations below were taken
//! from the upstream Go engines; the tests themselves are pure Rust.

use std::sync::Arc;

use mimir_promql::engine::engine::{Engine, EngineOpts};
use mimir_promql::engine::storage::{
    Sample as StorageSample, Series as StorageSeriesTrait, StaticSeries, StorageSeries,
};
use mimir_promql::engine::value::Value;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::{Labels, LabelsBuilder};

fn labels(name: &str, extra: &[(&str, &str)]) -> Labels {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", name);
    for (k, v) in extra {
        b.set(k, v);
    }
    b.labels()
}

fn series(
    name: &str,
    extra: &[(&str, &str)],
    samples: &[(i64, f64)],
) -> Box<dyn StorageSeriesTrait> {
    let pts = samples
        .iter()
        .map(|&(t, f)| StorageSample {
            t,
            st: 0,
            f,
            h: None,
            fh: None,
        })
        .collect();
    Box::new(StorageSeries::new(labels(name, extra), pts))
}

fn hist(count: f64, hint: CounterResetHint, buckets: Vec<f64>) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: hint,
        schema: 0,
        zero_threshold: 0.001,
        count,
        sum: count,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: buckets.len() as u32,
        }],
        positive_buckets: buckets,
        ..FloatHistogram::default()
    }
}

fn hist_series(
    name: &str,
    extra: &[(&str, &str)],
    h: FloatHistogram,
    t: i64,
) -> Box<dyn StorageSeriesTrait> {
    let pts = vec![StorageSample {
        t,
        st: 0,
        f: 0.0,
        h: None,
        fh: Some(h),
    }];
    Box::new(StorageSeries::new(labels(name, extra), pts))
}

fn engine() -> Engine {
    Engine::new(EngineOpts {
        enable_experimental_functions: true,
        no_step_subquery_interval_fn: Arc::new(|_| 60_000),
        ..EngineOpts::default()
    })
}

fn instant(
    series: Vec<Box<dyn StorageSeriesTrait>>,
    expr: &str,
    t: i64,
) -> mimir_promql::engine::value::QueryResult {
    let q = Arc::new(StaticSeries::new(series));
    let result = engine().new_instant_query(q, None, expr, t).unwrap().exec();
    assert!(result.error.is_none(), "{expr}: {:?}", result.error);
    result
}

fn vector(result: mimir_promql::engine::value::QueryResult) -> Vec<(String, f64)> {
    match result.value.unwrap() {
        Value::Vector(v) => v.into_iter().map(|s| (s.metric.to_string(), s.f)).collect(),
        other => panic!("expected vector, got {other:?}"),
    }
}

#[test]
fn incompatible_binop_info_quotes_the_operator_like_go() {
    let h = hist(4.0, CounterResetHint::UnknownCounterReset, vec![1.0, 3.0]);
    let mut res = instant(vec![hist_series("h", &[], h, 60_000)], "h - 2", 60_000);
    let (_, infos) = res.warnings.as_strings("h - 2", 0, 0);
    assert_eq!(
        infos,
        vec![
            r#"PromQL info: incompatible sample types encountered for binary operator "-": histogram - float (1:1)"#
        ]
    );
}

#[test]
fn limitk_zero_still_evaluates_its_input_and_keeps_the_annotations() {
    let s = vec![series("c", &[], &[(0, 1.0), (60_000, 5.0)])];
    let mut res = instant(s, "limitk(0, rate(c[5m]))", 60_000);
    let (_, infos) = res.warnings.as_strings("", 0, 0);
    assert!(
        infos.iter().any(|i| i.contains("might not be a counter")),
        "{infos:?}"
    );
}

#[test]
fn count_values_value_label_is_stripped_by_a_matching_without_clause() {
    let s = vec![
        series("m", &[("job", "a")], &[(60_000, 7.0)]),
        series("m", &[("job", "b")], &[(60_000, 7.0)]),
    ];
    let v = vector(instant(
        s,
        r#"count_values without (job) ("job", m)"#,
        60_000,
    ));
    assert_eq!(v, vec![("{}".to_string(), 2.0)]);
}

#[test]
fn absent_labels_follow_go_label_builder_semantics() {
    let none: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
    let v = vector(instant(none, r#"absent(nothing{foo=""})"#, 60_000));
    assert_eq!(v, vec![("{}".to_string(), 1.0)]);
    let none: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
    let v = vector(instant(none, r#"absent(nothing{a!="1", a="2"})"#, 60_000));
    assert_eq!(v, vec![(r#"{a="2"}"#.to_string(), 1.0)]);
}

#[test]
fn clamp_min_and_max_use_go_math_min_max_semantics() {
    let s = || vec![series("m", &[], &[(60_000, f64::NEG_INFINITY)])];
    // math.Min(NaN, -Inf) is -Inf in Go: the infinity wins over NaN.
    assert_eq!(
        vector(instant(s(), "clamp_max(m, NaN)", 60_000))[0].1,
        f64::NEG_INFINITY
    );
    let s = vec![series("m", &[], &[(60_000, f64::INFINITY)])];
    assert_eq!(
        vector(instant(s, "clamp_min(m, NaN)", 60_000))[0].1,
        f64::INFINITY
    );
}

#[test]
fn limitk_returns_heap_order_and_topk_breaks_ties_like_go() {
    let s = || {
        vec![
            series("c", &[("i", "1")], &[(60_000, 21.0)]),
            series("c", &[("i", "2")], &[(60_000, 18.0)]),
            series("c", &[("i", "3")], &[(60_000, 18.0)]),
            series("c", &[("i", "4")], &[(60_000, 30.0)]),
        ]
    };
    // container/heap: pushing 18 above 21 sifts it to the root.
    let v = vector(instant(s(), "limitk(2, c)", 60_000));
    assert_eq!(
        v.iter().map(|(_, f)| *f).collect::<Vec<_>>(),
        vec![18.0, 21.0]
    );
    // topk(3): the heap root (the first 18) is the one evicted by 30, so the later tie survives.
    let v = vector(instant(s(), "topk(3, c)", 60_000));
    assert_eq!(
        v.iter().map(|(_, f)| *f).collect::<Vec<_>>(),
        vec![30.0, 21.0, 18.0]
    );
    assert!(v[2].0.contains(r#"i="3""#), "{v:?}");
}

#[test]
fn histogram_sum_adopts_the_gauge_hint_of_any_operand() {
    let s = vec![
        hist_series(
            "h",
            &[("j", "a")],
            hist(4.0, CounterResetHint::UnknownCounterReset, vec![1.0, 3.0]),
            60_000,
        ),
        hist_series(
            "h",
            &[("j", "b")],
            hist(6.0, CounterResetHint::GaugeType, vec![2.0, 4.0]),
            60_000,
        ),
    ];
    let res = instant(s, "sum(h)", 60_000);
    match res.value.unwrap() {
        Value::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(
                v[0].h.as_ref().unwrap().counter_reset_hint,
                CounterResetHint::GaugeType
            );
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn histogram_scaling_compacts_empty_buckets() {
    let h = hist(
        4.0,
        CounterResetHint::UnknownCounterReset,
        vec![0.0, 4.0, 0.0],
    );
    let res = instant(vec![hist_series("h", &[], h, 60_000)], "h * 2", 60_000);
    match res.value.unwrap() {
        Value::Vector(v) => assert_eq!(v[0].h.as_ref().unwrap().positive_buckets, vec![8.0]),
        other => panic!("{other:?}"),
    }
}

#[test]
fn date_functions_wrap_like_go_for_nan_and_infinite_inputs() {
    // int64(NaN) is math.MinInt64 on amd64; Go's time arithmetic then wraps around.
    let s = vec![series("m", &[], &[(60_000, f64::NAN)])];
    assert_eq!(vector(instant(s, "day_of_year(m)", 60_000))[0].1, 339.0);
    let s = vec![series("m", &[], &[(60_000, f64::NEG_INFINITY)])];
    assert_eq!(vector(instant(s, "day_of_month(m)", 60_000))[0].1, 4.0);
}

fn values_of(series: Vec<Box<dyn StorageSeriesTrait>>, expr: &str, t: i64) -> Vec<(i64, f64)> {
    match instant(series, expr, t).value.unwrap() {
        Value::Matrix(m) => m[0].floats.iter().map(|p| (p.t, p.f)).collect(),
        other => panic!("expected matrix, got {other:?}"),
    }
}

#[test]
fn at_modifier_inside_a_subquery_with_at_uses_the_offset_of_the_whole_path() {
    // setOffsetForAtModifier subtracts the offset of the enclosing subqueries. The selector offset
    // is recomputed without them only if the subquery starts at another time than its parent.
    let g = || vec![series("g", &[], &[(0, 1.0), (60_000, 2.0), (300_000, 3.0)])];
    let steps = |f: f64| (1..=5).map(|i| (i * 60_000, f)).collect::<Vec<_>>();
    assert_eq!(values_of(g(), "(g @ 300)[5m:1m] @ 300", 60_000), steps(2.0));
    assert_eq!(values_of(g(), "(g @ 300)[5m:1m] @ 300", 0), steps(3.0));
}

#[test]
fn sort_orders_nan_and_ties_like_go_sort_sort() {
    let s = |values: &[f64]| {
        values
            .iter()
            .enumerate()
            .map(|(i, &v)| series("m", &[("i", &i.to_string())], &[(0, v)]))
            .collect::<Vec<_>>()
    };
    let order = |values: &[f64], expr: &str| {
        vector(instant(s(values), expr, 0))
            .into_iter()
            .map(|(l, _)| l.split('"').nth(3).unwrap().to_string())
            .collect::<Vec<_>>()
            .join("")
    };
    let nan = f64::NAN;
    assert_eq!(order(&[nan, nan, nan], "sort(m)"), "210");
    assert_eq!(order(&[nan, 1.0, nan, 1.0], "sort(m)"), "1320");
    assert_eq!(order(&[nan, 1.0, nan, 1.0], "sort_desc(m)"), "1320");
}

#[test]
fn sort_by_label_uses_the_facette_natsort_order() {
    let s = || {
        vec![
            series("m", &[("x", "a10")], &[(0, 1.0)]),
            series("m", &[("x", "a9")], &[(0, 2.0)]),
            series("m", &[("y", "z")], &[(0, 3.0)]),
        ]
    };
    let values = |expr: &str| {
        vector(instant(s(), expr, 0))
            .into_iter()
            .map(|(_, f)| f)
            .collect::<Vec<_>>()
    };
    // natsort.Compare("", x) and natsort.Compare(x, "") are both false.
    assert_eq!(values(r#"sort_by_label(m, "x")"#), vec![2.0, 1.0, 3.0]);
    assert_eq!(values(r#"sort_by_label_desc(m, "x")"#), vec![3.0, 1.0, 2.0]);
}

#[test]
fn histogram_subtraction_compacts_empty_buckets() {
    let h = hist(4.0, CounterResetHint::UnknownCounterReset, vec![1.0, 3.0]);
    let res = instant(vec![hist_series("h", &[], h, 0)], "h - h", 0);
    match res.value.unwrap() {
        Value::Vector(v) => {
            let h = v[0].h.as_ref().unwrap();
            assert!(h.positive_buckets.is_empty() && h.positive_spans.is_empty());
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn histogram_binop_with_colliding_reset_hints_drops_the_sample() {
    let s = vec![
        hist_series(
            "a",
            &[],
            hist(4.0, CounterResetHint::CounterReset, vec![1.0, 3.0]),
            0,
        ),
        hist_series(
            "b",
            &[],
            hist(6.0, CounterResetHint::NotCounterReset, vec![2.0, 4.0]),
            0,
        ),
    ];
    let mut res = instant(s, "a + b", 0);
    let (warnings, _) = res.warnings.as_strings("a + b", 0, 0);
    assert_eq!(
        warnings,
        vec!["PromQL warning: conflicting counter resets during histogram addition (1:1)"]
    );
    assert!(vector(res).is_empty());
}

#[test]
fn failed_vector_binop_skips_the_match_checks_and_reports_only_the_last_error() {
    let h = || hist(4.0, CounterResetHint::UnknownCounterReset, vec![1.0, 3.0]);
    let s = vec![
        series("f", &[("i", "1"), ("j", "a")], &[(0, 1.0)]),
        series("f", &[("i", "2"), ("j", "a")], &[(0, 1.0)]),
        hist_series("f", &[("i", "3"), ("j", "b")], h(), 0),
        hist_series("h", &[("j", "a")], h(), 0),
        series("h", &[("j", "b")], &[(0, 1.0)]),
    ];
    let mut res = instant(s, "f + on(j) h", 0);
    let (_, infos) = res.warnings.as_strings("f + on(j) h", 0, 0);
    assert_eq!(
        infos,
        vec![
            r#"PromQL info: incompatible sample types encountered for binary operator "+": histogram + float (1:1)"#
        ]
    );
    assert!(vector(res).is_empty());
}

#[test]
fn histogram_sum_keeps_the_buckets_below_an_equality_comparison() {
    // The reset at 60s is visible only in the buckets: count and sum both grow, and the gauge
    // hint stops the stats iterator from detecting it before it drops the buckets.
    let pts = vec![(0, vec![5.0, 1.0]), (60_000, vec![1.0, 6.0])]
        .into_iter()
        .map(|(t, b)| StorageSample {
            t,
            st: 0,
            f: 0.0,
            h: None,
            fh: Some(hist(b.iter().sum(), CounterResetHint::GaugeType, b)),
        })
        .collect();
    let s: Vec<Box<dyn StorageSeriesTrait>> =
        vec![Box::new(StorageSeries::new(labels("h", &[]), pts))];
    let v = vector(instant(s, "histogram_sum(increase(h[2m])) != -Inf", 60_000));
    assert_eq!(v[0].1, 12.999999999999998);
}

#[test]
fn quantile_over_time_orders_signed_zeros_like_go() {
    let s = vec![series(
        "m",
        &[],
        &[(1_000, 0.0), (2_000, -0.0), (3_000, 0.0)],
    )];
    let v = vector(instant(s, "quantile_over_time(0.5, m[10s])", 3_000));
    assert_eq!(v[0].1.to_bits(), (-0.0f64).to_bits());
}

#[test]
fn syntax_error_inside_an_aggregation_names_the_aggregation() {
    let q = Arc::new(StaticSeries::new(Vec::new()));
    let err = engine()
        .new_instant_query(q, None, "sum(a + on(job) group_left (c))", 0)
        .err()
        .unwrap();
    assert_eq!(
        err.to_string(),
        "1:31: parse error: unexpected \")\" in aggregation"
    );
}
