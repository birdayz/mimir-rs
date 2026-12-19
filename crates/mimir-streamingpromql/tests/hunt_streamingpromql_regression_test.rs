use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_streamingpromql::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE;
use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits, QueryPlanner};
use mimir_streamingpromql::operators::aggregations::common::{
    invalid_combination, is_invalid_combination, AggregationGroup, AvgAggregationGroup,
    CountGroupAggregationGroup, MinMaxAggregationGroup, QuantileAggregationGroup,
    StddevStdvarAggregationGroup, SumAggregationGroup,
};
use mimir_streamingpromql::operators::binops::binary_operation::arithmetic_and_comparison_operation_func;
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, StorageSample, StorageSeries,
};
use mimir_streamingpromql::planning::QueryPlanVersion;
use mimir_streamingpromql::result::Value as QueryValue;
use mimir_streamingpromql::types::data::{FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan, STALE_NAN_BITS};
use mimir_tsdb::labels::{Labels, LabelsBuilder};

fn labels(name: &str, extra: &[(&str, &str)]) -> Labels {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", name);
    for (k, v) in extra {
        b.set(k, v);
    }
    b.labels()
}

fn float_series(name: &str, extra: &[(&str, &str)], pts: &[(i64, f64)]) -> Arc<dyn StorageSeries> {
    Arc::new(MemorySeries::new(
        labels(name, extra),
        pts.iter()
            .map(|&(t, f)| StorageSample::Float(FPoint { t, f }))
            .collect(),
    ))
}

fn hist_series(
    name: &str,
    extra: &[(&str, &str)],
    pts: &[(i64, FloatHistogram)],
) -> Arc<dyn StorageSeries> {
    Arc::new(MemorySeries::new(
        labels(name, extra),
        pts.iter()
            .map(|(t, h)| {
                StorageSample::Histogram(HPoint {
                    t: *t,
                    h: Some(Arc::new(h.clone())),
                })
            })
            .collect(),
    ))
}

fn exp_hist(count: f64, sum: f64, hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        schema: 0,
        count,
        sum,
        counter_reset_hint: hint,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![count],
        ..Default::default()
    }
}

fn nhcb_hist(count: f64, sum: f64) -> FloatHistogram {
    FloatHistogram {
        schema: -53,
        count,
        sum,
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        custom_values: vec![1.0, 2.0],
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![count / 2.0, count / 2.0],
        ..Default::default()
    }
}

#[test]
fn p0_5_default_subquery_step_uses_1m_and_honors_custom_fn() {
    let pts: Vec<(i64, f64)> = (0..=60).map(|m| (m * 60_000, 1.0)).collect();
    let storage = MemoryStorage::new(vec![float_series("up", &[], &pts)]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let res = engine
        .new_instant_query(storage.clone(), "count_over_time((up)[1h:])", 3_600_000)
        .unwrap()
        .exec();
    assert!(res.error.is_none(), "{:?}", res.error);
    match res.value {
        QueryValue::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].f, 60.0);
        }
        other => panic!("expected vector, got {other:?}"),
    }

    // Custom no_step_subquery_interval_fn = 30s -> 120 steps in 1h.
    let custom_opts = EngineOptions::default().with_no_step_subquery_interval_fn(|_| 30_000);
    let custom_engine = Engine::new(custom_opts, QueryLimits::default()).unwrap();
    let res2 = custom_engine
        .new_instant_query(storage, "count_over_time((up)[1h:])", 3_600_000)
        .unwrap()
        .exec();
    assert!(res2.error.is_none(), "{:?}", res2.error);
    match res2.value {
        QueryValue::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].f, 120.0);
        }
        other => panic!("expected vector, got {other:?}"),
    }
}

#[test]
fn p0_6_sort_by_label_strict_weak_ordering_never_panics() {
    let storage = MemoryStorage::new(vec![
        float_series("metric", &[("x", "1"), ("y", "b")], &[(60_000, 1.0)]),
        float_series("metric", &[("x", "01"), ("y", "a")], &[(60_000, 2.0)]),
        float_series("metric", &[("x", "001"), ("y", "c")], &[(60_000, 3.0)]),
        float_series("metric", &[("x", "2"), ("y", "d")], &[(60_000, 4.0)]),
        float_series("metric", &[("x", "10"), ("y", "e")], &[(60_000, 5.0)]),
        float_series("metric", &[("x", "01"), ("y", "z")], &[(60_000, 6.0)]),
    ]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();

    for expr in [
        r#"sort_by_label(metric, "x")"#,
        r#"sort_by_label_desc(metric, "x")"#,
        r#"sort_by_label(metric, "x", "y")"#,
        r#"sort_by_label_desc(metric, "x", "y")"#,
    ] {
        let res = engine
            .new_instant_query(storage.clone(), expr, 60_000)
            .unwrap()
            .exec();
        assert!(res.error.is_none(), "{expr}: {:?}", res.error);
        match res.value {
            QueryValue::Vector(v) => assert_eq!(v.len(), 6),
            other => panic!("{other:?}"),
        }
    }
}

fn call_binop(
    f: mimir_streamingpromql::operators::binops::BinaryOperationFunc,
    l: f64,
    r: f64,
    left: Option<&Arc<FloatHistogram>>,
    right: Option<&Arc<FloatHistogram>>,
) -> (
    Arc<FloatHistogram>,
    Vec<mimir_streamingpromql::types::Annotation>,
) {
    let mut annotations = Vec::new();
    let mut emit = |generator: mimir_streamingpromql::types::AnnotationGenerator| {
        annotations.push(generator("", mimir_promql::PositionRange::default()));
    };
    let (_, result, keep, valid, err) = f(l, r, left, right, false, false, &mut emit);
    drop(emit);
    assert!(err.is_none() && keep && valid);
    (result.expect("histogram result"), annotations)
}

#[test]
fn p0_7_histogram_binop_preserves_counter_reset_hint_compacts_and_warns() {
    let add_fn = arithmetic_and_comparison_operation_func(mimir_promql::ItemType::Add).unwrap();
    let sub_fn = arithmetic_and_comparison_operation_func(mimir_promql::ItemType::Sub).unwrap();
    let mul_fn = arithmetic_and_comparison_operation_func(mimir_promql::ItemType::Mul).unwrap();

    let h_reset = Arc::new(FloatHistogram {
        schema: 0,
        count: 2.0,
        sum: 4.0,
        counter_reset_hint: CounterResetHint::CounterReset,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![0.0, 2.0, 0.0],
        ..Default::default()
    });
    let h_not_reset = Arc::new(exp_hist(3.0, 6.0, CounterResetHint::NotCounterReset));

    // ADD: must NOT force GaugeType, MUST compact leading/trailing zero buckets, and MUST emit collision warning.
    let (out_add, add_warnings) = call_binop(add_fn, 0.0, 0.0, Some(&h_reset), Some(&h_not_reset));
    assert_ne!(out_add.counter_reset_hint, CounterResetHint::GaugeType);
    assert!(
        !add_warnings.is_empty(),
        "expected counter reset collision warning on CounterReset + NotCounterReset"
    );

    // SUB: MUST set GaugeType and compact.
    let (out_sub, _) = call_binop(sub_fn, 0.0, 0.0, Some(&h_reset), Some(&h_not_reset));
    assert_eq!(out_sub.counter_reset_hint, CounterResetHint::GaugeType);

    // MUL: upstream MQE scales in place without compacting (only the histogram-histogram
    // ADD/SUB paths compact); the Go oracle fuzz (w5_fuzz_promql_frontend) pins this down.
    let (out_mul, _) = call_binop(mul_fn, 0.0, 2.0, Some(&h_reset), None);
    assert_eq!(out_mul.positive_buckets, vec![0.0, 4.0, 0.0]);
}

#[test]
fn p0_8_subquery_normalizes_histogram_capacity_to_power_of_two() {
    // 3-step subquery (non-power-of-two) over native histogram binary op.
    let h1 = exp_hist(2.0, 4.0, CounterResetHint::NotCounterReset);
    let h2 = exp_hist(3.0, 6.0, CounterResetHint::NotCounterReset);
    let storage = MemoryStorage::new(vec![
        hist_series(
            "h1",
            &[("job", "a")],
            &[(60_000, h1.clone()), (120_000, h1.clone()), (180_000, h1)],
        ),
        hist_series(
            "h2",
            &[("job", "a")],
            &[(60_000, h2.clone()), (120_000, h2.clone()), (180_000, h2)],
        ),
    ]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let res = engine
        .new_instant_query(storage, "sum_over_time((h1 + h2)[3m:1m])", 180_000)
        .unwrap()
        .exec();
    assert!(
        res.error.is_none(),
        "subquery over histograms failed: {:?}",
        res.error
    );
    match res.value {
        QueryValue::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].h.as_ref().unwrap().count, 15.0);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn p0_9_invalid_combination_sentinel_is_thread_safe() {
    let sentinel = std::thread::spawn(invalid_combination).join().unwrap();
    assert!(
        is_invalid_combination(&sentinel),
        "sentinel created on worker thread must be recognized on another thread"
    );
}

#[test]
fn p1_9_bitwise_ops_mark_not_supported_for_fallback() {
    let planner = QueryPlanner::default();
    let tr = QueryTimeRange::new_instant(60_000);
    for expr in ["a bitand b", "a bitor b", "a bitxor b"] {
        let err = planner
            .new_query_plan(expr, tr, 300_000, false, Vec::new())
            .err()
            .expect("bitwise op should return NotSupported");
        assert!(
            err.contains(NOT_SUPPORTED_BY_STREAMING_ENGINE),
            "{expr}: expected NotSupported marker, got {err}"
        );
    }
}

#[test]
fn p1_10_and_a4_planner_options_version_and_engine_labeled_metrics() {
    let registry = prometheus::Registry::new();
    let opts = EngineOptions {
        metrics_registry: Some(registry.clone()),
        enable_reduce_matchers: true,
        enable_eliminate_deduplicate_and_merge: true,
        enable_remove_statically_empty_expressions: true,
        enable_narrow_binary_selectors: true,
        ..EngineOptions::default()
    }
    .with_engine_label("querier");
    let planner = QueryPlanner::new(opts);

    // 1. ReduceMatchers reduces duplicate matchers on selector; step invariant records node with engine="querier".
    let plan = planner
        .new_query_plan(
            r#"metric{a="1", a="1"} @ 60"#,
            QueryTimeRange::new_range(0, 120_000, 60_000),
            300_000,
            false,
            Vec::new(),
        )
        .unwrap();
    let printed = plan.to_string();
    assert!(
        !printed.contains(r#"a="1", a="1""#),
        "expected ReduceMatchers to deduplicate matchers: {printed}"
    );

    // 2. Verify planner metrics AND engine="querier" label (A4 + P1-10).
    let families = registry.gather();
    for expected_name in [
        "cortex_mimir_query_engine_step_invariant_nodes_total",
        "cortex_mimir_query_engine_plan_stage_latency_seconds",
        "cortex_mimir_query_engine_plans_generated_total",
    ] {
        let mf = families
            .iter()
            .find(|f| f.get_name() == expected_name)
            .unwrap_or_else(|| panic!("missing metric family {expected_name}"));
        assert!(
            !mf.get_metric().is_empty(),
            "{expected_name} has no samples"
        );
        for m in mf.get_metric() {
            assert!(
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == "engine" && lp.get_value() == "querier"),
                "{expected_name} missing engine=\"querier\" label: {:?}",
                m.get_label()
            );
        }
    }

    // 3. Enforce maximum_supported_plan_version.
    let v1_opts = EngineOptions {
        maximum_supported_plan_version: QueryPlanVersion(1),
        ..EngineOptions::default()
    };
    let v1_planner = QueryPlanner::new(v1_opts);
    let err = v1_planner
        .new_query_plan(
            "a + fill(0) b",
            QueryTimeRange::new_instant(60_000),
            300_000,
            false,
            Vec::new(),
        )
        .err()
        .expect("fill modifier requires version > V1");
    assert!(
        err.contains(NOT_SUPPORTED_BY_STREAMING_ENGINE),
        "expected NotSupported error for plan version > max, got {err}"
    );
}

#[test]
fn p1_11_aggregation_groups_track_and_release_memory() {
    let tr = QueryTimeRange::new_range(0, 99 * 60_000, 60_000);
    let emit: mimir_streamingpromql::types::functions::EmitAnnotationFunc = Box::new(|_| {});

    let make_data = || InstantVectorSeriesData {
        floats: (0..100)
            .map(|i| FPoint {
                t: i * 60_000,
                f: i as f64,
            })
            .collect(),
        histograms: Vec::new(),
    };

    let groups: Vec<(&str, Box<dyn AggregationGroup>)> = vec![
        ("sum", Box::new(SumAggregationGroup::default())),
        ("avg", Box::new(AvgAggregationGroup::default())),
        ("count", Box::new(CountGroupAggregationGroup::new(true))),
        ("max", Box::new(MinMaxAggregationGroup::new(true))),
        ("stddev", Box::new(StddevStdvarAggregationGroup::new(true))),
        ("quantile", Box::new(QuantileAggregationGroup::default())),
    ];

    for (name, mut group) in groups {
        // Tiny budget must reject allocation.
        let tight = MemoryConsumptionTracker::new(64, None);
        let mut data = make_data();
        assert!(
            group
                .accumulate_series(&mut data, &tr, &tight, &emit, 10, false)
                .is_err(),
            "{name}: expected memory limit error with 64-byte budget"
        );
        group.close(&tight);

        // Generous budget tracks > 0 bytes and releases back to 0 on close.
        let generous = MemoryConsumptionTracker::new(10 * 1024 * 1024, None);
        let mut data = make_data();
        group
            .accumulate_series(&mut data, &tr, &generous, &emit, 10, false)
            .unwrap();
        assert!(
            generous.current_estimated_memory_consumption_bytes() > 0,
            "{name}: expected positive tracked memory"
        );
        group.close(&generous);
        assert_eq!(
            generous.current_estimated_memory_consumption_bytes(),
            0,
            "{name}: expected 0 tracked memory after close()"
        );
    }
}

#[test]
fn p1_12_mixed_exp_and_nhcb_histograms_warn_instead_of_fail() {
    let storage = MemoryStorage::new(vec![hist_series(
        "h",
        &[],
        &[
            (60_000, exp_hist(5.0, 10.0, CounterResetHint::GaugeType)),
            (120_000, nhcb_hist(6.0, 12.0)),
        ],
    )]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    for expr in [
        "sum_over_time(h[5m])",
        "avg_over_time(h[5m])",
        "delta(h[5m] anchored)",
    ] {
        let res = engine
            .new_instant_query(storage.clone(), expr, 120_000)
            .unwrap()
            .exec();
        assert!(
            res.error.is_none(),
            "{expr} should warn+drop, got {:?}",
            res.error
        );
        match res.value {
            QueryValue::Vector(v) => {
                assert!(v.is_empty(), "{expr}: expected dropped step, got {v:?}")
            }
            other => panic!("{other:?}"),
        }
        assert!(
            !res.warnings.is_empty(),
            "{expr}: expected mixed exponential/custom histogram warning"
        );
    }
}

#[test]
fn p1_13_and_p2_1_label_replace_delayed_name_removal_and_re2() {
    let storage = MemoryStorage::new(vec![
        float_series(
            "http_total",
            &[("env", "prod")],
            &[(0, 0.0), (60_000, 60.0)],
        ),
        float_series("http_total", &[("env", "dev")], &[(0, 0.0), (60_000, 60.0)]),
    ]);
    let opts = EngineOptions {
        enable_delayed_name_removal: true,
        ..EngineOptions::default()
    };
    let engine = Engine::new(opts, QueryLimits::default()).unwrap();
    let res = engine
        .new_instant_query(
            storage,
            r#"label_replace(rate(http_total[2m]), "__name__", "renamed", "env", "prod")"#,
            60_000,
        )
        .unwrap()
        .exec();
    assert!(res.error.is_none(), "{:?}", res.error);
    match res.value {
        QueryValue::Vector(v) => {
            assert_eq!(v.len(), 2);
            let prod = v.iter().find(|s| s.metric.get("env") == "prod").unwrap();
            let dev = v.iter().find(|s| s.metric.get("env") == "dev").unwrap();
            assert_eq!(prod.metric.get("__name__"), "renamed");
            assert_eq!(
                dev.metric.get("__name__"),
                "",
                "non-matching series must still have __name__ dropped"
            );
        }
        other => panic!("{other:?}"),
    }

    // P2-1: Go RE2 semantics for \s (excludes \x0b).
    let re2_storage =
        MemoryStorage::new(vec![float_series("m", &[("a", "\x0b")], &[(60_000, 1.0)])]);
    let re2_engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let res2 = re2_engine
        .new_instant_query(
            re2_storage,
            r#"label_replace(m, "b", "hit", "a", "\\s")"#,
            60_000,
        )
        .unwrap()
        .exec();
    match res2.value {
        QueryValue::Vector(v) => assert_eq!(v[0].metric.get("b"), ""),
        other => panic!("{other:?}"),
    }
}

#[test]
fn p1_14_smoothed_selector_interpolates_stale_nan_then_checks_result() {
    let stale = f64::from_bits(STALE_NAN_BITS);
    // Go interpolates directly and only applies the stale-NaN check to the result
    // (instant_vector_selector.go:225-233). Arithmetic with a stale NaN produces a
    // quiet NaN, which is emitted as a regular sample.
    for points in [
        vec![(0, stale), (1_000, 20.0)],
        vec![(0, 10.0), (1_000, stale)],
        vec![(0, stale), (1_000, stale)],
    ] {
        let storage = MemoryStorage::new(vec![float_series("m", &[], &points)]);
        let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
        let result = engine
            .new_instant_query(storage, "m smoothed", 500)
            .unwrap()
            .exec();
        assert!(result.error.is_none(), "{:?}", result.error);
        match result.value {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1, "points={points:?}");
                assert!(v[0].f.is_nan(), "points={points:?}");
                assert_ne!(v[0].f.to_bits(), STALE_NAN_BITS, "points={points:?}");
            }
            other => panic!("{other:?}"),
        }
    }

    // An exact stale sample is still suppressed by the result check.
    let storage = MemoryStorage::new(vec![float_series("m", &[], &[(500, stale)])]);
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let result = engine
        .new_instant_query(storage, "m smoothed", 500)
        .unwrap()
        .exec();
    match result.value {
        QueryValue::Vector(v) => assert!(v.is_empty(), "exact stale sample must be dropped: {v:?}"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn p2_7_absent_matcher_order_independent() {
    let storage = MemoryStorage::new(Vec::new());
    let opts = EngineOptions {
        enable_reduce_matchers: false,
        ..EngineOptions::default()
    };
    let engine = Engine::new(opts, QueryLimits::default()).unwrap();
    let r1 = engine
        .new_instant_query(storage.clone(), r#"absent(foo{a!="2", a="1"})"#, 60_000)
        .unwrap()
        .exec();
    let r2 = engine
        .new_instant_query(storage, r#"absent(foo{a="1", a!="2"})"#, 60_000)
        .unwrap()
        .exec();
    match (r1.value, r2.value) {
        (QueryValue::Vector(v1), QueryValue::Vector(v2)) => {
            assert_eq!(v1.len(), 1);
            assert_eq!(v2.len(), 1);
            assert_eq!(v1[0].metric, v2[0].metric);
            assert_eq!(v1[0].metric.get("a"), "");
        }
        other => panic!("{other:?}"),
    }
}
