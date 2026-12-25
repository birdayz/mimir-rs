//! Regression tests for Go-oracle divergences found by Wave 4 Tier-1
//! differential hunting.

mod engine_unit_support;

use std::sync::Arc;

use engine_unit_support::*;
use mimir_promql::engine::{Engine, EngineOpts, Queryable, StaticSeries};
use mimir_promql::labels::Labels;

fn queryable(series: Vec<Box<dyn mimir_promql::engine::StorageSeriesTrait>>) -> Arc<dyn Queryable> {
    Arc::new(StaticSeries::new(series))
}

fn metric_series(
    name: &str,
    extra: &[(&str, &str)],
    points: &[(i64, f64)],
) -> Box<dyn mimir_promql::engine::StorageSeriesTrait> {
    let mut pairs = vec![("__name__", name)];
    pairs.extend_from_slice(extra);
    Box::new(mimir_promql::engine::StorageSeries::from_points(
        Labels::from_pairs(pairs),
        points,
        &[],
    ))
}

#[test]
fn binop_and_math_drop_name_matches_prometheus() {
    let q = queryable(vec![
        metric_series("m", &[("job", "a"), ("inst", "i1")], &[(0, 5.0)]),
        metric_series("other", &[("job", "a"), ("inst", "i1")], &[(0, 7.0)]),
        metric_series(
            "infmetric",
            &[("job", "a"), ("inst", "i1")],
            &[(0, 1.0e308)],
        ),
    ]);
    let engine = Engine::new(EngineOpts {
        enable_delayed_name_removal: true,
        ..EngineOpts::default()
    });

    for expr in ["m + other", "m + on(job) other", "infmetric - infmetric"] {
        let vector = as_vector(instant(&engine, q.clone(), expr, 0));
        assert_eq!(vector.len(), 1, "{expr}");
        assert!(
            !vector[0].drop_name,
            "{expr}: arithmetic must not set DropName"
        );
        assert_eq!(vector[0].metric.get("__name__"), "", "{expr}");
    }

    let vector = as_vector(instant(&engine, q.clone(), "m > bool 2", 0));
    assert!(vector[0].drop_name, "bool comparison sets DropName");

    let vector = as_vector(instant(&engine, q.clone(), "m == 5", 0));
    assert!(
        !vector[0].drop_name,
        "filter comparison keeps DropName false"
    );
    assert_eq!(vector[0].metric.get("__name__"), "m");

    let vector = as_vector(instant(&engine, q, "m + ignoring(inst) other", 0));
    assert_eq!(vector[0].metric.get("__name__"), "");
}

#[test]
fn holt_winters_alias_is_available_to_the_default_engine_parser() {
    let q = queryable(vec![metric_series(
        "m",
        &[("job", "a")],
        &[(0, 1.0), (60_000, 3.0), (120_000, 2.0), (180_000, 5.0)],
    )]);
    let engine = Engine::new(EngineOpts {
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });
    let value = instant(&engine, q, "holt_winters(m[2m], 0.5, 0.5)", 180_000);
    let vector = as_vector(value);
    assert_eq!(vector.len(), 1);
    assert_eq!(vector[0].f, 5.0);
}

#[test]
fn parse_errors_render_go_style_messages() {
    let engine = Engine::new(EngineOpts::default());
    for (expr, want) in [
        (
            "sqrt(-1)",
            "1:6: parse error: expected type instant vector in call to function \"sqrt\", got scalar",
        ),
        (
            "sort(0/0)",
            "1:6: parse error: expected type instant vector in call to function \"sort\", got scalar",
        ),
        (
            "topk(1, 0/0)",
            "1:9: parse error: expected type instant vector in aggregation expression, got scalar",
        ),
        (
            "quantile(0.5, 0/0)",
            "1:15: parse error: expected type instant vector in aggregation expression, got scalar",
        ),
        (
            "(m + m) @ 60",
            "1:1: parse error: @ modifier must be preceded by an instant vector selector or range vector selector or a subquery",
        ),
    ] {
        let err = engine
            .new_instant_query(
                Arc::new(StaticSeries::new(Vec::new())),
                None,
                expr,
                0,
            )
            .err()
            .unwrap_or_else(|| panic!("{expr}: expected parse error"));
        assert_eq!(err.to_string(), want, "{expr}");
    }
}

#[test]
fn native_histogram_quantile_uses_go_math() {
    use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
    let h = FloatHistogram {
        counter_reset_hint: CounterResetHint::UnknownCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1.0,
        count: 12.0,
        sum: 4.5,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![4.0, 5.0],
        negative_spans: vec![HistogramSpan {
            offset: 1,
            length: 1,
        }],
        negative_buckets: vec![2.0],
        ..FloatHistogram::default()
    };
    let q = queryable(vec![Box::new(mimir_promql::engine::StorageSeries::new(
        Labels::from_pairs([("__name__", "h"), ("job", "a")]),
        vec![mimir_promql::engine::StorageSample {
            t: 0,
            st: 0,
            f: 0.0,
            h: None,
            fh: Some(h),
        }],
    ))]);
    let engine = Engine::new(EngineOpts::default());
    let vector = as_vector(instant(&engine, q, "histogram_quantile(0.5, h)", 0));
    assert_eq!(vector.len(), 1);
    assert_eq!(vector[0].f, 0.8408964152537146);
}

#[test]
fn histogram_after_a_gap_keeps_its_unknown_reset_hint() {
    use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};
    let warnings = |first_ms: i64| {
        let histogram = |t, count, counter_reset_hint| {
            let h = FloatHistogram {
                counter_reset_hint,
                count,
                zero_count: count,
                ..FloatHistogram::default()
            };
            (t, h)
        };
        let q = queryable(vec![Box::new(
            mimir_promql::engine::StorageSeries::from_points(
                Labels::from_pairs([("__name__", "h")]),
                &[],
                &[
                    histogram(first_ms, 1.0, CounterResetHint::UnknownCounterReset),
                    histogram(165_000, 2.0, CounterResetHint::UnknownCounterReset),
                    histogram(180_000, 1.0, CounterResetHint::CounterReset),
                ],
            ),
        )]);
        let expr = "histogram_count(sum_over_time(h[30s]))";
        let result = Engine::new(EngineOpts::default())
            .new_range_query(q, None, expr, 120_000, 180_000, 60_000)
            .unwrap()
            .exec();
        assert!(result.error().is_none(), "{:?}", result.error());
        result.warnings.count_warnings_and_info().0
    };
    // The first window ends at its sample, so the second one starts with a seek.
    assert_eq!(0, warnings(120_000));
    // The first window has to read the sample at 165s to find its end.
    assert_eq!(1, warnings(110_000));
}
