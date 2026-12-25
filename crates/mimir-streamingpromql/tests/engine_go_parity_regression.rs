//! Queries on which the engine once differed from Go Mimir. Expected results come from the Go engine;
//! `mqe_regression_queries_match_go` in mimir-conformance runs the same shapes against it.

use std::sync::Arc;

use mimir_streamingpromql::engine::{Engine, EngineOptions, QueryLimits};
use mimir_streamingpromql::operators::selectors::{
    MemorySeries, MemoryStorage, StorageSample, StorageSeries,
};
use mimir_streamingpromql::result::{QueryResult, Value};
use mimir_streamingpromql::types::data::{FPoint, HPoint};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;

fn floats(labels: &[(&str, &str)], points: &[(i64, f64)]) -> Arc<dyn StorageSeries> {
    Arc::new(MemorySeries::new(
        Labels::from_pairs(labels.iter().copied()),
        points
            .iter()
            .map(|&(t, f)| StorageSample::Float(FPoint { t, f }))
            .collect(),
    ))
}

fn histogram(labels: &[(&str, &str)], h: FloatHistogram) -> Arc<dyn StorageSeries> {
    Arc::new(MemorySeries::new(
        Labels::from_pairs(labels.iter().copied()),
        vec![StorageSample::Histogram(HPoint {
            t: 0,
            h: Some(Arc::new(h)),
        })],
    ))
}

fn exponential(hint: CounterResetHint) -> FloatHistogram {
    FloatHistogram {
        count: 4.0,
        sum: 8.0,
        counter_reset_hint: hint,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![4.0],
        ..Default::default()
    }
}

fn engine() -> Engine {
    Engine::new(EngineOptions::default(), QueryLimits::default()).expect("engine")
}

fn instant(series: Vec<Arc<dyn StorageSeries>>, expr: &str, t: i64) -> QueryResult {
    let mut query = engine()
        .new_instant_query(Arc::new(MemoryStorage::new(series)), expr, t)
        .expect("query");
    let result = query.exec();
    query.close();
    result
}

fn range(series: Vec<Arc<dyn StorageSeries>>, expr: &str, end: i64) -> QueryResult {
    let mut query = engine()
        .new_range_query(Arc::new(MemoryStorage::new(series)), expr, 0, end, 60_000)
        .expect("query");
    let result = query.exec();
    query.close();
    result
}

fn error(result: QueryResult) -> String {
    result.error.map(|err| err.to_string()).unwrap_or_default()
}

fn vector(result: QueryResult) -> Vec<(String, f64)> {
    assert_eq!(None, result.error);
    match result.value {
        Value::Vector(samples) => samples
            .into_iter()
            .map(|s| (s.metric.to_string(), s.f))
            .collect(),
        other => panic!("expected a vector, got {other:?}"),
    }
}

fn three_instances() -> Vec<Arc<dyn StorageSeries>> {
    ["i1", "i2", "i3"]
        .iter()
        .zip([1.0, 2.0, 3.0])
        .map(|(inst, value)| {
            floats(
                &[("__name__", "c"), ("inst", inst), ("job", "a")],
                &[(0, value)],
            )
        })
        .collect()
}

#[test]
fn grouped_match_rejects_duplicates_after_an_output_series_is_done() {
    let mut series = three_instances();
    series.push(floats(&[("__name__", "sparse"), ("job", "a")], &[(0, 1.0)]));
    assert_eq!(
        "found duplicate series for the match group {job=\"a\"} on the left side of the operation at timestamp 1970-01-01T00:00:00Z: {__name__=\"c\", inst=\"i1\", job=\"a\"} and {__name__=\"c\", inst=\"i2\", job=\"a\"}",
        error(instant(
            series,
            "c - ignoring(__name__, inst) group_right(inst) sparse",
            0
        ))
    );
}

#[test]
fn one_to_one_conflict_names_the_first_series_with_a_sample() {
    let mut series = three_instances();
    series.push(floats(
        &[("__name__", "c"), ("inst", "i4"), ("job", "a")],
        &[(600_000, 4.0)],
    ));
    series.push(floats(&[("__name__", "g"), ("job", "a")], &[(0, 1.0)]));
    assert_eq!(
        "found duplicate series for the match group {job=\"a\"} on the right side of the operation at timestamp 1970-01-01T00:00:00Z: {__name__=\"c\", inst=\"i1\", job=\"a\"} and {__name__=\"c\", inst=\"i2\", job=\"a\"}",
        error(instant(series, "g + on(job) c", 0))
    );
}

#[test]
fn histogram_binary_operations_do_not_warn_about_counter_reset_collisions() {
    for op in ["+", "-"] {
        let series = vec![
            histogram(
                &[("__name__", "h1")],
                exponential(CounterResetHint::CounterReset),
            ),
            histogram(
                &[("__name__", "h2")],
                exponential(CounterResetHint::NotCounterReset),
            ),
        ];
        let result = instant(series, &format!("h1 {op} ignoring(__name__) h2"), 0);
        assert_eq!(None, result.error);
        assert_eq!(Vec::<String>::new(), result.warnings, "{op}");
    }
}

#[test]
fn dropping_the_name_after_a_label_rewrite_detects_duplicates() {
    let expr = r#"abs(label_replace(label_replace(c, "__name__", "$1", "inst", "(.*)"), "inst", "", "", ""))"#;
    assert_eq!(
        "vector cannot contain metrics with the same labelset",
        error(instant(three_instances(), expr, 0))
    );
}

#[test]
fn topk_without_ignores_the_metric_name() {
    let expr = r#"topk(1, label_replace(c, "__name__", "$1", "inst", "(.*)")) without (inst)"#;
    assert_eq!(
        vec![(r#"{__name__="i3", inst="i3", job="a"}"#.to_string(), 3.0)],
        vector(instant(three_instances(), expr, 0))
    );
}

#[test]
fn timestamp_of_a_step_invariant_selector_is_the_sample_timestamp() {
    let result = range(
        three_instances(),
        r#"timestamp(+c{inst="i1"} @ 60)"#,
        120_000,
    );
    assert_eq!(None, result.error);
    let Value::Matrix(series) = result.value else {
        panic!("expected a matrix");
    };
    let points: Vec<_> = series[0].floats.iter().map(|p| (p.t, p.f)).collect();
    assert_eq!(vec![(0, 0.0), (60_000, 0.0), (120_000, 0.0)], points);
}

#[test]
fn timestamp_of_a_sorted_selector_is_its_value_in_a_range_of_one_step() {
    let first = |expr: &str, end: i64| {
        let result = range(three_instances(), expr, end);
        assert_eq!(None, result.error);
        let Value::Matrix(series) = result.value else {
            panic!("expected a matrix");
        };
        assert_eq!(3, series.len());
        series[2].floats[0].f
    };
    let sorted = r#"timestamp(sort_by_label(sort_by_label_desc(c, "job"), "inst"))"#;
    assert_eq!(3.0, first(sorted, 0));
    assert_eq!(0.0, first(sorted, 60_000));
    assert_eq!(0.0, first(r#"timestamp(sort_by_label(-c, "inst"))"#, 0));
    assert_eq!(0.0, first("timestamp(c)", 0));
}

#[test]
fn an_operand_annotation_replaces_the_same_annotation_of_its_operator() {
    let result = instant(
        three_instances(),
        "quantile(2, quantile by (inst) (2, c))",
        0,
    );
    assert_eq!(
        vec!["PromQL warning: quantile value should be between 0 and 1, got 2 (1:33)".to_string()],
        result.warnings
    );
}

#[test]
fn sort_over_an_expression_without_results_does_not_warn() {
    let warnings = |expr: &str| range(Vec::new(), expr, 60_000).warnings;
    assert_eq!(1, warnings("sort(vector(time()))").len());
    assert_eq!(
        Vec::<String>::new(),
        warnings("sort(vector(time()) + on() (vector(0) == 1))")
    );
    assert_eq!(
        1,
        warnings("sort(vector(time()) + on() (vector(1) == 1))").len()
    );
    assert_eq!(
        1,
        warnings("sort(vector(time()) + on() (vector(0) == bool 1))").len()
    );
}

#[test]
fn quantile_of_equal_zeros_follows_the_sort_of_go() {
    let mut values = [0.0, -0.0];
    let result = mimir_streamingpromql::floats::quantile(0.0, &mut values);
    assert_eq!(0.0f64.to_bits(), result.to_bits());
    let mut values = [-0.0, 0.0];
    let result = mimir_streamingpromql::floats::quantile(0.0, &mut values);
    assert_eq!((-0.0f64).to_bits(), result.to_bits());
}
