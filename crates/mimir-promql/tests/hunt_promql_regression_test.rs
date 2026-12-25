use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_promql::engine::engine::{Engine, EngineError, EngineOpts};
use mimir_promql::engine::nhcb_classic::NativeHistogramsAsClassicQueryable;
use mimir_promql::engine::storage::{
    Querier, Queryable, Sample as StorageSample, SelectHints, Series as StorageSeriesTrait,
    SeriesSet, StaticSeries, StorageSeries, VecSeriesSet,
};
use mimir_promql::engine::value::{format_go_float, Value};
use mimir_promql::parse::parse_expr;
use mimir_tsdb::chunkenc::{FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::{Labels, LabelsBuilder};
use mimir_tsdb::matcher::LabelMatcher;

fn series(
    name: &str,
    extra: &[(&str, &str)],
    samples: &[(i64, f64)],
) -> Box<dyn StorageSeriesTrait> {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", name);
    for (k, v) in extra {
        b.set(k, v);
    }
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
    Box::new(StorageSeries::new(b.labels(), pts))
}

fn hist_series(
    name: &str,
    extra: &[(&str, &str)],
    samples: &[(i64, FloatHistogram)],
) -> Box<dyn StorageSeriesTrait> {
    let mut b = LabelsBuilder::new(Labels::empty());
    b.set("__name__", name);
    for (k, v) in extra {
        b.set(k, v);
    }
    let pts = samples
        .iter()
        .map(|(t, fh)| StorageSample {
            t: *t,
            st: 0,
            f: 0.0,
            h: None,
            fh: Some(fh.clone()),
        })
        .collect();
    Box::new(StorageSeries::new(b.labels(), pts))
}

struct FailingOnMetricQueryable {
    inner: StaticSeries,
    fail_metric: String,
}

impl Queryable for FailingOnMetricQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(FailingOnMetricQuerier {
            inner: self.inner.querier(mint, maxt)?,
            fail_metric: self.fail_metric.clone(),
        }))
    }
}

struct FailingOnMetricQuerier {
    inner: Box<dyn Querier>,
    fail_metric: String,
}

impl Querier for FailingOnMetricQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        if matchers
            .iter()
            .any(|m| m.name == "__name__" && m.value == self.fail_metric)
        {
            return Box::new(
                VecSeriesSet::new(Vec::new()).with_error("injected failure".to_string()),
            );
        }
        self.inner.select(sort_series, matchers)
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        if matchers
            .iter()
            .any(|m| m.name == "__name__" && m.value == self.fail_metric)
        {
            return Box::new(
                VecSeriesSet::new(Vec::new()).with_error("injected failure".to_string()),
            );
        }
        self.inner.select_with_hints(sort_series, hints, matchers)
    }

    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_values(name, matchers)
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_names(matchers)
    }
}

#[test]
fn p0_1_no_cross_tenant_selector_leak_and_nested_subquery() {
    let engine = Engine::new(EngineOpts {
        no_step_subquery_interval_fn: Arc::new(|_| 60_000),
        ..EngineOpts::default()
    });

    // Tenant A populates `up{job="secret"}`, then fails while populating `boom`.
    let tenant_a = Arc::new(FailingOnMetricQueryable {
        inner: StaticSeries::new(vec![series("up", &[("job", "secret")], &[(60_000, 999.0)])]),
        fail_metric: "boom".to_string(),
    });
    let res_a = engine
        .new_instant_query(tenant_a, None, r#"up{job="secret"} + boom"#, 60_000)
        .unwrap()
        .exec();
    assert!(res_a.error.is_some());

    // Tenant B has no `up` series at all; must NOT see Tenant A's leaked series.
    let tenant_b = Arc::new(StaticSeries::new(Vec::new()));
    let res_b = engine
        .new_instant_query(tenant_b, None, "up", 60_000)
        .unwrap()
        .exec();
    assert!(res_b.error.is_none());
    match res_b.value.unwrap() {
        Value::Vector(v) => assert!(v.is_empty(), "leaked series across tenants: {v:?}"),
        other => panic!("expected vector, got {other:?}"),
    }

    // Nested subquery must evaluate cleanly without colliding on synthetic selector keys.
    let nested_q = Arc::new(StaticSeries::new(vec![series(
        "up",
        &[("job", "a")],
        &[
            (0, 1.0),
            (60_000, 1.0),
            (120_000, 1.0),
            (180_000, 1.0),
            (240_000, 1.0),
            (300_000, 1.0),
        ],
    )]));
    let res_nested = engine
        .new_instant_query(
            nested_q,
            None,
            r#"sum_over_time((sum_over_time(up{job="a"}[2m:1m]))[4m:2m])"#,
            300_000,
        )
        .unwrap()
        .exec();
    assert!(res_nested.error.is_none(), "err: {:?}", res_nested.error);
    match res_nested.value.unwrap() {
        Value::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert!(
                v[0].f > 0.0,
                "expected positive nested subquery sum, got {}",
                v[0].f
            );
        }
        other => panic!("expected vector, got {other:?}"),
    }
}

#[test]
fn p0_2_eval_call_rejects_duplicate_labelsets_instant_and_range() {
    let q = Arc::new(StaticSeries::new(vec![
        series("a", &[("job", "x")], &[(0, 1.0), (60_000, 1.0)]),
        series("b", &[("job", "x")], &[(0, 2.0), (60_000, 2.0)]),
    ]));
    let engine = Engine::new(EngineOpts {
        enable_delayed_name_removal: false,
        ..EngineOpts::default()
    });

    let instant = engine
        .new_instant_query(q.clone(), None, r#"abs({job="x"})"#, 60_000)
        .unwrap()
        .exec();
    assert!(
        matches!(instant.error, Some(EngineError::InvalidQuery(ref msg)) if msg.contains("same labelset")),
        "expected duplicate labelset error on instant query, got {:?}",
        instant
    );

    let range = engine
        .new_range_query(q, None, r#"abs({job="x"})"#, 0, 60_000, 60_000)
        .unwrap()
        .exec();
    assert!(
        matches!(range.error, Some(EngineError::InvalidQuery(ref msg)) if msg.contains("same labelset")),
        "expected duplicate labelset error on range query, got {:?}",
        range
    );
}

#[test]
fn p0_3_vector_binop_fill_enforces_duplicate_checks() {
    let q = Arc::new(StaticSeries::new(vec![
        series("lhs", &[("a", "1"), ("b", "1")], &[(60_000, 1.0)]),
        series("lhs", &[("a", "1"), ("b", "2")], &[(60_000, 2.0)]),
    ]));
    let engine = Engine::new(EngineOpts {
        enable_binop_fill_modifiers: true,
        ..EngineOpts::default()
    });
    let res = engine
        .new_instant_query(q, None, "lhs + on(a) fill_right(0) rhs", 60_000)
        .unwrap()
        .exec();
    assert!(
        matches!(res.error, Some(EngineError::InvalidQuery(ref msg)) if msg.contains("many-to-one matching must be explicit")),
        "expected many-to-one error for duplicate filled match group, got {:?}",
        res
    );
}

#[test]
fn p0_4_delayed_name_removal_on_bool_comparison_and_arithmetic() {
    let q = Arc::new(StaticSeries::new(vec![
        series("a", &[("env", "1")], &[(60_000, 10.0)]),
        series("b", &[("env", "1")], &[(60_000, 10.0)]),
        series("rhs", &[("env", "1")], &[(60_000, 10.0)]),
    ]));
    let engine = Engine::new(EngineOpts {
        enable_delayed_name_removal: true,
        ..EngineOpts::default()
    });
    // With delayed name removal, `== bool` retains __name__ until final cleanup (so label_replace sees it).
    let res_bool = engine
        .new_instant_query(
            q.clone(),
            None,
            r#"label_replace(a == bool rhs, "orig", "$1", "__name__", "(.+)")"#,
            60_000,
        )
        .unwrap()
        .exec();
    assert!(res_bool.error.is_none(), "{:?}", res_bool.error);
    match res_bool.value.unwrap() {
        Value::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].metric.get("orig"), "a");
            assert_eq!(v[0].metric.get("__name__"), "");
            assert_eq!(v[0].f, 1.0);
        }
        other => panic!("expected vector, got {other:?}"),
    }

    // Matching Go engine.go:3955,4065: vector-vector arithmetic drops __name__ in resultMetric immediately.
    let res_add = engine
        .new_instant_query(
            q,
            None,
            r#"label_replace(a + on(env) b, "orig", "$1", "__name__", "(.+)")"#,
            60_000,
        )
        .unwrap()
        .exec();
    assert!(res_add.error.is_none(), "{:?}", res_add.error);
    match res_add.value.unwrap() {
        Value::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].metric.get("orig"), "");
            assert_eq!(v[0].f, 20.0);
        }
        other => panic!("expected vector, got {other:?}"),
    }
}

#[test]
fn p1_1_format_go_float_matches_jsonutil_marshal_float() {
    assert_eq!(format_go_float(0.00001), "0.00001");
    assert_eq!(format_go_float(0.000001), "0.000001");
    assert_eq!(format_go_float(1e-7), "1e-07");
    assert_eq!(format_go_float(1.2e-12), "1.2e-12");
    assert_eq!(format_go_float(1e20), "100000000000000000000");
    assert_eq!(format_go_float(1e21), "1e+21");
    assert_eq!(format_go_float(-0.0), "-0");
    assert_eq!(format_go_float(f64::NAN), "NaN");
    assert_eq!(format_go_float(f64::INFINITY), "+Inf");
    assert_eq!(format_go_float(f64::NEG_INFINITY), "-Inf");
}

#[test]
fn p1_2_double_exponential_smoothing_invalid_factors_error() {
    let q = Arc::new(StaticSeries::new(vec![series(
        "m",
        &[],
        &[(0, 1.0), (60_000, 2.0), (120_000, 3.0)],
    )]));
    let engine = Engine::new(EngineOpts {
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });
    for (expr, expected) in [
        (
            "double_exponential_smoothing(m[5m], 0, 0.5)",
            "invalid smoothing factor. Expected: 0 < sf < 1, got: 0.000000",
        ),
        (
            "double_exponential_smoothing(m[5m], 1.5, 0.5)",
            "invalid smoothing factor. Expected: 0 < sf < 1, got: 1.500000",
        ),
        (
            "double_exponential_smoothing(m[5m], 0.5, 0)",
            "invalid trend factor. Expected: 0 < tf < 1, got: 0.000000",
        ),
        (
            "double_exponential_smoothing(m[5m], 0.5, 1)",
            "invalid trend factor. Expected: 0 < tf < 1, got: 1.000000",
        ),
    ] {
        let res = engine
            .new_instant_query(q.clone(), None, expr, 120_000)
            .unwrap()
            .exec();
        assert!(
            matches!(res.error, Some(EngineError::InvalidQuery(ref msg)) if msg == expected),
            "{expr}: expected {expected:?}, got {:?}",
            res.error
        );
    }
}

#[test]
fn p1_3_aggregation_k_checks_lt_one_before_int64_underflow() {
    let q = Arc::new(StaticSeries::new(vec![series("up", &[], &[(60_000, 1.0)])]));
    let engine = Engine::new(EngineOpts {
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });
    // promql/engine.go, rangeEvalAgg: nothing is returned if all values of k are less than one.
    for expr in [
        "topk(-Inf, up)",
        "bottomk(-1e20, up)",
        "limitk(-1e20, up)",
        "topk(-1, up)",
    ] {
        let res = engine
            .new_instant_query(q.clone(), None, expr, 60_000)
            .unwrap()
            .exec();
        assert!(res.error.is_none(), "{expr}: {:?}", res.error);
        match res.value.unwrap() {
            Value::Vector(v) => assert!(v.is_empty(), "{expr}: {v:?}"),
            other => panic!("{expr}: expected empty vector, got {other:?}"),
        }
    }
    let res = engine
        .new_range_query(
            q,
            None,
            "topk((time() - 60) * 1e20, up)",
            0,
            120_000,
            60_000,
        )
        .unwrap()
        .exec();
    assert!(
        matches!(res.error, Some(EngineError::InvalidQuery(ref msg)) if msg == "Scalar value -6e+21 underflows int64"),
        "expected underflow error, got {res:?}"
    );
}

#[test]
fn p1_4_eval_aggregate_enforces_max_samples() {
    let mut series_vec = Vec::new();
    for i in 0..20 {
        let id = i.to_string();
        series_vec.push(series(
            "m",
            &[("id", &id)],
            &[(0, i as f64), (60_000, i as f64), (120_000, i as f64)],
        ));
    }
    let q = Arc::new(StaticSeries::new(series_vec));
    let engine = Engine::new(EngineOpts {
        max_samples: 10,
        ..EngineOpts::default()
    });
    for expr in [r#"count_values("v", m)"#, "sum by (id) (m)", "topk(20, m)"] {
        let res = engine
            .new_range_query(q.clone(), None, expr, 0, 120_000, 60_000)
            .unwrap()
            .exec();
        assert!(
            matches!(res.error, Some(EngineError::TooManySamples)),
            "{expr}: expected TooManySamples, got {:?}",
            res.error
        );
    }
}

#[test]
fn p1_5_trim_upper_lower_on_floats_drops_and_annotates_with_pos() {
    let q = Arc::new(StaticSeries::new(vec![series("up", &[], &[(60_000, 1.0)])]));
    let engine = Engine::new(EngineOpts::default());
    for expr in ["up </ 1", "up >/ 1"] {
        let mut res = engine
            .new_instant_query(q.clone(), None, expr, 60_000)
            .unwrap()
            .exec();
        assert!(res.error.is_none(), "{expr}: {:?}", res.error);
        match res.value.unwrap() {
            Value::Vector(v) => assert!(v.is_empty(), "{expr}: expected empty vector, got {v:?}"),
            other => panic!("expected vector, got {other:?}"),
        }
        let (_, infos) = res.warnings.as_strings("", 0, 0);
        assert!(
            !infos.is_empty(),
            "{expr}: expected IncompatibleTypesInBinOp info annotation"
        );
        assert!(
            infos.iter().all(|s| !s.contains("(0:0)")),
            "{expr}: expected real position range, got {infos:?}"
        );
    }
}

#[test]
fn p1_6_unary_and_range_call_drop_type_and_unit_metadata() {
    let q = Arc::new(StaticSeries::new(vec![series(
        "m",
        &[
            ("__type__", "counter"),
            ("__unit__", "seconds"),
            ("job", "a"),
        ],
        &[(0, 10.0), (60_000, 20.0)],
    )]));
    let engine = Engine::new(EngineOpts {
        enable_delayed_name_removal: false,
        enable_type_and_unit_labels: true,
        ..EngineOpts::default()
    });
    for expr in ["-m", "rate(m[2m])"] {
        let res = engine
            .new_instant_query(q.clone(), None, expr, 60_000)
            .unwrap()
            .exec();
        assert!(res.error.is_none(), "{expr}: {:?}", res.error);
        match res.value.unwrap() {
            Value::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].metric.get("__name__"), "");
                assert_eq!(v[0].metric.get("__type__"), "");
                assert_eq!(v[0].metric.get("__unit__"), "");
                assert_eq!(v[0].metric.get("job"), "a");
            }
            other => panic!("expected vector, got {other:?}"),
        }
    }
}

#[test]
fn p1_7_single_step_range_query_validates_expr_type() {
    let q = Arc::new(StaticSeries::new(vec![series("up", &[], &[(60_000, 1.0)])]));
    let engine = Engine::new(EngineOpts::default());
    let err = match engine.new_range_query(q, None, "up[5m]", 60_000, 60_000, 15_000) {
        Err(err) => err,
        Ok(_) => panic!("expected invalid expression type error"),
    };
    assert!(
        matches!(err, EngineError::InvalidQuery(ref msg) if msg.contains("invalid expression type")),
        "expected invalid expression type error, got {err:?}"
    );
}

#[test]
fn p1_8_nhcb_classic_forwards_select_hints() {
    struct RecordingQueryable {
        hints: Arc<Mutex<Vec<SelectHints>>>,
    }
    struct RecordingQuerier {
        hints: Arc<Mutex<Vec<SelectHints>>>,
    }
    impl Queryable for RecordingQueryable {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(RecordingQuerier {
                hints: self.hints.clone(),
            }))
        }
    }
    impl Querier for RecordingQuerier {
        fn select(&self, _sort_series: bool, _matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
            panic!("select() called instead of select_with_hints()");
        }
        fn select_with_hints(
            &self,
            _sort_series: bool,
            hints: &SelectHints,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            self.hints.lock().unwrap().push(hints.clone());
            Box::new(VecSeriesSet::new(Vec::new()))
        }
        fn label_values(
            &self,
            _name: &str,
            _matchers: &[LabelMatcher],
        ) -> Result<Vec<String>, String> {
            Ok(Vec::new())
        }
        fn label_names(&self, _matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
            Ok(Vec::new())
        }
    }

    let recorded = Arc::new(Mutex::new(Vec::new()));
    let wrapped = NativeHistogramsAsClassicQueryable::new(Arc::new(RecordingQueryable {
        hints: recorded.clone(),
    }));
    let querier = wrapped.querier(0, 120_000).unwrap();
    let hints = SelectHints {
        start: 1000,
        end: 2000,
        step: 15_000,
        func: "rate".to_string(),
        ..Default::default()
    };
    let matchers = vec![LabelMatcher::new(
        mimir_tsdb::matcher::MatchType::Equal,
        "__name__",
        "http_duration_bucket",
    )
    .unwrap()];
    let mut set = querier.select_with_hints(false, &hints, &matchers);
    while set.next_arc().is_some() {}
    let seen = recorded.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert!(seen
        .iter()
        .all(|h| h.start == 1000 && h.end == 2000 && h.func == "rate"));
}

#[test]
fn p2_promql_edge_cases() {
    let engine = Engine::new(EngineOpts {
        timeout: Duration::from_secs(60),
        enable_experimental_functions: true,
        ..EngineOpts::default()
    });

    // P2-1: Go RE2 label_replace: \x0b does not match \s; café does not match (\w+).
    let q_re2 = Arc::new(StaticSeries::new(vec![
        series("m", &[("a", "\x0b")], &[(60_000, 1.0)]),
        series("m", &[("a", "café")], &[(60_000, 2.0)]),
    ]));
    let r1 = engine
        .new_instant_query(
            q_re2.clone(),
            None,
            r#"label_replace(m{a="\x0b"}, "b", "hit", "a", "\\s")"#,
            60_000,
        )
        .unwrap()
        .exec();
    match r1.value.unwrap() {
        Value::Vector(v) => assert_eq!(v[0].metric.get("b"), ""),
        other => panic!("{other:?}"),
    }
    let r2 = engine
        .new_instant_query(
            q_re2,
            None,
            r#"label_replace(m{a="café"}, "b", "$1", "a", "(\\w+)")"#,
            60_000,
        )
        .unwrap()
        .exec();
    match r2.value.unwrap() {
        Value::Vector(v) => assert_eq!(v[0].metric.get("b"), ""),
        other => panic!("{other:?}"),
    }

    // P2-2: label_join rejects invalid UTF-8 byte escape in destination label name.
    let q_up = Arc::new(StaticSeries::new(vec![series(
        "up",
        &[("job", "a")],
        &[(60_000, 1.0)],
    )]));
    let r_lj = engine
        .new_instant_query(
            q_up.clone(),
            None,
            r#"label_join(up, "\xff", ",", "job")"#,
            60_000,
        )
        .unwrap()
        .exec();
    assert!(matches!(r_lj.error, Some(EngineError::InvalidQuery(_))));

    // P2-3: sort_by_label large integer & "01" vs "1" secondary tie-break.
    let q_sort = Arc::new(StaticSeries::new(vec![
        series(
            "m",
            &[("a", "9999999999999999999999999999999999999999")],
            &[(60_000, 1.0)],
        ),
        series("m", &[("a", "1")], &[(60_000, 2.0)]),
    ]));
    let r_sort = engine
        .new_instant_query(q_sort, None, r#"sort_by_label(m, "a")"#, 60_000)
        .unwrap()
        .exec();
    match r_sort.value.unwrap() {
        Value::Vector(v) => {
            assert_eq!(v[0].metric.get("a"), "1");
            assert_eq!(
                v[1].metric.get("a"),
                "9999999999999999999999999999999999999999"
            );
        }
        other => panic!("{other:?}"),
    }

    // P2-4: mixed classic + native histogram detection with __type__/__unit__ labels.
    let fh = FloatHistogram {
        schema: 0,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![5.0],
        ..Default::default()
    };
    let q_mix = Arc::new(StaticSeries::new(vec![
        series(
            "m",
            &[("__type__", "histogram"), ("le", "+Inf")],
            &[(60_000, 5.0)],
        ),
        hist_series("m", &[("__type__", "histogram")], &[(60_000, fh)]),
    ]));
    let mut r_mix = engine
        .new_instant_query(q_mix, None, "histogram_quantile(0.5, m)", 60_000)
        .unwrap()
        .exec();
    let (warns, _) = r_mix.warnings.as_strings("", 0, 0);
    assert!(
        !warns.is_empty(),
        "expected mixed classic+native histogram warning"
    );

    // P2-5: date_wrapper large seconds & pre-1970 start() timestamp.
    let r_year = engine
        .new_instant_query(q_up.clone(), None, "year(vector(1e16))", 60_000)
        .unwrap()
        .exec();
    match r_year.value.unwrap() {
        Value::Vector(v) => assert!(v[0].f > 300_000_000.0, "got {}", v[0].f),
        other => panic!("{other:?}"),
    }
    let r_pre = engine
        .new_instant_query(q_up, None, "start()", -60_000)
        .unwrap()
        .exec();
    match r_pre.value.unwrap() {
        Value::Scalar(s) => assert_eq!(s.v, -60.0),
        other => panic!("{other:?}"),
    }

    // P2-6: cross-quote escapes rejected by parser.
    assert!(parse_expr(r#""foo\'bar""#).1.is_err());
    assert!(parse_expr(r#"'foo\"bar'"#).1.is_err());
}
