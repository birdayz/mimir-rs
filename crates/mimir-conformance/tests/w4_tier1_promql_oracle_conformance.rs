//! Wave 4 Tier-1 PromQL / StreamingPromQL differential conformance.
//!
//! Runs a 50+ edge-case matrix against both Go engines (Prometheus and Mimir
//! MQE) and both Rust engines, comparing result type, labels, timestamps,
//! float/histogram values, warnings and infos. Any mismatch is a Rust bug;
//! the oracle is never weakened.

mod w4_tier1_support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::operators::selectors::StorageSeries;
use mimir_streamingpromql::types::{FPoint, HPoint};
use mimir_streamingpromql::{
    Engine as MimirEngine, EngineOptions as MimirEngineOptions, MemorySeries, MemoryStorage,
    QueryLimits, StorageSample, Value as MimirValue,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;
use w4_tier1_support::*;

fn labels_to_map(labels: &Labels) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn format_float(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v == f64::INFINITY {
        "+Inf".to_string()
    } else if v == f64::NEG_INFINITY {
        "-Inf".to_string()
    } else if v == 0.0 && v.is_sign_negative() {
        "-0".to_string()
    } else {
        mimir_promql::engine::value::format_go_float(v)
    }
}

fn histogram_json(t: i64, h: &FloatHistogram) -> HistogramJson {
    HistogramJson {
        timestamp_ms: t,
        st: 0,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count_float: h.zero_count,
        count_float: h.count,
        sum: h.sum,
        reset_hint: h.counter_reset_hint as u32,
        is_float: true,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_counts: h.positive_buckets.clone(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_counts: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn json_histogram(h: &HistogramJson) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(h.reset_hint as u8),
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count_float,
        count: h.count_float,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_counts.clone(),
        negative_buckets: h.negative_counts.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn build_storage(series: &[PromSeriesJson]) -> Arc<MemoryStorage> {
    let mut out = Vec::new();
    for s in series {
        let labels =
            Labels::from_pairs(s.labels.iter().map(|l| (l.name.as_str(), l.value.as_str())));
        let mut samples = Vec::new();
        for f in &s.samples {
            samples.push(StorageSample::Float(FPoint::new(f.t, f.v)));
        }
        for h in &s.histograms {
            samples.push(StorageSample::Histogram(HPoint::new(
                h.timestamp_ms,
                Some(Arc::new(json_histogram(h))),
            )));
        }
        samples.sort_by_key(|sample| match sample {
            StorageSample::Float(p) => p.t,
            StorageSample::Histogram(p) => p.t,
        });
        out.push(Arc::new(MemorySeries { labels, samples }) as Arc<dyn StorageSeries>);
    }
    Arc::new(MemoryStorage::new(out))
}

fn matrix_series() -> Vec<PromSeriesJson> {
    let labels = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(n, v)| LabelJson {
                name: (*n).to_string(),
                value: (*v).to_string(),
            })
            .collect::<Vec<_>>()
    };
    let floats = |points: &[(i64, f64)]| {
        points
            .iter()
            .map(|(t, v)| ChunkSampleJson { t: *t, v: *v })
            .collect::<Vec<_>>()
    };
    let native = |t: i64, count: f64, sum: f64, pb: Vec<f64>| HistogramJson {
        st: 0,
        timestamp_ms: t,
        schema: 0,
        zero_threshold: 0.001,
        zero_count_float: 1.0,
        count_float: count,
        sum,
        is_float: true,
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 2,
        }],
        positive_counts: pb,
        negative_spans: vec![SpanJson {
            offset: 1,
            length: 1,
        }],
        negative_counts: vec![2.0],
        ..HistogramJson::default()
    };
    vec![
        PromSeriesJson {
            labels: labels(&[("__name__", "m"), ("job", "a"), ("inst", "i1")]),
            samples: floats(&[(0, 1.0), (60_000, 3.0), (120_000, 2.0), (180_000, 5.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "m"), ("job", "b"), ("inst", "i2")]),
            samples: floats(&[(0, 2.0), (60_000, 2.0), (120_000, 4.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "other"), ("job", "a")]),
            samples: floats(&[(0, 10.0), (60_000, 20.0), (120_000, 30.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "stale"), ("job", "a")]),
            samples: floats(&[(0, 1.0), (60_000, 2.0), (120_000, 3.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "negzero"), ("job", "a")]),
            samples: floats(&[(0, -0.0), (60_000, -0.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "infmetric"), ("job", "a")]),
            samples: floats(&[(0, 1.0e308), (60_000, -1.0e308)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "h"), ("job", "a")]),
            samples: vec![],
            histograms: vec![
                native(0, 10.0, 3.5, vec![3.0, 4.0]),
                native(60_000, 12.0, 4.5, vec![4.0, 5.0]),
                native(120_000, 15.0, 6.0, vec![5.0, 7.0]),
            ],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "nhcb"), ("job", "a"), ("le", "1")]),
            samples: floats(&[(0, 1.0), (60_000, 2.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "nhcb"), ("job", "a"), ("le", "+Inf")]),
            samples: floats(&[(0, 1.0), (60_000, 3.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "utf8_指标"), ("标签", "值"), ("job", "ü")]),
            samples: floats(&[(0, 7.0), (60_000, 9.0)]),
            histograms: vec![],
        },
        PromSeriesJson {
            labels: labels(&[("__name__", "resetcounter"), ("job", "a")]),
            samples: floats(&[(0, 100.0), (60_000, 10.0), (120_000, 20.0), (180_000, 5.0)]),
            histograms: vec![],
        },
    ]
}

fn instant(expr: &str) -> PromQueryJson {
    PromQueryJson {
        expr: expr.into(),
        start_ms: 180_000,
        end_ms: 180_000,
        step_ms: 60_000,
        instant: true,
        delayed_name_removal: false,
    }
}

fn range(expr: &str) -> PromQueryJson {
    PromQueryJson {
        expr: expr.into(),
        start_ms: 0,
        end_ms: 180_000,
        step_ms: 60_000,
        instant: false,
        delayed_name_removal: false,
    }
}

fn diff(
    label: &str,
    expr: &str,
    actual: &PromQueryResultJson,
    expected: &PromQueryResultJson,
) -> Vec<String> {
    let mut out = Vec::new();
    if actual.kind != expected.kind {
        out.push(format!(
            "{label} {expr:?}: kind {:?} != {:?}",
            actual.kind, expected.kind
        ));
    }
    if actual.error != expected.error {
        out.push(format!(
            "{label} {expr:?}: error {:?} != {:?}",
            actual.error, expected.error
        ));
    }
    if actual.vector != expected.vector {
        out.push(format!(
            "{label} {expr:?}: vector
  actual={:?}
  expect={:?}",
            actual.vector, expected.vector
        ));
    }
    if actual.matrix != expected.matrix {
        out.push(format!(
            "{label} {expr:?}: matrix
  actual={:?}
  expect={:?}",
            actual.matrix, expected.matrix
        ));
    }
    if actual.scalar != expected.scalar {
        out.push(format!(
            "{label} {expr:?}: scalar {:?} != {:?}",
            actual.scalar, expected.scalar
        ));
    }
    if actual.string != expected.string {
        out.push(format!(
            "{label} {expr:?}: string {:?} != {:?}",
            actual.string, expected.string
        ));
    }
    if actual.warnings != expected.warnings {
        out.push(format!(
            "{label} {expr:?}: warnings {:?} != {:?}",
            actual.warnings, expected.warnings
        ));
    }
    if actual.infos != expected.infos {
        out.push(format!(
            "{label} {expr:?}: infos {:?} != {:?}",
            actual.infos, expected.infos
        ));
    }
    out
}

#[test]
fn slice5_promql_edge_matrix_matches_go() {
    oracle_bin_ready();
    let series = matrix_series();
    let queries = vec![
        // selectors, name matching, UTF-8 metric/label names.
        instant("m"),
        instant("m{job=\"a\"}"),
        instant("m{job=~\".+\"}"),
        instant("sum(m)"),
        instant("sum by (job) (m)"),
        instant("avg(m)"),
        instant("min(m)"),
        instant("max(m)"),
        instant("count(m)"),
        instant("count_values(\"v\", m)"),
        instant("topk(1, m)"),
        instant("bottomk(1, m)"),
        instant("quantile(0.5, m)"),
        instant("topk(1, stale)"),
        instant("bottomk(1, stale)"),
        instant("quantile(0.5, stale)"),
        instant("sort(stale)"),
        // rate/increase/reset handling.
        instant("rate(m[2m])"),
        instant("increase(m[2m])"),
        instant("delta(m[2m])"),
        instant("idelta(m[2m])"),
        instant("deriv(m[2m])"),
        instant("rate(resetcounter[3m])"),
        instant("increase(resetcounter[3m])"),
        instant("resets(resetcounter[3m])"),
        instant("changes(m[2m])"),
        // subqueries, @, negative offset.
        instant("m[1m]"),
        instant("m[1m:30s]"),
        instant("m[2m:1m]"),
        instant("m offset 1m"),
        instant("m offset -1m"),
        instant("m @ 60"),
        instant("m @ 60.000"),
        instant("m @ start()"),
        instant("m @ end()"),
        instant("m @ 60 + m"),
        instant("(m + m) @ 60"),
        instant("m[2m:1m] @ 60"),
        instant("m[1m:30s] offset -1m"),
        // arithmetic, comparisons, logical/set ops, vector matching.
        instant("m + 1"),
        instant("m * 2"),
        instant("m / 0"),
        instant("m % 2"),
        instant("m ^ 2"),
        instant("m == 2"),
        instant("m != 2"),
        instant("m > bool 2"),
        instant("m and other"),
        instant("m or other"),
        instant("m unless other"),
        instant("m + on(job) other"),
        instant("m + ignoring(inst) other"),
        instant("m{job=\"a\"} + on(job) group_left(inst) other"),
        instant("m / on(job) group_left other"),
        instant("m * on(job) group_right other"),
        instant("m unless on(job) other"),
        instant("m and on(job) other"),
        instant("m or on(job) other"),
        // math functions.
        instant("abs(m - 3)"),
        instant("ceil(m/2)"),
        instant("floor(m/2)"),
        instant("round(m/2)"),
        instant("clamp(m, 1, 3)"),
        instant("clamp_min(m, 2)"),
        instant("ln(m)"),
        instant("log2(m)"),
        instant("log10(m)"),
        instant("exp(m)"),
        instant("sqrt(m)"),
        instant("sgn(m-2)"),
        // label_replace / label_join.
        instant("label_replace(m, \"dst\", \"$1\", \"job\", \"(.*)\")"),
        instant("label_replace(m, \"dst\", \"x\", \"job\", \"(a)\")"),
        instant("label_join(m, \"dst\", \"-\", \"job\", \"inst\")"),
        instant("label_replace(other, \"job\", \"$1\", \"__name__\", \"(.*)\")"),
        instant("label_replace(m, \"bad-name\", \"$1\", \"job\", \"(.*)\")"),
        instant("label_replace(m, \"dst\", \"$2\", \"job\", \"(a)\")"),
        // native histograms.
        instant("histogram_quantile(0.5, h)"),
        instant("histogram_count(h)"),
        instant("histogram_sum(h)"),
        instant("histogram_avg(h)"),
        instant("sum(h)"),
        instant("avg(h)"),
        instant("count(h)"),
        instant("rate(h[2m])"),
        instant("increase(h[2m])"),
        instant("sum by (job) (h)"),
        instant("histogram_fraction(0, 1, h)"),
        // absent / scalars / strings / sorting / time.
        instant("absent(m)"),
        instant("absent(nonexistent)"),
        instant("absent(m{job=\"zzz\"})"),
        instant("absent(m{job=\"a\"})"),
        instant("vector(1)"),
        instant("scalar(m)"),
        instant("time()"),
        instant("pi()"),
        instant("sort(m)"),
        instant("sort_desc(m)"),
        instant("sort_by_label(m, \"job\")"),
        instant("sort_by_label_desc(m, \"job\")"),
        instant("timestamp(m)"),
        instant("day_of_week()"),
        instant("hour()"),
        instant("minute()"),
        instant("month()"),
        instant("year()"),
        // *_over_time family.
        instant("present_over_time(m[2m])"),
        instant("last_over_time(m[2m])"),
        instant("max_over_time(m[2m])"),
        instant("min_over_time(m[2m])"),
        instant("avg_over_time(m[2m])"),
        instant("sum_over_time(m[2m])"),
        instant("count_over_time(m[2m])"),
        instant("stddev_over_time(m[2m])"),
        instant("mad_over_time(m[2m])"),
        instant("quantile_over_time(0.5, m[2m])"),
        instant("first_over_time(m[2m])"),
        // misc functions / experimental.
        instant("holt_winters(m[2m], 0.5, 0.5)"),
        instant("predict_linear(m[2m], 60)"),
        instant("double_exponential_smoothing(m[2m], 0.5, 0.5)"),
        instant("info(m, {job=\"a\"})"),
        instant("limitk(1, m)"),
        instant("limit_ratio(0.5, m)"),
        // NaN / -0 / Inf edge values.
        instant("negzero"),
        instant("-negzero"),
        instant("infmetric"),
        instant("infmetric + 1"),
        instant("infmetric * 0"),
        instant("infmetric * 1e308"),
        instant("infmetric - infmetric"),
        instant("0/0"),
        instant("sqrt(-1)"),
        instant("ln(-1)"),
        instant("topk(1, 0/0)"),
        instant("quantile(0.5, 0/0)"),
        instant("sort(0/0)"),
        // UTF-8 names.
        instant("sum(utf8_指标)"),
        instant("rate(utf8_指标[2m])"),
        instant("utf8_指标{标签=\"值\"}"),
        // range queries (matrix output).
        range("m"),
        range("sum(m)"),
        range("rate(m[2m])"),
        range("m[1m:30s]"),
        range("topk(1, m)"),
        range("h"),
        range("histogram_quantile(0.5, h)"),
    ];
    assert!(queries.len() >= 50, "matrix must have 50+ cases");
    let req = PromRequest {
        engine: "prometheus".into(),
        series: series.clone(),
        queries: queries.clone(),
    };
    let go_prom: PromResponse = invoke_oracle("prom-query", &req).expect("go prometheus");
    let go_mimir: PromResponse = invoke_oracle(
        "prom-query",
        &PromRequest {
            engine: "mimir".into(),
            series: series.clone(),
            queries: queries.clone(),
        },
    )
    .expect("go mimir");
    let mut failures = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        let expected_prom = normalize(go_prom.results[i].clone());
        let expected_mimir = normalize(go_mimir.results[i].clone());
        let rust_prom = normalize(rust_prom_result(query, &series));
        let rust_mimir = normalize(rust_mimir_result(query, build_storage(&series)));
        failures.extend(diff("prometheus", &query.expr, &rust_prom, &expected_prom));
        failures.extend(diff("mimir", &query.expr, &rust_mimir, &expected_mimir));
    }
    if !failures.is_empty() {
        panic!(
            "{} divergence(s):
{}",
            failures.len(),
            failures.join(
                "
"
            )
        );
    }

    let mut delayed_queries = queries.clone();
    for query in &mut delayed_queries {
        query.delayed_name_removal = true;
    }
    let go_prom: PromResponse = invoke_oracle(
        "prom-query",
        &PromRequest {
            engine: "prometheus".into(),
            series: series.clone(),
            queries: delayed_queries.clone(),
        },
    )
    .expect("go prometheus delayed");
    let go_mimir: PromResponse = invoke_oracle(
        "prom-query",
        &PromRequest {
            engine: "mimir".into(),
            series: series.clone(),
            queries: delayed_queries.clone(),
        },
    )
    .expect("go mimir delayed");
    let mut failures = Vec::new();
    for (i, query) in delayed_queries.iter().enumerate() {
        let expected_prom = normalize(go_prom.results[i].clone());
        let expected_mimir = normalize(go_mimir.results[i].clone());
        let rust_prom = normalize(rust_prom_result(query, &series));
        let rust_mimir = normalize(rust_mimir_result(query, build_storage(&series)));
        failures.extend(diff("prometheus", &query.expr, &rust_prom, &expected_prom));
        failures.extend(diff("mimir", &query.expr, &rust_mimir, &expected_mimir));
    }
    if !failures.is_empty() {
        panic!(
            "{} delayed-name-removal divergence(s):
{}",
            failures.len(),
            failures.join(
                "
"
            )
        );
    }
}
fn rust_mimir_result(req: &PromQueryJson, storage: Arc<MemoryStorage>) -> PromQueryResultJson {
    let options = MimirEngineOptions {
        lookback_delta_ms: 5 * 60 * 1000,
        enable_delayed_name_removal: req.delayed_name_removal,
        ..MimirEngineOptions::default()
    };
    let limits = QueryLimits {
        enable_delayed_name_removal: req.delayed_name_removal,
        ..QueryLimits::default()
    };
    let engine = MimirEngine::new(options, limits).expect("mimir engine");
    let query = if req.instant {
        engine.new_instant_query(storage, &req.expr, req.start_ms)
    } else {
        engine.new_range_query(storage, &req.expr, req.start_ms, req.end_ms, req.step_ms)
    };
    let mut out = PromQueryResultJson::default();
    let mut query = match query {
        Ok(query) => query,
        Err(error) => {
            out.kind = "error".into();
            out.error = error;
            return out;
        }
    };
    let result = query.exec();
    query.close();
    if let Some(error) = result.error {
        out.kind = "error".into();
        out.error = error;
        return out;
    }
    out.warnings = result.warnings;
    out.infos = result.infos;
    match result.value {
        MimirValue::Vector(samples) => {
            out.kind = "vector".into();
            out.vector = samples
                .into_iter()
                .map(|s| PromSampleJson {
                    metric: labels_to_map(&s.metric),
                    t: s.t,
                    f: format_float(s.f),
                    h: s.h.as_deref().map(|h| histogram_json(s.t, h)),
                    drop_name: false,
                })
                .collect();
        }
        MimirValue::Matrix(series) => {
            out.kind = "matrix".into();
            out.matrix = series
                .into_iter()
                .map(|s| PromSeriesResultJson {
                    metric: labels_to_map(&s.metric),
                    floats: s
                        .floats
                        .into_iter()
                        .map(|p| ChunkSampleJson { t: p.t, v: p.f })
                        .collect(),
                    hists: s
                        .histograms
                        .into_iter()
                        .map(|p| {
                            histogram_json(
                                p.t,
                                p.h.as_deref().unwrap_or(&FloatHistogram::default()),
                            )
                        })
                        .collect(),
                    drop_name: false,
                })
                .collect();
        }
        MimirValue::Scalar(s) => {
            out.kind = "scalar".into();
            out.scalar = Some(PromSampleJson {
                metric: BTreeMap::new(),
                t: s.t,
                f: format_float(s.v),
                h: None,
                drop_name: false,
            });
        }
        MimirValue::String(s) => {
            out.kind = "string".into();
            out.string = Some(PromSampleJson {
                metric: BTreeMap::new(),
                t: s.t,
                f: s.v,
                h: None,
                drop_name: false,
            });
        }
    }
    out
}

fn rust_prom_result(req: &PromQueryJson, series: &[PromSeriesJson]) -> PromQueryResultJson {
    use mimir_promql::engine::{Engine, EngineOpts, StaticSeries, StorageSample, StorageSeries};

    let mut storage_series = Vec::new();
    for s in series {
        let labels =
            Labels::from_pairs(s.labels.iter().map(|l| (l.name.as_str(), l.value.as_str())));
        let mut samples = Vec::new();
        for f in &s.samples {
            samples.push(StorageSample {
                t: f.t,
                st: 0,
                f: f.v,
                h: None,
                fh: None,
            });
        }
        for h in &s.histograms {
            samples.push(StorageSample {
                t: h.timestamp_ms,
                st: h.st,
                f: 0.0,
                h: None,
                fh: Some(json_histogram(h)),
            });
        }
        samples.sort_by_key(|s| s.t);
        storage_series.push(Box::new(StorageSeries::new(labels, samples))
            as Box<dyn mimir_promql::engine::StorageSeriesTrait>);
    }
    let queryable = Arc::new(StaticSeries::new(storage_series));
    let engine = Engine::new(EngineOpts {
        max_samples: 10_000_000,
        timeout: Duration::from_secs(100),
        lookback_delta: Duration::from_secs(300),
        enable_at_modifier: true,
        enable_negative_offset: true,
        enable_delayed_name_removal: req.delayed_name_removal,
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        no_step_subquery_interval_fn: Arc::new(|_| 60_000),
        ..EngineOpts::default()
    });
    let result = if req.instant {
        engine.new_instant_query(queryable, None, &req.expr, req.start_ms)
    } else {
        engine.new_range_query(
            queryable,
            None,
            &req.expr,
            req.start_ms,
            req.end_ms,
            req.step_ms,
        )
    };
    let mut out = PromQueryResultJson::default();
    let query = match result {
        Ok(q) => q,
        Err(error) => {
            out.kind = "error".into();
            out.error = error.to_string();
            return out;
        }
    };
    let result = query.exec();
    query.close();
    if let Some(error) = result.error {
        out.kind = "error".into();
        out.error = error.to_string();
        return out;
    }
    let mut warnings = result.warnings;
    let (warn, info) = warnings.as_strings(&req.expr, 0, 0);
    out.warnings = warn;
    out.infos = info;
    match result.value {
        Some(mimir_promql::engine::Value::Vector(samples)) => {
            out.kind = "vector".into();
            out.vector = samples
                .into_iter()
                .map(|s| PromSampleJson {
                    metric: labels_to_map(&s.metric),
                    t: s.t,
                    f: format_float(s.f),
                    h: s.h.as_ref().map(|h| histogram_json(s.t, h)),
                    drop_name: s.drop_name,
                })
                .collect();
        }
        Some(mimir_promql::engine::Value::Matrix(series)) => {
            out.kind = "matrix".into();
            out.matrix = series
                .into_iter()
                .map(|s| PromSeriesResultJson {
                    metric: labels_to_map(&s.metric),
                    floats: s
                        .floats
                        .into_iter()
                        .map(|p| ChunkSampleJson { t: p.t, v: p.f })
                        .collect(),
                    hists: s
                        .histograms
                        .into_iter()
                        .map(|p| histogram_json(p.t, &p.h))
                        .collect(),
                    drop_name: s.drop_name,
                })
                .collect();
        }
        Some(mimir_promql::engine::Value::Scalar(s)) => {
            out.kind = "scalar".into();
            out.scalar = Some(PromSampleJson {
                metric: BTreeMap::new(),
                t: s.t,
                f: format_float(s.v),
                h: None,
                drop_name: false,
            });
        }
        Some(mimir_promql::engine::Value::String(s)) => {
            out.kind = "string".into();
            out.string = Some(PromSampleJson {
                metric: BTreeMap::new(),
                t: s.t,
                f: s.v,
                h: None,
                drop_name: false,
            });
        }
        None => {}
    }
    out
}

fn normalize(mut result: PromQueryResultJson) -> PromQueryResultJson {
    result.warnings.sort();
    result.infos.sort();
    result
        .vector
        .sort_by(|a, b| a.metric.cmp(&b.metric).then(a.t.cmp(&b.t)));
    result.matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
    for s in &mut result.matrix {
        s.floats.sort_by_key(|p| p.t);
        s.hists.sort_by_key(|h| h.timestamp_ms);
    }
    result
}
