//! W45: PromQL + StreamingPromQL + Querier HTTP API conformance.
//!
//! Go source of truth: tests/go-oracle/w45_query_oracles.go and the upstream parser,
//! streamingpromql and querier packages under .ref/mimir.
//!
//! Covers the W45 fixes:
//! - parser/function registry parity (double_exponential_smoothing/holt_winters),
//! - parse-error text parity,
//! - vector-scalar FPoint/HPoint slice return and annotation behavior,
//! - aggregation CounterResetHint/GroupPointer/AggregationGroup accounting,
//! - quantile_over_time / mad_over_time scratch-slice accounting,
//! - MQE memory-limit error prefix/status,
//! - remote-read error texts,
//! - querier metadata error content type.

use std::sync::Arc;

use mimir_conformance::oracle::invoke_oracle;
use mimir_promql::parse::Parser;
use mimir_streamingpromql::operators::aggregations::Aggregator;
use mimir_streamingpromql::operators::binops::vector_scalar::VectorScalarBinaryOperation;
use mimir_streamingpromql::operators::scalars::ScalarConstant;
use mimir_streamingpromql::operators::test_operator::TestOperator;
use mimir_streamingpromql::types::{
    FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, Operator, SeriesMetadata,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
struct W45Request {
    op: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    expr: String,
    #[serde(skip_serializing_if = "is_zero")]
    series: usize,
    #[serde(skip_serializing_if = "is_zero")]
    points: usize,
    #[serde(skip_serializing_if = "is_zero_i64")]
    step_ms: i64,
    #[serde(skip_serializing_if = "is_zero_f64")]
    scalar: f64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    scalar_left: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bool: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    group: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    without: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    quantile: Option<f64>,
    #[serde(skip_serializing_if = "String::is_empty")]
    function: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    histogram: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    queries: Vec<String>,
}

fn is_zero(v: &usize) -> bool {
    *v == 0
}
fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}
fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

#[derive(Debug, Deserialize)]
struct W45Response {
    #[serde(default)]
    error: String,
    #[serde(default)]
    floats: Vec<W45Point>,
    #[serde(default)]
    histograms: usize,
    #[serde(default)]
    current_by_source: Vec<u64>,
    #[serde(default)]
    peak_before: u64,
    #[serde(default)]
    peak: u64,
    #[serde(default)]
    experimental: Option<bool>,
    #[serde(default)]
    function_exists: bool,
    #[serde(default)]
    formatted: String,
}

#[derive(Debug, Deserialize)]
struct W45Point {
    #[allow(dead_code)]
    t: i64,
    #[serde(default)]
    #[allow(dead_code)]
    f: f64,
}

fn oracle(req: &W45Request) -> W45Response {
    invoke_oracle("w45-query-oracles", req).expect("go oracle")
}

fn req(op: &str) -> W45Request {
    W45Request {
        op: op.to_string(),
        expr: String::new(),
        series: 0,
        points: 0,
        step_ms: 0,
        scalar: 0.0,
        scalar_left: false,
        bool: false,
        group: Vec::new(),
        without: false,
        quantile: None,
        function: String::new(),
        histogram: false,
        queries: Vec::new(),
    }
}

fn float_data(points: usize) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: (0..points)
            .map(|i| FPoint {
                t: i as i64 * 60_000,
                f: i as f64,
            })
            .collect(),
        histograms: Vec::new(),
    }
}

fn histogram_data(points: usize) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: Vec::new(),
        histograms: (0..points)
            .map(|i| HPoint {
                t: i as i64 * 60_000,
                h: Some(Arc::new(FloatHistogram {
                    counter_reset_hint: CounterResetHint::UnknownCounterReset,
                    schema: 0,
                    zero_threshold: 0.001,
                    zero_count: 1.0,
                    count: 10.0 + i as f64,
                    sum: 20.0 + i as f64,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 2,
                    }],
                    positive_buckets: vec![1.0, 2.0],
                    negative_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 1,
                    }],
                    negative_buckets: vec![3.0],
                    ..Default::default()
                })),
            })
            .collect(),
    }
}

fn series_labels(i: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "m"),
        ("job", &format!("job-{i}")),
        ("instance", &format!("i-{i}")),
    ])
}

fn source_bytes(
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    source: mimir_proto::client::streaming::MemoryConsumptionSource,
) -> u64 {
    tracker.current_estimated_memory_consumption_bytes_by_source(source)
}

#[test]
fn w45_parser_functions_and_format_match_go() {
    for name in ["double_exponential_smoothing", "holt_winters"] {
        let mut r = req("parser-functions");
        r.expr = name.to_string();
        let go = oracle(&r);
        assert!(go.function_exists, "{name} must exist in Go");
        assert_eq!(go.experimental, Some(false), "{name} experimental");
        assert_eq!(go.formatted, "double_exponential_smoothing");
        let rust = mimir_promql::FUNCTIONS.get(name).expect("rust function");
        assert!(!rust.experimental, "{name} experimental in Rust");
        assert_eq!(rust.name, "double_exponential_smoothing");
        let extended = mimir_promql::promqlext::extend_promql();
        let alias = extended
            .get("holt_winters")
            .expect("alias in extended registry");
        assert!(!alias.experimental);
        assert_eq!(alias.name, "double_exponential_smoothing");
    }

    let mut r = req("format-function");
    r.expr = "holt_winters(wdq_float[5m],0.2,0.4)".to_string();
    let go = oracle(&r);
    let parsed = mimir_promql::promqlext::new_promql_parser();
    let (expr, err) = parsed.parse_expr("holt_winters(wdq_float[5m],0.2,0.4)");
    assert!(err.is_ok(), "{err:?}");
    assert_eq!(expr.unwrap().to_string(), go.formatted);
}

#[test]
fn w45_parse_error_corpus_matches_go() {
    for expr in [
        "rate(wdq_float[5m)",
        "wdq_float atan2 wdq_float",
        "holt_winters(wdq_float[5m],0.2,0.4)",
    ] {
        let mut r = req("parse-error");
        r.expr = expr.to_string();
        let go = oracle(&r);
        let parser = mimir_promql::promqlext::new_promql_parser();
        let (_, err) = parser.parse_expr(expr);
        let rust = match err {
            Ok(()) => String::new(),
            Err(err) => err.to_string(),
        };
        assert_eq!(rust, go.error, "expr {expr}");
    }
}

#[test]
fn w45_double_exponential_inf_error_matches_go() {
    let tr = mimir_streamingpromql::QueryTimeRange::new_range(0, 60_000, 60_000);
    for (factor, expected) in [
        (
            f64::INFINITY,
            "invalid smoothing factor. Expected: 0 < sf < 1, got: +Inf".to_string(),
        ),
        (
            f64::NEG_INFINITY,
            "invalid smoothing factor. Expected: 0 < sf < 1, got: -Inf".to_string(),
        ),
        (
            1.0,
            "invalid smoothing factor. Expected: 0 < sf < 1, got: 1.000000".to_string(),
        ),
    ] {
        let points = vec![FPoint { t: 0, f: 1.0 }, FPoint { t: 60_000, f: 2.0 }];
        let def = mimir_streamingpromql::operators::functions::range_vectors::double_exponential_smoothing_definition();
        let step = mimir_streamingpromql::types::RangeVectorStepView {
            floats: Some(mimir_streamingpromql::types::FSlices(&points, &[], false)),
            histograms: None,
            mixed_in_extended_range: false,
            step_t: 0,
            range_start: 0,
            range_end: 0,
            anchored: false,
            smoothed: false,
        };
        let args = vec![
            mimir_streamingpromql::types::ScalarData {
                samples: vec![FPoint { t: 0, f: factor }],
            },
            mimir_streamingpromql::types::ScalarData {
                samples: vec![FPoint { t: 0, f: 0.5 }],
            },
        ];
        let tracker =
            Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
        let emit: Box<mimir_streamingpromql::operators::functions::common::EmitAnnotation> =
            Box::new(|_| {});
        let err = (def.step_func.as_ref().unwrap())(&step, &args, tr, &emit, &tracker).unwrap_err();
        assert_eq!(err.to_string(), expected);
    }
    let mut r = req("double-exponential-error");
    r.scalar = 1.0;
    let go = oracle(&r);
    assert_eq!(
        go.error,
        "invalid smoothing factor. Expected: 0 < sf < 1, got: 1.000000"
    );
}

#[test]
fn w45_vector_scalar_returns_slices_and_emits_annotations() {
    let tracker = Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
    let tr = mimir_streamingpromql::QueryTimeRange::new_range(0, 99 * 60_000, 60_000);
    let mut data = float_data(100);
    let mut pooled = mimir_streamingpromql::types::pool::get_fpoint_slice(100, &tracker).unwrap();
    pooled.append(&mut data.floats);
    data.floats = pooled;
    let series_label = series_labels(0);
    let vector = Box::new(TestOperator::new(
        vec![series_label],
        vec![data],
        Arc::clone(&tracker),
    ));
    let scalar = Box::new(ScalarConstant::new(
        2.0,
        tr,
        Arc::clone(&tracker),
        Default::default(),
    ));
    let mut op = VectorScalarBinaryOperation::new(
        scalar,
        vector,
        false,
        mimir_promql::lex::ItemType::Add,
        false,
        tr,
        Arc::clone(&tracker),
        Default::default(),
        false,
    )
    .unwrap();
    op.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    let result = op.next_series().unwrap();
    assert_eq!(result.floats.len(), 100);
    assert_eq!(result.floats[99].f, 101.0);
    // The input slice is reused for the output: exactly one FPoint slice stays charged, and
    // it is released with the result.
    let fpoints = source_bytes(
        &tracker,
        mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
    );
    assert_eq!(
        fpoints, 4096,
        "input FPoint slice must be reused, not leaked (input + scalar)"
    );
    let mut result = result;
    mimir_streamingpromql::types::pool::put_fpoint_slice(&mut result.floats, &tracker);
    mimir_streamingpromql::types::pool::put_hpoint_slice(&mut result.histograms, &tracker);
    op.finished_reading().unwrap();
    assert_eq!(
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices
        ),
        0
    );

    // NativeHistogramErrorToAnnotation converts the histogram-schema error into a warning.
    let mut annotations = mimir_streamingpromql::types::Annotations::new();
    let mut pending = Vec::new();
    let mut emit = |generator: mimir_streamingpromql::types::AnnotationGenerator| {
        pending.push(generator("", Default::default()));
    };
    let err = mimir_streamingpromql::types::Error::Message(
        mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema
            .sentinel_message()
            .to_string(),
    );
    assert!(mimir_streamingpromql::operators::binops::vector_scalar::native_histogram_error_to_annotation(
        &err, &mut emit
    ));
    drop(emit);
    for annotation in pending.drain(..) {
        annotations.add(annotation);
    }
    let (warnings, _) = annotations.as_strings("m * 2", 10, 10);
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("mix of histograms with exponential and custom buckets")),
        "{warnings:?}"
    );

    // The normal vector-scalar annotation path emits incompatible-type info for histogram/float.
    let tracker = Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
    let exp = Arc::new(FloatHistogram {
        schema: 0,
        count: 5.0,
        sum: 10.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![5.0],
        ..Default::default()
    });
    let mut hist_series = InstantVectorSeriesData {
        floats: Vec::new(),
        histograms: mimir_streamingpromql::types::pool::get_hpoint_slice(1, &tracker).unwrap(),
    };
    hist_series.histograms.push(HPoint { t: 0, h: Some(exp) });
    let mut vector = TestOperator::new(
        vec![series_labels(1)],
        vec![hist_series],
        Arc::clone(&tracker),
    );
    vector.evaluation_stats = Some(mimir_streamingpromql::types::OperatorEvaluationStats::new(
        tr,
        0,
        mimir_proto::statspb::SafeStats::new(),
    ));
    let vector = Box::new(vector);
    let scalar = Box::new(ScalarConstant::new(
        2.0,
        tr,
        Arc::clone(&tracker),
        Default::default(),
    ));
    let mut op = VectorScalarBinaryOperation::new(
        scalar,
        vector,
        true,
        mimir_promql::lex::ItemType::Div,
        false,
        tr,
        Arc::clone(&tracker),
        Default::default(),
        false,
    )
    .unwrap();
    op.series_metadata(&[], Arc::clone(&tracker)).unwrap();
    let result = op.next_series().unwrap();
    assert!(result.floats.is_empty() && result.histograms.is_empty());
    let (_, annotations) = op.finalize().unwrap();
    let (warnings, infos) = annotations.as_strings("2 / m", 10, 10);
    assert!(
        infos
            .iter()
            .any(|i| i.contains("incompatible sample types encountered for binary operator")),
        "{warnings:?} {infos:?}"
    );
}

#[test]
fn w45_aggregation_memory_sources_match_go() {
    let mut r = req("aggregation");
    r.series = 8;
    r.points = 100;
    r.group = vec!["job".to_string()];
    let go = oracle(&r);
    assert_eq!(go.current_by_source, vec![0, 128, 1088, 16384, 0]);

    let mut r = req("aggregation");
    r.series = 8;
    r.points = 100;
    r.group = vec!["job".to_string()];
    r.histogram = true;
    let go = oracle(&r);
    assert_eq!(go.current_by_source, vec![1024, 128, 1088, 0, 16384]);

    // Rust direct Aggregator.
    let tracker = Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
    let tr = mimir_streamingpromql::QueryTimeRange::new_range(0, 99 * 60_000, 60_000);
    let mut aggregator = Aggregator::new(
        mimir_promql::lex::ItemType::Sum,
        vec!["job".to_string()],
        false,
        Arc::clone(&tracker),
        tr,
        Default::default(),
    )
    .unwrap();
    let metadata: Vec<SeriesMetadata> = (0..8)
        .map(|i| SeriesMetadata {
            labels: series_labels(i),
            drop_name: false,
        })
        .collect();
    let metadata_out = aggregator.compute_groups(&metadata).unwrap();
    assert_eq!(metadata_out.len(), 8);
    for _ in 0..8 {
        let mut data = histogram_data(100);
        aggregator
            .accumulate_next_inner_series(&mut data, false)
            .unwrap();
    }
    let got = [
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::CounterResetHintSlices,
        ),
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::GroupPointerSlices,
        ),
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::AggregationGroup,
        ),
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::Float64Slices,
        ),
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::HistogramPointerSlices,
        ),
    ];
    assert_eq!(got.to_vec(), vec![1024, 128, 1088, 0, 16384]);
    aggregator.finished_reading();
    assert_eq!(
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::CounterResetHintSlices
        ),
        0
    );
    assert_eq!(
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::GroupPointerSlices
        ),
        0
    );
    assert_eq!(
        source_bytes(
            &tracker,
            mimir_proto::client::streaming::MemoryConsumptionSource::AggregationGroup
        ),
        0
    );
}

#[test]
fn w45_vector_scalar_oracle_matches_go() {
    for (histogram, scalar, scalar_left, bool_mode) in [
        (false, 2.0, false, false),
        (false, 2.0, true, false),
        (false, 2.0, true, true),
        (true, 2.0, false, false),
        (true, 2.0, true, false),
    ] {
        let mut r = req("vector-scalar");
        r.points = 100;
        r.histogram = histogram;
        r.scalar = scalar;
        r.scalar_left = scalar_left;
        r.bool = bool_mode;
        let go = oracle(&r);
        assert!(go.error.is_empty(), "Go error: {}", go.error);

        let tracker =
            Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
        let tr = mimir_streamingpromql::QueryTimeRange::new_range(0, 99 * 60_000, 60_000);
        let data = if histogram {
            let mut hist = histogram_data(100);
            let mut pooled =
                mimir_streamingpromql::types::pool::get_hpoint_slice(100, &tracker).unwrap();
            pooled.append(&mut hist.histograms);
            hist.histograms = pooled;
            hist
        } else {
            let mut floats = float_data(100);
            let mut pooled =
                mimir_streamingpromql::types::pool::get_fpoint_slice(100, &tracker).unwrap();
            pooled.append(&mut floats.floats);
            floats.floats = pooled;
            floats
        };
        assert_eq!(
            tracker.peak_estimated_memory_consumption_bytes(),
            go.peak_before,
            "histogram={histogram} scalar_left={scalar_left} bool={bool_mode}"
        );

        let vector = Box::new(TestOperator::new(
            vec![series_labels(0)],
            vec![data],
            Arc::clone(&tracker),
        ));
        let scalar = Box::new(ScalarConstant::new(
            2.0,
            tr,
            Arc::clone(&tracker),
            Default::default(),
        ));
        let mut op = VectorScalarBinaryOperation::new(
            scalar,
            vector,
            scalar_left,
            if bool_mode {
                mimir_promql::lex::ItemType::Eqlc
            } else {
                mimir_promql::lex::ItemType::Add
            },
            bool_mode,
            tr,
            Arc::clone(&tracker),
            Default::default(),
            false,
        )
        .unwrap();
        op.series_metadata(&[], Arc::clone(&tracker)).unwrap();
        let result = op.next_series().unwrap();
        let floats: Vec<(i64, f64)> = result.floats.iter().map(|p| (p.t, p.f)).collect();
        let go_floats: Vec<(i64, f64)> = go.floats.iter().map(|p| (p.t, p.f)).collect();
        assert_eq!(floats, go_floats, "histogram={histogram}");
        assert_eq!(
            result.histograms.len(),
            go.histograms,
            "histogram={histogram}"
        );
        let sources = [
            mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
            mimir_proto::client::streaming::MemoryConsumptionSource::HPointSlices,
        ];
        let got: Vec<u64> = sources.iter().map(|s| source_bytes(&tracker, *s)).collect();
        assert_eq!(
            got, go.current_by_source,
            "histogram={histogram} scalar_left={scalar_left} bool={bool_mode}"
        );
        assert_eq!(
            tracker.peak_estimated_memory_consumption_bytes(),
            go.peak,
            "histogram={histogram} scalar_left={scalar_left} bool={bool_mode} peak"
        );
        let mut result = result;
        mimir_streamingpromql::types::pool::put_fpoint_slice(&mut result.floats, &tracker);
        mimir_streamingpromql::types::pool::put_hpoint_slice(&mut result.histograms, &tracker);
    }
}

#[test]
fn w45_memory_limit_error_text_matches_go() {
    let go = oracle(&req("memory-limit"));
    let tracker = mimir_proto::client::streaming::MemoryConsumptionTracker::new(1, None);
    let err = tracker
        .increase_memory_consumption_by_source(
            2,
            mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
        )
        .unwrap_err();
    assert_eq!(err.to_string(), go.error);
}

#[test]
fn w45_mqe_memory_limit_error_text_matches_go() {
    let queries = [
        "sum(m)",
        "rate(m[5m])",
        "topk(1, m)",
        "histogram_quantile(0.5, m)",
        "quantile(0.5, m)",
        "m + 2",
    ];
    let mut r = req("query-memory-limit");
    r.queries = queries.iter().map(|q| q.to_string()).collect();
    let go: Vec<W45Response> = invoke_oracle("w45-query-oracles", &r).expect("go oracle");
    assert_eq!(go.len(), queries.len());

    let storage = mimir_streamingpromql::MemoryStorage::new(vec![Arc::new(
        mimir_streamingpromql::MemorySeries::from_floats(
            Labels::from_pairs([("__name__", "m"), ("job", "j0")]),
            vec![(0, 1.0), (60_000, 2.0), (120_000, 3.0), (180_000, 4.0)],
        ),
    )]);
    let engine = mimir_streamingpromql::Engine::new(
        mimir_streamingpromql::EngineOptions::default(),
        mimir_streamingpromql::QueryLimits {
            max_estimated_memory_consumption_per_query: 1,
            ..Default::default()
        },
    )
    .unwrap();
    for (query, go) in queries.iter().zip(go) {
        let rust_error = match engine.new_instant_query(storage.clone(), query, 180_000) {
            Ok(mut q) => q.exec().error.unwrap_or_default(),
            Err(err) => err,
        };
        assert_eq!(rust_error, go.error, "{query}");
    }
}

#[test]
fn w45_remote_read_invalid_matcher_type_matches_go() {
    // The Rust half of this comparison lives in
    // crates/mimir-querier/tests/w45_remote_read_error_texts.rs.
    let go = oracle(&req("remote-read-invalid-matcher-type"));
    assert_eq!(go.error, "invalid matcher type");
}

#[test]
fn w45_range_function_scratch_matches_go() {
    for function in ["quantile_over_time", "mad_over_time"] {
        for points in [1usize, 2, 10, 100] {
            let mut r = req("range-function");
            r.function = function.to_string();
            r.points = points;
            let go = oracle(&r);
            assert!(!go.floats.is_empty(), "{function} Go result");
            assert_eq!(
                go.current_by_source,
                vec![0],
                "{function} Go must release scratch (points={points})"
            );
            assert!(
                go.peak >= go.peak_before,
                "{function} Go peak must include scratch (points={points})"
            );
            if points <= 2 {
                // With a tiny ring buffer the scratch slice is what pushes the peak above the
                // pre-call high-water mark, so this proves the allocation actually happened.
                assert!(
                    go.peak > go.peak_before,
                    "{function} Go must allocate scratch (points={points})"
                );
            }

            // Drive the Rust step function through a pooled FPointRingBuffer exactly like the
            // Go oracle, so both sides have the same peak before the call and the scratch slice
            // is the only additional allocation.
            let tracker =
                Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
            let tr = mimir_streamingpromql::QueryTimeRange::new_range(
                0,
                (points.max(1) as i64 - 1) * 60_000,
                60_000,
            );
            let mut ring =
                mimir_streamingpromql::types::FPointRingBuffer::new(Arc::clone(&tracker));
            for i in 0..points {
                ring.append(
                    FPoint {
                        t: i as i64 * 60_000,
                        f: i as f64,
                    },
                    &tracker,
                )
                .unwrap();
            }
            let step_t = (points.max(1) as i64 - 1) * 60_000;
            let mut hist_ring =
                mimir_streamingpromql::types::HPointRingBuffer::new(Arc::clone(&tracker));
            let step = mimir_streamingpromql::types::RangeVectorStepData {
                floats: Some(ring.view_all(None)),
                histograms: Some(hist_ring.view_all(None)),
                mixed_in_extended_range: false,
                step_t,
                range_start: 0,
                range_end: step_t,
                anchored: false,
                smoothed: false,
            };
            let args = vec![mimir_streamingpromql::types::ScalarData {
                samples: vec![FPoint { t: step_t, f: 0.5 }],
            }];
            let emit: Box<mimir_streamingpromql::operators::functions::common::EmitAnnotation> =
                Box::new(|_| {});
            let def = if function == "quantile_over_time" {
                mimir_streamingpromql::operators::functions::range_vectors::quantile_over_time_definition()
            } else {
                mimir_streamingpromql::operators::functions::range_vectors::mad_over_time_definition(
                )
            };
            assert_eq!(
                tracker.peak_estimated_memory_consumption_bytes(),
                go.peak_before,
                "{function} pre-call peak must match Go (points={points})"
            );
            let result =
                (def.step_func.as_ref().unwrap())(&step.as_view(), &args, tr, &emit, &tracker)
                    .unwrap();
            assert!(result.has_float);
            assert_eq!(
                source_bytes(
                    &tracker,
                    mimir_proto::client::streaming::MemoryConsumptionSource::Float64Slices
                ),
                0,
                "{function} scratch must be released (points={points})"
            );
            assert_eq!(
                tracker.peak_estimated_memory_consumption_bytes(),
                go.peak,
                "{function} peak memory must match Go (points={points})"
            );
            ring.close(&tracker);
            hist_ring.close(&tracker);
        }
    }
}

mod w45_twin_http {
    //! Twin-process HTTP checks for W45 API-visible behavior. Go and Rust are booted with
    //! identical YAML and queried over the same path set.
    use std::collections::HashMap;
    use std::path::Path;
    use std::time::Duration;

    use mimir_common::block_on_for_tests;
    use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
    use mimir_conformance::free_test_port;
    use mimir_conformance::twin::{start_mimir, wait_ready, Impl, Proc};
    use serde_json::Value;

    #[derive(Clone, Copy)]
    struct Ports {
        http: u16,
        grpc: u16,
        memberlist: u16,
    }

    fn ports() -> Ports {
        Ports {
            http: free_test_port(),
            grpc: free_test_port(),
            memberlist: free_test_port(),
        }
    }

    fn yaml(p: &Ports, dir: &Path) -> String {
        format!(
            r#"target: querier
multitenancy_enabled: true
server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc}
  log_level: warn
usage_stats:
  enabled: false
activity_tracker:
  filepath: ""
memberlist:
  node_name: w45-querier
  bind_addr: [127.0.0.1]
  bind_port: {memberlist}
  advertise_addr: 127.0.0.1
  advertise_port: {memberlist}
blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  tsdb:
    dir: {tsdb}
ingester:
  ring:
    kvstore:
      store: inmemory
    instance_id: w45-0
    instance_addr: 127.0.0.1
    min_ready_duration: 0s
    replication_factor: 1
"#,
            http = p.http,
            grpc = p.grpc,
            memberlist = p.memberlist,
            bucket = dir.join("bucket").display(),
            tsdb = dir.join("tsdb").display(),
        )
    }

    async fn boot_and_probe(
        which: Impl,
        dir: &Path,
        p: &Ports,
        paths: &[String],
    ) -> (Proc, HashMap<String, (u16, String, String)>) {
        let mut proc = start_mimir(which, "w45-http", dir, &yaml(p, dir), &[]);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();
        wait_ready(&client, &mut proc, p.http, Duration::from_secs(90)).await;
        let mut out = HashMap::new();
        for path in paths {
            let resp = client
                .get(format!("http://127.0.0.1:{port}{path}", port = p.http))
                .header(LOWER_ORG_ID_HEADER_NAME, "tenant-a")
                .timeout(Duration::from_secs(20))
                .send()
                .await
                .unwrap_or_else(|e| panic!("{} GET {path}: {e}", which.name()));
            let status = resp.status().as_u16();
            let content_type = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
                .to_string();
            let body = resp.text().await.unwrap();
            out.insert(path.clone(), (status, content_type, body));
        }
        (proc, out)
    }

    fn stop(mut proc: Proc) {
        proc.sigterm();
        let _ = proc.wait_exit(Duration::from_secs(30));
    }

    #[test]
    fn w45_twin_http_surfaces_match_go() {
        block_on_for_tests(async {
            let tmp = tempfile::tempdir().unwrap();
            let mut procs: Vec<Proc> = Vec::new();
            let base_paths = vec![
                "/prometheus/api/v1/query?query=double_exponential_smoothing(up[5m],0.5,0.5)&time=1700000090".to_string(),
                "/prometheus/api/v1/query?query=holt_winters(up[5m],0.5,0.5)&time=1700000090".to_string(),
                "/prometheus/api/v1/metadata?limit=abc".to_string(),
                "/prometheus/api/v1/query_range?query=vector(1)&start=1700000000&end=1700000090&step=15.5".to_string(),
                "/prometheus/api/v1/query?query=rate(up[5m)&time=1700000090".to_string(),
                "/prometheus/api/v1/query?query=up%20atan2%20up&time=1700000090".to_string(),
            ];
            let mut go: Option<HashMap<String, (u16, String, String)>> = None;
            for which in [Impl::Go, Impl::Rust] {
                let p = ports();
                let dir = tmp.path().join(which.name());
                std::fs::create_dir_all(&dir).unwrap();
                let (proc, observed) = boot_and_probe(which, &dir, &p, &base_paths).await;
                if which == Impl::Go {
                    go = Some(observed);
                } else {
                    let go = go.as_ref().unwrap();
                    for path in &base_paths {
                        let (go_code, go_ct, go_body) = &go[path];
                        let (rust_code, rust_ct, rust_body) = &observed[path];
                        assert_eq!(rust_code, go_code, "{path}");
                        assert_eq!(rust_ct, go_ct, "{path} content-type");
                        if path.contains("metadata") {
                            let gv: Value = serde_json::from_str(go_body).unwrap();
                            let rv: Value = serde_json::from_str(rust_body).unwrap();
                            assert_eq!(rv, gv, "{path}");
                        } else if path.contains("query_range") {
                            assert!(go_body.contains("1700000015.500"), "go: {go_body}");
                            assert!(rust_body.contains("1700000015.500"), "rust: {rust_body}");
                        } else {
                            assert_eq!(rust_body, go_body, "{path}");
                        }
                    }
                }
                procs.push(proc);
            }

            for proc in procs {
                stop(proc);
            }
        });
    }
}
