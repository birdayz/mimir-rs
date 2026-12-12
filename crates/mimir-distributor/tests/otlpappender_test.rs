use mimir_distributor::otlpappender::{
    labels_from_pairs, AppendOptions, Metadata, MimirAppender,
    DEFAULT_INTERVAL_FOR_START_TIMESTAMPS,
};
use mimir_proto::compat::PromLabels;
use mimir_proto::cortexpb::{self, metric_metadata};
use mimir_proto::timeseries::PreallocTimeseries;

#[allow(clippy::too_many_arguments)]
fn append_sample(
    append: &mut MimirAppender,
    labels: PromLabels,
    metadata: Metadata,
    family: &str,
    ct: i64,
    ts: i64,
    value: f64,
    exemplars: Vec<cortexpb::Exemplar>,
) {
    append
        .append_sample(
            labels,
            ct,
            ts,
            value,
            AppendOptions {
                metadata,
                metric_family_name: family.to_string(),
                exemplars,
            },
        )
        .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn append_histogram(
    append: &mut MimirAppender,
    labels: PromLabels,
    metadata: Metadata,
    family: &str,
    ct: i64,
    ts: i64,
    histogram: cortexpb::Histogram,
    exemplars: Vec<cortexpb::Exemplar>,
) {
    append
        .append_histogram(
            labels,
            ct,
            ts,
            histogram,
            AppendOptions {
                metadata,
                metric_family_name: family.to_string(),
                exemplars,
            },
        )
        .unwrap();
}

fn exemplar(trace_id: &str, value: f64, ts: i64) -> cortexpb::Exemplar {
    cortexpb::Exemplar {
        labels: vec![cortexpb::LabelPair::from_strs("traceId", trace_id)],
        value,
        timestamp_ms: ts,
    }
}

fn labels() -> PromLabels {
    labels_from_pairs(&[("__name__", "spam"), ("a", "ham")])
}

fn meta(metric_type: metric_metadata::MetricType) -> Metadata {
    Metadata {
        metric_type,
        unit: "bytes".to_string(),
        help: "help!".to_string(),
    }
}

fn generate_test_histogram(i: i64) -> cortexpb::Histogram {
    cortexpb::Histogram {
        count: Some(cortexpb::histogram::Count::CountInt(12 + (i * 9) as u64)),
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        zero_threshold: 0.001,
        zero_count: Some(cortexpb::histogram::ZeroCount::ZeroCountInt(2 + i as u64)),
        negative_spans: vec![
            cortexpb::BucketSpan {
                offset: 0,
                length: 2,
            },
            cortexpb::BucketSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_deltas: vec![i + 1, 1, -1, 0],
        negative_counts: vec![],
        positive_spans: vec![
            cortexpb::BucketSpan {
                offset: 0,
                length: 2,
            },
            cortexpb::BucketSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_deltas: vec![i + 1, 1, -1, 0],
        positive_counts: vec![],
        reset_hint: 0,
        timestamp: 0,
        custom_values: vec![],
    }
}

fn labels_with_hash_collision() -> (PromLabels, PromLabels) {
    let first = labels_from_pairs(&[
        ("__name__", "metric"),
        ("lbl1", "value"),
        ("lbl2", "l6CQ5y"),
    ]);
    let second = labels_from_pairs(&[
        ("__name__", "metric"),
        ("lbl1", "value"),
        ("lbl2", "v7uDlF"),
    ]);
    if first.hash() == second.hash() {
        return (first, second);
    }
    let first = labels_from_pairs(&[("__name__", "metric"), ("lbl", "HFnEaGl")]);
    let second = labels_from_pairs(&[("__name__", "metric"), ("lbl", "RqcXatm")]);
    assert_eq!(
        first.hash(),
        second.hash(),
        "collision fixtures must collide"
    );
    (first, second)
}

fn strip_empty_objects(series: Vec<PreallocTimeseries>) -> Vec<PreallocTimeseries> {
    series
        .into_iter()
        .filter(|ts| {
            ts.timeseries.as_ref().is_some_and(|ts| {
                !ts.labels.is_empty()
                    || !ts.samples.is_empty()
                    || !ts.histograms.is_empty()
                    || !ts.exemplars.is_empty()
                    || ts.created_timestamp != 0
            })
        })
        .collect()
}

// Upstream: pkg/distributor/otlpappender/mimir_appender_test.go::TestMimirAppender
#[test]
fn test_mimir_appender() {
    let (colliding1, colliding2) = labels_with_hash_collision();
    enum Case {
        NoAppends,
        Single,
        SameSeries,
        DifferentSeries,
        CreatedChanged,
        TooOld,
        TooOldForSome,
        Histogram,
        Mixed,
        Collision,
    }
    let cases = vec![
        ("no appends", Case::NoAppends),
        ("single float sample", Case::Single),
        ("multiple float samples, same series", Case::SameSeries),
        (
            "multiple float samples, different series, same family",
            Case::DifferentSeries,
        ),
        (
            "multiple float samples, same series, but created time changed",
            Case::CreatedChanged,
        ),
        (
            "single float sample, with created timestamp too old",
            Case::TooOld,
        ),
        (
            "single float sample, with created timestamp too old for some samples",
            Case::TooOldForSome,
        ),
        ("single histogram sample", Case::Histogram),
        (
            "mixed float and histogram samples, same series",
            Case::Mixed,
        ),
        ("colliding labels are tracked", Case::Collision),
    ];
    for (name, case) in cases {
        for enable_ct in [false, true] {
            let mut appender = MimirAppender::new_combined_appender();
            appender.enable_created_timestamp_zero_ingestion = enable_ct;
            appender.valid_interval_created_timestamp_zero_ingestion =
                DEFAULT_INTERVAL_FOR_START_TIMESTAMPS;
            let sample_meta = meta(metric_metadata::MetricType::Counter);
            let hist_meta = meta(metric_metadata::MetricType::Histogram);
            match case {
                Case::NoAppends => {}
                Case::Single => append_sample(
                    &mut appender,
                    labels(),
                    sample_meta,
                    "spam",
                    1000,
                    2000,
                    42.0,
                    vec![exemplar("myid", 27.0, 1500)],
                ),
                Case::SameSeries => {
                    append_sample(
                        &mut appender,
                        labels(),
                        sample_meta.clone(),
                        "spam",
                        1000,
                        2000,
                        42.0,
                        vec![exemplar("myid", 27.0, 1500)],
                    );
                    append_sample(
                        &mut appender,
                        labels(),
                        sample_meta,
                        "spam",
                        1000,
                        3000,
                        52.0,
                        vec![exemplar("myid2", 45.0, 2500)],
                    );
                }
                Case::DifferentSeries => {
                    append_sample(
                        &mut appender,
                        labels(),
                        sample_meta.clone(),
                        "spam",
                        1000,
                        2000,
                        42.0,
                        vec![exemplar("myid", 27.0, 1500)],
                    );
                    append_sample(
                        &mut appender,
                        labels_from_pairs(&[("__name__", "spam"), ("a", "cheese")]),
                        sample_meta,
                        "spam",
                        1000,
                        3000,
                        52.0,
                        vec![exemplar("myid2", 45.0, 2500)],
                    );
                }
                Case::CreatedChanged => {
                    append_sample(
                        &mut appender,
                        labels(),
                        sample_meta.clone(),
                        "spam",
                        1000,
                        2000,
                        42.0,
                        vec![exemplar("myid", 27.0, 1500)],
                    );
                    append_sample(
                        &mut appender,
                        labels(),
                        sample_meta,
                        "spam",
                        2400,
                        3000,
                        52.0,
                        vec![exemplar("myid2", 45.0, 2500)],
                    );
                }
                Case::TooOld => {
                    for (ts, value, id, ex_ts) in [
                        (
                            DEFAULT_INTERVAL_FOR_START_TIMESTAMPS + 2000,
                            42.0,
                            "myid",
                            1500,
                        ),
                        (
                            DEFAULT_INTERVAL_FOR_START_TIMESTAMPS + 3000,
                            52.0,
                            "myid2",
                            2500,
                        ),
                    ] {
                        append_sample(
                            &mut appender,
                            labels(),
                            sample_meta.clone(),
                            "spam",
                            1000,
                            ts,
                            value,
                            vec![exemplar(id, if id == "myid" { 27.0 } else { 45.0 }, ex_ts)],
                        );
                    }
                }
                Case::TooOldForSome => {
                    for (ts, value, id, ex_ts) in [
                        (
                            DEFAULT_INTERVAL_FOR_START_TIMESTAMPS - 2000,
                            42.0,
                            "myid",
                            1500,
                        ),
                        (
                            DEFAULT_INTERVAL_FOR_START_TIMESTAMPS + 3000,
                            52.0,
                            "myid2",
                            2500,
                        ),
                    ] {
                        append_sample(
                            &mut appender,
                            labels(),
                            sample_meta.clone(),
                            "spam",
                            1000,
                            ts,
                            value,
                            vec![exemplar(id, if id == "myid" { 27.0 } else { 45.0 }, ex_ts)],
                        );
                    }
                }
                Case::Histogram => append_histogram(
                    &mut appender,
                    labels(),
                    hist_meta,
                    "spam",
                    1000,
                    2000,
                    generate_test_histogram(1),
                    vec![exemplar("myid", 27.0, 1500)],
                ),
                Case::Mixed => {
                    append_sample(
                        &mut appender,
                        labels_from_pairs(&[("__name__", "spam_count"), ("a", "ham")]),
                        sample_meta,
                        "spam",
                        1000,
                        2000,
                        42.0,
                        vec![exemplar("myid", 27.0, 1500)],
                    );
                    append_histogram(
                        &mut appender,
                        labels_from_pairs(&[("__name__", "spam_count"), ("a", "ham")]),
                        hist_meta,
                        "spam",
                        1000,
                        3000,
                        generate_test_histogram(2),
                        vec![exemplar("myid2", 45.0, 2500)],
                    );
                }
                Case::Collision => {
                    for (labels, ts, value) in [
                        (colliding1.clone(), 1000, 42.0),
                        (colliding2.clone(), 2000, 44.0),
                        (colliding1.clone(), 3000, 46.0),
                        (colliding2.clone(), 4000, 48.0),
                    ] {
                        append_sample(
                            &mut appender,
                            labels,
                            sample_meta.clone(),
                            "spam",
                            0,
                            ts,
                            value,
                            vec![],
                        );
                    }
                }
            }
            let (series, metadata) = appender.get_result();
            let series = strip_empty_objects(series);
            match case {
                Case::NoAppends => {
                    assert!(series.is_empty(), "{name}");
                    assert!(metadata.is_empty(), "{name}");
                }
                Case::Single => {
                    assert_eq!(series.len(), 1, "{name}");
                    let ts = series[0].timeseries.as_ref().unwrap();
                    assert_eq!(ts.samples.len(), 1);
                    assert_eq!(ts.samples[0].value, 42.0);
                    assert_eq!(ts.samples[0].timestamp_ms, 2000);
                    assert_eq!(ts.exemplars.len(), 1);
                    assert_eq!(ts.exemplars[0].labels[0].name, "traceId");
                    assert_eq!(ts.created_timestamp, if enable_ct { 1000 } else { 0 });
                    assert_eq!(metadata.len(), 1);
                    assert_eq!(
                        metadata[0].r#type,
                        metric_metadata::MetricType::Counter as i32
                    );
                }
                Case::SameSeries => {
                    assert_eq!(series.len(), 1, "{name}");
                    let ts = series[0].timeseries.as_ref().unwrap();
                    assert_eq!(ts.samples.len(), 2);
                    assert_eq!(ts.samples[1].value, 52.0);
                    assert_eq!(ts.exemplars.len(), 2);
                    assert_eq!(metadata.len(), 1);
                }
                Case::DifferentSeries => {
                    assert_eq!(series.len(), 2, "{name}");
                    assert_eq!(metadata.len(), 1);
                }
                Case::CreatedChanged => {
                    if enable_ct {
                        assert_eq!(series.len(), 2, "{name}");
                        assert_eq!(
                            series[1].timeseries.as_ref().unwrap().created_timestamp,
                            2400
                        );
                    } else {
                        assert_eq!(series.len(), 1, "{name}");
                        assert_eq!(series[0].timeseries.as_ref().unwrap().samples.len(), 2);
                    }
                }
                Case::TooOld => {
                    assert_eq!(series.len(), 1, "{name}");
                    assert_eq!(series[0].timeseries.as_ref().unwrap().created_timestamp, 0);
                    assert_eq!(series[0].timeseries.as_ref().unwrap().samples.len(), 2);
                }
                Case::TooOldForSome => {
                    assert_eq!(series.len(), 1, "{name}");
                    let ts = series[0].timeseries.as_ref().unwrap();
                    assert_eq!(ts.created_timestamp, if enable_ct { 1000 } else { 0 });
                    assert_eq!(ts.samples.len(), 2);
                }
                Case::Histogram => {
                    assert_eq!(series.len(), 1, "{name}");
                    let ts = series[0].timeseries.as_ref().unwrap();
                    assert_eq!(ts.histograms.len(), 1);
                    assert_eq!(
                        metadata[0].r#type,
                        metric_metadata::MetricType::Histogram as i32
                    );
                }
                Case::Mixed => {
                    assert_eq!(series.len(), 1, "{name}");
                    let ts = series[0].timeseries.as_ref().unwrap();
                    assert_eq!(ts.samples.len(), 1);
                    assert_eq!(ts.histograms.len(), 1);
                    assert_eq!(metadata.len(), 2);
                }
                Case::Collision => {
                    assert_eq!(series.len(), 2, "{name}");
                    assert_eq!(appender.collision_count(), 1, "{name}");
                    assert_eq!(metadata.len(), 1);
                }
            }
        }
    }
}
