#![allow(dead_code, unused_imports)]

use std::collections::{BTreeMap, BTreeSet};

use mimir_distributor::otel::{
    self, apply_translation_headers, http_retryable_to_otlp_retryable,
    inspect_otlp_resource_metrics, marshal_export_response, marshal_status,
    otel_metrics_to_series_and_metadata, timeseries_to_otlp_request, truncated_error_message,
    truncated_nested_error_message, ConversionOptions, DistributorError, NameValidationScheme,
    NestedError, OtlpHandlerConfig, OtlpLimits, OtlpPushRequest, PromTimeSeries,
    TranslationStrategy,
};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{self, metric_metadata};
use prost::Message as _;

fn attrs(pairs: &[(&str, &str)]) -> Vec<otel::otlp::KeyValue> {
    pairs
        .iter()
        .map(|(k, v)| otel::otlp::KeyValue {
            key: (*k).to_string(),
            value: Some(otel::otlp::AnyValue {
                value: Some(otel::otlp::AnyValueValue::StringValue((*v).to_string())),
            }),
        })
        .collect()
}

fn resource(pairs: &[(&str, &str)]) -> otel::otlp::ResourceMetrics {
    otel::otlp::ResourceMetrics {
        resource: Some(otel::otlp::Resource {
            attributes: attrs(pairs),
            dropped_attributes_count: 0,
        }),
        scope_metrics: vec![],
        schema_url: String::new(),
    }
}

fn point(value: i64, timestamp_ns: u64) -> otel::otlp::NumberDataPoint {
    otel::otlp::NumberDataPoint {
        attributes: vec![],
        start_time_unix_nano: 0,
        time_unix_nano: timestamp_ns,
        exemplars: vec![],
        flags: 0,
        value: Some(otel::otlp::NumberValue::AsInt(value)),
    }
}

fn gauge_metric(name: &str, point: otel::otlp::NumberDataPoint) -> otel::otlp::Metric {
    otel::otlp::Metric {
        name: name.to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Gauge(otel::otlp::Gauge {
            data_points: vec![point],
        })),
    }
}

fn labels_map(ts: &mimir_proto::timeseries::PreallocTimeseries) -> BTreeMap<String, String> {
    ts.timeseries
        .as_ref()
        .map(|ts| {
            ts.labels
                .iter()
                .map(|l| (l.name.clone(), l.value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

fn elements_match(actual: Vec<LabelAdapter>, expected: &[(&str, &str)]) {
    let actual: BTreeSet<_> = actual.into_iter().map(|l| (l.name, l.value)).collect();
    let expected: BTreeSet<_> = expected
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    assert_eq!(actual, expected);
}

fn metric_name_of(ts: &mimir_proto::timeseries::PreallocTimeseries) -> &str {
    ts.timeseries
        .as_ref()
        .and_then(|ts| ts.labels.iter().find(|l| l.name == "__name__"))
        .map(|l| l.value.as_str())
        .unwrap_or("")
}

fn build_base_metrics(metric: otel::otlp::Metric) -> otel::otlp::MetricsData {
    let mut rm = resource(&[
        ("service.name", "service name"),
        ("service.namespace", "service namespace"),
        ("service.instance.id", "service ID"),
        ("existent-attr", "resource value"),
        ("metric-attr", "resource value"),
        ("job", "resource value"),
        ("instance", "resource value"),
    ]);
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![metric],
        schema_url: String::new(),
    });
    otel::otlp::MetricsData {
        resource_metrics: vec![rm],
    }
}

// Upstream: pkg/distributor/otel_test.go::TestOTelMetricsToTimeSeries
#[test]
fn test_otel_metrics_to_time_series() {
    struct Case {
        name: &'static str,
        promote: Vec<&'static str>,
        keep_identifying: bool,
        custom: bool,
        monotonic: bool,
        custom_labels: Vec<(&'static str, &'static str)>,
        underscore: bool,
        preserve: bool,
        expected: Vec<(&'static str, &'static str)>,
        info: Vec<(&'static str, &'static str)>,
    }
    let cases = vec![
        Case {
            name: "without resource attribute promotion",
            promote: vec![],
            keep_identifying: false,
            custom: false,
            monotonic: false,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "metric value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "keep identifying resource attributes",
            promote: vec![],
            keep_identifying: true,
            custom: false,
            monotonic: false,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "metric value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
                ("service_instance_id", "service ID"),
                ("service_name", "service name"),
                ("service_namespace", "service namespace"),
            ],
        },
        Case {
            name: "with resource attribute promotion",
            promote: vec!["non-existent-attr", "existent-attr"],
            keep_identifying: false,
            custom: false,
            monotonic: false,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "metric value"),
                ("existent_attr", "resource value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "conflicting resource attributes ignored",
            promote: vec![
                "non-existent-attr",
                "existent-attr",
                "metric-attr",
                "job",
                "instance",
            ],
            keep_identifying: false,
            custom: false,
            monotonic: false,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("existent_attr", "resource value"),
                ("metric_attr", "metric value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "resource value"),
            ],
        },
        Case {
            name: "cumulative non-monotonic sum",
            promote: vec![],
            keep_identifying: false,
            custom: true,
            monotonic: false,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "metric value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "cumulative monotonic sum",
            promote: vec![],
            keep_identifying: false,
            custom: true,
            monotonic: true,
            custom_labels: vec![("metric-attr", "metric value")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric_total"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
                ("metric_attr", "metric value"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "underscore sanitization",
            promote: vec![],
            keep_identifying: false,
            custom: true,
            monotonic: false,
            custom_labels: vec![("_foo", "bar"), ("_1", "bar"), ("some__thing", "bar")],
            underscore: true,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("key_foo", "bar"),
                ("key_1", "bar"),
                ("some__thing", "bar"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "disable underscore sanitization",
            promote: vec![],
            keep_identifying: false,
            custom: true,
            monotonic: false,
            custom_labels: vec![("_foo", "bar"), ("_1", "bar"), ("some__thing", "bar")],
            underscore: false,
            preserve: true,
            expected: vec![
                ("__name__", "test_metric"),
                ("_foo", "bar"),
                ("_1", "bar"),
                ("some__thing", "bar"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
        Case {
            name: "disable multiple underscore preservation",
            promote: vec![],
            keep_identifying: false,
            custom: true,
            monotonic: false,
            custom_labels: vec![("_foo", "bar"), ("_1", "bar"), ("some__thing", "bar")],
            underscore: false,
            preserve: false,
            expected: vec![
                ("__name__", "test_metric"),
                ("_foo", "bar"),
                ("_1", "bar"),
                ("some_thing", "bar"),
                ("instance", "service ID"),
                ("job", "service namespace/service name"),
            ],
            info: vec![
                ("__name__", "target_info"),
                ("existent_attr", "resource value"),
                ("metric_attr", "resource value"),
                ("job", "service namespace/service name"),
                ("instance", "service ID"),
            ],
        },
    ];
    for case in cases {
        let mut metric = if case.custom {
            let mut p = point(123, 1_000_000_000);
            p.attributes = attrs(&case.custom_labels);
            otel::otlp::Metric {
                name: "test_metric".to_string(),
                description: String::new(),
                unit: String::new(),
                metadata: vec![],
                data: Some(otel::otlp::MetricData::Sum(otel::otlp::Sum {
                    data_points: vec![p],
                    aggregation_temporality: otel::otlp::AggregationTemporality::Cumulative as i32,
                    is_monotonic: case.monotonic,
                })),
            }
        } else {
            let mut p = point(123, 1_000_000_000);
            p.attributes = attrs(&case.custom_labels);
            gauge_metric("test_metric", p)
        };
        if case.name == "with resource attribute promotion"
            || case.name == "conflicting resource attributes ignored"
        {
            metric.description = String::new();
        }
        let md = build_base_metrics(metric);
        let out = otel_metrics_to_series_and_metadata(
            &md,
            &ConversionOptions {
                add_suffixes: true,
                keep_identifying_resource_attributes: case.keep_identifying,
                promote_resource_attributes: case
                    .promote
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                underscore_sanitization: case.underscore,
                preserve_multiple_underscores: case.preserve,
                ..ConversionOptions::default()
            },
        );
        assert!(out.error.is_none(), "{}: {:?}", case.name, out.error);
        assert_eq!(out.dropped, 0, "{}", case.name);
        assert_eq!(out.timeseries.len(), 2, "{}", case.name);
        let ts = out
            .timeseries
            .iter()
            .find(|ts| metric_name_of(ts) != "target_info")
            .unwrap();
        let target = out
            .timeseries
            .iter()
            .find(|ts| metric_name_of(ts) == "target_info")
            .unwrap();
        elements_match(
            ts.timeseries.as_ref().unwrap().labels.clone(),
            &case.expected,
        );
        elements_match(
            target.timeseries.as_ref().unwrap().labels.clone(),
            &case.info,
        );
    }
}

fn histogram_metrics() -> otel::otlp::MetricsData {
    let mut rm = resource(&[
        ("service.name", "service name"),
        ("service.namespace", "service namespace"),
        ("service.instance.id", "service ID"),
        ("existent-attr", "resource value"),
        ("metric-attr", "resource value"),
        ("job", "resource value"),
        ("instance", "resource value"),
    ]);
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![otel::otlp::Metric {
            name: "test_histogram_metric".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(otel::otlp::MetricData::Histogram(otel::otlp::Histogram {
                data_points: vec![otel::otlp::HistogramDataPoint {
                    attributes: attrs(&[("metric-attr", "metric value")]),
                    start_time_unix_nano: 0,
                    time_unix_nano: 1_000_000_000,
                    count: 3,
                    sum: Some(17.8),
                    bucket_counts: vec![2, 0, 1],
                    explicit_bounds: vec![5.0, 10.0],
                    exemplars: vec![],
                    flags: 0,
                    min: None,
                    max: None,
                }],
                aggregation_temporality: otel::otlp::AggregationTemporality::Cumulative as i32,
            })),
        }],
        schema_url: String::new(),
    });
    otel::otlp::MetricsData {
        resource_metrics: vec![rm],
    }
}

// Upstream: pkg/distributor/otel_test.go::TestConvertOTelHistograms
#[test]
fn test_convert_otel_histograms() {
    let md = histogram_metrics();
    for convert in [false, true] {
        let out = otel_metrics_to_series_and_metadata(
            &md,
            &ConversionOptions {
                add_suffixes: true,
                convert_histograms_to_nhcb: convert,
                ..ConversionOptions::default()
            },
        );
        assert!(out.error.is_none(), "{:?}", out.error);
        assert_eq!(out.dropped, 0);
        if convert {
            let series: Vec<_> = out
                .timeseries
                .iter()
                .filter(|ts| metric_name_of(ts) != "target_info")
                .collect();
            assert_eq!(series.len(), 1);
            assert_eq!(series[0].timeseries.as_ref().unwrap().histograms.len(), 1);
        } else {
            assert_eq!(out.timeseries.len(), 6);
            for ts in &out.timeseries {
                assert!(ts.timeseries.as_ref().unwrap().histograms.is_empty());
            }
        }
    }
}

fn empty_metric(data: otel::otlp::MetricData) -> otel::otlp::MetricsData {
    let mut rm = resource(&[]);
    rm.scope_metrics.push(otel::otlp::ScopeMetrics {
        scope: None,
        metrics: vec![otel::otlp::Metric {
            name: "test_metric".to_string(),
            description: String::new(),
            unit: String::new(),
            metadata: vec![],
            data: Some(data),
        }],
        schema_url: String::new(),
    });
    otel::otlp::MetricsData {
        resource_metrics: vec![rm],
    }
}

// Upstream: pkg/distributor/otel_test.go::TestOTelDeltaIngestion
#[test]
fn test_otel_delta_ingestion() {
    let ts = 100_000_000_000u64;
    let number = |attrs: Vec<otel::otlp::KeyValue>| otel::otlp::NumberDataPoint {
        attributes: attrs,
        start_time_unix_nano: 0,
        time_unix_nano: ts,
        exemplars: vec![],
        flags: 0,
        value: Some(otel::otlp::NumberValue::AsInt(5)),
    };
    let cases = vec![
        (
            false,
            empty_metric(otel::otlp::MetricData::Sum(otel::otlp::Sum {
                data_points: vec![number(attrs(&[("metric-attr", "metric value")]))],
                aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
                is_monotonic: true,
            })),
            Some("otlp parse error: invalid temporality and type combination for metric \"test_metric\""),
        ),
        (
            true,
            empty_metric(otel::otlp::MetricData::Sum(otel::otlp::Sum {
                data_points: vec![number(attrs(&[("metric-attr", "metric value")]))],
                aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
                is_monotonic: true,
            })),
            None,
        ),
        (
            false,
            empty_metric(otel::otlp::MetricData::ExponentialHistogram(
                otel::otlp::ExponentialHistogram {
                    data_points: vec![otel::otlp::ExponentialHistogramDataPoint {
                        attributes: attrs(&[("metric-attr", "metric value")]),
                        start_time_unix_nano: 0,
                        time_unix_nano: ts,
                        count: 1,
                        sum: Some(5.0),
                        scale: 0,
                        zero_count: 0,
                        positive: None,
                        negative: None,
                        flags: 0,
                        exemplars: vec![],
                        min: None,
                        max: None,
                        zero_threshold: 0.0,
                    }],
                    aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
                },
            )),
            Some("otlp parse error: invalid temporality and type combination for metric \"test_metric\""),
        ),
        (
            true,
            empty_metric(otel::otlp::MetricData::ExponentialHistogram(
                otel::otlp::ExponentialHistogram {
                    data_points: vec![otel::otlp::ExponentialHistogramDataPoint {
                        attributes: attrs(&[("metric-attr", "metric value")]),
                        start_time_unix_nano: 0,
                        time_unix_nano: ts,
                        count: 1,
                        sum: Some(5.0),
                        scale: 0,
                        zero_count: 0,
                        positive: None,
                        negative: None,
                        flags: 0,
                        exemplars: vec![],
                        min: None,
                        max: None,
                        zero_threshold: 0.0,
                    }],
                    aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
                },
            )),
            None,
        ),
        (
            false,
            empty_metric(otel::otlp::MetricData::Histogram(otel::otlp::Histogram {
                data_points: vec![otel::otlp::HistogramDataPoint {
                    attributes: attrs(&[("metric-attr", "metric value")]),
                    start_time_unix_nano: 0,
                    time_unix_nano: ts,
                    count: 20,
                    sum: Some(30.0),
                    bucket_counts: vec![10, 10, 0],
                    explicit_bounds: vec![1.0, 2.0],
                    exemplars: vec![],
                    flags: 0,
                    min: None,
                    max: None,
                }],
                aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
            })),
            Some("otlp parse error: invalid temporality and type combination for metric \"test_metric\""),
        ),
        (
            true,
            empty_metric(otel::otlp::MetricData::Histogram(otel::otlp::Histogram {
                data_points: vec![otel::otlp::HistogramDataPoint {
                    attributes: attrs(&[("metric-attr", "metric value")]),
                    start_time_unix_nano: 0,
                    time_unix_nano: ts,
                    count: 20,
                    sum: Some(30.0),
                    bucket_counts: vec![10, 10, 0],
                    explicit_bounds: vec![1.0, 2.0],
                    exemplars: vec![],
                    flags: 0,
                    min: None,
                    max: None,
                }],
                aggregation_temporality: otel::otlp::AggregationTemporality::Delta as i32,
            })),
            None,
        ),
    ];
    for (allow, md, expected_err) in cases {
        let out = otel_metrics_to_series_and_metadata(
            &md,
            &ConversionOptions {
                convert_histograms_to_nhcb: true,
                allow_delta_temporality: allow,
                ..ConversionOptions::default()
            },
        );
        if let Some(expected) = expected_err {
            assert_eq!(out.error.as_deref(), Some(expected));
            assert!(out.timeseries.is_empty());
            assert_eq!(out.dropped, 1);
            continue;
        }
        assert!(out.error.is_none(), "{:?}", out.error);
        assert_eq!(out.dropped, 0);
        let series: Vec<_> = out
            .timeseries
            .into_iter()
            .filter(|ts| {
                let ts = ts.timeseries.as_ref().unwrap();
                !ts.labels.is_empty() || !ts.samples.is_empty() || !ts.histograms.is_empty()
            })
            .collect();
        assert_eq!(series.len(), 1);
        let ts = series[0].timeseries.as_ref().unwrap();
        let mut expected_labels = vec![
            LabelAdapter::new("__name__", "test_metric"),
            LabelAdapter::new("metric_attr", "metric value"),
        ];
        expected_labels.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(ts.labels, expected_labels);
        match &ts.histograms[..] {
            [] => {
                assert_eq!(ts.samples[0].timestamp_ms, 100_000);
                assert_eq!(ts.samples[0].value, 5.0);
            }
            [histogram] => {
                assert_eq!(histogram.timestamp, 100_000);
                assert_eq!(
                    histogram.schema,
                    if histogram.custom_values.is_empty() {
                        0
                    } else {
                        -53
                    }
                );
                assert_eq!(
                    histogram.count,
                    Some(cortexpb::histogram::Count::CountInt(
                        if histogram.custom_values.is_empty() {
                            1
                        } else {
                            20
                        }
                    ))
                );
                if !histogram.custom_values.is_empty() {
                    assert_eq!(histogram.positive_spans[0].length, 3);
                    assert_eq!(histogram.positive_deltas, vec![10, 0, -10]);
                    assert_eq!(histogram.custom_values, vec![1.0, 2.0]);
                }
            }
            other => panic!("unexpected histograms: {other:?}"),
        }
    }
}

// Upstream: pkg/distributor/otel_test.go::TestOTelCTZeroIngestion
#[test]
fn test_otel_ct_zero_ingestion() {
    let ts_ns = 100_000_000_000u64;
    let start_ns = ts_ns - 60_000_000_000;
    for enable in [true, false] {
        let md = empty_metric(otel::otlp::MetricData::Sum(otel::otlp::Sum {
            data_points: vec![otel::otlp::NumberDataPoint {
                attributes: attrs(&[("metric-attr", "metric value")]),
                start_time_unix_nano: start_ns,
                time_unix_nano: ts_ns,
                exemplars: vec![],
                flags: 0,
                value: Some(otel::otlp::NumberValue::AsInt(5)),
            }],
            aggregation_temporality: otel::otlp::AggregationTemporality::Cumulative as i32,
            is_monotonic: true,
        }));
        let out = otel_metrics_to_series_and_metadata(
            &md,
            &ConversionOptions {
                add_suffixes: true,
                enable_ct_zero_ingestion: enable,
                convert_histograms_to_nhcb: true,
                ..ConversionOptions::default()
            },
        );
        assert!(out.error.is_none());
        assert_eq!(out.dropped, 0);
        assert_eq!(out.timeseries.len(), 1);
        let ts = out.timeseries[0].timeseries.as_ref().unwrap();
        assert_eq!(ts.created_timestamp, if enable { 40_000 } else { 0 });
        assert_eq!(ts.samples[0].timestamp_ms, 100_000);
    }
}

fn label_values(out: &otel::ConversionOutput, name: &str) -> Vec<String> {
    out.timeseries
        .iter()
        .flat_map(|ts| &ts.timeseries.as_ref().unwrap().labels)
        .filter(|l| l.name == name)
        .map(|l| l.value.clone())
        .collect()
}

// Upstream: prometheusremotewrite/helper.go uses strconv.FormatFloat(v, 'f', -1, 64).
#[test]
fn le_and_quantile_labels_are_formatted_like_go() {
    let values = [
        -0.0,
        2f64.powi(-25),
        0.1,
        1.0,
        101390447851464.0 + 0.125,
        1e21,
    ];
    let want = [
        "-0",
        "0.000000029802322387695312",
        "0.1",
        "1",
        "101390447851464.12",
        "1000000000000000000000",
    ];
    let mut md = histogram_metrics();
    let metrics = &mut md.resource_metrics[0].scope_metrics[0].metrics;
    let Some(otel::otlp::MetricData::Histogram(h)) = &mut metrics[0].data else {
        panic!("histogram expected");
    };
    h.data_points[0].explicit_bounds = values.to_vec();
    h.data_points[0].bucket_counts = vec![0; values.len() + 1];
    metrics.push(otel::otlp::Metric {
        name: "summary".to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(otel::otlp::MetricData::Summary(otel::otlp::Summary {
            data_points: vec![otel::otlp::SummaryDataPoint {
                attributes: vec![],
                start_time_unix_nano: 0,
                time_unix_nano: 1_000_000_000,
                count: 0,
                sum: 0.0,
                quantile_values: values
                    .iter()
                    .map(|q| otel::otlp::ValueAtQuantile {
                        quantile: *q,
                        value: 1.0,
                    })
                    .collect(),
                flags: 0,
            }],
        })),
    });
    let out = otel_metrics_to_series_and_metadata(&md, &ConversionOptions::default());
    assert_eq!(label_values(&out, "le")[..values.len()], want);
    assert_eq!(label_values(&out, "quantile"), want);
}

fn any(value: otel::otlp::AnyValueValue) -> otel::otlp::AnyValue {
    otel::otlp::AnyValue { value: Some(value) }
}

fn array(value: otel::otlp::AnyValueValue) -> otel::otlp::AnyValue {
    any(otel::otlp::AnyValueValue::ArrayValue(
        otel::otlp::ArrayValue {
            values: vec![any(value)],
        },
    ))
}

// Upstream: pdata pcommon/value.go::float64AsString
#[test]
fn double_attributes_are_formatted_like_go() {
    use otel::otlp::AnyValueValue::DoubleValue;
    for (v, want) in [
        (101390447851464.0 + 0.125, "101390447851464.12"),
        (2f64.powi(-25), "2.9802322387695312e-8"),
        (1e21, "1e+21"),
        (-1.5e300, "-1.5e+300"),
        (1e20, "100000000000000000000"),
        (1e-6, "0.000001"),
        (1e-7, "1e-7"),
        (1e-10, "1e-10"),
        (-0.0, "-0"),
        (3.0, "3"),
        (f64::NAN, "NaN"),
        (f64::INFINITY, "Infinity"),
        (f64::NEG_INFINITY, "-Infinity"),
    ] {
        assert_eq!(any(DoubleValue(v)).as_string(), want);
    }
}

// Upstream: pdata pcommon/value.go::marshalJSONNoHTMLEscape
#[test]
fn doubles_in_array_attributes_are_encoded_like_go() {
    use otel::otlp::AnyValueValue::DoubleValue;
    for (v, want) in [
        (1.0, "[1]"),
        (-0.0, "[-0]"),
        (1e-6, "[0.000001]"),
        (1e16, "[10000000000000000]"),
        (1e21, "[1e+21]"),
        (2f64.powi(-25), "[2.9802322387695312e-8]"),
    ] {
        assert_eq!(array(DoubleValue(v)).as_string(), want);
    }
}

#[test]
fn array_and_map_attributes_with_nan_or_inf_are_dropped_like_go() {
    use otel::otlp::AnyValueValue::{DoubleValue, KvlistValue};
    let mut md = histogram_metrics();
    let resource = md.resource_metrics[0].resource.as_mut().unwrap();
    for (key, v) in [("nan", f64::NAN), ("inf", f64::INFINITY), ("one", 1.0)] {
        let map = any(KvlistValue(otel::otlp::KeyValueList {
            values: vec![otel::otlp::KeyValue {
                key: "k".to_string(),
                value: Some(array(DoubleValue(v))),
            }],
        }));
        resource.attributes.push(otel::otlp::KeyValue {
            key: key.to_string(),
            value: Some(map),
        });
    }
    let metrics = &mut md.resource_metrics[0].scope_metrics[0].metrics;
    let Some(otel::otlp::MetricData::Histogram(h)) = &mut metrics[0].data else {
        panic!("histogram expected");
    };
    h.data_points[0].attributes.push(otel::otlp::KeyValue {
        key: "one".to_string(),
        value: Some(array(DoubleValue(f64::NAN))),
    });
    let out = otel_metrics_to_series_and_metadata(
        &md,
        &ConversionOptions {
            promote_resource_attributes: vec!["one".to_string()],
            ..ConversionOptions::default()
        },
    );
    assert_eq!(
        label_values(&out, "one"),
        vec![r#"{"k":[1]}"#; out.timeseries.len()]
    );
    assert!(label_values(&out, "nan").is_empty());
    assert!(label_values(&out, "inf").is_empty());
}

#[test]
fn strings_and_bytes_in_array_attributes_are_encoded_like_go() {
    use otel::otlp::AnyValueValue::{BytesValue, StringValue};
    assert_eq!(
        array(StringValue(
            "<&>\"\\\n\u{8}\u{1}\u{7f}\u{2028}\u{2029}".to_string()
        ))
        .as_string(),
        "[\"<&>\\\"\\\\\\n\\b\\u0001\u{7f}\\u2028\\u2029\"]"
    );
    assert_eq!(array(BytesValue(vec![])).as_string(), "[null]");
    assert_eq!(array(BytesValue(vec![255])).as_string(), r#"["/w=="]"#);
}

// Upstream: pdata internal/json/iterator.go::ReadFloat64, ReadBytes
#[test]
fn json_doubles_and_bytes_are_read_like_go() {
    let md = otel::parse_otlp_json(
        br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"h","histogram":{
        "aggregationTemporality":2,"dataPoints":[{"timeUnixNano":"1000000000","count":"0",
        "bucketCounts":["0","0","0"],"explicitBounds":[3.994404806917373e-11,999999999999999900000],
        "attributes":[{"key":"bytes","value":{"bytesValue":"abcd"}}]}]}}]}]}]}"#,
    )
    .unwrap();
    let out = otel_metrics_to_series_and_metadata(&md, &ConversionOptions::default());
    assert_eq!(
        label_values(&out, "le"),
        [
            "0.00000000003994404806917373",
            "999999999999999900000",
            "+Inf"
        ]
    );
    assert!(label_values(&out, "bytes").iter().all(|v| v == "abcd"));
}
