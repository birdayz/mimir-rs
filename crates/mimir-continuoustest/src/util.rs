//! Series/histogram generation and query-result verification helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/util.go

use std::fmt::Write as _;

use mimir_proto::compat::{
    self, PromHistogram, PromHistogramBucket, PromSampleHistogram, PromSpan,
};
use mimir_proto::cortexpb::{self, Histogram, LabelPair, MetricMetadata, Sample, TimeSeries};
use rand::Rng;

use crate::time::{format_rfc3339, truncate_millis};

pub const MAX_COMPARISON_DELTA_FLOAT: f64 = 0.001;
pub const MAX_COMPARISON_DELTA_HISTOGRAM: f64 = 0.01;

pub const FLOAT_METRIC_NAME: &str = "mimir_continuous_test_sine_wave_v2";
pub const FLOAT_TYPE_LABEL: &str = "float";
pub const HASH_FACTOR: i64 = 2689;

pub const WRITE_INTERVAL_MS: i64 = 20_000;
pub const WRITE_MAX_AGE_MS: i64 = 50 * 60 * 1000;

pub type PrompbHistogram = Histogram;

pub fn float_metric_metadata() -> Vec<MetricMetadata> {
    vec![MetricMetadata {
        r#type: cortexpb::metric_metadata::MetricType::Gauge as i32,
        metric_family_name: FLOAT_METRIC_NAME.to_string(),
        help: "A neverending sine wave.".to_string(),
        unit: "u".to_string(),
    }]
}

pub type GenerateHistogramFunc = Box<dyn Fn(i64) -> PrompbHistogram + Send + Sync>;
pub type GenerateSeriesFunc =
    Box<dyn Fn(&str, i64, i64, Vec<LabelPair>) -> Vec<TimeSeries> + Send + Sync>;
pub type GenerateValueFunc = Box<dyn Fn(i64) -> f64 + Send + Sync>;
pub type GenerateSampleHistogramFunc =
    Box<dyn Fn(i64, i64) -> Option<PromSampleHistogram> + Send + Sync>;
pub type SkipTimestampFunc = Box<dyn Fn(i64) -> bool + Send + Sync>;

pub struct HistogramProfile {
    pub metric_name: String,
    pub type_label: String,
    pub otel_compatible: bool,
    pub metadata: Vec<MetricMetadata>,
    pub generate_histogram: GenerateHistogramFunc,
    pub generate_sample_histogram: GenerateSampleHistogramFunc,
    pub generate_value: Option<GenerateValueFunc>,
    pub generate_series: GenerateSeriesFunc,
}

pub fn generate_pos_int_histogram(value: i64) -> PromHistogram {
    PromHistogram {
        sum: (value * 10) as f64,
        count: (value * 4) as u64,
        zero_threshold: 0.001,
        schema: 2,
        positive_spans: vec![
            PromSpan {
                offset: 0,
                length: 1,
            },
            PromSpan {
                offset: 3,
                length: 1,
            },
            PromSpan {
                offset: 2,
                length: 2,
            },
        ],
        positive_buckets: vec![value, 0, 0, 0],
        ..Default::default()
    }
}

pub fn generate_neg_int_histogram(value: i64) -> PromHistogram {
    PromHistogram {
        sum: (value * -10) as f64,
        count: (value * 4) as u64,
        zero_threshold: 0.001,
        schema: 2,
        negative_spans: vec![
            PromSpan {
                offset: 0,
                length: 1,
            },
            PromSpan {
                offset: 3,
                length: 1,
            },
            PromSpan {
                offset: 2,
                length: 2,
            },
        ],
        negative_buckets: vec![value, 0, 0, 0],
        ..Default::default()
    }
}

pub fn generate_pos_float_histogram(value: f64) -> compat::PromFloatHistogram {
    compat::PromFloatHistogram {
        sum: value * 10.0,
        count: value * 4.0,
        zero_threshold: 0.001,
        schema: 2,
        positive_spans: vec![
            PromSpan {
                offset: 0,
                length: 1,
            },
            PromSpan {
                offset: 3,
                length: 1,
            },
            PromSpan {
                offset: 2,
                length: 2,
            },
        ],
        positive_buckets: vec![value, value, value, value],
        ..Default::default()
    }
}

pub fn generate_neg_float_histogram(value: f64) -> compat::PromFloatHistogram {
    compat::PromFloatHistogram {
        sum: value * -10.0,
        count: value * 4.0,
        zero_threshold: 0.001,
        schema: 2,
        negative_spans: vec![
            PromSpan {
                offset: 0,
                length: 1,
            },
            PromSpan {
                offset: 3,
                length: 1,
            },
            PromSpan {
                offset: 2,
                length: 2,
            },
        ],
        negative_buckets: vec![value, value, value, value],
        ..Default::default()
    }
}

pub fn generate_int_histogram(value: i64, num_series: i64, gauge: bool) -> PromHistogram {
    let value = value * num_series;
    let mut h = if value >= 0 {
        generate_pos_int_histogram(value)
    } else {
        generate_neg_int_histogram(-value)
    };
    if gauge {
        h.counter_reset_hint = compat::CounterResetHint::GaugeType as i32;
    }
    h
}

pub fn generate_float_histogram(
    value: f64,
    num_series: i64,
    gauge: bool,
) -> compat::PromFloatHistogram {
    let value = value * num_series as f64;
    let mut h = if value >= 0.0 {
        generate_pos_float_histogram(value)
    } else {
        generate_neg_float_histogram(-value)
    };
    if gauge {
        h.counter_reset_hint = compat::CounterResetHint::GaugeType as i32;
    }
    h
}

pub fn generate_sine_wave_value(ts_ms: i64) -> f64 {
    let period_ns = 10.0 * 60.0 * 1_000_000_000.0;
    let nanos = ts_ms as f64 * 1_000_000.0;
    let radians = 2.0 * std::f64::consts::PI * nanos / period_ns;
    radians.sin() + 2.0
}

pub fn generate_histogram_int_value(ts_ms: i64, gauge: bool) -> i64 {
    if gauge {
        (generate_sine_wave_value(ts_ms) * 100.0) as i64
    } else {
        ts_ms.div_euclid(1000)
    }
}

pub fn generate_histogram_float_value(ts_ms: i64, gauge: bool) -> f64 {
    if gauge {
        generate_sine_wave_value(ts_ms) / 10.0
    } else {
        ts_ms.div_euclid(1000) as f64 / 500000.0
    }
}

fn base_labels(name: &str, i: i64, extra: &[LabelPair]) -> Vec<LabelPair> {
    let mut labels = vec![
        LabelPair::from_strs("__name__", name),
        LabelPair::from_strs("series_id", i.to_string()),
        LabelPair::from_strs("hash_extra", (i * HASH_FACTOR).to_string()),
    ];
    labels.extend_from_slice(extra);
    labels
}

pub fn generate_sine_wave_series(
    name: &str,
    ts_ms: i64,
    num_series: i64,
    extra: Vec<LabelPair>,
) -> Vec<TimeSeries> {
    let value = generate_sine_wave_value(ts_ms);
    (0..num_series)
        .map(|i| TimeSeries {
            labels: base_labels(name, i, &extra),
            samples: vec![Sample {
                value,
                timestamp_ms: ts_ms,
            }],
            ..Default::default()
        })
        .collect()
}

pub fn generate_histogram_series_inner(
    name: &str,
    ts_ms: i64,
    num_series: i64,
    generator: &GenerateHistogramFunc,
    extra: Vec<LabelPair>,
) -> Vec<TimeSeries> {
    (0..num_series)
        .map(|i| TimeSeries {
            labels: base_labels(name, i, &extra),
            histograms: vec![generator(ts_ms)],
            ..Default::default()
        })
        .collect()
}

fn int_histogram_to_prompb(ts_ms: i64, h: &PromHistogram) -> Histogram {
    compat::from_histogram_to_histogram_proto(ts_ms, h)
}

fn float_histogram_to_prompb(ts_ms: i64, h: &compat::PromFloatHistogram) -> Histogram {
    compat::from_float_histogram_to_histogram_proto(ts_ms, h)
}

pub fn default_histogram_profiles() -> Vec<HistogramProfile> {
    let int_counter_gen: GenerateHistogramFunc = Box::new(|ts_ms| {
        int_histogram_to_prompb(
            ts_ms,
            &generate_int_histogram(generate_histogram_int_value(ts_ms, false), 1, false),
        )
    });
    let float_counter_gen: GenerateHistogramFunc = Box::new(|ts_ms| {
        float_histogram_to_prompb(
            ts_ms,
            &generate_float_histogram(generate_histogram_float_value(ts_ms, false), 1, false),
        )
    });
    let int_gauge_gen: GenerateHistogramFunc = Box::new(|ts_ms| {
        int_histogram_to_prompb(
            ts_ms,
            &generate_int_histogram(generate_histogram_int_value(ts_ms, true), 1, true),
        )
    });
    let float_gauge_gen: GenerateHistogramFunc = Box::new(|ts_ms| {
        float_histogram_to_prompb(
            ts_ms,
            &generate_float_histogram(generate_histogram_float_value(ts_ms, true), 1, true),
        )
    });

    let profile = |metric_name: &str,
                   type_label: &str,
                   otel_compatible: bool,
                   md_type: cortexpb::metric_metadata::MetricType,
                   help: &str,
                   generator: GenerateHistogramFunc,
                   sample_histogram: GenerateSampleHistogramFunc|
     -> HistogramProfile {
        let generator = std::sync::Arc::new(generator);
        let series_gen_arc = generator.clone();
        let series_gen: GenerateHistogramFunc = Box::new(move |ts| series_gen_arc(ts));
        let generate_histogram: GenerateHistogramFunc = Box::new(move |ts| generator(ts));
        HistogramProfile {
            metric_name: metric_name.to_string(),
            type_label: type_label.to_string(),
            otel_compatible,
            metadata: vec![MetricMetadata {
                r#type: md_type as i32,
                metric_family_name: metric_name.to_string(),
                help: help.to_string(),
                unit: "u".to_string(),
            }],
            generate_series: Box::new(move |name, ts_ms, num_series, extra| {
                generate_histogram_series_inner(name, ts_ms, num_series, &series_gen, extra)
            }),
            generate_histogram,
            generate_sample_histogram: sample_histogram,
            generate_value: None,
        }
    };

    vec![
        profile(
            "mimir_continuous_test_histogram_int_counter_v2",
            "histogram_int_counter",
            true,
            cortexpb::metric_metadata::MetricType::Histogram,
            "A native histogram with integer buckets (counter).",
            int_counter_gen,
            Box::new(|ts_ms, num_series| {
                let h = generate_int_histogram(
                    generate_histogram_int_value(ts_ms, false),
                    num_series,
                    false,
                );
                Some(compat::from_histogram_to_prom_histogram(&h))
            }),
        ),
        profile(
            "mimir_continuous_test_histogram_float_counter_v2",
            "histogram_float_counter",
            false,
            cortexpb::metric_metadata::MetricType::Histogram,
            "A native histogram with float buckets (counter).",
            float_counter_gen,
            Box::new(|ts_ms, num_series| {
                Some(compat::from_float_histogram_to_prom_histogram(
                    &generate_float_histogram(
                        generate_histogram_float_value(ts_ms, false),
                        num_series,
                        false,
                    ),
                ))
            }),
        ),
        profile(
            "mimir_continuous_test_histogram_int_gauge_v2",
            "histogram_int_gauge",
            false,
            cortexpb::metric_metadata::MetricType::Gaugehistogram,
            "A native histogram with integer buckets (gauge).",
            int_gauge_gen,
            Box::new(|ts_ms, num_series| {
                let h = generate_int_histogram(
                    generate_histogram_int_value(ts_ms, true),
                    num_series,
                    true,
                );
                Some(compat::from_histogram_to_prom_histogram(&h))
            }),
        ),
        profile(
            "mimir_continuous_test_histogram_float_gauge_v2",
            "histogram_float_gauge",
            false,
            cortexpb::metric_metadata::MetricType::Gaugehistogram,
            "A native histogram with float buckets (gauge).",
            float_gauge_gen,
            Box::new(|ts_ms, num_series| {
                Some(compat::from_float_histogram_to_prom_histogram(
                    &generate_float_histogram(
                        generate_histogram_float_value(ts_ms, true),
                        num_series,
                        true,
                    ),
                ))
            }),
        ),
    ]
}

pub fn histogram_profiles_for_write_protocol(protocol: &WriteProtocol) -> Vec<HistogramProfile> {
    default_histogram_profiles()
        .into_iter()
        .filter(|p| match protocol {
            WriteProtocol::OtlpHttp => p.otel_compatible,
            _ => true,
        })
        .collect()
}

pub fn query_sum_float(metric_name: &str) -> String {
    format!("sum(max_over_time({metric_name}[1s]))")
}

pub fn query_sum_hist(metric_name: &str) -> String {
    format!("sum(last_over_time({metric_name}[1s]))")
}

pub fn query_sum_float_fan_out(metric_name: &str) -> String {
    format!(r#"sum(max_over_time({{__name__=~"{metric_name}.*"}}[1s]))"#)
}

pub fn query_sum_hist_fan_out(metric_name: &str) -> String {
    format!(r#"sum(last_over_time({{__name__=~"{metric_name}.*"}}[1s]))"#)
}

pub fn align_timestamp_to_interval(ts_ms: i64, interval_ms: i64) -> i64 {
    truncate_millis(ts_ms, interval_ms)
}

pub fn get_query_step(start_ms: i64, end_ms: i64, align_interval_ms: i64) -> i64 {
    const MAX_SAMPLES: i64 = 1000;
    let actual_samples = (end_ms - start_ms) / align_interval_ms;
    if actual_samples <= MAX_SAMPLES {
        return align_interval_ms;
    }
    let step = (end_ms - start_ms) / MAX_SAMPLES;
    ((step / align_interval_ms) + 1) * align_interval_ms
}

pub fn compare_float_values(actual: f64, expected: f64, tolerance: f64) -> bool {
    let delta = ((actual - expected) / tolerance).abs();
    delta < tolerance
}

pub fn compare_histogram_values(
    actual: &PromSampleHistogram,
    expected: &PromSampleHistogram,
    tolerance: f64,
) -> bool {
    compare_float_values(actual.count, expected.count, tolerance)
        && compare_float_values(actual.sum, expected.sum, tolerance)
        && compare_histogram_buckets(&actual.buckets, &expected.buckets, tolerance)
}

pub fn compare_histogram_buckets(
    actual: &[PromHistogramBucket],
    expected: &[PromHistogramBucket],
    tolerance: f64,
) -> bool {
    if actual.len() != expected.len() {
        return false;
    }
    actual
        .iter()
        .zip(expected.iter())
        .all(|(a, e)| compare_histogram_bucket_values(a, e, tolerance))
}

pub fn compare_histogram_bucket_values(
    actual: &PromHistogramBucket,
    expected: &PromHistogramBucket,
    tolerance: f64,
) -> bool {
    actual.boundaries == expected.boundaries
        && compare_float_values(actual.lower, expected.lower, MAX_COMPARISON_DELTA_FLOAT)
        && compare_float_values(actual.upper, expected.upper, MAX_COMPARISON_DELTA_FLOAT)
        && compare_float_values(actual.count, expected.count, tolerance)
}

pub fn min_time(first: i64, second: i64) -> i64 {
    if first > second {
        second
    } else {
        first
    }
}

pub fn max_time(first: i64, second: i64) -> i64 {
    if first > second {
        first
    } else {
        second
    }
}

pub fn rand_time(min_ms: i64, max_ms: i64) -> i64 {
    let delta = max_ms.div_euclid(1000) - min_ms.div_euclid(1000);
    if delta <= 0 {
        return min_ms;
    }
    let mut rng = rand::thread_rng();
    let sec = rng.gen_range(0..delta) + min_ms.div_euclid(1000);
    sec * 1000
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SamplePair {
    pub timestamp_ms: i64,
    pub value: f64,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SampleHistogramPair {
    pub timestamp_ms: i64,
    pub histogram: Option<PromSampleHistogram>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SampleStream {
    pub metric: Vec<(String, String)>,
    pub values: Vec<SamplePair>,
    pub histograms: Vec<SampleHistogramPair>,
}

pub type Matrix = Vec<SampleStream>;
pub type Vector = Vec<SampleStream>;

#[derive(Debug, Clone, PartialEq)]
pub enum QueryValue {
    Matrix(Matrix),
    Vector(Vector),
}

pub fn verify_samples_sum(
    matrix: &Matrix,
    expected_series: i64,
    expected_step_ms: i64,
    generate_value: &GenerateValueFunc,
    generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
    skip_timestamp: Option<&SkipTimestampFunc>,
) -> (i64, Result<(), String>) {
    let mut last_matching_idx: i64 = -1;
    if matrix.len() != 1 {
        return (
            last_matching_idx,
            Err(format!(
                "expected 1 series in the result but got {}",
                matrix.len()
            )),
        );
    }

    let samples = &matrix[0].values;
    let histograms = &matrix[0].histograms;
    let have_samples = !samples.is_empty();
    let have_histograms = !histograms.is_empty();
    if have_samples && have_histograms {
        return (
            last_matching_idx,
            Err("expected only floats or histograms in the result but got both".to_string()),
        );
    }
    if !have_samples && !have_histograms {
        return (
            last_matching_idx,
            Err("expected either floats or histograms in the result but got neither".to_string()),
        );
    }

    if have_histograms {
        let generate = match generate_sample_histogram {
            Some(g) => g,
            None => {
                return (
                    last_matching_idx,
                    Err("histogram result but no histogram generator".to_string()),
                )
            }
        };
        for idx in (0..histograms.len()).rev() {
            let pair = &histograms[idx];
            let histogram = match &pair.histogram {
                Some(h) => h,
                None => {
                    return (
                        last_matching_idx,
                        Err("found null pointer in histogram".to_string()),
                    )
                }
            };
            let ts = pair.timestamp_ms;
            if let Some(skip) = skip_timestamp {
                if skip(ts) {
                    continue;
                }
            }

            let expected = match generate(ts, expected_series) {
                Some(h) => h,
                None => {
                    return (
                        last_matching_idx,
                        Err("expected histogram generator returned nil".to_string()),
                    )
                }
            };
            if !compare_histogram_values(histogram, &expected, MAX_COMPARISON_DELTA_HISTOGRAM) {
                return (
                    last_matching_idx,
                    Err(format!(
                        "histogram at timestamp {} ({}) has sum {} while was expecting {}",
                        ts,
                        format_rfc3339(ts),
                        histogram.sum,
                        expected.sum
                    )),
                );
            }

            if idx < histograms.len() - 1 {
                let next_ts = histograms[idx + 1].timestamp_ms;
                let expected_ts = next_ts - expected_step_ms;
                if ts != expected_ts {
                    return (
                        last_matching_idx,
                        Err(format!(
                            "histogram at timestamp {} ({}) was expected to have timestamp {} ({}) because next histogram has timestamp {} ({})",
                            ts,
                            format_rfc3339(ts),
                            expected_ts,
                            format_rfc3339(expected_ts),
                            next_ts,
                            format_rfc3339(next_ts)
                        )),
                    );
                }
            }
            last_matching_idx = idx as i64;
        }
        return (last_matching_idx, Ok(()));
    }

    for idx in (0..samples.len()).rev() {
        let sample = &samples[idx];
        let ts = sample.timestamp_ms;
        if let Some(skip) = skip_timestamp {
            if skip(ts) {
                continue;
            }
        }

        let expected_value = generate_value(ts) * expected_series as f64;
        if !compare_float_values(sample.value, expected_value, MAX_COMPARISON_DELTA_FLOAT) {
            let comparison = format_expected_and_actual_values_comparison(
                matrix,
                expected_series,
                generate_value,
            );
            return (
                last_matching_idx,
                Err(format!(
                    "sample at timestamp {} ({}) has value {} while was expecting {}, full result comparison:
{}",
                    ts,
                    format_rfc3339(ts),
                    sample.value,
                    expected_value,
                    comparison
                )),
            );
        }

        if idx < samples.len() - 1 {
            let next_ts = samples[idx + 1].timestamp_ms;
            let expected_ts = next_ts - expected_step_ms;
            if ts != expected_ts {
                return (
                    last_matching_idx,
                    Err(format!(
                        "sample at timestamp {} ({}) was expected to have timestamp {} ({}) because next sample has timestamp {} ({})",
                        ts,
                        format_rfc3339(ts),
                        expected_ts,
                        format_rfc3339(expected_ts),
                        next_ts,
                        format_rfc3339(next_ts)
                    )),
                );
            }
        }
        last_matching_idx = idx as i64;
    }
    (last_matching_idx, Ok(()))
}

pub fn format_expected_and_actual_values_comparison(
    matrix: &Matrix,
    expected_series: i64,
    generate_value: &GenerateValueFunc,
) -> String {
    const PRECISION: usize = 4;
    let mut builder = String::new();
    let _ = writeln!(builder, "Timestamp      Expected  Actual");
    let samples = &matrix[0].values;
    for sample in samples {
        let actual = sample.value;
        let expected = expected_series as f64 * generate_value(sample.timestamp_ms);
        let matched = compare_float_values(actual, expected, MAX_COMPARISON_DELTA_FLOAT);
        let _ = write!(
            builder,
            "{} ({})  {:.*}  {:.*}",
            sample.timestamp_ms,
            format_rfc3339(sample.timestamp_ms),
            PRECISION,
            expected,
            PRECISION,
            actual
        );
        if !matched {
            let _ = write!(builder, "  (value differs!)");
        }
        let _ = writeln!(builder);
    }
    builder
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum WriteProtocol {
    #[default]
    Prometheus,
    Prometheus2,
    OtlpHttp,
}

impl WriteProtocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Prometheus => "prometheus",
            Self::Prometheus2 => "prometheus2",
            Self::OtlpHttp => "otlp-http",
        }
    }

    pub fn parse(s: &str) -> Result<Self, String> {
        match s {
            "prometheus" => Ok(Self::Prometheus),
            "prometheus2" => Ok(Self::Prometheus2),
            "otlp-http" => Ok(Self::OtlpHttp),
            other => Err(format!("invalid write protocol {other:?}")),
        }
    }
}

impl std::fmt::Display for WriteProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn label_pair_eq(a: &LabelPair, b: &LabelPair) -> bool {
    a.name == b.name && a.value == b.value
}

#[cfg(test)]
#[path = "util_tests.rs"]
mod tests;
