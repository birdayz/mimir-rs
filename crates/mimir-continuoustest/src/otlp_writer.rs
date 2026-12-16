//! OTLP HTTP writer.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/otlp_writer.go and
//! pkg/distributor/otel.go (TimeseriesToOTLPRequest).

use flate2::write::GzEncoder;
use flate2::Compression;
use std::io::Write;

use mimir_proto::cortexpb::{self, histogram, Exemplar, Histogram, MetricMetadata, TimeSeries};
use reqwest::header::{HeaderValue, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE};

use crate::client::{build_request_headers, RequestOptions, MAX_ERR_MSG_LEN};
use crate::config::ClientConfig;
use crate::otlp::{
    self, exponential_histogram_data_point, metric, number_data_point, AggregationTemporality,
    Exemplar as OtlpExemplar, ExportMetricsServiceRequest, Gauge, Metric, NumberDataPoint,
    Resource, ResourceMetrics, ScopeMetrics,
};
use crate::prometheus_writer::truncate_body;

fn metadata_type_to_otlp(t: i32) -> i32 {
    // Mimic the cast in otlpHTTPWriter (mimirpb.MetricMetadata_MetricType(m.Type)).
    t
}

fn labels_to_attrs(labels: &[cortexpb::LabelPair]) -> (String, Vec<otlp::KeyValue>) {
    let mut name = String::new();
    let mut attrs = Vec::new();
    for l in labels {
        let ln = String::from_utf8_lossy(&l.name);
        let lv = String::from_utf8_lossy(&l.value);
        if ln == "__name__" {
            name = lv.into_owned();
        } else {
            attrs.push(otlp::string_attr(&ln, &lv));
        }
    }
    (name, attrs)
}

fn exemplar_to_otlp(ex: &Exemplar) -> OtlpExemplar {
    let mut filtered = Vec::new();
    for l in &ex.labels {
        filtered.push(otlp::string_attr(
            &String::from_utf8_lossy(&l.name),
            &String::from_utf8_lossy(&l.value),
        ));
    }
    OtlpExemplar {
        filtered_attributes: filtered,
        time_unix_nano: (ex.timestamp_ms as u64).saturating_mul(1_000_000),
        value: Some(otlp::exemplar::Value::AsDouble(ex.value)),
        span_id: Vec::new(),
        trace_id: Vec::new(),
    }
}

fn translate_buckets_layout(spans: &[cortexpb::BucketSpan], deltas: &[i64]) -> (i32, Vec<u64>) {
    if spans.is_empty() {
        return (0, Vec::new());
    }
    let first_span = spans[0];
    let mut buckets_count = first_span.length as usize;
    for span in &spans[1..] {
        buckets_count += span.offset as usize + span.length as usize;
    }
    let mut buckets = vec![0u64; buckets_count];
    let mut bucket_idx: usize = 0;
    let mut delta_idx = 0usize;
    let mut curr_count: i64 = 0;
    let mut first_offset = first_span.offset;
    // Upstream mutates spans[0].Offset to 0 for the loop.
    for (span_i, span) in spans.iter().enumerate() {
        let offset = if span_i == 0 { 0 } else { span.offset };
        bucket_idx += offset as usize;
        for _ in 0..span.length {
            curr_count += deltas.get(delta_idx).copied().unwrap_or_default();
            if let Some(slot) = buckets.get_mut(bucket_idx) {
                *slot = curr_count as u64;
            }
            delta_idx += 1;
            bucket_idx += 1;
        }
    }
    first_offset -= 1;
    (first_offset, buckets)
}

fn histogram_to_otlp(
    histogram: &Histogram,
    attributes: &[otlp::KeyValue],
    exemplars: &[Exemplar],
) -> Result<otlp::ExponentialHistogramDataPoint, String> {
    if matches!(histogram.count, Some(histogram::Count::CountFloat(_))) {
        return Err(format!(
            "prometheus histograms with float counts cannot be converted to OTEL exponential histograms, this is a bug. histogram: {histogram:?}"
        ));
    }
    let count = match histogram.count {
        Some(histogram::Count::CountInt(c)) => c,
        _ => 0,
    };
    let zero_count = match histogram.zero_count {
        Some(histogram::ZeroCount::ZeroCountInt(c)) => c,
        _ => 0,
    };
    let (positive_offset, positive_counts) =
        translate_buckets_layout(&histogram.positive_spans, &histogram.positive_deltas);
    let (negative_offset, negative_counts) =
        translate_buckets_layout(&histogram.negative_spans, &histogram.negative_deltas);
    Ok(otlp::ExponentialHistogramDataPoint {
        attributes: attributes.to_vec(),
        start_time_unix_nano: 0,
        time_unix_nano: (histogram.timestamp as u64).saturating_mul(1_000_000),
        count,
        sum: Some(histogram.sum),
        scale: histogram.schema,
        zero_count,
        positive: Some(exponential_histogram_data_point::Buckets {
            offset: positive_offset,
            bucket_counts: positive_counts,
        }),
        negative: Some(exponential_histogram_data_point::Buckets {
            offset: negative_offset,
            bucket_counts: negative_counts,
        }),
        flags: 0,
        exemplars: exemplars.iter().map(exemplar_to_otlp).collect(),
        min: None,
        max: None,
        zero_threshold: 0.0,
    })
}

/// Builds an OTLP ExportMetricsServiceRequest from a remote-write request, exactly matching
/// distributor.TimeseriesToOTLPRequest.
pub fn timeseries_to_otlp_request(
    timeseries: &[TimeSeries],
    metadata: &[MetricMetadata],
) -> ExportMetricsServiceRequest {
    let mut resource_metrics = Vec::with_capacity(timeseries.len());
    for ts in timeseries {
        let (name, attributes) = labels_to_attrs(&ts.labels);
        let mut metrics = Vec::new();

        if !ts.samples.is_empty() {
            let mut metric = Metric {
                name: name.clone(),
                description: String::new(),
                unit: String::new(),
                data: Some(metric::Data::Gauge(Gauge {
                    data_points: Vec::new(),
                })),
                metadata: Vec::new(),
            };
            for m in metadata {
                if m.metric_family_name == name {
                    metric.description = m.help.clone();
                    metric.unit = m.unit.clone();
                }
            }
            let mut data_points = Vec::with_capacity(ts.samples.len());
            for (i, sample) in ts.samples.iter().enumerate() {
                let mut exemplars = Vec::new();
                if i == 0 {
                    exemplars = ts.exemplars.iter().map(exemplar_to_otlp).collect();
                }
                data_points.push(NumberDataPoint {
                    attributes: attributes.clone(),
                    start_time_unix_nano: 0,
                    time_unix_nano: (sample.timestamp_ms as u64).saturating_mul(1_000_000),
                    value: Some(number_data_point::Value::AsDouble(sample.value)),
                    exemplars,
                    flags: 0,
                });
            }
            if let Some(metric::Data::Gauge(g)) = &mut metric.data {
                g.data_points = data_points;
            }
            metrics.push(metric);
        }

        if !ts.histograms.is_empty() {
            let mut metric = Metric {
                name: name.clone(),
                description: String::new(),
                unit: String::new(),
                data: Some(metric::Data::ExponentialHistogram(
                    otlp::ExponentialHistogram {
                        data_points: Vec::new(),
                        aggregation_temporality: AggregationTemporality::Cumulative as i32,
                    },
                )),
                metadata: Vec::new(),
            };
            for m in metadata {
                if m.metric_family_name == name {
                    metric.description = m.help.clone();
                    metric.unit = m.unit.clone();
                }
            }
            let mut data_points = Vec::with_capacity(ts.histograms.len());
            for (i, histogram) in ts.histograms.iter().enumerate() {
                let exemplars = if i == 0 { ts.exemplars.as_slice() } else { &[] };
                match histogram_to_otlp(histogram, &attributes, exemplars) {
                    Ok(dp) => data_points.push(dp),
                    Err(e) => {
                        // Upstream panics here: a float histogram can never be produced in OTLP
                        // mode, so reaching this path is a bug in the caller.
                        panic!("{e}");
                    }
                }
            }
            if let Some(metric::Data::ExponentialHistogram(h)) = &mut metric.data {
                h.data_points = data_points;
            }
            metrics.push(metric);
        }

        let resource = Resource {
            attributes: vec![otlp::string_attr("resource.attr", "value")],
            dropped_attributes_count: 0,
        };
        let scope_metrics = metrics
            .into_iter()
            .map(|metric| ScopeMetrics {
                scope: Some(otlp::InstrumentationScope::default()),
                metrics: vec![metric],
                schema_url: String::new(),
            })
            .collect();
        resource_metrics.push(ResourceMetrics {
            resource: Some(resource),
            scope_metrics,
            schema_url: String::new(),
        });
    }
    ExportMetricsServiceRequest { resource_metrics }
}

fn compress(input: &[u8]) -> Result<Vec<u8>, String> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(input)
        .map_err(|e| format!("unable to compress data: {e}"))?;
    encoder
        .finish()
        .map_err(|e| format!("unable to compress data: {e}"))
}

pub async fn send_write_request(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    series: &[TimeSeries],
    metadata: &[MetricMetadata],
) -> (i32, Result<(), String>) {
    let request = timeseries_to_otlp_request(series, metadata);
    let raw = otlp::encode_request(&request);
    let compressed = match compress(&raw) {
        Ok(c) => c,
        Err(e) => return (0, Err(e)),
    };
    let url = format!(
        "{}/otlp/v1/metrics",
        cfg.write_base_endpoint.to_string().trim_end_matches('/')
    );
    let request = http
        .post(url)
        .headers(build_request_headers(cfg, &RequestOptions::default(), false))
        .header(CONTENT_ENCODING, HeaderValue::from_static("gzip"))
        .header(ACCEPT_ENCODING, HeaderValue::from_static("gzip"))
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        )
        .timeout(cfg.write_timeout)
        .body(compressed);
    let resp = match request.send().await {
        Ok(r) => r,
        Err(e) => return (0, Err(e.to_string())),
    };
    let status = resp.status();
    let status_code = status.as_u16() as i32;
    if status_code / 100 != 2 {
        let body = resp.text().await.unwrap_or_default();
        return (
            status_code,
            Err(format!(
                "server returned HTTP status {} and body {:?} (truncated to {} bytes)",
                status,
                truncate_body(&body),
                MAX_ERR_MSG_LEN
            )),
        );
    }
    (status_code, Ok(()))
}

#[allow(dead_code)]
fn _metadata_type_marker(t: i32) -> i32 {
    metadata_type_to_otlp(t)
}
