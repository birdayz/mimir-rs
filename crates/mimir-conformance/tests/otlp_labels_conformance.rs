//! Labels of OTLP series and exemplars compared with Go's OTLP converter.
//!
//! Upstream:
//! - vendor/github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite
//! - vendor/go.opentelemetry.io/collector/pdata/pcommon/value.go

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use mimir_cmd::mimir_distributor::otel::{
    otel_metrics_to_series_and_metadata, otlp, parse_otlp_json, ConversionOptions,
};
use mimir_conformance::oracle::invoke_oracle;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::prost::Message as _;
use serde::{Deserialize, Serialize};

#[derive(Serialize)]
struct Request {
    body: String,
    promote_resource_attributes: Vec<String>,
    promote_scope_metadata: bool,
    allow_utf8: bool,
}

#[derive(Debug, Deserialize, PartialEq, PartialOrd)]
struct Exemplar {
    labels: Vec<(String, String)>,
    value_bits: u64,
    timestamp: i64,
}

#[derive(Debug, Deserialize, PartialEq, PartialOrd)]
struct Series {
    labels: Vec<(String, String)>,
    exemplars: Vec<Exemplar>,
}

#[derive(Deserialize)]
struct Response {
    json: String,
    from_protobuf: Vec<Series>,
    from_json: Vec<Series>,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn finite(&mut self) -> f64 {
        const SPECIAL: [f64; 12] = [
            0.0,
            1.0,
            1e-6,
            f64::from_bits(0x3eb0_c6f7_a0b5_ed8c),
            1e-7,
            1e-10,
            1e16,
            1e20,
            999999999999999900000.0,
            1e21,
            5e-324,
            f64::MAX,
        ];
        let scale = 2f64.powi(self.below(130) as i32 - 90);
        let v = match self.below(7) {
            0 => SPECIAL[self.below(12) as usize],
            // Few significant bits: many of these lie exactly between two shortest decimals.
            1 | 2 => (self.next() >> (40 + self.below(23))) as f64 * scale,
            3 => (self.next() >> 11) as f64 * scale,
            4 => (self.next() >> self.below(64)) as f64,
            5 => self.below(100_000) as f64 / 1000.0,
            _ => f64::from_bits(self.next()),
        };
        let v = if v.is_finite() { v } else { 2.5 };
        if self.below(3) == 0 {
            -v
        } else {
            v
        }
    }

    fn double(&mut self) -> f64 {
        match self.below(20) {
            0 => [f64::NAN, f64::INFINITY, f64::NEG_INFINITY][self.below(3) as usize],
            _ => self.finite(),
        }
    }
}

fn metric(name: &str, data: otlp::MetricData) -> otlp::Metric {
    otlp::Metric {
        name: name.into(),
        data: Some(data),
        ..Default::default()
    }
}

fn metrics_data(metrics: Vec<otlp::Metric>) -> otlp::MetricsData {
    otlp::MetricsData {
        resource_metrics: vec![otlp::ResourceMetrics {
            resource: Some(otlp::Resource::default()),
            scope_metrics: vec![otlp::ScopeMetrics {
                scope: Some(otlp::InstrumentationScope {
                    name: "scope".into(),
                    ..Default::default()
                }),
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn rust_series(md: &otlp::MetricsData, opts: &ConversionOptions) -> Vec<Series> {
    let out = otel_metrics_to_series_and_metadata(md, opts);
    assert_eq!((None, 0), (out.error, out.dropped));
    let labels = |ls: &[LabelAdapter]| {
        ls.iter()
            .map(|l| (l.name.clone(), l.value.clone()))
            .collect()
    };
    out.timeseries
        .iter()
        .flat_map(|ts| &ts.timeseries)
        .map(|ts| Series {
            labels: labels(&ts.labels),
            exemplars: ts
                .exemplars
                .iter()
                .map(|e| Exemplar {
                    labels: labels(&e.labels),
                    value_bits: e.value.to_bits(),
                    timestamp: e.timestamp_ms,
                })
                .collect(),
        })
        .collect()
}

fn assert_same_as_go(md: &otlp::MetricsData, opts: &ConversionOptions) -> usize {
    let go: Response = invoke_oracle(
        "otlp-labels",
        &Request {
            body: B64.encode(md.encode_to_vec()),
            promote_resource_attributes: opts.promote_resource_attributes.clone(),
            promote_scope_metadata: opts.promote_scope_metadata,
            allow_utf8: opts.allow_utf8,
        },
    )
    .unwrap();
    let from_json = parse_otlp_json(&B64.decode(&go.json).unwrap()).unwrap();
    for (format, md, go) in [
        ("protobuf", md, &go.from_protobuf),
        ("json", &from_json, &go.from_json),
    ] {
        let rust = rust_series(md, opts);
        let differs: Vec<_> = rust
            .iter()
            .zip(go)
            .filter(|(rust, go)| rust != go)
            .take(5)
            .collect();
        assert!(differs.is_empty(), "{format}, (rust, go): {differs:#?}");
        assert_eq!(rust.len(), go.len(), "{format}");
    }
    go.from_json.len()
}

#[test]
fn otlp_le_and_quantile_labels_match_go() {
    let mut rng = Rng(1);
    let mut bounds: Vec<f64> = (0..5000).map(|_| rng.double()).collect();
    bounds.push(-0.0);
    bounds.sort_by(f64::total_cmp);
    bounds.dedup_by_key(|v| v.to_bits());
    let histogram = otlp::Histogram {
        data_points: vec![otlp::HistogramDataPoint {
            time_unix_nano: 1_000_000_000,
            bucket_counts: vec![1; bounds.len() + 1],
            explicit_bounds: bounds.clone(),
            ..Default::default()
        }],
        aggregation_temporality: otlp::AggregationTemporality::Cumulative as i32,
    };
    let summary = otlp::Summary {
        data_points: vec![otlp::SummaryDataPoint {
            time_unix_nano: 1_000_000_000,
            // prost leaves out a field with -0.
            quantile_values: bounds
                .iter()
                .filter(|q| q.to_bits() != (-0f64).to_bits())
                .map(|q| otlp::ValueAtQuantile {
                    quantile: *q,
                    value: 1.0,
                })
                .collect(),
            ..Default::default()
        }],
    };
    let md = metrics_data(vec![
        metric("h", otlp::MetricData::Histogram(histogram)),
        metric("s", otlp::MetricData::Summary(summary)),
    ]);
    let compared = assert_same_as_go(&md, &ConversionOptions::default());
    assert!(compared > 7000, "{compared}");
}

fn string(rng: &mut Rng) -> String {
    const CHARS: [char; 24] = [
        'a', 'B', '7', ' ', '"', '\\', '/', '<', '>', '&', '\'', '\n', '\r', '\t', '\u{8}',
        '\u{c}', '\u{1}', '\u{1f}', '\u{7f}', 'é', '\u{2028}', '\u{2029}', '\u{fffd}', '😀',
    ];
    (0..rng.below(8))
        .map(|_| CHARS[rng.below(24) as usize])
        .collect()
}

fn any_value(rng: &mut Rng, depth: u64) -> otlp::AnyValue {
    use otlp::AnyValueValue as V;
    let value = match rng.below(if depth == 0 { 9 } else { 14 }) {
        0..=3 => V::DoubleValue(rng.double()),
        4 => V::IntValue(rng.next() as i64 >> rng.below(64)),
        5 => V::BoolValue(rng.below(2) == 0),
        6 => V::StringValue(string(rng)),
        7 => V::BytesValue(rng.next().to_le_bytes()[..rng.below(8) as usize].to_vec()),
        8 if rng.below(4) == 0 => V::StringValueStrindex(1),
        8 => return otlp::AnyValue { value: None },
        9..=11 => V::ArrayValue(otlp::ArrayValue {
            values: (0..rng.below(4))
                .map(|_| any_value(rng, depth - 1))
                .collect(),
        }),
        _ => V::KvlistValue(otlp::KeyValueList {
            values: (0..rng.below(4))
                .map(|_| attribute(&string(rng), any_value(rng, depth - 1)))
                .collect(),
        }),
    };
    otlp::AnyValue { value: Some(value) }
}

fn attribute(key: &str, value: otlp::AnyValue) -> otlp::KeyValue {
    otlp::KeyValue {
        key: key.into(),
        value: Some(value),
    }
}

fn attributes(rng: &mut Rng) -> Vec<otlp::KeyValue> {
    ["a", "b.c", "d"]
        .iter()
        .map(|key| attribute(key, any_value(rng, 3)))
        .collect()
}

fn exemplars(rng: &mut Rng) -> Vec<otlp::Exemplar> {
    (1..=rng.below(4))
        .map(|i| otlp::Exemplar {
            filtered_attributes: attributes(rng),
            time_unix_nano: i * 1_000_000,
            value: Some(otlp::ExemplarValue::AsDouble(i as f64)),
            trace_id: vec![i as u8; if rng.below(2) == 0 { 16 } else { 0 }],
            ..Default::default()
        })
        .collect()
}

#[test]
fn otlp_attribute_labels_match_go() {
    let mut rng = Rng(2);
    let mut compared = 0;
    for i in 0..60 {
        let gauge = otlp::Gauge {
            data_points: (0..100)
                .map(|i| {
                    let mut attributes = attributes(&mut rng);
                    attributes.push(attribute(
                        "i",
                        otlp::AnyValue {
                            value: Some(otlp::AnyValueValue::IntValue(i)),
                        },
                    ));
                    otlp::NumberDataPoint {
                        attributes,
                        time_unix_nano: 1_000_000_000,
                        exemplars: exemplars(&mut rng),
                        value: Some(otlp::NumberValue::AsInt(1)),
                        ..Default::default()
                    }
                })
                .collect(),
        };
        let mut md = metrics_data(vec![metric("g", otlp::MetricData::Gauge(gauge))]);
        let resource = &mut md.resource_metrics[0];
        resource.resource.as_mut().unwrap().attributes =
            ["service.name", "service.instance.id", "r", "other"]
                .iter()
                .map(|key| attribute(key, any_value(&mut rng, 3)))
                .collect();
        resource.scope_metrics[0].scope.as_mut().unwrap().attributes = attributes(&mut rng);
        compared += assert_same_as_go(
            &md,
            &ConversionOptions {
                promote_resource_attributes: vec!["r".into()],
                promote_scope_metadata: i % 2 == 0,
                allow_utf8: i % 3 == 0,
                ..Default::default()
            },
        );
    }
    assert!(compared >= 6000, "{compared}");
}
