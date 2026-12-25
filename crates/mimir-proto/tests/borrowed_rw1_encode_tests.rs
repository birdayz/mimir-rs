//! `BorrowedTimeSeriesView::encode_rw1` / `rw1_encoded_len` must reproduce prost's encoding of
//! `to_owned_timeseries()` byte for byte, for requests decoded from RW1 and from RW2.

use bytes::Bytes;
use mimir_proto::cortexpb::{
    histogram, BucketSpan, Exemplar, Histogram, LabelPair, Sample, TimeSeries, WriteRequest,
};
use mimir_proto::zerocopy::{
    decode_write_request, from_write_request_to_rw2, DecodeOptions, WriteRequestScratch,
};
use prost::Message;

fn label(n: &str, v: &str) -> LabelPair {
    LabelPair {
        name: Bytes::copy_from_slice(n.as_bytes()),
        value: Bytes::copy_from_slice(v.as_bytes()),
    }
}

fn series() -> Vec<TimeSeries> {
    let long = "x".repeat(300);
    vec![
        // Plain float series with many labels.
        TimeSeries {
            labels: vec![
                label("__name__", "http_requests_total"),
                label("container", "app"),
                label("instance", "10.0.0.1:8080"),
                label("job", "kubernetes-pods"),
                label("namespace", "monitoring"),
                label("pod", "app-7c9f8d-abcde"),
            ],
            samples: vec![Sample {
                value: 12.5,
                timestamp_ms: 1_700_000_000_123,
            }],
            ..Default::default()
        },
        // Zero / negative-zero values, zero, negative and huge timestamps, NaN, +-Inf.
        TimeSeries {
            labels: vec![label("__name__", "edge"), label("le", "+Inf")],
            samples: vec![
                Sample {
                    value: 0.0,
                    timestamp_ms: 0,
                },
                Sample {
                    value: -0.0,
                    timestamp_ms: -1,
                },
                Sample {
                    value: f64::NAN,
                    timestamp_ms: 1,
                },
                Sample {
                    value: f64::INFINITY,
                    timestamp_ms: i64::MAX,
                },
                Sample {
                    value: f64::NEG_INFINITY,
                    timestamp_ms: i64::MIN,
                },
                Sample {
                    value: 1e-300,
                    timestamp_ms: 127,
                },
                Sample {
                    value: -2.5,
                    timestamp_ms: 128,
                },
            ],
            created_timestamp: 1_699_999_999_000,
            ..Default::default()
        },
        // Long and unicode label values; negative created timestamp; no samples.
        TimeSeries {
            labels: vec![
                label("__name__", "unicode_metric"),
                label("long", &long),
                label("text", "grüße 日本 🚀"),
            ],
            samples: vec![],
            created_timestamp: -5,
            ..Default::default()
        },
        // Histograms and exemplars go through `to_owned_timeseries`.
        TimeSeries {
            labels: vec![label("__name__", "latency"), label("job", "api")],
            histograms: vec![Histogram {
                count: Some(histogram::Count::CountInt(10)),
                sum: 3.25,
                schema: 3,
                zero_threshold: 1e-128,
                zero_count: Some(histogram::ZeroCount::ZeroCountInt(1)),
                positive_spans: vec![BucketSpan {
                    offset: -2,
                    length: 3,
                }],
                positive_deltas: vec![2, -1, 4],
                timestamp: 1_700_000_000_500,
                ..Default::default()
            }],
            ..Default::default()
        },
        TimeSeries {
            labels: vec![label("__name__", "with_exemplar")],
            samples: vec![Sample {
                value: 1.0,
                timestamp_ms: 1_700_000_000_000,
            }],
            exemplars: vec![Exemplar {
                labels: vec![label("trace_id", "abc123")],
                value: 1.0,
                timestamp_ms: 1_700_000_000_000,
            }],
            ..Default::default()
        },
    ]
}

fn check(wire: &[u8], opts: DecodeOptions<'_>, what: &str) {
    let mut scratch = WriteRequestScratch::new();
    let borrowed = decode_write_request(wire, opts, &mut scratch).expect("decode");
    let mut checked = 0;
    for (i, ts) in borrowed.timeseries().enumerate() {
        let want = ts.to_owned_timeseries();
        let mut want_bytes = Vec::new();
        want.encode_raw(&mut want_bytes);
        let mut got = Vec::new();
        ts.encode_rw1(&mut got);
        assert_eq!(got, want_bytes, "{what}: series {i} bytes");
        assert_eq!(
            ts.rw1_encoded_len(),
            want.encoded_len(),
            "{what}: series {i} len"
        );
        // Round trip, compared re-encoded: NaN samples make `PartialEq` unusable here.
        assert_eq!(
            TimeSeries::decode(got.as_slice()).unwrap().encode_to_vec(),
            want.encode_to_vec(),
            "{what}: series {i} decode"
        );
        checked += 1;
    }
    assert_eq!(checked, series().len(), "{what}");
}

#[test]
fn encode_rw1_matches_prost_for_rw1_decoded_series() {
    let req = WriteRequest {
        timeseries: series(),
        ..Default::default()
    };
    check(&req.encode_to_vec(), DecodeOptions::classic(), "rw1");
}

#[test]
fn encode_rw1_matches_prost_for_rw2_decoded_series() {
    let req = WriteRequest {
        timeseries: series(),
        ..Default::default()
    };
    let rw2 = from_write_request_to_rw2(&req, 0, None)
        .expect("rw2")
        .encode_to_vec();
    check(&rw2, DecodeOptions::rw2(), "rw2");
}
