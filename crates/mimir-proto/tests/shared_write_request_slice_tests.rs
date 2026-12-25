//! Wire parity of `SharedWriteRequestSlice` (borrowing per-replica encoder) against the
//! materializing encoders it replaces: `PreallocWriteRequestMessage` (Go
//! `PreallocTimeseries.MarshalToSizedBuffer`, `pkg/mimirpb/timeseries.go:309-315`) and
//! `WriteRequest::for_indexes`.

use std::sync::Arc;

use bytes::Bytes;
use mimir_proto::cortexpb::{
    Exemplar, Histogram, LabelPair, MetricMetadata, PreallocSeriesWire,
    PreallocWriteRequestMessage, Sample, SharedWriteRequestSlice, TimeSeries, WriteRequest,
};
use prost::Message;

fn label(n: &str, v: &str) -> LabelPair {
    LabelPair {
        name: Bytes::copy_from_slice(n.as_bytes()),
        value: Bytes::copy_from_slice(v.as_bytes()),
    }
}

fn series(i: usize) -> TimeSeries {
    let mut labels = vec![label("__name__", &format!("metric_{i}")), label("job", "j")];
    for k in 0..(i % 5) {
        labels.push(label(&format!("l{k}"), &"v".repeat(k * 7 + i)));
    }
    TimeSeries {
        labels,
        samples: (0..(i % 3 + 1))
            .map(|s| Sample {
                value: i as f64 + s as f64 / 3.0,
                timestamp_ms: 1_700_000_000_000 + (i * 10 + s) as i64,
            })
            .collect(),
        exemplars: if i.is_multiple_of(4) {
            vec![Exemplar {
                labels: vec![label("trace_id", "abc")],
                value: 1.5,
                timestamp_ms: 1_700_000_000_123,
            }]
        } else {
            Vec::new()
        },
        histograms: if i % 6 == 5 {
            vec![Histogram {
                timestamp: 1_700_000_000_456,
                schema: 3,
                ..Default::default()
            }]
        } else {
            Vec::new()
        },
        created_timestamp: if i.is_multiple_of(2) {
            1_699_999_999_000
        } else {
            0
        },
    }
}

fn metadata(i: usize) -> MetricMetadata {
    MetricMetadata {
        r#type: (i % 4) as i32,
        metric_family_name: format!("family_{i}"),
        help: format!("help {i}"),
        unit: if i.is_multiple_of(2) {
            "seconds".into()
        } else {
            String::new()
        },
    }
}

fn request(source: i32, skip_label_validation: bool) -> WriteRequest {
    WriteRequest {
        timeseries: (0..12).map(series).collect(),
        metadata: (0..4).map(metadata).collect(),
        source,
        skip_label_validation,
        ..Default::default()
    }
}

/// Raw bytes for some series. Deliberately NOT the re-encoding of the decoded series, so the test
/// proves the cached bytes are emitted verbatim (as Go emits `marshalledData`).
fn raw_for(req: &WriteRequest) -> Arc<[Option<Bytes>]> {
    (0..req.timeseries.len())
        .map(|i| {
            i.is_multiple_of(3)
                .then(|| Bytes::from(series(i + 100).encode_to_vec()))
        })
        .collect::<Vec<_>>()
        .into()
}

/// The pre-fix encoder: `SharedPushRequest::materialize_prealloc`.
fn materialized_prealloc(
    req: &WriteRequest,
    raw: Option<&[Option<Bytes>]>,
    indexes: &[usize],
    initial_metadata_index: usize,
) -> PreallocWriteRequestMessage {
    let mut timeseries = Vec::new();
    let mut metadata = Vec::new();
    for &i in indexes {
        if i >= initial_metadata_index {
            if let Some(m) = req.metadata.get(i - initial_metadata_index) {
                metadata.push(m.clone());
            }
        } else if let Some(r) = raw.and_then(|r| r.get(i)).and_then(Option::as_ref) {
            timeseries.push(PreallocSeriesWire::Raw(r.clone()));
        } else if let Some(ts) = req.timeseries.get(i) {
            timeseries.push(PreallocSeriesWire::Owned(ts.clone()));
        }
    }
    PreallocWriteRequestMessage {
        timeseries,
        source: req.source,
        metadata,
        skip_label_validation: req.skip_label_validation,
        skip_label_count_validation: false,
    }
}

fn index_sets(imi: usize) -> Vec<Vec<usize>> {
    vec![
        (0..imi + 4).collect(),
        vec![],
        vec![0],
        vec![imi + 2],
        vec![11, 3, 7, 0, imi + 3, imi, 5],
        vec![1, imi + 1, 2, imi + 2, 4, 6, 8, 10],
        (0..imi).rev().collect(),
        // Out-of-range series and metadata entries are skipped by every encoder.
        vec![2, imi + 9, 4],
    ]
}

#[test]
fn shared_slice_encodes_identically_to_materialized_prealloc() {
    for (source, skip) in [(0, false), (1, false), (2, true), (0, true)] {
        let req = Arc::new(request(source, skip));
        let imi = req.timeseries.len();
        let raw = raw_for(&req);
        for raw in [Some(Arc::clone(&raw)), None] {
            for indexes in index_sets(imi) {
                let slice = SharedWriteRequestSlice {
                    request: Arc::clone(&req),
                    raw_timeseries: raw.clone(),
                    indexes: indexes.clone().into(),
                    initial_metadata_index: imi,
                };
                let want =
                    materialized_prealloc(&req, raw.as_deref(), &indexes, imi).encode_to_vec();
                let got = slice.encode_to_vec();
                assert_eq!(
                    got,
                    want,
                    "source={source} skip={skip} raw={} indexes={indexes:?}",
                    raw.is_some()
                );
                assert_eq!(
                    slice.encoded_len(),
                    got.len(),
                    "encoded_len indexes={indexes:?}"
                );
            }
        }
    }
}

#[test]
fn shared_slice_without_raw_matches_for_indexes_and_decodes_back() {
    let req = Arc::new(request(1, true));
    let imi = req.timeseries.len();
    for indexes in index_sets(imi)
        .into_iter()
        .filter(|ix| ix.iter().all(|&i| i < imi + 4))
    {
        let slice = SharedWriteRequestSlice {
            request: Arc::clone(&req),
            raw_timeseries: None,
            indexes: indexes.clone().into(),
            initial_metadata_index: imi,
        };
        let got = slice.encode_to_vec();
        let want = req.for_indexes(&indexes, imi);
        assert_eq!(got, want.encode_to_vec(), "indexes={indexes:?}");
        assert_eq!(WriteRequest::decode(got.as_slice()).unwrap(), want);
    }
}

#[test]
fn shared_slice_encode_does_not_touch_label_refcounts() {
    // Every label `Bytes` is a slice of one shared buffer (as after zero-copy decode). Each
    // replica's message must share the decoded request (one `Arc` handle per replica) instead of
    // owning cloned series, and still encode the same bytes as the owned `for_indexes` form.
    let buf = Bytes::from_static(b"__name__metric_xjobjvalue");
    let ts = TimeSeries {
        labels: vec![
            LabelPair {
                name: buf.slice(0..8),
                value: buf.slice(8..16),
            },
            LabelPair {
                name: buf.slice(16..19),
                value: buf.slice(19..20),
            },
        ],
        samples: vec![Sample {
            value: 1.0,
            timestamp_ms: 1,
        }],
        ..Default::default()
    };
    let req = Arc::new(WriteRequest {
        timeseries: vec![ts.clone(); 3],
        ..Default::default()
    });
    let slices: Vec<_> = (0..3)
        .map(|_| SharedWriteRequestSlice {
            request: Arc::clone(&req),
            raw_timeseries: None,
            indexes: vec![0, 1, 2].into(),
            initial_metadata_index: 3,
        })
        .collect();
    assert_eq!(Arc::strong_count(&req), 4);
    for s in &slices {
        assert_eq!(
            s.encode_to_vec(),
            req.for_indexes(&[0, 1, 2], 3).encode_to_vec()
        );
    }
    drop(slices);
    assert_eq!(Arc::strong_count(&req), 1);
}

#[test]
fn shared_slice_is_encode_only() {
    let bytes = request(0, false).encode_to_vec();
    let err = SharedWriteRequestSlice::decode(bytes.as_slice()).unwrap_err();
    assert!(err.to_string().contains("encode-only"), "{err}");
}
