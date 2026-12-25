//! `SharedPushRequest::wire_slice` must put exactly the bytes of the materializing encoders it
//! replaces on the wire (`materialize_prealloc` with cached RW1 bytes, `materialize` without).

use std::sync::Arc;

use bytes::Bytes;
use mimir_distributor::distributor::SharedPushRequest;
use mimir_proto::cortexpb::{LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest};
use prost::Message;

fn ts(i: usize) -> TimeSeries {
    TimeSeries {
        labels: vec![
            LabelPair {
                name: Bytes::from_static(b"__name__"),
                value: Bytes::from(format!("m{i}")),
            },
            LabelPair {
                name: Bytes::from_static(b"pod"),
                value: Bytes::from(format!("pod-{}", i * 7)),
            },
        ],
        samples: vec![Sample {
            value: i as f64,
            timestamp_ms: 1_000 + i as i64,
        }],
        ..Default::default()
    }
}

fn shared(raw: bool, indexes: Vec<usize>) -> SharedPushRequest {
    let request = WriteRequest {
        timeseries: (0..8).map(ts).collect(),
        metadata: vec![MetricMetadata {
            metric_family_name: "m0".into(),
            help: "h".into(),
            ..Default::default()
        }],
        source: 1,
        ..Default::default()
    };
    let raw_timeseries = raw.then(|| {
        (0..8)
            .map(|i| (i % 2 == 1).then(|| Bytes::from(ts(i + 50).encode_to_vec())))
            .collect::<Vec<_>>()
            .into()
    });
    SharedPushRequest {
        request: Arc::new(request),
        raw_timeseries,
        indexes: indexes.into(),
        initial_metadata_index: 8,
        serialized_size: 0,
    }
}

#[test]
fn wire_slice_matches_materialized_encoders() {
    for indexes in [
        vec![0, 1, 2, 3, 4, 5, 6, 7, 8],
        vec![7, 2, 8, 5],
        vec![8],
        vec![],
        vec![1, 3],
    ] {
        let with_raw = shared(true, indexes.clone());
        assert_eq!(
            with_raw.wire_slice().encode_to_vec(),
            with_raw.materialize_prealloc().encode_to_vec(),
            "raw indexes={indexes:?}"
        );
        let owned = shared(false, indexes.clone());
        assert_eq!(
            owned.wire_slice().encode_to_vec(),
            owned.materialize().encode_to_vec(),
            "owned indexes={indexes:?}"
        );
    }
}
