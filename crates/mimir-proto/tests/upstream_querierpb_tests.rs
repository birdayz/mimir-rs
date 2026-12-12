//! Ported upstream tests for `pkg/querier/querierpb`.

use std::collections::BTreeMap;

use mimir_proto::compat::{
    LabelAdapter, PromFPoint, PromFloatHistogram, PromHPoint, PromLabel, PromLabels,
};
use mimir_proto::querierpb::{
    decode_instant_vector_series_data, decode_series_metadata, encode_annotations,
    encode_instant_vector_series_data, encode_series_metadata, encode_series_metadata_slice,
    new_info_annotation, new_warning_annotation, AnnotationKind, Annotations,
    InstantVectorSeriesData, SeriesMetadata, StringAnnotation,
};

// Upstream: pkg/querier/querierpb/annotations_test.go::TestAnnotations_Decode
#[test]
fn upstream_querierpb_test_annotations_decode() {
    let encoded = Annotations {
        warnings: vec![
            "warning: something isn't quite right".to_string(),
            "warning: something else isn't quite right".to_string(),
        ],
        infos: vec![
            "info: you should know about this".to_string(),
            "info: you should know about this too".to_string(),
        ],
    };

    let decoded = encoded.decode();
    let mut warnings = decoded.warnings.clone();
    warnings.sort();
    let mut infos = decoded.infos.clone();
    infos.sort();
    assert_eq!(
        warnings,
        vec![
            "warning: something else isn't quite right".to_string(),
            "warning: something isn't quite right".to_string()
        ]
    );
    assert_eq!(
        infos,
        vec![
            "info: you should know about this".to_string(),
            "info: you should know about this too".to_string()
        ]
    );

    assert_eq!(
        new_warning_annotation("warn"),
        StringAnnotation {
            msg: "warn".to_string(),
            kind: AnnotationKind::Warning
        }
    );
    assert_eq!(
        new_info_annotation("info"),
        StringAnnotation {
            msg: "info".to_string(),
            kind: AnnotationKind::Info
        }
    );

    let empty = Annotations::default();
    assert!(empty.decode().is_empty());
}

// Upstream: pkg/querier/querierpb/annotations.go::EncodeAnnotations (custom helper coverage)
#[test]
fn upstream_querierpb_custom_encode_annotations() {
    let mut annotations = BTreeMap::new();
    annotations.insert("a warning".to_string(), AnnotationKind::Warning);
    annotations.insert("an info".to_string(), AnnotationKind::Info);

    let encoded = encode_annotations(&annotations, "sum(rate(foo[1m]))");
    assert_eq!(encoded.warnings, vec!["a warning".to_string()]);
    assert_eq!(encoded.infos, vec!["an info".to_string()]);

    let empty: BTreeMap<String, AnnotationKind> = BTreeMap::new();
    let encoded_empty = encode_annotations(&empty, "");
    assert!(encoded_empty.warnings.is_empty());
    assert!(encoded_empty.infos.is_empty());
}

// Upstream: pkg/querier/querierpb/conversions.go::EncodeSeriesMetadata/DecodeSeriesMetadata (custom helper coverage)
#[test]
fn upstream_querierpb_custom_series_metadata_roundtrip() {
    let value = mimir_proto::querierpb::SeriesMetadataValue {
        labels: PromLabels {
            labels: vec![
                PromLabel {
                    name: "__name__".to_string(),
                    value: "up".to_string(),
                },
                PromLabel {
                    name: "job".to_string(),
                    value: "mimir".to_string(),
                },
            ],
        },
        drop_name: true,
    };
    let encoded = encode_series_metadata(&value);
    assert_eq!(
        encoded,
        SeriesMetadata {
            labels: vec![
                LabelAdapter::new("__name__", "up"),
                LabelAdapter::new("job", "mimir")
            ],
            drop_name: true,
        }
    );
    assert_eq!(decode_series_metadata(&encoded), value);

    let batch = encode_series_metadata_slice(std::slice::from_ref(&value));
    assert_eq!(batch, vec![encoded]);
}

// Upstream: pkg/querier/querierpb/conversions.go::EncodeInstantVectorSeriesData/DecodeInstantVectorSeriesData (custom helper coverage)
#[test]
fn upstream_querierpb_custom_instant_vector_series_data_roundtrip() {
    let value = mimir_proto::querierpb::InstantVectorSeriesDataValue {
        floats: vec![PromFPoint { t: 1, f: 1.5 }, PromFPoint { t: 2, f: 2.5 }],
        histograms: vec![PromHPoint {
            t: 3,
            h: PromFloatHistogram {
                count: 4.0,
                sum: 10.0,
                zero_threshold: 0.001,
                zero_count: 1.0,
                positive_spans: vec![mimir_proto::compat::PromSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![2.0],
                ..Default::default()
            },
        }],
    };
    let encoded = encode_instant_vector_series_data(&value);
    assert_eq!(encoded.floats.len(), 2);
    assert_eq!(encoded.floats[0].timestamp_ms, 1);
    assert_eq!(encoded.floats[0].value, 1.5);
    assert_eq!(encoded.histograms.len(), 1);
    assert_eq!(encoded.histograms[0].timestamp_ms, 3);
    let histogram = encoded.histograms[0].histogram.as_ref().unwrap();
    assert_eq!(histogram.count, 4.0);
    assert_eq!(histogram.sum, 10.0);

    let decoded = decode_instant_vector_series_data(&encoded);
    assert_eq!(decoded, value);
    let _ = InstantVectorSeriesData::default();
}
