//! Ported from github.com/grafana/mimir/pkg/querier/querierpb/querier.proto, annotations.go and conversions.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryRequest {
    #[prost(message, required, tag = "1")]
    pub plan: crate::streamingpromqlpb::planning::EncodedQueryPlan,
    #[prost(message, repeated, tag = "2")]
    pub nodes: Vec<crate::querierpb::EvaluationNode>,
    #[prost(uint64, tag = "4")]
    pub batch_size: u64,
    #[prost(uint64, tag = "5")]
    pub series_metadata_batch_size: u64,
    #[prost(bool, tag = "6")]
    pub enable_per_node_annotations: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluationNode {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(message, required, tag = "2")]
    pub time_range: crate::streamingpromqlpb::types::EncodedQueryTimeRange,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponse {
    #[prost(oneof = "evaluate_query_response::Message", tags = "1, 2, 3, 4, 5, 6")]
    pub message: Option<evaluate_query_response::Message>,
}
pub mod evaluate_query_response {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Message {
        #[prost(message, tag = "1")]
        SeriesMetadata(crate::querierpb::EvaluateQueryResponseSeriesMetadata),
        #[prost(message, tag = "2")]
        StringValue(crate::querierpb::EvaluateQueryResponseStringValue),
        #[prost(message, tag = "3")]
        ScalarValue(crate::querierpb::EvaluateQueryResponseScalarValue),
        #[prost(message, tag = "4")]
        InstantVectorSeriesData(crate::querierpb::EvaluateQueryResponseInstantVectorSeriesData),
        #[prost(message, tag = "5")]
        RangeVectorStepData(crate::querierpb::EvaluateQueryResponseRangeVectorStepData),
        #[prost(message, tag = "6")]
        EvaluationCompleted(crate::querierpb::EvaluateQueryResponseEvaluationCompleted),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseSeriesMetadata {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(message, repeated, tag = "2")]
    pub series: Vec<crate::querierpb::SeriesMetadata>,
    #[prost(int64, tag = "3")]
    pub total_series_count_for_node: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesMetadata {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<crate::compat::LabelAdapter>,
    #[prost(bool, tag = "2")]
    pub drop_name: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseStringValue {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseScalarValue {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(message, repeated, tag = "2")]
    pub values: Vec<crate::cortexpb::FloatSample>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseInstantVectorSeriesData {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(message, repeated, tag = "2")]
    pub series: Vec<crate::querierpb::InstantVectorSeriesData>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct InstantVectorSeriesData {
    #[prost(message, repeated, tag = "1")]
    pub floats: Vec<crate::cortexpb::FloatSample>,
    #[prost(message, repeated, tag = "2")]
    pub histograms: Vec<crate::cortexpb::FloatHistogramPair>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseRangeVectorStepData {
    #[prost(int64, tag = "1")]
    pub node_index: i64,
    #[prost(int64, tag = "2")]
    pub series_index: i64,
    #[prost(int64, tag = "3")]
    pub step_t: i64,
    #[prost(int64, tag = "4")]
    pub range_start: i64,
    #[prost(int64, tag = "5")]
    pub range_end: i64,
    #[prost(message, repeated, tag = "6")]
    pub floats: Vec<crate::cortexpb::FloatSample>,
    #[prost(message, repeated, tag = "7")]
    pub histograms: Vec<crate::cortexpb::FloatHistogramPair>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Error {
    #[prost(enumeration = "crate::cortexpb::QueryErrorType", tag = "1")]
    pub r#type: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct EvaluateQueryResponseEvaluationCompleted {
    #[prost(message, required, tag = "1")]
    pub annotations: crate::querierpb::Annotations,
    #[prost(message, required, tag = "2")]
    pub stats: crate::statspb::Stats,
    #[prost(map = "int64, message", tag = "3")]
    pub per_node_stats: std::collections::HashMap<
        i64,
        crate::streamingpromqlpb::types::EncodedOperatorEvaluationStats,
    >,
    #[prost(map = "int64, message", tag = "4")]
    pub per_node_annotations: std::collections::HashMap<i64, crate::querierpb::Annotations>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Annotations {
    #[prost(string, repeated, tag = "1")]
    pub warnings: Vec<String>,
    #[prost(string, repeated, tag = "2")]
    pub infos: Vec<String>,
}

/// Annotation kind mirrored from `annotations.PromQLWarning` / `PromQLInfo`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnnotationKind {
    Warning,
    Info,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StringAnnotation {
    pub msg: String,
    pub kind: AnnotationKind,
}

impl std::fmt::Display for StringAnnotation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.msg)
    }
}

impl std::error::Error for StringAnnotation {}

/// Ported from `NewWarningAnnotation` in `querierpb/annotations.go`.
pub fn new_warning_annotation(msg: impl Into<String>) -> StringAnnotation {
    StringAnnotation {
        msg: msg.into(),
        kind: AnnotationKind::Warning,
    }
}

/// Ported from `NewInfoAnnotation` in `querierpb/annotations.go`.
pub fn new_info_annotation(msg: impl Into<String>) -> StringAnnotation {
    StringAnnotation {
        msg: msg.into(),
        kind: AnnotationKind::Info,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DecodedAnnotations {
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

impl DecodedAnnotations {
    pub fn add(&mut self, annotation: &StringAnnotation) {
        match annotation.kind {
            AnnotationKind::Warning => self.warnings.push(annotation.msg.clone()),
            AnnotationKind::Info => self.infos.push(annotation.msg.clone()),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.warnings.is_empty() && self.infos.is_empty()
    }
}

impl Annotations {
    /// Ported from `Annotations.Decode` in `querierpb/annotations.go`.
    pub fn decode(&self) -> DecodedAnnotations {
        let mut decoded = DecodedAnnotations {
            warnings: Vec::with_capacity(self.warnings.len()),
            infos: Vec::with_capacity(self.infos.len()),
        };
        for msg in &self.infos {
            decoded.add(&new_info_annotation(msg.clone()));
        }
        for msg in &self.warnings {
            decoded.add(&new_warning_annotation(msg.clone()));
        }
        decoded
    }
}

/// Ported from `EncodeAnnotations` in `querierpb/annotations.go`.
///
/// `annotations` maps a formatted annotation message to its kind, mirroring
/// Go's `annotations.Annotations` map of errors. `original_expression` is
/// accepted for API parity; the upstream implementation only uses it when
/// computing line/column positions inside PromQL expressions, which the Rust
/// model does not track.
pub fn encode_annotations(
    annotations: &std::collections::BTreeMap<String, AnnotationKind>,
    _original_expression: &str,
) -> Annotations {
    if annotations.is_empty() {
        return Annotations::default();
    }
    let mut encoded = Annotations::default();
    for (msg, kind) in annotations {
        match kind {
            AnnotationKind::Warning => encoded.warnings.push(msg.clone()),
            AnnotationKind::Info => encoded.infos.push(msg.clone()),
        }
    }
    encoded
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SeriesMetadataValue {
    pub labels: crate::compat::PromLabels,
    pub drop_name: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct InstantVectorSeriesDataValue {
    pub floats: Vec<crate::compat::PromFPoint>,
    pub histograms: Vec<crate::compat::PromHPoint>,
}

/// Ported from `EncodeSeriesMetadataSlice` in `querierpb/conversions.go`.
pub fn encode_series_metadata_slice(values: &[SeriesMetadataValue]) -> Vec<SeriesMetadata> {
    values.iter().map(encode_series_metadata).collect()
}

/// Ported from `EncodeSeriesMetadata` in `querierpb/conversions.go`.
pub fn encode_series_metadata(value: &SeriesMetadataValue) -> SeriesMetadata {
    SeriesMetadata {
        labels: crate::compat::from_labels_to_label_adapters(&value.labels),
        drop_name: value.drop_name,
    }
}

/// Ported from `DecodeSeriesMetadata` in `querierpb/conversions.go`.
pub fn decode_series_metadata(value: &SeriesMetadata) -> SeriesMetadataValue {
    SeriesMetadataValue {
        labels: crate::compat::from_label_adapters_to_labels(&value.labels),
        drop_name: value.drop_name,
    }
}

/// Ported from `EncodeInstantVectorSeriesData` in `querierpb/conversions.go`.
pub fn encode_instant_vector_series_data(
    value: &InstantVectorSeriesDataValue,
) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: crate::compat::from_fpoints_to_float_samples(&value.floats),
        histograms: crate::compat::from_hpoints_to_histograms(&value.histograms),
    }
}

/// Ported from `DecodeInstantVectorSeriesData` in `querierpb/conversions.go`.
pub fn decode_instant_vector_series_data(
    value: &InstantVectorSeriesData,
) -> InstantVectorSeriesDataValue {
    InstantVectorSeriesDataValue {
        floats: crate::compat::from_float_samples_to_fpoints(&value.floats),
        histograms: crate::compat::from_histograms_to_hpoints(&value.histograms),
    }
}
