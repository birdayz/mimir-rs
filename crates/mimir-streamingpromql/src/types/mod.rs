//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types.

pub mod annotations;
pub mod data;
pub mod functions;
pub mod histogram;
pub mod operator;
pub mod opts;
pub mod pool;
pub mod ring;
pub mod stats;

pub use annotations::{Annotation, Annotations};
pub use data::{
    append_hpoint_copies, append_series_metadata, has_duplicate_series, FPoint, FSlices, HPoint,
    HSlices, InstantVectorSeriesData, InstantVectorSeriesDataIterator, NextSample, QueryTimeRange,
    RangeVectorStepData, RangeVectorStepView, ScalarData, SeriesMetadata,
};
pub use functions::{AnnotationGenerator, EmitAnnotationCallback, EmitAnnotationFunc};
pub use operator::{
    Error, InstantVectorOperator, Matcher, Matchers, Operator, PrepareParams, RangeVectorOperator,
    ScalarOperator, SeriesOperator, StringOperator, EOS,
};
pub use opts::{parse_explain_values, ExplainValue, MimirQueryOpts};
pub use pool::{
    ensure_fpoint_capacity_power_of_two, ensure_hpoint_capacity_power_of_two, is_power_of_two,
    BoolSlicePool, FPointSlicePool, HPointSlicePool, IntSlicePool, LabelsMemoryAccounting,
    LimitingBucketedPool, SeriesMetadataSlicePool, BOOL_SIZE, COUNTER_RESET_HINT_SIZE, F64_SIZE,
    F_POINT_SIZE, HISTOGRAM_POINTER_SIZE, H_POINT_SIZE, I64_SIZE, INT_SIZE,
    MAX_EXPECTED_POINTS_PER_SERIES, MAX_EXPECTED_SERIES_PER_RESULT, SERIES_METADATA_SIZE,
    VECTOR_SAMPLE_SIZE,
};
pub use ring::{FPointRingBuffer, FPointRingBufferView, HPointRingBuffer, HPointRingBufferView};
pub use stats::{finalize_and_combine, NodeQueryCost, OperatorEvaluationStats, QuerySamples};

pub use mimir_tsdb::labels::{Label, Labels};
pub use mimir_tsdb::matcher::{LabelMatcher, MatchType};

#[allow(non_snake_case)]
pub fn HasDuplicateSeries(metadata: &[SeriesMetadata]) -> bool {
    has_duplicate_series(metadata)
}
