//! Ported from github.com/grafana/mimir/pkg/streamingpromql (all 13 .proto files)

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

pub mod functions {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum Function {
        FUNCTION_UNKNOWN = 0,
        FUNCTION_ABS = 1,
        FUNCTION_ABSENT = 2,
        FUNCTION_ABSENT_OVER_TIME = 3,
        FUNCTION_ACOS = 4,
        FUNCTION_ACOSH = 5,
        FUNCTION_ASIN = 6,
        FUNCTION_ASINH = 7,
        FUNCTION_ATAN = 8,
        FUNCTION_ATANH = 9,
        FUNCTION_AVG_OVER_TIME = 10,
        FUNCTION_CEIL = 11,
        FUNCTION_CHANGES = 12,
        FUNCTION_CLAMP = 13,
        FUNCTION_CLAMP_MAX = 14,
        FUNCTION_CLAMP_MIN = 15,
        FUNCTION_COS = 16,
        FUNCTION_COSH = 17,
        FUNCTION_COUNT_OVER_TIME = 18,
        FUNCTION_DAYS_IN_MONTH = 22,
        FUNCTION_DAY_OF_MONTH = 19,
        FUNCTION_DAY_OF_WEEK = 20,
        FUNCTION_DAY_OF_YEAR = 21,
        FUNCTION_DEG = 23,
        FUNCTION_DELTA = 24,
        FUNCTION_DERIV = 25,
        FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING = 26,
        FUNCTION_EXP = 27,
        FUNCTION_FIRST_OVER_TIME = 86,
        FUNCTION_FLOOR = 28,
        FUNCTION_HISTOGRAM_AVG = 29,
        FUNCTION_HISTOGRAM_COUNT = 30,
        FUNCTION_HISTOGRAM_FRACTION = 31,
        FUNCTION_HISTOGRAM_QUANTILE = 32,
        FUNCTION_HISTOGRAM_QUANTILES = 91,
        FUNCTION_HISTOGRAM_STDDEV = 33,
        FUNCTION_HISTOGRAM_STDVAR = 34,
        FUNCTION_HISTOGRAM_SUM = 35,
        FUNCTION_HOUR = 36,
        FUNCTION_IDELTA = 37,
        FUNCTION_INCREASE = 38,
        FUNCTION_INFO = 83,
        FUNCTION_IRATE = 39,
        FUNCTION_LABEL_JOIN = 40,
        FUNCTION_LABEL_REPLACE = 41,
        FUNCTION_LAST_OVER_TIME = 42,
        FUNCTION_LN = 43,
        FUNCTION_LOG10 = 44,
        FUNCTION_LOG2 = 45,
        FUNCTION_MAD_OVER_TIME = 80,
        FUNCTION_MAX_OF = 89,
        FUNCTION_MAX_OVER_TIME = 46,
        FUNCTION_MINUTE = 48,
        FUNCTION_MIN_OF = 90,
        FUNCTION_MIN_OVER_TIME = 47,
        FUNCTION_MONTH = 49,
        FUNCTION_PREDICT_LINEAR = 50,
        FUNCTION_PRESENT_OVER_TIME = 51,
        FUNCTION_QUANTILE_OVER_TIME = 52,
        FUNCTION_RAD = 53,
        FUNCTION_RATE = 54,
        FUNCTION_RESETS = 55,
        FUNCTION_ROUND = 56,
        FUNCTION_SGN = 57,
        FUNCTION_SIN = 58,
        FUNCTION_SINH = 59,
        FUNCTION_SORT = 60,
        FUNCTION_SORT_BY_LABEL = 76,
        FUNCTION_SORT_BY_LABEL_DESC = 77,
        FUNCTION_SORT_DESC = 61,
        FUNCTION_SQRT = 62,
        FUNCTION_STDDEV_OVER_TIME = 63,
        FUNCTION_STDVAR_OVER_TIME = 64,
        FUNCTION_SUM_OVER_TIME = 65,
        FUNCTION_TAN = 66,
        FUNCTION_TANH = 67,
        FUNCTION_TIMESTAMP = 68,
        FUNCTION_TS_OF_FIRST_OVER_TIME = 78,
        FUNCTION_TS_OF_LAST_OVER_TIME = 79,
        FUNCTION_TS_OF_MAX_OVER_TIME = 85,
        FUNCTION_TS_OF_MIN_OVER_TIME = 84,
        FUNCTION_VECTOR = 69,
        FUNCTION_YEAR = 70,
        FUNCTION_PI = 71,
        FUNCTION_SCALAR = 72,
        FUNCTION_TIME = 73,
        FUNCTION_ADAPTIVE_METRICS_RESERVED_1 = 74,
        FUNCTION_ADAPTIVE_METRICS_RESERVED_2 = 75,
        FUNCTION_SHARDING_CONCAT = 87,
        FUNCTION_SHARDING_AVG = 88,
    }
}

pub mod sharding {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SelectorCardinalityStatistics {
        #[prost(bytes, tag = "1")]
        pub key: Vec<u8>,
        #[prost(uint64, tag = "2")]
        pub cardinality: u64,
    }
}

pub mod commonsubexpressionelimination {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct DuplicateDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct DuplicateFilterDetails {
        #[prost(message, repeated, tag = "1")]
        pub filters: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(int64, tag = "2")]
        pub subset_index: i64,
    }
}

pub mod multiaggregation {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MultiAggregationGroupDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MultiAggregationInstanceDetails {
        #[prost(message, optional, tag = "1")]
        pub aggregation: Option<crate::streamingpromqlpb::core::AggregateExpressionDetails>,
        #[prost(message, repeated, tag = "2")]
        pub filters: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(int64, tag = "3")]
        pub subset_index: i64,
    }
}

pub mod rangevectorsplittingcache {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CachedSeries {
        #[prost(bytes, tag = "1")]
        pub cache_key: Vec<u8>,
        #[prost(int64, tag = "2")]
        pub start: i64,
        #[prost(int64, tag = "3")]
        pub end: i64,
        #[prost(message, repeated, tag = "4")]
        pub series_metadata: Vec<crate::querierpb::SeriesMetadata>,
        #[prost(bytes, tag = "5")]
        pub results: Vec<u8>,
        #[prost(message, required, tag = "6")]
        pub annotations: crate::querierpb::Annotations,
        #[prost(message, required, tag = "7")]
        pub stats: crate::streamingpromqlpb::types::EncodedOperatorEvaluationStats,
    }
}

pub mod rangevectorsplitting {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SumOverTimeIntermediate {
        #[prost(double, tag = "1")]
        pub sum_f: f64,
        #[prost(bool, tag = "2")]
        pub has_float: bool,
        #[prost(double, tag = "3")]
        pub sum_c: f64,
        #[prost(message, optional, tag = "4")]
        pub sum_h: Option<crate::cortexpb::Histogram>,
        #[prost(message, optional, tag = "6")]
        pub comp_h: Option<crate::cortexpb::Histogram>,
        #[prost(bool, tag = "5")]
        pub force_empty_result: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SumOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results: Vec<crate::streamingpromqlpb::rangevectorsplitting::SumOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CountOverTimeIntermediate {
        #[prost(double, tag = "1")]
        pub f: f64,
        #[prost(bool, tag = "2")]
        pub has_float: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CountOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results: Vec<crate::streamingpromqlpb::rangevectorsplitting::CountOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MinMaxOverTimeIntermediate {
        #[prost(double, tag = "1")]
        pub f: f64,
        #[prost(bool, tag = "2")]
        pub has_float: bool,
        #[prost(bool, tag = "3")]
        pub has_histogram: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MinMaxOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results:
            Vec<crate::streamingpromqlpb::rangevectorsplitting::MinMaxOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RateIntermediate {
        #[prost(int64, tag = "1")]
        pub sample_count: i64,
        #[prost(bool, tag = "2")]
        pub is_histogram: bool,
        #[prost(message, optional, tag = "3")]
        pub first_sample: Option<crate::cortexpb::FloatSample>,
        #[prost(message, optional, tag = "4")]
        pub last_sample: Option<crate::cortexpb::FloatSample>,
        #[prost(double, tag = "5")]
        pub delta: f64,
        #[prost(message, optional, tag = "10")]
        pub first_histogram: Option<crate::cortexpb::Histogram>,
        #[prost(message, optional, tag = "11")]
        pub last_histogram: Option<crate::cortexpb::Histogram>,
        #[prost(message, optional, tag = "12")]
        pub delta_histogram: Option<crate::cortexpb::Histogram>,
        #[prost(int64, tag = "14")]
        pub first_histogram_timestamp: i64,
        #[prost(int64, tag = "15")]
        pub last_histogram_timestamp: i64,
        #[prost(bool, tag = "16")]
        pub force_empty_result: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RateIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results: Vec<crate::streamingpromqlpb::rangevectorsplitting::RateIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FirstLastOverTimeIntermediate {
        #[prost(double, tag = "1")]
        pub f: f64,
        #[prost(bool, tag = "2")]
        pub has_float: bool,
        #[prost(message, optional, tag = "3")]
        pub h: Option<crate::cortexpb::Histogram>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FirstLastOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results:
            Vec<crate::streamingpromqlpb::rangevectorsplitting::FirstLastOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AvgOverTimeIntermediate {
        #[prost(double, tag = "1")]
        pub sum_f: f64,
        #[prost(double, tag = "2")]
        pub incremental_avg: f64,
        #[prost(double, tag = "3")]
        pub count_f: f64,
        #[prost(bool, tag = "4")]
        pub use_incremental_calc: bool,
        #[prost(double, tag = "5")]
        pub comp_f: f64,
        #[prost(message, optional, tag = "6")]
        pub avg_h: Option<crate::cortexpb::Histogram>,
        #[prost(message, optional, tag = "9")]
        pub comp_h: Option<crate::cortexpb::Histogram>,
        #[prost(int64, tag = "7")]
        pub count_h: i64,
        #[prost(bool, tag = "8")]
        pub force_empty_result: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AvgOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results: Vec<crate::streamingpromqlpb::rangevectorsplitting::AvgOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct PresentOverTimeIntermediate {
        #[prost(bool, tag = "1")]
        pub present: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct PresentOverTimeIntermediateList {
        #[prost(message, repeated, tag = "1")]
        pub results:
            Vec<crate::streamingpromqlpb::rangevectorsplitting::PresentOverTimeIntermediate>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SplitFunctionCallDetails {}
}

pub mod remoteexec {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RemoteExecutionGroupDetails {
        #[prost(bool, tag = "1")]
        pub eager_load: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RemoteExecutionConsumerDetails {
        #[prost(uint64, tag = "1")]
        pub node_index: u64,
    }
}

pub mod splitandcache {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CacheEntry {
        #[prost(bytes, tag = "1")]
        pub cache_key: Vec<u8>,
        #[prost(message, repeated, tag = "2")]
        pub extents: Vec<crate::streamingpromqlpb::splitandcache::CachedExtent>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CachedExtent {
        #[prost(int64, tag = "1")]
        pub start_t: i64,
        #[prost(int64, tag = "2")]
        pub end_t: i64,
        #[prost(message, repeated, tag = "3")]
        pub series_metadata: Vec<crate::querierpb::SeriesMetadata>,
        #[prost(message, repeated, tag = "4")]
        pub data: Vec<crate::querierpb::InstantVectorSeriesData>,
        #[prost(message, required, tag = "5")]
        pub annotations: crate::querierpb::Annotations,
        #[prost(message, required, tag = "6")]
        pub stats: crate::streamingpromqlpb::types::EncodedOperatorEvaluationStats,
        #[prost(string, tag = "7")]
        pub newest_evaluation_trace_id: String,
        #[prost(int64, tag = "8")]
        pub oldest_evaluation_time: i64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TimeRangeSplitDetails {
        #[prost(message, required, tag = "1")]
        pub split_interval: crate::well_known::GoDuration,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CacheDetails {
        #[prost(message, required, tag = "1")]
        pub split_interval: crate::well_known::GoDuration,
    }
}

pub mod core {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum AggregationOperation {
        AGGREGATION_UNKNOWN = 0,
        AGGREGATION_SUM = 1,
        AGGREGATION_AVG = 2,
        AGGREGATION_COUNT = 3,
        AGGREGATION_MIN = 4,
        AGGREGATION_MAX = 5,
        AGGREGATION_GROUP = 6,
        AGGREGATION_STDDEV = 7,
        AGGREGATION_STDVAR = 8,
        AGGREGATION_TOPK = 9,
        AGGREGATION_BOTTOMK = 10,
        AGGREGATION_COUNT_VALUES = 11,
        AGGREGATION_QUANTILE = 12,
        AGGREGATION_LIMITK = 13,
        AGGREGATION_LIMIT_RATIO = 14,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum BinaryOperation {
        BINARY_UNKNOWN = 0,
        BINARY_LAND = 1,
        BINARY_LOR = 2,
        BINARY_LUNLESS = 3,
        BINARY_ATAN2 = 4,
        BINARY_SUB = 5,
        BINARY_ADD = 6,
        BINARY_MUL = 7,
        BINARY_MOD = 8,
        BINARY_DIV = 9,
        BINARY_POW = 10,
        BINARY_EQLC = 11,
        BINARY_NEQ = 12,
        BINARY_LTE = 13,
        BINARY_LSS = 14,
        BINARY_GTE = 15,
        BINARY_GTR = 16,
        BINARY_TRIM_UPPER = 17,
        BINARY_TRIM_LOWER = 18,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum UnaryOperation {
        UNARY_UNKNOWN = 0,
        UNARY_SUB = 1,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct PositionRange {
        #[prost(int64, tag = "1")]
        pub start: i64,
        #[prost(int64, tag = "2")]
        pub end: i64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct BinaryExpressionHints {
        #[prost(string, repeated, tag = "1")]
        pub include: Vec<String>,
        #[prost(string, repeated, tag = "2")]
        pub exclude: Vec<String>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AggregateExpressionDetails {
        #[prost(
            enumeration = "crate::streamingpromqlpb::core::AggregationOperation",
            tag = "1"
        )]
        pub op: i32,
        #[prost(string, repeated, tag = "2")]
        pub grouping: Vec<String>,
        #[prost(bool, tag = "3")]
        pub without: bool,
        #[prost(message, required, tag = "4")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct BinaryExpressionDetails {
        #[prost(
            enumeration = "crate::streamingpromqlpb::core::BinaryOperation",
            tag = "1"
        )]
        pub op: i32,
        #[prost(message, optional, tag = "2")]
        pub vector_matching: Option<crate::streamingpromqlpb::core::VectorMatching>,
        #[prost(bool, tag = "3")]
        pub return_bool: bool,
        #[prost(message, required, tag = "4")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
        #[prost(message, optional, tag = "5")]
        pub hints: Option<crate::streamingpromqlpb::core::BinaryExpressionHints>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct VectorMatching {
        #[prost(int64, tag = "1")]
        pub card: i64,
        #[prost(string, repeated, tag = "2")]
        pub matching_labels: Vec<String>,
        #[prost(bool, tag = "3")]
        pub on: bool,
        #[prost(string, repeated, tag = "4")]
        pub include: Vec<String>,
        #[prost(message, required, tag = "5")]
        pub fill_values: crate::streamingpromqlpb::core::VectorMatchFillValues,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FunctionCallDetails {
        #[prost(
            enumeration = "crate::streamingpromqlpb::functions::Function",
            tag = "1"
        )]
        pub function: i32,
        #[prost(message, repeated, tag = "2")]
        pub absent_labels: Vec<crate::compat::LabelAdapter>,
        #[prost(message, required, tag = "3")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct NumberLiteralDetails {
        #[prost(double, tag = "1")]
        pub value: f64,
        #[prost(message, required, tag = "2")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct StringLiteralDetails {
        #[prost(string, tag = "1")]
        pub value: String,
        #[prost(message, required, tag = "2")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct UnaryExpressionDetails {
        #[prost(
            enumeration = "crate::streamingpromqlpb::core::UnaryOperation",
            tag = "1"
        )]
        pub op: i32,
        #[prost(message, required, tag = "2")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct VectorSelectorDetails {
        #[prost(message, repeated, tag = "1")]
        pub matchers: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(message, optional, tag = "2")]
        pub timestamp: Option<crate::well_known::GoTimestamp>,
        #[prost(message, required, tag = "3")]
        pub offset: crate::well_known::GoDuration,
        #[prost(message, required, tag = "4")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
        #[prost(bool, tag = "5")]
        pub return_sample_timestamps: bool,
        #[prost(bool, tag = "6")]
        pub skip_histogram_buckets: bool,
        #[prost(bool, tag = "7")]
        pub smoothed: bool,
        #[prost(bool, tag = "10")]
        pub return_sample_timestamps_preserve_histograms: bool,
        #[prost(message, repeated, tag = "11")]
        pub subsets: Vec<crate::streamingpromqlpb::core::SubsetMatchers>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MatrixSelectorDetails {
        #[prost(message, repeated, tag = "1")]
        pub matchers: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(message, optional, tag = "2")]
        pub timestamp: Option<crate::well_known::GoTimestamp>,
        #[prost(message, required, tag = "3")]
        pub offset: crate::well_known::GoDuration,
        #[prost(message, required, tag = "4")]
        pub range: crate::well_known::GoDuration,
        #[prost(message, required, tag = "5")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
        #[prost(bool, tag = "6")]
        pub skip_histogram_buckets: bool,
        #[prost(bool, tag = "7")]
        pub smoothed: bool,
        #[prost(bool, tag = "8")]
        pub anchored: bool,
        #[prost(bool, tag = "9")]
        pub counter_aware: bool,
        #[prost(message, repeated, tag = "12")]
        pub subsets: Vec<crate::streamingpromqlpb::core::SubsetMatchers>,
        #[prost(bool, tag = "13")]
        pub anchored_resets_changes: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SubsetMatchers {
        #[prost(message, repeated, tag = "1")]
        pub filter: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(message, repeated, tag = "2")]
        pub all_matchers: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
    }

    /// `timestamp` is a nullable gogoproto stdtime field (`*time.Time`):
    /// omitted on the wire means `None`, never Go's year-1 zero time.
    #[derive(Clone, PartialEq)]
    pub struct SubqueryDetails {
        pub timestamp: Option<crate::well_known::GoTimestamp>,
        pub offset: crate::well_known::GoDuration,
        pub range: crate::well_known::GoDuration,
        pub step: crate::well_known::GoDuration,
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }
    crate::go_stdtime_message!(SubqueryDetails {
        timestamp: opt = 1,
        offset: msg = 2,
        range: msg = 3,
        step: msg = 4,
        expression_position: msg = 5,
    });

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct StepInvariantExpressionDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct LabelMatcher {
        #[prost(int64, tag = "1")]
        pub r#type: i64,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(string, tag = "3")]
        pub value: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct DeduplicateAndMergeDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct DropNameDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EvaluationRootDetails {}

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct NoOpDetails {
        #[prost(bool, tag = "1")]
        pub matrix_selector: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct VectorMatchFillValues {
        #[prost(double, tag = "1")]
        pub rhs: f64,
        #[prost(double, tag = "2")]
        pub lhs: f64,
        #[prost(bool, tag = "3")]
        pub rhs_set: bool,
        #[prost(bool, tag = "4")]
        pub lhs_set: bool,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct DataLabelSelectorDetails {
        #[prost(message, repeated, tag = "1")]
        pub matchers: Vec<crate::streamingpromqlpb::core::LabelMatcher>,
        #[prost(message, required, tag = "2")]
        pub expression_position: crate::streamingpromqlpb::core::PositionRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct NodeIdentifier {
        #[prost(int64, tag = "1")]
        pub node_id: i64,
    }
}

pub mod planning {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum NodeType {
        NODE_TYPE_UNKNOWN = 0,
        NODE_TYPE_VECTOR_SELECTOR = 1,
        NODE_TYPE_MATRIX_SELECTOR = 2,
        NODE_TYPE_AGGREGATE_EXPRESSION = 3,
        NODE_TYPE_BINARY_EXPRESSION = 4,
        NODE_TYPE_FUNCTION_CALL = 5,
        NODE_TYPE_NUMBER_LITERAL = 6,
        NODE_TYPE_STRING_LITERAL = 7,
        NODE_TYPE_UNARY_EXPRESSION = 8,
        NODE_TYPE_SUBQUERY = 9,
        NODE_TYPE_DUPLICATE = 10,
        NODE_TYPE_DUPLICATE_FILTER = 20,
        NODE_TYPE_DEDUPLICATE_AND_MERGE = 11,
        NODE_TYPE_REMOTE_EXEC_GROUP = 12,
        NODE_TYPE_REMOTE_EXEC_CONSUMER = 16,
        NODE_TYPE_TEST = 13,
        NODE_TYPE_DROP_NAME = 14,
        NODE_TYPE_STEP_INVARIANT_EXPRESSION = 15,
        NODE_TYPE_MULTI_AGGREGATION_GROUP = 17,
        NODE_TYPE_MULTI_AGGREGATION_INSTANCE = 18,
        NODE_TYPE_SPLIT_FUNCTION_OVER_RANGE_VECTOR = 19,
        NODE_TYPE_NO_OP = 21,
        NODE_TYPE_DATA_LABEL_SELECTOR = 22,
        NODE_TYPE_TIME_RANGE_SPLIT = 23,
        NODE_TYPE_CACHE = 24,
        NODE_TYPE_EVALUATION_ROOT = 25,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedQueryPlan {
        #[prost(message, required, tag = "1")]
        pub time_range: crate::streamingpromqlpb::types::EncodedQueryTimeRange,
        #[prost(message, repeated, tag = "2")]
        pub nodes: Vec<crate::streamingpromqlpb::planning::EncodedNode>,
        #[prost(int64, tag = "3")]
        pub root_node: i64,
        #[prost(string, tag = "4")]
        pub original_expression: String,
        #[prost(bool, tag = "5")]
        pub enable_delayed_name_removal: bool,
        #[prost(uint64, tag = "6")]
        pub version: u64,
        #[prost(message, required, tag = "7")]
        pub lookback_delta: crate::well_known::GoDuration,
        #[prost(bool, tag = "8")]
        pub cache_disabled: bool,
        #[prost(
            enumeration = "crate::streamingpromqlpb::types::ExplainValue",
            repeated,
            tag = "9"
        )]
        pub explain: Vec<i32>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedNode {
        #[prost(
            enumeration = "crate::streamingpromqlpb::planning::NodeType",
            tag = "1"
        )]
        pub node_type: i32,
        #[prost(bytes, tag = "2")]
        pub details: Vec<u8>,
        #[prost(int64, repeated, tag = "3")]
        pub children: Vec<i64>,
        #[prost(string, tag = "4")]
        pub r#type: String,
        #[prost(string, tag = "5")]
        pub description: String,
        #[prost(string, repeated, tag = "6")]
        pub children_labels: Vec<String>,
        #[prost(int64, tag = "7")]
        pub node_id: i64,
    }
}

pub mod types {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum ExplainValue {
        EXPLAIN_VALUE_UNKNOWN = 0,
        EXPLAIN_VALUE_COST = 1,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedOperatorEvaluationStats {
        #[prost(message, required, tag = "1")]
        pub all_series: crate::streamingpromqlpb::types::EncodedSubsetStats,
        #[prost(message, repeated, tag = "2")]
        pub subsets: Vec<crate::streamingpromqlpb::types::EncodedSubsetStats>,
        #[prost(message, required, tag = "3")]
        pub time_range: crate::streamingpromqlpb::types::EncodedQueryTimeRange,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedSubsetStats {
        #[prost(int64, repeated, tag = "1")]
        pub samples_processed_per_step: Vec<i64>,
        #[prost(int64, repeated, tag = "2")]
        pub samples_read_if_subsequent_step: Vec<i64>,
        #[prost(int64, repeated, tag = "3")]
        pub samples_read_if_first_step: Vec<i64>,
        #[prost(message, repeated, tag = "4")]
        pub samples_per_node: Vec<crate::streamingpromqlpb::types::EncodedSamplesPerNode>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedSamplesPerNode {
        #[prost(int64, tag = "1")]
        pub node_id: i64,
        #[prost(int64, repeated, tag = "2")]
        pub samples_processed_per_step: Vec<i64>,
        #[prost(int64, repeated, tag = "3")]
        pub samples_read_if_subsequent_step: Vec<i64>,
        #[prost(int64, repeated, tag = "4")]
        pub samples_read_if_first_step: Vec<i64>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct EncodedQueryTimeRange {
        #[prost(int64, tag = "1")]
        pub start_t: i64,
        #[prost(int64, tag = "2")]
        pub end_t: i64,
        #[prost(int64, tag = "3")]
        pub interval_milliseconds: i64,
        #[prost(bool, tag = "4")]
        pub is_instant: bool,
    }
}
