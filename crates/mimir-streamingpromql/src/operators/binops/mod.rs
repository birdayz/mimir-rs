//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops.

pub mod and_unless;
pub mod binary_operation;
pub mod grouped;
pub mod one_to_one;
pub mod operator_buffer;
pub mod or;
pub mod scalar_scalar;
pub mod vector_scalar;

pub use binary_operation::{
    arithmetic_and_comparison_operation_func, bool_comparison_operation_func, build_matchers,
    fill_group_labels_func, filter_series, format_conflict_error, group_labels_func,
    vector_matching_group_key_func, BinaryOperationFunc, Hints, VectorVectorEvaluator,
};
