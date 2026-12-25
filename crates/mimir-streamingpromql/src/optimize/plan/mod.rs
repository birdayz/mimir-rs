//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan.

pub mod commonsubexpressionelimination;
pub(crate) mod core_passes;
pub mod kinds;
pub mod model;
pub mod multiaggregation;
pub mod node;
pub mod rangevectorsplitting;
pub mod remoteexec;
pub mod splitandcache;

pub use model::{QueryParameters, QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion};
pub use node::PlanNode;

pub use eliminate_deduplicate_and_merge::EliminateDeduplicateAndMergeOptimizationPass;
pub use narrow_selectors::NarrowSelectorsOptimizationPass;
pub use remove_statically_empty_expressions::RemoveStaticallyEmptyExpressionsOptimizationPass;
pub use skip_histogram_decoding::SkipHistogramDecodingOptimizationPass;

pub mod eliminate_deduplicate_and_merge;
pub mod narrow_selectors;
pub mod remove_statically_empty_expressions;
pub mod skip_histogram_decoding;
