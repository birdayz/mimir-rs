//! Mimir's streaming PromQL engine (MQE).
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql.
//!
//! The engine is intentionally split into the same conceptual layers as the Go
//! implementation: `types` contains the operator interfaces and pooled data
//! structures, `planning` contains the serializable query plan, `operators`
//! executes that plan, and `optimize` rewrites plans before evaluation.

#![allow(clippy::result_large_err)]

pub mod caching;
pub mod compat;
pub mod engine;
pub mod evaluator;
pub mod expression;
pub mod materialize;
pub mod query;
pub mod result;
pub mod test_engine;

pub use engine::{Engine, EngineOptions, QueryLimits, QueryPlanner};
pub mod comparisons;
pub mod floats;
pub mod operators;
pub mod optimize;
pub mod planning;
pub mod requestoptions;
pub mod sliceutil;
mod string_literal;
pub mod testutils;
pub mod types;
pub mod upstreamtestdata;

pub use evaluator::{
    EvaluationObserver, EvaluationSummary, Evaluator, NodeCompletionInfo, NodeEvaluationRequest,
};
pub use materialize::{materialize_node, MaterializeContext, MaterializedOperator};
pub use mimir_promql::{EvalStmt, ValueType};
pub use mimir_proto::client::streaming::{
    InflightMemoryConsumptionTracker, MemoryConsumptionTracker, QueryMetrics,
};
pub use mimir_tsdb::chunkenc::FloatHistogram;
pub use mimir_tsdb::labels::Labels;
pub use operators::selectors::{MemorySeries, MemoryStorage, Storage, StorageSample};
pub use query::Query;
pub use result::{
    InstantVector, PromString, QueryErrorKind, QueryResult, QueryStats, RangeVector, Sample,
    Scalar, Series, Value,
};
pub use types::{NodeQueryCost, QuerySamples, QueryTimeRange};
