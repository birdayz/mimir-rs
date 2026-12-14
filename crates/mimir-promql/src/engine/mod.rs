//! Ported from github.com/prometheus/prometheus/promql/engine.go,
//! functions.go, quantile.go, histogram_stats_iterator.go and value.go.
//!
//! Classic Prometheus PromQL engine evaluator. Storage traits mirror the
//! upstream storage package while data values use mimir-tsdb types.

pub mod annotations;
mod cancel_scope;
pub mod durations;
#[allow(clippy::module_inception)]
pub mod engine;
pub mod functions;
pub mod histogram_stats;
pub mod matrix_budget;
pub mod metrics;
pub mod nhcb_classic;
pub mod quantile;
pub mod query_logger;
pub mod stats_merge;
pub mod storage;
pub mod value;

pub use super::labels::Labels;
pub use super::parse::parse_duration_public;
pub use annotations::{Annotation, Annotations};
pub use engine::detect_histogram_stats_decoding_public;
pub use engine::{
    find_min_max_time_public, preprocess_expr, set_offset_for_at_modifier_public,
    subquery_time_range, vector_elem_binop_public, Engine, EngineError, EngineOpts, Query,
    QueryLogger, QueryOpts, QueryStats, TestQueryContext,
};
pub use query_logger::ActiveQueryTracker;
pub use storage::{
    ChunkIterator, Querier, Queryable, Sample as StorageSample, Series as StorageSeriesTrait,
    SeriesIterator, StaticSeries, StorageSeries, TsdbPromQuerier, TsdbQueryable, STALE_NAN,
};
#[allow(unused_imports)]
use storage::{ChunkIterator as _, SeriesIterator as _};
pub use value::Sample as EvalSample;
pub use value::{FPoint, HPoint, Matrix, QueryResult, Scalar, Series, StringValue, Value, Vector};
