//! Query result values and statistics.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/query.go and the
//! Prometheus promql.Result types.

use std::sync::Arc;

use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;

use crate::types::{FPoint, HPoint, NodeQueryCost, QuerySamples};

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub metric: Labels,
    pub t: i64,
    pub f: f64,
    pub h: Option<Arc<FloatHistogram>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub metric: Labels,
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Scalar {
    pub t: i64,
    pub v: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromString {
    pub t: i64,
    pub v: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Vector(Vec<Sample>),
    Matrix(Vec<Series>),
    Scalar(Scalar),
    String(PromString),
}

impl Value {
    pub fn value_type(&self) -> mimir_promql::ValueType {
        match self {
            Self::Vector(_) => mimir_promql::ValueType::Vector,
            Self::Matrix(_) => mimir_promql::ValueType::Matrix,
            Self::Scalar(_) => mimir_promql::ValueType::Scalar,
            Self::String(_) => mimir_promql::ValueType::String,
        }
    }

    pub fn as_vector(&self) -> Option<&[Sample]> {
        match self {
            Self::Vector(samples) => Some(samples),
            _ => None,
        }
    }

    pub fn as_matrix(&self) -> Option<&[Series]> {
        match self {
            Self::Matrix(series) => Some(series),
            _ => None,
        }
    }
}

impl Default for Value {
    fn default() -> Self {
        Self::Vector(Vec::new())
    }
}

#[derive(Clone, Debug, Default)]
pub struct QueryStats {
    pub samples: QuerySamples,
    pub node_costs: Vec<NodeQueryCost>,
    pub peak_estimated_memory_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QueryErrorKind {
    #[default]
    Other,
    Timeout,
    Canceled,
}

#[derive(Clone, Debug, Default)]
pub struct QueryResult {
    pub error: Option<String>,
    pub error_kind: QueryErrorKind,
    pub source_error: Option<crate::types::Error>,
    pub not_supported_reason: Option<String>,
    pub value: Value,
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
    pub stats: QueryStats,
}

impl QueryResult {
    pub fn is_success(&self) -> bool {
        self.error.is_none()
    }

    pub fn value_type(&self) -> mimir_promql::ValueType {
        self.value.value_type()
    }

    pub fn err(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub fn not_supported_reason(&self) -> Option<&str> {
        self.not_supported_reason.as_deref()
    }
}

pub type InstantVector = Vec<Sample>;
pub type RangeVector = Vec<Series>;
pub type VectorSample = Sample;
pub type MatrixSeries = Series;
