//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/operator.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_tsdb::matcher::LabelMatcher;

use crate::types::annotations::Annotations;
use crate::types::data::{
    InstantVectorSeriesData, QueryTimeRange, RangeVectorStepData, RangeVectorStepView, ScalarData,
    SeriesMetadata,
};
pub use crate::types::stats::OperatorEvaluationStats;

#[derive(Clone, Debug, Default)]
pub struct PrepareParams {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FastFloatRangeFunc {
    Rate,
    Increase,
    Delta,
    CountOverTime,
    SumOverTime,
    AvgOverTime,
    MinOverTime,
    MaxOverTime,
}

/// Base interface shared by every MQE operator.
pub trait Operator: Send {
    fn expression_position(&self) -> PositionRange;
    fn close(&mut self);
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), crate::types::annotations::Error>;
    fn after_prepare(&mut self) -> Result<(), crate::types::annotations::Error>;
    fn finished_reading(&mut self) -> Result<(), crate::types::annotations::Error>;
    fn finalize(
        &mut self,
    ) -> Result<(OperatorEvaluationStats, Annotations), crate::types::annotations::Error>;
}

pub trait SeriesOperator: Operator {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, crate::types::annotations::Error>;
}

pub trait InstantVectorOperator: SeriesOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error>;
}

pub trait RangeVectorOperator: SeriesOperator {
    fn next_series(&mut self) -> Result<(), Error>;
    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error>;

    /// Evaluates `func` over every step of the current series in one fused pass.
    /// Returns `Ok(None)` when unsupported; the caller then falls back to
    /// [`Self::for_each_step_sample`] with no state lost.
    fn eval_fast_float_series(
        &mut self,
        func: FastFloatRangeFunc,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Option<InstantVectorSeriesData>, Error> {
        let _ = (func, tracker);
        Ok(None)
    }

    /// Drives every remaining step of the current series through `f`.
    fn for_each_step_sample(
        &mut self,
        f: &mut dyn FnMut(&RangeVectorStepView<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        loop {
            match self.next_step_samples() {
                Ok(step) => f(&step.as_view())?,
                Err(err) if err.is_eos() => return Ok(()),
                Err(err) => return Err(err),
            }
        }
    }
}

pub trait ScalarOperator: Operator {
    fn get_values(&mut self) -> Result<ScalarData, Error>;
}

pub trait StringOperator: Operator {
    fn get_value(&self) -> String;
    fn get_value_bytes(&self) -> Vec<u8> {
        self.get_value().into_bytes()
    }
}

#[derive(Clone, Debug)]
pub enum Error {
    Eos,
    Message(String),
    NotSupported(String),
    Limit(String),
    Timeout(String),
    Canceled(String),
    Storage(Arc<dyn std::error::Error + Send + Sync>),
    Context(Arc<dyn std::error::Error + Send + Sync>),
    Wrapped {
        prefix: String,
        source: Box<Error>,
    },
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Eos => f.write_str("operator stream exhausted"),
            Error::NotSupported(s)
                if s.starts_with(crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE) =>
            {
                f.write_str(s)
            }
            Error::NotSupported(s) => {
                write!(
                    f,
                    "{}: {s}",
                    crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE
                )
            }
            Error::Message(s) | Error::Limit(s) | Error::Timeout(s) | Error::Canceled(s) => {
                f.write_str(s)
            }
            Error::Storage(err) | Error::Context(err) => err.fmt(f),
            Error::Wrapped { prefix, source } => write!(f, "{prefix}: {source}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Storage(err) | Error::Context(err) => Some(err.as_ref()),
            Error::Canceled(_) => Some(&mimir_common::errors::ContextError::Canceled),
            Error::Timeout(_) => Some(&mimir_common::errors::ContextError::DeadlineExceeded),
            Error::Wrapped { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<mimir_tsdb::chunkenc::HistogramValidationError> for Error {
    fn from(value: mimir_tsdb::chunkenc::HistogramValidationError) -> Self {
        Error::Message(value.to_string())
    }
}

impl From<mimir_tsdb::matcher::MatcherError> for Error {
    fn from(value: mimir_tsdb::matcher::MatcherError) -> Self {
        Error::Message(value.to_string())
    }
}

impl Error {
    pub fn is_eos(&self) -> bool {
        matches!(self, Error::Eos)
    }
}

impl From<String> for Error {
    fn from(value: String) -> Self {
        Error::Message(value)
    }
}

impl From<&str> for Error {
    fn from(value: &str) -> Self {
        Error::Message(value.to_string())
    }
}

impl From<mimir_proto::client::streaming::LimitError> for Error {
    fn from(value: mimir_proto::client::streaming::LimitError) -> Self {
        Error::Limit(value.to_string())
    }
}

pub const EOS: Error = Error::Eos;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Matcher {
    pub match_type: mimir_tsdb::matcher::MatchType,
    pub name: String,
    pub value: String,
}

impl Matcher {
    pub fn new(
        match_type: mimir_tsdb::matcher::MatchType,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        Self {
            match_type,
            name: name.into(),
            value: value.into(),
        }
    }

    pub fn from_prometheus(m: &LabelMatcher) -> Self {
        Self {
            match_type: m.match_type,
            name: m.name.clone(),
            value: m.value.clone(),
        }
    }

    pub fn to_prometheus_type(&self) -> Result<LabelMatcher, mimir_tsdb::matcher::MatcherError> {
        LabelMatcher::new(self.match_type, self.name.clone(), self.value.clone())
    }
}

pub type Matchers = Vec<Matcher>;

pub fn to_prometheus_type(
    matchers: &[Matcher],
) -> Result<Vec<LabelMatcher>, mimir_tsdb::matcher::MatcherError> {
    matchers.iter().map(Matcher::to_prometheus_type).collect()
}

pub fn matchers_match(matchers: &[Matcher], labels: &mimir_tsdb::labels::Labels) -> bool {
    matchers.iter().all(|m| {
        let prom = m
            .to_prometheus_type()
            .map(|matcher| matcher.matches(labels.get(&m.name)))
            .unwrap_or(false);
        prom
    })
}

pub type QueryTimeRangeAlias = QueryTimeRange;

pub use crate::types::data::{
    QueryTimeRange as QueryTimeRangePublic, SeriesMetadata as SeriesMetadataPublic,
};
