//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/quantile.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
};

use super::operator::Aggregation;

/// Go QuantileAggregation: a thin wrapper around Aggregation that evaluates and validates the
/// quantile parameter from SeriesMetadata, rather than while materializing the query.
pub struct QuantileAggregation {
    param: Box<dyn ScalarOperator>,
    aggregation: Aggregation,
    memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    annotations: Annotations,
}

impl QuantileAggregation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        param: Box<dyn ScalarOperator>,
        time_range: QueryTimeRange,
        grouping: Vec<String>,
        without: bool,
        memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Result<Self, Error> {
        let aggregation = Aggregation::new(
            inner,
            time_range,
            grouping,
            without,
            mimir_promql::lex::ItemType::Quantile,
            Arc::clone(&memory_tracker),
            expression_position,
        )?;
        Ok(Self {
            param,
            aggregation,
            memory_tracker,
            annotations: Annotations::new(),
        })
    }
}

impl Operator for QuantileAggregation {
    fn expression_position(&self) -> PositionRange {
        self.aggregation.expression_position()
    }

    fn close(&mut self) {
        self.param.close();
        self.aggregation.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.aggregation.prepare(params, tracker.clone())?;
        self.param.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.aggregation.after_prepare()?;
        self.param.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.aggregation.finished_reading()?;
        self.param.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (stats, mut annotations) = crate::types::stats::finalize_and_combine(vec![
            &mut self.aggregation,
            self.param.as_mut(),
        ])?;
        annotations.merge(&self.annotations);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for QuantileAggregation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let param_data = self.param.get_values()?;
        for p in &param_data.samples {
            if p.f.is_nan() || !(0.0..=1.0).contains(&p.f) {
                self.annotations
                    .add(crate::types::annotations::new_invalid_quantile_warning(
                        p.f,
                        self.param.expression_position(),
                    ));
            }
        }
        self.aggregation.set_param_data(param_data);
        self.aggregation
            .series_metadata(matchers, Arc::clone(&self.memory_tracker))
    }
}

impl InstantVectorOperator for QuantileAggregation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.aggregation.next_series()
    }
}
