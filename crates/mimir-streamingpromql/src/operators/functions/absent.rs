//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/absent.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Matcher, Operator, PrepareParams, EOS};
use crate::types::pool::{
    get_bool_slice, get_fpoint_slice, get_series_metadata_slice, put_bool_slice, put_fpoint_slice,
    put_series_metadata_slice,
};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct Absent {
    pub time_range: QueryTimeRange,
    pub labels: Labels,
    pub inner: Box<dyn InstantVectorOperator>,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
    presence: Vec<bool>,
    exhausted: bool,
}

impl Absent {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        labels: Labels,
        time_range: QueryTimeRange,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            time_range,
            labels,
            inner,
            memory_consumption_tracker,
            expression_position,
            presence: Vec::new(),
            exhausted: false,
        }
    }
}

impl Operator for Absent {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        put_bool_slice(&mut self.presence, &self.memory_consumption_tracker);
        self.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.inner.as_mut()])
    }
}

impl crate::types::operator::SeriesOperator for Absent {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut inner_metadata = self.inner.series_metadata(matchers, tracker)?;
        let result = self.series_metadata_for_inner(&inner_metadata);
        put_series_metadata_slice(&mut inner_metadata, &self.memory_consumption_tracker);
        result
    }
}

impl Absent {
    fn series_metadata_for_inner(
        &mut self,
        inner_metadata: &[SeriesMetadata],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.presence =
            get_bool_slice(self.time_range.step_count, &self.memory_consumption_tracker)?;
        self.presence.truncate(self.time_range.step_count);
        let mut metadata = get_series_metadata_slice(1, &self.memory_consumption_tracker)?;
        crate::types::data::append_series_metadata(
            &mut metadata,
            &[SeriesMetadata {
                labels: self.labels.clone(),
                drop_name: false,
            }],
            &self.memory_consumption_tracker,
        )?;
        for _ in inner_metadata {
            let series = self.inner.next_series()?;
            for p in &series.floats {
                let idx = self.time_range.point_index(p.t);
                if let Some(slot) = self.presence.get_mut(idx.max(0) as usize) {
                    *slot = true;
                }
            }
            for p in &series.histograms {
                let idx = self.time_range.point_index(p.t);
                if let Some(slot) = self.presence.get_mut(idx.max(0) as usize) {
                    *slot = true;
                }
            }
            let mut floats = series.floats;
            let mut histograms = series.histograms;
            put_fpoint_slice(&mut floats, &self.memory_consumption_tracker);
            crate::types::pool::put_hpoint_slice(&mut histograms, &self.memory_consumption_tracker);
        }
        Ok(metadata)
    }
}

impl InstantVectorOperator for Absent {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.exhausted {
            return Err(EOS);
        }
        self.exhausted = true;
        let mut output = InstantVectorSeriesData::default();
        for step in 0..self.time_range.step_count {
            if self.presence.get(step).copied().unwrap_or(false) {
                continue;
            }
            if output.floats.is_empty() {
                output.floats =
                    get_fpoint_slice(self.time_range.step_count, &self.memory_consumption_tracker)?;
            }
            output.floats.push(crate::types::data::FPoint::new(
                self.time_range.index_time(step as i64),
                1.0,
            ));
        }
        Ok(output)
    }
}
