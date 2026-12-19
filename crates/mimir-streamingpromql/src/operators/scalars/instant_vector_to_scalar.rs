//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/scalars/instant_vector_to_scalar.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    pool::{get_bool_slice, get_fpoint_slice, put_bool_slice, put_series_metadata_slice},
    Annotations, Error, FPoint, InstantVectorOperator, Operator, OperatorEvaluationStats,
    PrepareParams, QueryTimeRange, ScalarData, ScalarOperator, SeriesMetadata,
};

use super::super::operator_util::put_instant_vector_series_data;

pub struct InstantVectorToScalar {
    inner: Box<dyn InstantVectorOperator>,
    pub time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
}

impl InstantVectorToScalar {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            time_range,
            tracker,
            expression_position,
        }
    }

    fn get_inner_series_count(&mut self) -> Result<usize, Error> {
        let mut metadata: Vec<SeriesMetadata> = self
            .inner
            .series_metadata(&Vec::new(), Arc::clone(&self.tracker))?;
        let count = metadata.len();
        put_series_metadata_slice(&mut metadata, &self.tracker);
        Ok(count)
    }
}

impl Operator for InstantVectorToScalar {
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
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.inner.finalize()
    }
}

impl ScalarOperator for InstantVectorToScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let series_count = self.get_inner_series_count()?;
        let mut seen_point = get_bool_slice(self.time_range.step_count, &self.tracker)?;
        seen_point.resize(self.time_range.step_count, false);
        let mut output = match get_fpoint_slice(self.time_range.step_count, &self.tracker) {
            Ok(output) => output,
            Err(err) => {
                put_bool_slice(&mut seen_point, &self.tracker);
                return Err(err.into());
            }
        };
        let mut ts = self.time_range.start_t;
        while ts <= self.time_range.end_t {
            output.push(FPoint::new(ts, f64::NAN));
            ts += self.time_range.interval_milliseconds;
        }

        for _ in 0..series_count {
            let series_data = match self.inner.next_series() {
                Ok(series_data) => series_data,
                Err(err) => {
                    put_bool_slice(&mut seen_point, &self.tracker);
                    return Err(err);
                }
            };
            for point in &series_data.floats {
                let sample_idx = ((point.t - self.time_range.start_t)
                    / self.time_range.interval_milliseconds)
                    as isize;
                if sample_idx < 0 || sample_idx as usize >= output.len() {
                    continue;
                }
                let sample_idx = sample_idx as usize;
                if seen_point[sample_idx] {
                    output[sample_idx].f = f64::NAN;
                } else {
                    output[sample_idx].f = point.f;
                    seen_point[sample_idx] = true;
                }
            }
            put_instant_vector_series_data(series_data, &self.tracker);
        }

        put_bool_slice(&mut seen_point, &self.tracker);
        Ok(ScalarData { samples: output })
    }
}
