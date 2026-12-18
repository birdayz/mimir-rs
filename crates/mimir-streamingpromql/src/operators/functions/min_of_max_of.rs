//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/min_of_max_of.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::ScalarData;
use crate::types::operator::{Operator, PrepareParams, ScalarOperator};
use crate::types::pool::put_fpoint_slice;
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub fn max_of(a: f64, b: f64) -> f64 {
    if a < b || a.is_nan() {
        b
    } else {
        a
    }
}

pub fn min_of(a: f64, b: f64) -> f64 {
    if a > b || a.is_nan() {
        b
    } else {
        a
    }
}

pub struct ScalarMinMax {
    is_min: bool,
    a: Box<dyn ScalarOperator>,
    b: Box<dyn ScalarOperator>,
    time_range: crate::types::data::QueryTimeRange,
    memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
}

pub fn new_max_of(
    a: Box<dyn ScalarOperator>,
    b: Box<dyn ScalarOperator>,
    time_range: crate::types::data::QueryTimeRange,
    memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
) -> ScalarMinMax {
    ScalarMinMax {
        is_min: false,
        a,
        b,
        time_range,
        memory_consumption_tracker,
        expression_position,
    }
}

pub fn new_min_of(
    a: Box<dyn ScalarOperator>,
    b: Box<dyn ScalarOperator>,
    time_range: crate::types::data::QueryTimeRange,
    memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
) -> ScalarMinMax {
    ScalarMinMax {
        is_min: true,
        a,
        b,
        time_range,
        memory_consumption_tracker,
        expression_position,
    }
}

impl Operator for ScalarMinMax {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.a.close();
        self.b.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.a.prepare(params, tracker.clone())?;
        self.b.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.a.after_prepare()?;
        self.b.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.a.finished_reading()?;
        self.b.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.a.as_mut(), self.b.as_mut()])
    }
}

impl ScalarOperator for ScalarMinMax {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut val1 = self.a.get_values()?;
        let mut val2 = match self.b.get_values() {
            Ok(val2) => val2,
            Err(err) => {
                put_fpoint_slice(&mut val1.samples, &self.memory_consumption_tracker);
                return Err(err);
            }
        };
        if val1.samples.len() != self.time_range.step_count {
            let got = val1.samples.len();
            put_fpoint_slice(&mut val1.samples, &self.memory_consumption_tracker);
            put_fpoint_slice(&mut val2.samples, &self.memory_consumption_tracker);
            return Err(format!(
                "unexpected number of samples in first argument. expected {}, got {}",
                self.time_range.step_count, got
            )
            .into());
        }
        if val2.samples.len() != self.time_range.step_count {
            let got = val2.samples.len();
            put_fpoint_slice(&mut val1.samples, &self.memory_consumption_tracker);
            put_fpoint_slice(&mut val2.samples, &self.memory_consumption_tracker);
            return Err(format!(
                "unexpected number of samples in second argument. expected {}, got {}",
                self.time_range.step_count, got
            )
            .into());
        }
        for (a, b) in val1.samples.iter().zip(val2.samples.iter_mut()) {
            b.f = if self.is_min {
                min_of(a.f, b.f)
            } else {
                max_of(a.f, b.f)
            };
        }
        put_fpoint_slice(&mut val1.samples, &self.memory_consumption_tracker);
        Ok(val2)
    }
}
