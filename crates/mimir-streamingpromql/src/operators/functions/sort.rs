//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/sort.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Matcher, Operator, PrepareParams, EOS};
use crate::types::pool::put_hpoint_slice;
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct Sort {
    inner: Box<dyn InstantVectorOperator>,
    descending: bool,
    memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    expression_position: PositionRange,
    all_data: Vec<InstantVectorSeriesData>,
    series_returned: usize,
}

impl Sort {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        descending: bool,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            descending,
            memory_consumption_tracker,
            expression_position,
            all_data: Vec::new(),
            series_returned: 0,
        }
    }

    fn value(data: &InstantVectorSeriesData) -> f64 {
        data.floats.first().map(|p| p.f).unwrap_or(0.0)
    }

    fn less(descending: bool, a: &InstantVectorSeriesData, b: &InstantVectorSeriesData) -> bool {
        let v1 = Self::value(a);
        let v2 = Self::value(b);
        if v1.is_nan() {
            return false;
        }
        if v2.is_nan() {
            return true;
        }
        if descending {
            v1 > v2
        } else {
            v1 < v2
        }
    }
}

impl Operator for Sort {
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
        for data in self.all_data.iter_mut().skip(self.series_returned) {
            put_hpoint_slice(&mut data.histograms, &self.memory_consumption_tracker);
            crate::types::pool::put_fpoint_slice(
                &mut data.floats,
                &self.memory_consumption_tracker,
            );
        }
        self.series_returned = self.all_data.len();
        self.all_data.clear();
        self.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.inner.as_mut()])
    }
}

impl crate::types::operator::SeriesOperator for Sort {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut all_series = self.inner.series_metadata(matchers, tracker)?;
        self.all_data.clear();
        self.series_returned = 0;
        self.all_data.reserve(all_series.len());
        for metadata in &all_series {
            let mut data = self.inner.next_series()?;
            put_hpoint_slice(&mut data.histograms, &self.memory_consumption_tracker);
            if data.floats.len() > 1 {
                return Err(format!(
                    "expected series {metadata:?} to have at most one point, but it had {}",
                    data.floats.len()
                )
                .into());
            }
            self.all_data.push(data);
        }
        let descending = self.descending;
        let mut indices: Vec<usize> = (0..all_series.len()).collect();
        mimir_common::gosort::sort_by(&mut indices, |&i, &j| {
            Self::less(descending, &self.all_data[i], &self.all_data[j])
        });
        self.all_data = indices
            .iter()
            .map(|&i| std::mem::take(&mut self.all_data[i]))
            .collect();
        all_series = indices
            .iter()
            .map(|&i| std::mem::take(&mut all_series[i]))
            .collect();
        Ok(all_series)
    }
}

impl InstantVectorOperator for Sort {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.series_returned >= self.all_data.len() {
            return Err(EOS);
        }
        let data = std::mem::take(&mut self.all_data[self.series_returned]);
        self.series_returned += 1;
        Ok(data)
    }
}
