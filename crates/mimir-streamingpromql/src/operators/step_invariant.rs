//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/step_invariant_instant_vector_operator.go
//! and step_invariant_scalar_operator.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice},
    Annotations, Error, FPoint, HPoint, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, ScalarData, ScalarOperator,
    SeriesMetadata, SeriesOperator,
};

pub struct StepInvariantInstantVectorOperator {
    inner: Box<dyn InstantVectorOperator>,
    original_time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl StepInvariantInstantVectorOperator {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        original_time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            inner,
            original_time_range,
            tracker,
        }
    }
}

impl Operator for StepInvariantInstantVectorOperator {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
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
        let (mut inner, annotations) = self.inner.finalize()?;
        let stats = inner.extend_step_invariant_to_full_range(self.original_time_range)?;
        inner.close();
        Ok((stats, annotations))
    }
}

impl SeriesOperator for StepInvariantInstantVectorOperator {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for StepInvariantInstantVectorOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let mut data = self.inner.next_series()?;
        if self.original_time_range.is_instant || self.original_time_range.step_count <= 1 {
            for point in &mut data.floats {
                point.t = self.original_time_range.start_t;
            }
            for point in &mut data.histograms {
                point.t = self.original_time_range.start_t;
            }
            return Ok(data);
        }

        if data.floats.len() > 1 || data.histograms.len() > 1 {
            return Err(format!(
                "expected a single value float or histogram series, but got {} floats and {} histograms",
                data.floats.len(),
                data.histograms.len()
            )
            .into());
        }

        if data.floats.len() == 1 {
            let mut floats = get_fpoint_slice(self.original_time_range.step_count, &self.tracker)?;
            let value = data.floats.first().map(|point| point.f).unwrap_or_default();
            let mut ts = self.original_time_range.start_t;
            while ts <= self.original_time_range.end_t {
                floats.push(FPoint::new(ts, value));
                ts += self.original_time_range.interval_milliseconds;
            }
            put_fpoint_slice(&mut data.floats, &self.tracker);
            data.floats = floats;
        } else if data.histograms.len() == 1 {
            let source = data.histograms[0].h.take();
            put_hpoint_slice(&mut data.histograms, &self.tracker);
            let mut histograms =
                get_hpoint_slice(self.original_time_range.step_count, &self.tracker)?;
            // FloatHistogram::copy drops the zero bucket of custom bucket histograms, so like Go only
            // the steps after the first one get a copy.
            let copy = source
                .as_ref()
                .map(|histogram| Arc::new((**histogram).copy()));
            let mut ts = self.original_time_range.start_t;
            histograms.push(HPoint::new(ts, source));
            ts += self.original_time_range.interval_milliseconds;
            while ts <= self.original_time_range.end_t {
                histograms.push(HPoint::new(
                    ts,
                    copy.as_ref()
                        .map(|histogram| Arc::new((**histogram).clone())),
                ));
                ts += self.original_time_range.interval_milliseconds;
            }
            data.histograms = histograms;
        }
        Ok(data)
    }
}

pub struct StepInvariantScalarOperator {
    inner: Box<dyn ScalarOperator>,
    original_time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl StepInvariantScalarOperator {
    pub fn new(
        inner: Box<dyn ScalarOperator>,
        original_time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            inner,
            original_time_range,
            tracker,
        }
    }
}

impl Operator for StepInvariantScalarOperator {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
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
        let (mut inner, annotations) = self.inner.finalize()?;
        let stats = inner.extend_step_invariant_to_full_range(self.original_time_range)?;
        inner.close();
        Ok((stats, annotations))
    }
}

impl ScalarOperator for StepInvariantScalarOperator {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut data = self.inner.get_values()?;
        if self.original_time_range.is_instant || self.original_time_range.step_count <= 1 {
            for sample in &mut data.samples {
                sample.t = self.original_time_range.start_t;
            }
            return Ok(data);
        }

        if data.samples.len() > 1 {
            return Err(format!(
                "expected a single value series. samples={}",
                data.samples.len()
            )
            .into());
        }

        if data.samples.len() == 1 {
            let mut samples = get_fpoint_slice(self.original_time_range.step_count, &self.tracker)?;
            let value = data
                .samples
                .first()
                .map(|sample| sample.f)
                .unwrap_or_default();
            let mut ts = self.original_time_range.start_t;
            while ts <= self.original_time_range.end_t {
                samples.push(FPoint::new(ts, value));
                ts += self.original_time_range.interval_milliseconds;
            }
            data.samples = samples;
        }
        Ok(data)
    }
}
