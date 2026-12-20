//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/range_vector_selector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, FPoint, FPointRingBuffer, FSlices, HPointRingBuffer, HSlices, Operator,
    OperatorEvaluationStats, PrepareParams, RangeVectorOperator, RangeVectorStepData,
    RangeVectorStepView, SeriesMetadata, SeriesOperator, EOS,
};

use super::extend_range_vector::{ExtendedPointsMode, RevertibleExtendedPointsState};
use super::iterator::{SeriesIterator, ValueType};
use super::selector::Selector;

pub struct RangeVectorSelector {
    pub selector: Selector,
    range_milliseconds: i64,
    iterator: Option<SeriesIterator>,
    matches_subsets: Vec<bool>,
    next_step_t: i64,
    floats: FPointRingBuffer,
    histograms: HPointRingBuffer,
    evaluation_stats: Option<OperatorEvaluationStats>,
    planning_node_id: i64,
    extended_points_state: Option<RevertibleExtendedPointsState>,
    has_histograms: bool,
    step_idx: usize,
}

impl std::fmt::Debug for RangeVectorSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeVectorSelector")
            .field("next_step_t", &self.next_step_t)
            .field("planning_node_id", &self.planning_node_id)
            .finish()
    }
}

impl RangeVectorSelector {
    pub fn new(
        selector: Selector,
        tracker: Arc<MemoryConsumptionTracker>,
        planning_node_id: i64,
    ) -> Self {
        let mode = if selector.anchored {
            Some(ExtendedPointsMode::Anchored)
        } else if selector.smoothed {
            Some(if selector.counter_aware {
                ExtendedPointsMode::SmoothedCounter
            } else {
                ExtendedPointsMode::Smoothed
            })
        } else {
            None
        };
        Self {
            selector,
            range_milliseconds: 0,
            iterator: None,
            matches_subsets: Vec::new(),
            next_step_t: 0,
            floats: FPointRingBuffer::new(Arc::clone(&tracker)),
            histograms: HPointRingBuffer::new(Arc::clone(&tracker)),
            evaluation_stats: None,
            planning_node_id,
            extended_points_state: mode
                .map(|mode| RevertibleExtendedPointsState::new(mode, Arc::clone(&tracker))),
            has_histograms: false,
            step_idx: 0,
        }
    }

    fn fill_buffer(&mut self, range_start: i64, range_end: i64) -> Result<(), Error> {
        let Some(iterator) = &mut self.iterator else {
            return Ok(());
        };
        let mut batch = [(0i64, 0.0f64); 64];
        loop {
            let (n, status) = iterator.next_float_batch(&mut batch, range_end);
            let mut reached_end = false;
            for &(t, f) in &batch[..n] {
                if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS || t <= range_start {
                    continue;
                }
                self.floats
                    .append(FPoint::new(t, f), &self.selector.tracker)?;
                if t >= range_end {
                    reached_end = true;
                }
            }
            if reached_end {
                return Ok(());
            }
            match status {
                ValueType::None => {
                    if let Some(err) = iterator.err() {
                        return Err(err);
                    }
                    return Ok(());
                }
                ValueType::Float => {}
                ValueType::FloatHistogram => {
                    self.has_histograms = true;
                    let t = iterator.at_t();
                    if t <= range_start {
                        continue;
                    }
                    let slot = self.histograms.next_point_slot(&self.selector.tracker)?;
                    slot.t = iterator.at_float_histogram_into(&mut slot.h);
                    if slot.h.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    }) {
                        self.histograms.remove_last_point();
                        continue;
                    }
                    if t >= range_end {
                        return Ok(());
                    }
                }
            }
        }
    }
}

impl Operator for RangeVectorSelector {
    fn expression_position(&self) -> PositionRange {
        self.selector.expression_position
    }

    fn close(&mut self) {
        self.flush_stats();
        self.floats.close(&self.selector.tracker);
        self.histograms.close(&self.selector.tracker);
        self.selector.close();
        if let Some(mut stats) = self.evaluation_stats.take() {
            stats.close();
        }
    }

    fn prepare(
        &mut self,
        _params: &PrepareParams,
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.evaluation_stats = Some(OperatorEvaluationStats::new_with_tracker(
            self.selector.time_range,
            Arc::clone(&self.selector.tracker),
            self.selector.query_stats.clone().unwrap_or_default(),
            self.selector.subsets.len(),
        )?);
        self.selector.prepare()
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.flush_stats();
        self.floats.close(&self.selector.tracker);
        self.histograms.close(&self.selector.tracker);
        self.iterator = None;
        self.selector.finished_reading();
        self.selector.close();
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut stats = self
            .evaluation_stats
            .take()
            .ok_or_else(|| Error::from("not prepared"))?;
        stats.flush_query_stats();
        Ok((stats, Annotations::new()))
    }
}

impl SeriesOperator for RangeVectorSelector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.range_milliseconds = self.selector.range_ms;
        self.selector.series_metadata(matchers)
    }
}

impl RangeVectorOperator for RangeVectorSelector {
    fn next_series(&mut self) -> Result<(), Error> {
        self.flush_stats();
        let (series, matches_subsets) = self.selector.next_series()?;
        self.matches_subsets = matches_subsets;
        self.iterator = Some(SeriesIterator::new(
            Arc::clone(&series),
            self.selector.skip_histogram_buckets,
        ));
        self.next_step_t = self.selector.time_range.start_t;
        self.floats.reset();
        self.histograms.reset();
        self.has_histograms = false;
        self.step_idx = 0;
        if let Some(state) = &mut self.extended_points_state {
            state.reset();
        }
        Ok(())
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        let adv = match self.advance_step() {
            Ok(adv) => adv,
            Err(err) => {
                if err.is_eos() {
                    self.flush_stats();
                }
                return Err(err);
            }
        };
        let floats = match adv.float_selection {
            FloatSelection::Until(max_t) => self.floats.view_until_searching_backwards(max_t, None),
            FloatSelection::All => self.floats.view_all(None),
        };
        let histograms = self
            .histograms
            .view_until_searching_backwards(adv.range_end, None);
        Ok(RangeVectorStepData {
            floats: Some(floats),
            histograms: Some(histograms),
            mixed_in_extended_range: adv.mixed_in_extended_range,
            step_t: adv.step_t,
            range_start: adv.original_range_start,
            range_end: adv.original_range_end,
            anchored: self.selector.anchored,
            smoothed: self.selector.smoothed,
        })
    }

    fn for_each_step_sample(
        &mut self,
        f: &mut dyn FnMut(&RangeVectorStepView<'_>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        loop {
            let adv = match self.advance_step() {
                Ok(adv) => adv,
                Err(err) if err.is_eos() => {
                    self.flush_stats();
                    return Ok(());
                }
                Err(err) => {
                    self.flush_stats();
                    return Err(err);
                }
            };
            let (fh, ft) = match adv.float_selection {
                FloatSelection::Until(max_t) if max_t == adv.range_end => {
                    self.floats.slices_of(adv.float_count_until)
                }
                FloatSelection::Until(max_t) => self.floats.slices_until_searching_backwards(max_t),
                FloatSelection::All => self.floats.slices_all(),
            };
            let histograms = if self.has_histograms {
                let (hh, ht) = self
                    .histograms
                    .slices_until_searching_backwards(adv.range_end);
                Some(HSlices(hh, ht))
            } else {
                None
            };
            let view = RangeVectorStepView {
                floats: Some(FSlices(fh, ft, self.floats.is_monotonic_non_decreasing())),
                histograms,
                mixed_in_extended_range: adv.mixed_in_extended_range,
                step_t: adv.step_t,
                range_start: adv.original_range_start,
                range_end: adv.original_range_end,
                anchored: self.selector.anchored,
                smoothed: self.selector.smoothed,
            };
            if let Err(err) = f(&view) {
                self.flush_stats();
                return Err(err);
            }
        }
    }
}

enum FloatSelection {
    Until(i64),
    All,
}

struct StepAdvance {
    float_count_until: usize,
    step_t: i64,
    range_end: i64,
    original_range_start: i64,
    original_range_end: i64,
    mixed_in_extended_range: bool,
    float_selection: FloatSelection,
}

impl RangeVectorSelector {
    fn flush_stats(&mut self) {
        if let Some(stats) = &mut self.evaluation_stats {
            stats.flush_query_stats();
        }
    }

    fn advance_step(&mut self) -> Result<StepAdvance, Error> {
        if self.next_step_t > self.selector.time_range.end_t {
            return Err(EOS);
        }

        let step_t = self.next_step_t;
        let mut range_end = self.next_step_t;
        self.next_step_t += self.selector.time_range.interval_milliseconds;
        if let Some(timestamp) = self.selector.timestamp {
            range_end = timestamp;
        }
        range_end -= self.selector.offset_ms;
        let mut range_start = range_end - self.range_milliseconds;
        let original_range_start = range_start;
        let original_range_end = range_end;

        if self.selector.anchored {
            range_start -= self.selector.lookback_delta_ms;
        } else if self.selector.smoothed {
            range_start -= self.selector.lookback_delta_ms;
            range_end += self.selector.lookback_delta_ms;
        }

        if (self.selector.anchored || self.selector.smoothed)
            && self.extended_points_state.is_some()
        {
            if let Some(state) = &mut self.extended_points_state {
                state.undo_changes(&mut self.floats)?;
            }
        }

        self.floats.discard_points_at_or_before(range_start);
        if self.has_histograms {
            self.histograms.discard_points_at_or_before(range_start);
        }

        let fill_buffer_required = !((self.floats.count() > 0
            && self.floats.last().t >= range_end)
            || (self.has_histograms
                && self.histograms.count() > 0
                && self.histograms.last_t() >= range_end));
        if fill_buffer_required {
            self.fill_buffer(range_start, range_end)?;
        }

        let step_idx = self.step_idx;
        self.step_idx += 1;
        let float_count_until = self.floats.count_until(range_end);
        if let Some(stats) = &mut self.evaluation_stats {
            stats.track_samples_for_range_vector_selector_fast(
                step_idx,
                &self.floats,
                float_count_until,
                &self.histograms,
                self.has_histograms,
                original_range_start,
                original_range_end,
                self.selector.timestamp.is_some(),
                &self.matches_subsets,
                self.planning_node_id,
            )?;
        }

        let mixed_in_extended_range = (self.selector.anchored || self.selector.smoothed)
            && self.has_histograms
            && self.floats.count_between(range_start, range_end) > 0
            && self.histograms.count_between(range_start, range_end) > 0;

        let float_selection = if self.selector.anchored_resets_changes {
            FloatSelection::Until(original_range_end)
        } else if (self.selector.anchored || self.selector.smoothed)
            && self.extended_points_state.is_some()
        {
            if self.floats.count() > 0 && self.floats.point_at(0).t > original_range_end {
                FloatSelection::Until(original_range_end)
            } else {
                if let Some(state) = &mut self.extended_points_state {
                    state.apply_boundary_mutations(
                        &mut self.floats,
                        original_range_start,
                        original_range_end,
                        range_end,
                    )?;
                }
                FloatSelection::All
            }
        } else {
            FloatSelection::Until(range_end)
        };

        Ok(StepAdvance {
            float_count_until,
            step_t,
            range_end,
            original_range_start,
            original_range_end,
            mixed_in_extended_range,
            float_selection,
        })
    }
}

#[cfg(test)]
#[path = "range_vector_selector_raw_scratch_tests.rs"]
mod range_vector_selector_raw_scratch_tests;

#[cfg(test)]
#[path = "w8b_hist_slot_tests.rs"]
mod w8b_hist_slot_tests;
