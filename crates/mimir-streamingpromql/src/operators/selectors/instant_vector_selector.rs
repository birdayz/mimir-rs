//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/instant_vector_selector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

use crate::types::{
    histogram::interpolate_histograms,
    pool::{get_fpoint_slice, get_hpoint_slice, F_POINT_SIZE},
    Annotations, Error, FPoint, InstantVectorOperator, InstantVectorSeriesData, Operator,
    OperatorEvaluationStats, PrepareParams, SeriesMetadata, SeriesOperator,
};

use super::iterator::{MemoizedSeriesIterator, SeriesIterator, ValueType};
use super::selector::Selector;
use super::{release_tracked, reserve_tracked};

/// Bulk reads give up (and hand their points to the general path) once they hold more than this.
const BULK_READ_FALLBACK_POINTS: usize = 4096;
const BULK_READ_BATCH: usize = 256;
const BULK_READ_MAX_POINTS: usize = BULK_READ_FALLBACK_POINTS + BULK_READ_BATCH;

pub struct InstantVectorSelector {
    pub selector: Selector,
    pub return_sample_timestamps: bool,
    pub return_sample_timestamps_preserve_histograms: bool,
    memoized_iterator: Option<MemoizedSeriesIterator>,
    evaluation_stats: Option<OperatorEvaluationStats>,
    planning_node_id: i64,
    metric_names: Option<super::super::metric_names::MetricNames>,
    current_series_index: usize,
    annotations: Annotations,
    subset_matches: Vec<bool>,
    /// Float samples read by the bulk fast path; reused across series.
    scratch_floats: Vec<FPoint>,
    scratch_floats_charged: u64,
    /// Buffered prefix of a series whose bulk read gave up, replayed by the general path.
    scratch_replay: Vec<FPoint>,
    scratch_replay_charged: u64,
    scratch_replay_status: ValueType,
    pending_replay: bool,
    bulk_errored: bool,
    /// The live iterator a fallback stopped on, resumed after the replay prefix.
    pending_iterator: Option<SeriesIterator>,
    /// Test hook: when false, every series uses the general MemoizedSeriesIterator path.
    #[doc(hidden)]
    pub fast_path_enabled: bool,
    /// Test hook: true once the bulk-float path produced a series' data.
    #[doc(hidden)]
    pub fast_path_used: bool,
}

impl Drop for InstantVectorSelector {
    fn drop(&mut self) {
        self.release_scratch();
    }
}

impl InstantVectorSelector {
    pub fn new(
        selector: Selector,
        _tracker: Arc<MemoryConsumptionTracker>,
        return_sample_timestamps: bool,
        return_sample_timestamps_preserve_histograms: bool,
        planning_node_id: i64,
    ) -> Self {
        let metric_names = selector
            .smoothed
            .then(super::super::metric_names::MetricNames::new);
        Self {
            selector,
            return_sample_timestamps,
            return_sample_timestamps_preserve_histograms,
            memoized_iterator: None,
            evaluation_stats: None,
            planning_node_id,
            metric_names,
            current_series_index: 0,
            annotations: Annotations::new(),
            subset_matches: Vec::new(),
            scratch_floats: Vec::new(),
            scratch_floats_charged: 0,
            scratch_replay: Vec::new(),
            scratch_replay_charged: 0,
            scratch_replay_status: ValueType::None,
            pending_replay: false,
            bulk_errored: false,
            pending_iterator: None,
            fast_path_enabled: true,
            fast_path_used: false,
        }
    }

    fn release_scratch(&mut self) {
        let tracker = &self.selector.tracker;
        release_tracked(
            &mut self.scratch_floats,
            &mut self.scratch_floats_charged,
            tracker,
        );
        release_tracked(
            &mut self.scratch_replay,
            &mut self.scratch_replay_charged,
            tracker,
        );
    }

    fn bulk_float_fast_path_eligible(&self) -> bool {
        let tr = self.selector.time_range;
        if self.selector.smoothed
            || self.selector.timestamp.is_some()
            || tr.interval_milliseconds <= 0
            || tr.step_count == 0
            || tr.start_t + (tr.step_count as i64 - 1) * tr.interval_milliseconds != tr.end_t
        {
            return false;
        }
        // Scratch is an optimization, not a new memory requirement: only use it when it fits
        // comfortably alongside the allocations the general path would make anyway.
        let tracker = &self.selector.tracker;
        let limit = tracker.max_estimated_memory_consumption_bytes();
        limit == 0
            || tracker
                .current_estimated_memory_consumption_bytes()
                .saturating_add(BULK_READ_MAX_POINTS as u64 * F_POINT_SIZE)
                <= limit
    }

    /// Reads every float sample that any step could observe into `scratch_floats` in bulk.
    /// Returns false when the general path must handle the series instead.
    fn bulk_read_floats(
        &mut self,
        series: Arc<dyn super::storage::StorageSeries>,
    ) -> Result<bool, Error> {
        let tr = self.selector.time_range;
        let offset_ms = self.selector.offset_ms;
        let min_needed_t = tr.start_t - offset_ms - self.selector.lookback_delta_ms;
        let max_needed_t = tr.end_t - offset_ms;

        self.scratch_floats.clear();
        // A fixed stack batch keeps short series cheap: the scratch float buffer is charged
        // only for points actually read, and is reused across series.
        let mut raw = [(0i64, 0.0f64); BULK_READ_BATCH];
        let mut iterator = SeriesIterator::new(series, self.selector.skip_histogram_buckets);
        let mut last_t = i64::MIN;
        let last_status = loop {
            let (n, status) = iterator.next_float_batch(&mut raw, max_needed_t);
            if reserve_tracked(
                &mut self.scratch_floats,
                &mut self.scratch_floats_charged,
                n,
                BULK_READ_MAX_POINTS,
                F_POINT_SIZE,
                &self.selector.tracker,
            )
            .is_err()
            {
                // The scratch buffer is only an optimization: if it does not fit the query's
                // memory budget, let the general path produce the same result with its own
                // (smaller) output allocation.
                self.scratch_floats.clear();
                release_tracked(
                    &mut self.scratch_floats,
                    &mut self.scratch_floats_charged,
                    &self.selector.tracker,
                );
                return Ok(false);
            }
            for &(t, f) in &raw[..n] {
                // Samples at or before the lookback boundary can never satisfy
                // t > ts - lookback_delta for any ts >= start_t - offset_ms, so they are
                // neither emitted nor observable by the general path when replayed.
                if t <= min_needed_t {
                    continue;
                }
                self.scratch_floats.push(FPoint::new(t, f));
                last_t = t;
            }
            if last_t > max_needed_t {
                return Ok(true);
            }
            match status {
                ValueType::None => {
                    if iterator.err().is_some() && last_t < max_needed_t {
                        // Let the general path re-observe the error from a fresh iterator so
                        // its step/stat timing matches exactly. An error once every step's
                        // samples are already buffered is never observed by the general path.
                        self.bulk_errored = true;
                        return Ok(false);
                    }
                    return Ok(true);
                }
                ValueType::Float => {
                    if self.scratch_floats.len() > BULK_READ_FALLBACK_POINTS {
                        break status;
                    }
                }
                ValueType::FloatHistogram => {
                    // A histogram past the last step can never be observed.
                    if iterator.at_t() > max_needed_t {
                        return Ok(true);
                    }
                    break status;
                }
            }
        };

        std::mem::swap(&mut self.scratch_floats, &mut self.scratch_replay);
        std::mem::swap(
            &mut self.scratch_floats_charged,
            &mut self.scratch_replay_charged,
        );
        self.scratch_replay_status = last_status;
        self.pending_replay = true;
        self.pending_iterator = Some(iterator);
        self.scratch_floats.clear();
        Ok(false)
    }

    fn next_series_bulk_floats(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let tr = self.selector.time_range;
        let offset_ms = self.selector.offset_ms;
        let lookback_delta = self.selector.lookback_delta_ms;
        let pts = std::mem::take(&mut self.scratch_floats);
        let mut data = InstantVectorSeriesData::default();
        let mut hi = 0usize;
        for step_idx in 0..tr.step_count {
            let step_t = tr.start_t + step_idx as i64 * tr.interval_milliseconds;
            let ts = step_t - offset_ms;
            while hi < pts.len() && pts[hi].t < ts {
                hi += 1;
            }
            let candidate = if hi < pts.len() && pts[hi].t == ts {
                Some(pts[hi])
            } else if hi > 0 {
                Some(pts[hi - 1])
            } else {
                None
            };
            let Some(cand) = candidate else {
                continue;
            };
            if cand.t <= ts - lookback_delta
                || cand.f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
            {
                continue;
            }
            let value = if self.return_sample_timestamps
                || self.return_sample_timestamps_preserve_histograms
            {
                cand.t as f64 / 1000.0
            } else {
                cand.f
            };
            if data.floats.is_empty() {
                let remaining_step_count = tr
                    .step_count
                    .saturating_sub(tr.point_index(step_t).max(0) as usize);
                data.floats = get_fpoint_slice(remaining_step_count, &self.selector.tracker)?;
            }
            data.floats.push(FPoint::new(step_t, value));
            if let Some(stats) = &mut self.evaluation_stats {
                stats.track_sample_for_instant_vector_selector(
                    step_t,
                    1,
                    &self.subset_matches,
                    self.planning_node_id,
                )?;
            }
        }
        self.scratch_floats = pts;
        self.scratch_floats.clear();
        Ok(data)
    }

    fn next_series_general(
        &mut self,
        series_index: usize,
        iterator: SeriesIterator,
    ) -> Result<InstantVectorSeriesData, Error> {
        let lookback_delta = self.selector.lookback_delta_ms;
        let mut memoized = MemoizedSeriesIterator::new(iterator, lookback_delta.saturating_sub(1));
        let mut data = InstantVectorSeriesData::default();
        let mut last_histogram_t = i64::MIN;
        let mut last_histogram: Option<Arc<FloatHistogram>> = None;

        let mut step_t = self.selector.time_range.start_t;
        while step_t <= self.selector.time_range.end_t {
            let ts = self.selector.timestamp.unwrap_or(step_t) - self.selector.offset_ms;
            let value_type = memoized.seek(ts);
            let mut t = i64::MIN;
            let mut f = 0.0;
            let mut histogram = None;
            let mut histogram_interpolated = false;

            match value_type {
                ValueType::None => {
                    if let Some(err) = memoized.err() {
                        return Err(err);
                    }
                }
                ValueType::Float => {
                    let (sample_t, sample_f) = memoized.at();
                    t = sample_t;
                    f = sample_f;
                }
                ValueType::FloatHistogram => {
                    let at_t = memoized.at_t();
                    if at_t == last_histogram_t && last_histogram.is_some() {
                        t = at_t;
                        histogram = last_histogram.clone();
                    } else {
                        let (sample_t, sample_h) = memoized.at_float_histogram();
                        t = sample_t;
                        histogram = sample_h;
                    }
                }
            }

            if value_type == ValueType::None || t > ts {
                let right_t = t;
                let right_f = f;
                let right_histogram = if value_type == ValueType::FloatHistogram {
                    histogram.clone()
                } else {
                    None
                };
                let Some(previous) = memoized.peek_prev() else {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                };
                if previous.t <= ts - lookback_delta {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }
                t = previous.t;
                f = previous.f;
                histogram = previous.histogram;

                if self.selector.smoothed
                    && value_type != ValueType::None
                    && right_t <= ts + lookback_delta
                    && histogram.is_some() != right_histogram.is_some()
                {
                    if let Some(metric_names) = &self.metric_names {
                        let metric_name = metric_names
                            .get_metric_name_for_series(series_index)
                            .to_string();
                        self.annotations.add(
                            crate::types::annotations::new_mixed_floats_histograms_warning(
                                &metric_name,
                                self.selector.expression_position,
                            ),
                        );
                    }
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }

                if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    || histogram.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    })
                {
                    step_t += self.selector.time_range.interval_milliseconds;
                    continue;
                }

                if let Some(left_histogram) = &histogram {
                    if self.selector.smoothed
                        && right_histogram.as_ref().is_some_and(|rh| {
                            rh.sum.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS
                        })
                        && right_t <= ts + lookback_delta
                    {
                        let metric_name = self
                            .metric_names
                            .as_ref()
                            .map(|names| names.get_metric_name_for_series(series_index).to_string())
                            .unwrap_or_default();
                        let interpolated = self.interpolate_histogram(
                            left_histogram,
                            t,
                            right_histogram.as_deref().unwrap_or(left_histogram),
                            right_t,
                            ts,
                            &metric_name,
                        )?;
                        if interpolated.is_none() {
                            step_t += self.selector.time_range.interval_milliseconds;
                            continue;
                        }
                        histogram = interpolated;
                        histogram_interpolated = true;
                    }
                } else if self.selector.smoothed
                    && value_type == ValueType::Float
                    && right_f.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS
                    && right_t <= ts + lookback_delta
                {
                    f += (right_f - f) * (ts - t) as f64 / (right_t - t) as f64;
                }
            }

            if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                || histogram.as_ref().is_some_and(|histogram| {
                    histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                })
            {
                step_t += self.selector.time_range.interval_milliseconds;
                continue;
            }

            if self.return_sample_timestamps
                || (self.return_sample_timestamps_preserve_histograms && histogram.is_none())
            {
                f = t as f64 / 1000.0;
                histogram = None;
            }

            let sample_count = if let Some(histogram_ref) = &histogram {
                let sample_count =
                    crate::types::ring::equivalent_float_sample_count(Some(histogram_ref));
                if data.histograms.is_empty() {
                    let remaining_step_count = self.selector.time_range.step_count.saturating_sub(
                        self.selector.time_range.point_index(step_t).max(0) as usize,
                    );
                    data.histograms =
                        get_hpoint_slice(remaining_step_count, &self.selector.tracker)?;
                }
                let mut histogram = Some(Arc::clone(histogram_ref));
                if t == last_histogram_t {
                    histogram = Some(Arc::new(histogram_ref.as_ref().copy()));
                }
                data.histograms
                    .push(crate::types::HPoint::new(step_t, histogram.clone()));
                if histogram_interpolated {
                    last_histogram_t = i64::MIN;
                    last_histogram = None;
                } else {
                    last_histogram_t = t;
                    last_histogram = histogram;
                }
                sample_count
            } else {
                if data.floats.is_empty() {
                    let remaining_step_count = self.selector.time_range.step_count.saturating_sub(
                        self.selector.time_range.point_index(step_t).max(0) as usize,
                    );
                    data.floats = get_fpoint_slice(remaining_step_count, &self.selector.tracker)?;
                }
                data.floats.push(crate::types::FPoint::new(step_t, f));
                1
            };

            if let Some(stats) = &mut self.evaluation_stats {
                stats.track_sample_for_instant_vector_selector(
                    step_t,
                    sample_count,
                    &self.subset_matches,
                    self.planning_node_id,
                )?;
            }
            step_t += self.selector.time_range.interval_milliseconds;
        }

        Ok(data)
    }
}

impl InstantVectorOperator for InstantVectorSelector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let series_index = self.current_series_index;
        self.current_series_index += 1;
        let (series, matches_subsets) = match self.selector.next_series() {
            Ok(next) => next,
            Err(err) => {
                if err.is_eos() {
                    if let Some(stats) = &mut self.evaluation_stats {
                        stats.flush_query_stats();
                    }
                }
                return Err(err);
            }
        };
        self.subset_matches = matches_subsets;
        let _ = series_index;
        self.pending_replay = false;
        self.scratch_replay_status = ValueType::None;
        // The previous series' general path has finished with any replayed prefix, so its
        // tracked charge can be released now (the allocation is kept for reuse).
        release_tracked(
            &mut self.scratch_replay,
            &mut self.scratch_replay_charged,
            &self.selector.tracker,
        );

        if self.fast_path_enabled && self.bulk_float_fast_path_eligible() {
            let series = Arc::clone(&series);
            if self.bulk_read_floats(series)? {
                self.fast_path_used = true;
                return self.next_series_bulk_floats();
            }
        }

        let inner = match self.pending_iterator.take() {
            Some(iterator) => iterator,
            None => SeriesIterator::new(Arc::clone(&series), self.selector.skip_histogram_buckets),
        };
        let iterator = if self.pending_replay {
            self.pending_replay = false;
            let replay = std::mem::take(&mut self.scratch_replay);
            let status = self.scratch_replay_status;
            self.scratch_replay_status = ValueType::None;
            SeriesIterator::from_replay(replay, inner, status)
        } else {
            inner
        };
        self.next_series_general(series_index, iterator)
    }
}

impl InstantVectorSelector {
    fn interpolate_histogram(
        &mut self,
        h1: &FloatHistogram,
        t1: i64,
        h2: &FloatHistogram,
        t2: i64,
        t: i64,
        metric_name: &str,
    ) -> Result<Option<Arc<FloatHistogram>>, Error> {
        let is_counter = h1.counter_reset_hint != CounterResetHint::GaugeType
            || h2.counter_reset_hint != CounterResetHint::GaugeType;
        let mut emit = |operation| {
            self.annotations.add(
                crate::types::annotations::new_mismatched_custom_buckets_histograms_info(
                    self.selector.expression_position,
                    operation,
                ),
            );
        };
        match interpolate_histograms(h1, t1, h2, t2, t, is_counter, &mut emit) {
            Ok(histogram) => Ok(Some(Arc::new(histogram))),
            Err(error) => {
                if error.kind == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema
                    || error.kind == mimir_tsdb::chunkenc::HistogramErrorKind::InvalidSchema
                {
                    self.annotations.add(
                        crate::types::annotations::new_mixed_exponential_custom_histograms_warning(
                            metric_name,
                            self.selector.expression_position,
                        ),
                    );
                    Ok(None)
                } else {
                    Err(Error::from(error.to_string()))
                }
            }
        }
    }
}

impl Operator for InstantVectorSelector {
    fn expression_position(&self) -> PositionRange {
        self.selector.expression_position
    }

    fn close(&mut self) {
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
        if let Some(stats) = &mut self.evaluation_stats {
            stats.flush_query_stats();
        }
        self.memoized_iterator = None;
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
        Ok((stats, self.annotations.clone()))
    }
}

impl SeriesOperator for InstantVectorSelector {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let metadata = self.selector.series_metadata(matchers)?;
        if let Some(metric_names) = &mut self.metric_names {
            metric_names.capture_metric_names(&metadata);
        }
        Ok(metadata)
    }
}
