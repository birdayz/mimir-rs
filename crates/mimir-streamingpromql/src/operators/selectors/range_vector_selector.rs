//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/range_vector_selector.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::types::{
    Annotations, Error, FPoint, FPointRingBuffer, FSlices, HPoint, HPointRingBuffer, HSlices,
    Operator, OperatorEvaluationStats, PrepareParams, RangeVectorOperator, RangeVectorStepData,
    RangeVectorStepView, SeriesMetadata, SeriesOperator, EOS,
};

use crate::operators::functions::range_vectors::avg_floats;
use crate::operators::functions::rate_increase::{
    calculate_float_delta_slice, calculate_float_rate_fast,
};
use crate::types::operator::FastFloatRangeFunc;
use crate::types::pool::{get_fpoint_slice, F_POINT_SIZE};
use crate::types::InstantVectorSeriesData;
use mimir_proto::client::streaming::MemoryConsumptionSource;

use super::extend_range_vector::{ExtendedPointsMode, RevertibleExtendedPointsState};
use super::iterator::{SeriesIterator, ValueType};
use super::selector::Selector;

/// Bulk reads give up (and hand their points to the regular buffers) once they hold more than this.
const BULK_READ_FALLBACK_POINTS: usize = 4096;
const BULK_READ_BATCH: usize = 256;
const BULK_READ_MAX_POINTS: usize = BULK_READ_FALLBACK_POINTS + BULK_READ_BATCH;
const STEP_COUNT_SIZE: u64 = std::mem::size_of::<(i64, i64)>() as u64;

/// Grows `vec` to hold `additional` more elements, charging the new capacity to `tracker` first.
/// `charged` is the number of bytes of `vec` currently charged.
fn reserve_tracked<T>(
    vec: &mut Vec<T>,
    charged: &mut u64,
    additional: usize,
    max_capacity: usize,
    elem_size: u64,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    let needed = vec.len() + additional;
    if needed <= vec.capacity() {
        return Ok(());
    }
    let new_capacity = needed.max(vec.capacity().saturating_mul(2).min(max_capacity));
    let new_bytes = new_capacity as u64 * elem_size;
    tracker.increase_memory_consumption_by_source(
        new_bytes.saturating_sub(*charged),
        MemoryConsumptionSource::FPointSlices,
    )?;
    vec.reserve_exact(new_capacity - vec.len());
    *charged = new_bytes.max(*charged);
    Ok(())
}

fn release_tracked<T>(vec: &mut Vec<T>, charged: &mut u64, tracker: &MemoryConsumptionTracker) {
    *vec = Vec::new();
    if *charged > 0 {
        tracker
            .decrease_memory_consumption_by_source(*charged, MemoryConsumptionSource::FPointSlices);
        *charged = 0;
    }
}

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
    /// Reused by `bulk_read_floats`; allocated once on first use so the hot path never zeroes
    /// a 4 KiB batch buffer per series. Charged to the query memory tracker while retained.
    raw_floats: Option<Vec<(i64, f64)>>,
    raw_floats_charged: u64,
    scratch_floats: Vec<FPoint>,
    scratch_floats_charged: u64,
    scratch_counts: Vec<(i64, i64)>,
    scratch_counts_charged: u64,
    /// After a bulk read gave up, `scratch_floats[replay_pos..]` holds the points read so far that
    /// still have to be fed into `floats`, one step at a time.
    replaying: bool,
    replay_pos: usize,
}

impl Drop for RangeVectorSelector {
    fn drop(&mut self) {
        self.release_scratch();
    }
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
            raw_floats: None,
            raw_floats_charged: 0,
            scratch_floats: Vec::new(),
            scratch_floats_charged: 0,
            scratch_counts: Vec::new(),
            scratch_counts_charged: 0,
            replaying: false,
            replay_pos: 0,
        }
    }

    /// Releases the replay slices and state, but deliberately keeps the raw float buffer
    /// allocated so it stays warm across series in the same query.
    fn release_replay_scratch(&mut self) {
        let tracker = &self.selector.tracker;
        release_tracked(
            &mut self.scratch_floats,
            &mut self.scratch_floats_charged,
            tracker,
        );
        release_tracked(
            &mut self.scratch_counts,
            &mut self.scratch_counts_charged,
            tracker,
        );
        self.replaying = false;
        self.replay_pos = 0;
    }

    fn release_scratch(&mut self) {
        self.release_replay_scratch();
        let tracker = &self.selector.tracker;
        self.raw_floats = None;
        if self.raw_floats_charged > 0 {
            tracker.decrease_memory_consumption_by_source(
                self.raw_floats_charged,
                MemoryConsumptionSource::FPointSlices,
            );
            self.raw_floats_charged = 0;
        }
    }

    /// Feeds the points a given-up bulk read left behind into `floats` as the steps need them:
    /// points at or before `range_start` are skipped, and feeding stops after the first point at
    /// or past `range_end`, exactly like `fill_buffer` does with the live iterator.
    fn replay_prefix(&mut self, range_start: i64, range_end: i64) -> Result<(), Error> {
        if !self.replaying {
            return Ok(());
        }
        while self.replay_pos < self.scratch_floats.len() {
            let p = self.scratch_floats[self.replay_pos];
            self.replay_pos += 1;
            if p.t <= range_start {
                continue;
            }
            self.floats.append(p, &self.selector.tracker)?;
            if p.t >= range_end {
                break;
            }
        }
        if self.replay_pos >= self.scratch_floats.len() {
            self.release_replay_scratch();
        }
        Ok(())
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
                    let (_, histogram) = iterator.at_float_histogram();
                    if histogram.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    }) {
                        continue;
                    }
                    self.histograms
                        .append(HPoint::new(t, histogram), &self.selector.tracker)?;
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
        self.release_scratch();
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
        self.release_scratch();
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
        self.scratch_floats.clear();
        self.replaying = false;
        self.replay_pos = 0;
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

    fn eval_fast_float_series(
        &mut self,
        func: FastFloatRangeFunc,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Option<InstantVectorSeriesData>, Error> {
        let tr = self.selector.time_range;
        if self.selector.anchored
            || self.selector.smoothed
            || self.selector.timestamp.is_some()
            || tr.interval_milliseconds <= 0
            || tr.step_count == 0
            || self.step_idx != 0
            || self.replaying
            || self.iterator.is_none()
            || tr.start_t + (tr.step_count as i64 - 1) * tr.interval_milliseconds != tr.end_t
        {
            return Ok(None);
        }
        let offset_ms = self.selector.offset_ms;
        let range_ms = self.range_milliseconds;
        let min_range_start = tr.start_t - offset_ms - range_ms;
        let max_range_end = tr.end_t - offset_ms;
        let is_monotonic = match self.bulk_read_floats(min_range_start, max_range_end)? {
            Some(is_monotonic) => is_monotonic,
            None => return Ok(None),
        };

        self.scratch_counts.clear();
        reserve_tracked(
            &mut self.scratch_counts,
            &mut self.scratch_counts_charged,
            tr.step_count,
            usize::MAX,
            STEP_COUNT_SIZE,
            &self.selector.tracker,
        )?;
        let pts = self.scratch_floats.as_slice();
        let counts = &mut self.scratch_counts;
        let mut out: Vec<FPoint> = Vec::new();
        let range_seconds = range_ms as f64 / 1000.0;
        let steps = StepWindows {
            pts,
            tr,
            offset_ms,
            range_ms,
        };
        match func {
            FastFloatRangeFunc::Rate | FastFloatRangeFunc::Increase => {
                let is_rate = func == FastFloatRangeFunc::Rate;
                steps.run(counts, &mut out, tracker, |w, range_start, range_end| {
                    if w.len() < 2 {
                        return None;
                    }
                    let first = w[0];
                    let last = w[w.len() - 1];
                    let delta = if is_monotonic {
                        last.f - first.f
                    } else {
                        calculate_float_delta_slice(w)
                    };
                    Some(calculate_float_rate_fast(
                        true,
                        is_rate,
                        range_start,
                        range_end,
                        range_seconds,
                        &first,
                        &last,
                        delta,
                        w.len(),
                    ))
                })?
            }
            FastFloatRangeFunc::Delta => {
                steps.run(counts, &mut out, tracker, |w, range_start, range_end| {
                    if w.len() < 2 {
                        return None;
                    }
                    let first = w[0];
                    let last = w[w.len() - 1];
                    Some(calculate_float_rate_fast(
                        false,
                        false,
                        range_start,
                        range_end,
                        range_seconds,
                        &first,
                        &last,
                        last.f - first.f,
                        w.len(),
                    ))
                })?
            }
            FastFloatRangeFunc::CountOverTime => {
                steps.run(counts, &mut out, tracker, |w, _, _| {
                    if w.is_empty() {
                        None
                    } else {
                        Some(w.len() as f64)
                    }
                })?
            }
            FastFloatRangeFunc::SumOverTime => {
                steps.run(counts, &mut out, tracker, |w, _, _| {
                    if w.is_empty() {
                        return None;
                    }
                    let mut sum = 0.0;
                    let mut c = 0.0;
                    for p in w {
                        let (s, nc) = crate::floats::kahan_sum_inc(p.f, sum, c);
                        sum = s;
                        c = nc;
                    }
                    Some(sum + c)
                })?
            }
            FastFloatRangeFunc::AvgOverTime => {
                steps.run(counts, &mut out, tracker, |w, _, _| {
                    if w.is_empty() {
                        None
                    } else {
                        Some(avg_floats(w.iter().map(|p| p.f)))
                    }
                })?
            }
            FastFloatRangeFunc::MinOverTime => {
                steps.run(counts, &mut out, tracker, |w, _, _| {
                    if w.is_empty() {
                        return None;
                    }
                    let mut min = w[0].f;
                    for p in &w[1..] {
                        if p.f < min || min.is_nan() {
                            min = p.f;
                        }
                    }
                    Some(min)
                })?
            }
            FastFloatRangeFunc::MaxOverTime => {
                steps.run(counts, &mut out, tracker, |w, _, _| {
                    if w.is_empty() {
                        return None;
                    }
                    let mut max = w[0].f;
                    for p in &w[1..] {
                        if p.f > max || max.is_nan() {
                            max = p.f;
                        }
                    }
                    Some(max)
                })?
            }
        }

        if let Some(stats) = &mut self.evaluation_stats {
            stats.track_float_series_steps(
                &self.scratch_counts,
                &self.matches_subsets,
                self.planning_node_id,
            )?;
        }
        self.step_idx = tr.step_count;
        self.next_step_t = tr.end_t + tr.interval_milliseconds;
        self.flush_stats();
        Ok(Some(InstantVectorSeriesData {
            floats: out,
            histograms: Vec::new(),
        }))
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

struct StepWindows<'a> {
    pts: &'a [FPoint],
    tr: crate::types::QueryTimeRange,
    offset_ms: i64,
    range_ms: i64,
}

impl StepWindows<'_> {
    /// Two-pointer sweep over every step; `eval` receives the in-range window and its bounds.
    /// Records `(samples in range, new samples since previous step)` per step into `counts`.
    #[inline(always)]
    fn run<E>(
        &self,
        counts: &mut Vec<(i64, i64)>,
        out: &mut Vec<FPoint>,
        tracker: &MemoryConsumptionTracker,
        eval: E,
    ) -> Result<(), Error>
    where
        E: Fn(&[FPoint], i64, i64) -> Option<f64>,
    {
        let pts = self.pts;
        let tr = self.tr;
        let mut lo = 0usize;
        let mut hi = 0usize;
        let mut prev_hi = 0usize;
        for step_idx in 0..tr.step_count {
            let step_t = tr.start_t + (step_idx as i64) * tr.interval_milliseconds;
            let range_end = step_t - self.offset_ms;
            let range_start = range_end - self.range_ms;
            while lo < pts.len() && pts[lo].t <= range_start {
                lo += 1;
            }
            if hi < lo {
                hi = lo;
            }
            while hi < pts.len() && pts[hi].t <= range_end {
                hi += 1;
            }
            let count = hi - lo;
            let subseq = if step_idx == 0 {
                if tr.is_instant {
                    count
                } else {
                    let threshold = range_end - tr.interval_milliseconds;
                    let mut s = hi;
                    while s > lo && pts[s - 1].t > threshold {
                        s -= 1;
                    }
                    hi - s
                }
            } else {
                hi - prev_hi.max(lo)
            };
            prev_hi = hi;
            counts.push((count as i64, subseq as i64));
            if let Some(v) = eval(&pts[lo..hi], range_start, range_end) {
                if out.is_empty() {
                    *out = get_fpoint_slice(tr.step_count - step_idx, tracker)?;
                }
                out.push(FPoint::new(step_t, v));
            }
        }
        Ok(())
    }
}

impl RangeVectorSelector {
    /// Pulls every float sample needed by all steps into `scratch_floats`. Returns the
    /// monotonicity of the collected points, or `None` after handing everything read so far to the
    /// regular buffers because the series needs the general path.
    fn bulk_read_floats(
        &mut self,
        min_range_start: i64,
        max_range_end: i64,
    ) -> Result<Option<bool>, Error> {
        self.scratch_floats.clear();
        let mut is_monotonic = true;
        if self.raw_floats.is_none() {
            let mut raw = Vec::with_capacity(BULK_READ_BATCH);
            let bytes = (raw.capacity() * std::mem::size_of::<(i64, f64)>()) as u64;
            self.selector
                .tracker
                .increase_memory_consumption_by_source(
                    bytes,
                    MemoryConsumptionSource::FPointSlices,
                )?;
            raw.resize(BULK_READ_BATCH, (0i64, 0.0f64));
            self.raw_floats_charged = bytes;
            self.raw_floats = Some(raw);
        }
        let raw = self.raw_floats.as_mut().expect("raw float batch buffer");
        let mut prev_f = 0.0f64;
        let mut has_prev = false;
        let mut fallback_histogram = false;
        {
            let Some(iterator) = self.iterator.as_mut() else {
                return Ok(None);
            };
            loop {
                let (n, status) = iterator.next_float_batch(&mut raw[..], max_range_end);
                let mut done = false;
                reserve_tracked(
                    &mut self.scratch_floats,
                    &mut self.scratch_floats_charged,
                    n,
                    BULK_READ_MAX_POINTS,
                    F_POINT_SIZE,
                    &self.selector.tracker,
                )?;
                for &(t, f) in &raw[..n] {
                    if f.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS || t <= min_range_start {
                        continue;
                    }
                    if f.is_nan() || (has_prev && f < prev_f) {
                        is_monotonic = false;
                    }
                    self.scratch_floats.push(FPoint::new(t, f));
                    prev_f = f;
                    has_prev = true;
                    if t >= max_range_end {
                        done = true;
                    }
                }
                if done {
                    return Ok(Some(is_monotonic));
                }
                match status {
                    ValueType::None => {
                        if let Some(err) = iterator.err() {
                            return Err(err);
                        }
                        return Ok(Some(is_monotonic));
                    }
                    ValueType::Float => {
                        if self.scratch_floats.len() > BULK_READ_FALLBACK_POINTS {
                            break;
                        }
                    }
                    ValueType::FloatHistogram => {
                        fallback_histogram = true;
                        break;
                    }
                }
            }
            if fallback_histogram {
                self.has_histograms = true;
                let t = iterator.at_t();
                if t > min_range_start {
                    let (_, histogram) = iterator.at_float_histogram();
                    if !histogram.as_ref().is_some_and(|histogram| {
                        histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
                    }) {
                        self.histograms
                            .append(HPoint::new(t, histogram), &self.selector.tracker)?;
                    }
                }
            }
        }
        self.replaying = true;
        self.replay_pos = 0;
        Ok(None)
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
        self.replay_prefix(range_start, range_end)?;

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
