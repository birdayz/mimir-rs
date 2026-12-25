//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/data.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_tsdb::chunkenc::FloatHistogram;
pub use mimir_tsdb::labels::Labels;

fn labels_byte_size(labels: &Labels) -> u64 {
    labels.byte_size()
}
pub use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use crate::types::ring::{FPointRingBufferView, HPointRingBufferView};

/// Mirrors promql.FPoint.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FPoint {
    pub t: i64,
    pub f: f64,
}

impl FPoint {
    /// Converts an extrapolated rate result to an output point, matching the
    /// helper used by the ported range-function implementation.
    #[allow(clippy::too_many_arguments)]
    pub fn into_rate(
        self,
        _is_rate: bool,
        _f_count: usize,
        _head: &[FPoint],
        _tail: &[FPoint],
        _range_start: i64,
        _range_end: i64,
        _range_seconds: f64,
        _smoothed_or_anchored: bool,
    ) -> FPoint {
        self
    }
}

impl FPoint {
    pub const fn new(t: i64, f: f64) -> Self {
        Self { t, f }
    }
}

/// Mirrors promql.HPoint.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HPoint {
    pub t: i64,
    pub h: Option<Arc<FloatHistogram>>,
}

impl HPoint {
    pub fn new(t: i64, h: Option<Arc<FloatHistogram>>) -> Self {
        Self { t, h }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct SeriesMetadata {
    pub labels: Labels,
    pub drop_name: bool,
}

pub fn append_series_metadata(
    base: &mut Vec<SeriesMetadata>,
    other: &[SeriesMetadata],
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<(), mimir_proto::client::streaming::LimitError> {
    for metadata in other {
        tracker.increase_memory_consumption_by_source(
            labels_byte_size(&metadata.labels),
            mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
        )?;
    }
    base.extend_from_slice(other);
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct InstantVectorSeriesData {
    pub floats: Vec<FPoint>,
    pub histograms: Vec<HPoint>,
}

impl InstantVectorSeriesData {
    pub fn clone_with_tracker(
        &self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Self, mimir_proto::client::streaming::LimitError> {
        let mut floats = crate::types::pool::get_fpoint_slice(self.floats.len(), tracker)?;
        floats.extend_from_slice(&self.floats);
        let mut histograms = crate::types::pool::get_hpoint_slice(self.histograms.len(), tracker)?;
        for point in &self.histograms {
            histograms.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).copy())),
            });
        }
        Ok(Self { floats, histograms })
    }
}

#[derive(Clone, Debug, Default)]
pub struct InstantVectorSeriesDataIterator {
    data: InstantVectorSeriesData,
    f_index: usize,
    h_index: usize,
}

#[derive(Clone, Debug)]
pub enum NextSample<'a> {
    Float(i64, f64),
    Histogram(i64, &'a FloatHistogram, usize),
}

impl InstantVectorSeriesDataIterator {
    pub fn reset(&mut self, data: InstantVectorSeriesData) {
        self.f_index = 0;
        self.h_index = 0;
        self.data = data;
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<NextSample<'_>> {
        if self.f_index >= self.data.floats.len() && self.h_index >= self.data.histograms.len() {
            return None;
        }
        let exhausted_floats = self.f_index >= self.data.floats.len();
        let exhausted_histograms = self.h_index >= self.data.histograms.len();
        if !exhausted_floats
            && (exhausted_histograms
                || self.data.floats[self.f_index].t < self.data.histograms[self.h_index].t)
        {
            let point = self.data.floats[self.f_index];
            self.f_index += 1;
            return Some(NextSample::Float(point.t, point.f));
        }
        let point = &self.data.histograms[self.h_index];
        let index = self.h_index;
        self.h_index += 1;
        Some(NextSample::Histogram(
            point.t,
            point.h.as_deref().unwrap_or(&EMPTY_HISTOGRAM),
            index,
        ))
    }
}

static EMPTY_HISTOGRAM: std::sync::LazyLock<FloatHistogram> =
    std::sync::LazyLock::new(FloatHistogram::default);

#[derive(Clone, Debug)]
pub struct RangeVectorStepData {
    pub floats: Option<FPointRingBufferView>,
    pub histograms: Option<HPointRingBufferView>,
    pub mixed_in_extended_range: bool,
    pub step_t: i64,
    pub range_start: i64,
    pub range_end: i64,
    pub anchored: bool,
    pub smoothed: bool,
}

/// Borrowed, Arc-free two-segment view over ring buffer float points.
#[derive(Clone, Copy, Debug)]
pub struct FSlices<'a>(pub &'a [FPoint], pub &'a [FPoint], pub bool);

impl<'a> FSlices<'a> {
    #[inline]
    pub fn points(&self) -> (&'a [FPoint], &'a [FPoint]) {
        (self.0, self.1)
    }
    #[inline]
    pub fn count(&self) -> usize {
        self.0.len() + self.1.len()
    }
    /// True when the points are known to be non-decreasing (no NaN, no counter resets).
    #[inline]
    pub fn is_monotonic_non_decreasing(&self) -> bool {
        self.2
    }
    #[inline]
    pub fn any(&self) -> bool {
        !self.0.is_empty() || !self.1.is_empty()
    }
    pub fn point_at(&self, i: usize) -> FPoint {
        if i < self.0.len() {
            self.0[i]
        } else {
            self.1[i - self.0.len()]
        }
    }
    pub fn first(&self) -> FPoint {
        if self.count() == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }
    pub fn last(&self) -> Option<FPoint> {
        self.1.last().or_else(|| self.0.last()).copied()
    }
    pub fn for_each(&self, mut f: impl FnMut(FPoint)) {
        for p in self.0 {
            f(*p);
        }
        for p in self.1 {
            f(*p);
        }
    }
    pub fn copy_points(
        &self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Vec<FPoint>, crate::types::annotations::Error> {
        if !self.any() {
            return Ok(Vec::new());
        }
        let mut combined = crate::types::pool::get_fpoint_slice(self.count(), tracker)?;
        combined.extend_from_slice(self.0);
        combined.extend_from_slice(self.1);
        Ok(combined)
    }
}

/// Borrowed, Arc-free two-segment view over ring buffer histogram points.
#[derive(Clone, Copy, Debug)]
pub struct HSlices<'a>(pub &'a [HPoint], pub &'a [HPoint]);

impl<'a> HSlices<'a> {
    #[inline]
    pub fn points(&self) -> (&'a [HPoint], &'a [HPoint]) {
        (self.0, self.1)
    }
    #[inline]
    pub fn count(&self) -> usize {
        self.0.len() + self.1.len()
    }
    #[inline]
    pub fn any(&self) -> bool {
        !self.0.is_empty() || !self.1.is_empty()
    }
    pub fn point_at(&self, i: usize) -> HPoint {
        if i >= self.count() {
            panic!("HSlices.PointAt(): index out of range");
        }
        if i < self.0.len() {
            self.0[i].clone()
        } else {
            self.1[i - self.0.len()].clone()
        }
    }
    pub fn first(&self) -> HPoint {
        if self.count() == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }
    pub fn last(&self) -> Option<HPoint> {
        self.1.last().or_else(|| self.0.last()).cloned()
    }
    pub fn points_in_index_range(&self, first: usize, last: usize) -> (&'a [HPoint], &'a [HPoint]) {
        if first > last || last >= self.count() {
            panic!("HPointRingBufferView.PointsInIndexRange(): index out of range");
        }
        let h = self.0.len();
        if last < h {
            (&self.0[first..=last], &[])
        } else if first >= h {
            (&self.1[first - h..=last - h], &[])
        } else {
            (&self.0[first..], &self.1[..=last - h])
        }
    }
    pub fn copy_points(
        &self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Vec<HPoint>, crate::types::annotations::Error> {
        if !self.any() {
            return Ok(Vec::new());
        }
        let mut combined = crate::types::pool::get_hpoint_slice(self.count(), tracker)?;
        for point in self.0.iter().chain(self.1) {
            combined.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).copy())),
            });
        }
        Ok(combined)
    }
}

impl<'a> From<&'a HPointRingBufferView> for HSlices<'a> {
    fn from(view: &'a HPointRingBufferView) -> Self {
        let (a, b) = view.points();
        HSlices(a, b)
    }
}

/// Zero-Arc, borrowed counterpart of [`RangeVectorStepData`].
#[derive(Clone, Copy, Debug)]
pub struct RangeVectorStepView<'a> {
    pub floats: Option<FSlices<'a>>,
    pub histograms: Option<HSlices<'a>>,
    pub mixed_in_extended_range: bool,
    pub step_t: i64,
    pub range_start: i64,
    pub range_end: i64,
    pub anchored: bool,
    pub smoothed: bool,
}

impl RangeVectorStepData {
    pub fn as_view(&self) -> RangeVectorStepView<'_> {
        RangeVectorStepView {
            floats: self.floats.as_ref().map(|v| {
                let (a, b) = v.points();
                FSlices(a, b, false)
            }),
            histograms: self.histograms.as_ref().map(|v| {
                let (a, b) = v.points();
                HSlices(a, b)
            }),
            mixed_in_extended_range: self.mixed_in_extended_range,
            step_t: self.step_t,
            range_start: self.range_start,
            range_end: self.range_end,
            anchored: self.anchored,
            smoothed: self.smoothed,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ScalarData {
    pub samples: Vec<FPoint>,
}

pub fn has_duplicate_series(metadata: &[SeriesMetadata]) -> bool {
    let mut seen = std::collections::HashSet::new();
    for series in metadata {
        if !seen.insert(series.labels.hash()) {
            return true;
        }
    }
    false
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct QueryTimeRange {
    pub start_t: i64,
    pub end_t: i64,
    pub interval_milliseconds: i64,
    pub step_count: usize,
    pub is_instant: bool,
}

impl QueryTimeRange {
    pub fn new_instant(time_ms: i64) -> Self {
        Self {
            start_t: time_ms,
            end_t: time_ms,
            // Matches upstream: 1 for instant queries, so step loops advance.
            interval_milliseconds: 1,
            step_count: 1,
            is_instant: true,
        }
    }

    pub fn new_range(start_ms: i64, end_ms: i64, interval_ms: i64) -> Self {
        let step_count = if start_ms > end_ms || interval_ms <= 0 {
            0
        } else {
            (end_ms.saturating_sub(start_ms) / interval_ms)
                .saturating_add(1)
                .max(0) as usize
        };
        Self {
            start_t: start_ms,
            end_t: end_ms,
            interval_milliseconds: interval_ms,
            step_count,
            is_instant: false,
        }
    }

    pub fn point_index(&self, t: i64) -> i64 {
        if self.interval_milliseconds <= 0 {
            return 0;
        }
        (t - self.start_t) / self.interval_milliseconds
    }

    pub fn index_time(&self, p: i64) -> i64 {
        self.start_t + p * self.interval_milliseconds
    }

    pub fn first_point_index_after(&self, t: i64) -> usize {
        if self.interval_milliseconds <= 0 {
            return self.step_count;
        }
        let offset = t - self.start_t;
        if offset < 0 {
            return 0;
        }
        let idx = (offset / self.interval_milliseconds) as usize + 1;
        idx.min(self.step_count)
    }

    pub fn last_point_index_at_or_before(&self, t: i64) -> isize {
        if t < self.start_t || self.interval_milliseconds <= 0 {
            return -1;
        }
        let offset = t - self.start_t;
        let idx = (offset / self.interval_milliseconds) as isize;
        if idx >= self.step_count as isize {
            self.step_count as isize - 1
        } else {
            idx
        }
    }

    pub fn encode(&self) -> mimir_proto::streamingpromqlpb::types::EncodedQueryTimeRange {
        mimir_proto::streamingpromqlpb::types::EncodedQueryTimeRange {
            start_t: self.start_t,
            end_t: self.end_t,
            interval_milliseconds: self.interval_milliseconds,
            is_instant: self.is_instant,
        }
    }

    pub fn decode(encoded: &mimir_proto::streamingpromqlpb::types::EncodedQueryTimeRange) -> Self {
        if encoded.is_instant {
            Self::new_instant(encoded.start_t)
        } else {
            Self::new_range(
                encoded.start_t,
                encoded.end_t,
                encoded.interval_milliseconds,
            )
        }
    }
}

impl std::fmt::Display for QueryTimeRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_instant {
            write!(f, "instant query at {}", self.start_t)
        } else {
            write!(
                f,
                "range query from {} to {}, {}ms step ({} steps)",
                self.start_t, self.end_t, self.interval_milliseconds, self.step_count
            )
        }
    }
}

pub fn matchers_match(matchers: &[LabelMatcher], labels: &Labels) -> bool {
    matchers
        .iter()
        .all(|matcher| matcher.matches(labels.get(&matcher.name)))
}

pub fn append_hpoint_copies(
    dest: &mut Vec<HPoint>,
    src: &[HPoint],
    _tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<(), mimir_proto::client::streaming::LimitError> {
    for point in src {
        dest.push(HPoint {
            t: point.t,
            h: point.h.as_ref().map(|h| Arc::new((**h).copy())),
        });
    }
    Ok(())
}

pub fn matcher_from_prometheus(m: &LabelMatcher) -> Matcher {
    Matcher {
        match_type: m.match_type,
        name: m.name.clone(),
        value: m.value.clone(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Matcher {
    pub match_type: MatchType,
    pub name: String,
    pub value: String,
}

impl Matcher {
    pub fn to_prometheus_type(&self) -> Result<LabelMatcher, mimir_tsdb::matcher::MatcherError> {
        LabelMatcher::new(self.match_type, self.name.clone(), self.value.clone())
    }
}

pub fn position_range_from_proto(
    p: &mimir_proto::streamingpromqlpb::core::PositionRange,
) -> PositionRange {
    PositionRange::new(p.start, p.end)
}

#[allow(dead_code)]
pub(crate) fn point_time(p: &HPoint) -> i64 {
    p.t
}

#[cfg(test)]
mod tests {
    use super::QueryTimeRange;

    #[test]
    fn query_time_range_non_positive_interval_does_not_panic() {
        for interval in [0, -1, -1000] {
            let r = QueryTimeRange::new_range(1_000, 2_000, interval);
            assert_eq!(r.step_count, 0);
            assert_eq!(r.point_index(1_500), 0);
            assert_eq!(r.first_point_index_after(1_500), 0);
            assert_eq!(r.last_point_index_at_or_before(1_500), -1);
        }
    }
}
