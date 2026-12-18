//! Iterators over storage series, mirroring the behaviour of Prometheus'
//! memoized series iterator for the sample types MQE consumes.

use std::sync::Arc;

use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};

use crate::types::{FPoint, HPoint};

use super::storage::{StorageSample, StorageSeries, StorageSeriesIterator};
use crate::types::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    None,
    Float,
    FloatHistogram,
}

#[derive(Clone, Debug)]
pub struct PreviousValue {
    pub t: i64,
    pub f: f64,
    pub histogram: Option<Arc<FloatHistogram>>,
}

enum SeriesIteratorSource {
    Slice {
        series: Arc<dyn StorageSeries>,
        index: isize,
    },
    Lazy(Box<dyn StorageSeriesIterator>),
    Replay(Box<ReplaySeriesIterator>),
}

pub struct SeriesIterator {
    source: SeriesIteratorSource,
    skip_histogram_buckets: bool,
    current_stats: Option<FloatHistogram>,
    last_stats: Option<FloatHistogram>,
    last_is_current: bool,
}

impl SeriesIterator {
    pub fn new(series: Arc<dyn StorageSeries>, skip_histogram_buckets: bool) -> Self {
        let source = match series.lazy_iterator() {
            Some(iter) => SeriesIteratorSource::Lazy(iter),
            None => SeriesIteratorSource::Slice { series, index: -1 },
        };
        Self {
            source,
            skip_histogram_buckets,
            current_stats: None,
            last_stats: None,
            last_is_current: false,
        }
    }

    /// Continues from a float prefix read by a bulk fast path before handing over to
    /// `inner`. `status` is the value type that ended the bulk read.
    pub fn from_replay(replay: Vec<FPoint>, inner: SeriesIterator, status: ValueType) -> Self {
        Self {
            source: SeriesIteratorSource::Replay(Box::new(ReplaySeriesIterator::new(
                replay, inner, status,
            ))),
            skip_histogram_buckets: false,
            current_stats: None,
            last_stats: None,
            last_is_current: false,
        }
    }

    pub fn err(&self) -> Option<Error> {
        match &self.source {
            SeriesIteratorSource::Slice { .. } => None,
            SeriesIteratorSource::Lazy(iter) => iter.err(),
            SeriesIteratorSource::Replay(iter) => iter.err(),
        }
    }

    fn slice_sample(series: &Arc<dyn StorageSeries>, index: isize) -> Option<&StorageSample> {
        if index < 0 {
            return None;
        }
        series.samples().get(index as usize)
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> ValueType {
        self.last_is_current = false;
        match &mut self.source {
            SeriesIteratorSource::Slice { series, index } => {
                *index += 1;
                match Self::slice_sample(series, *index) {
                    None => ValueType::None,
                    Some(StorageSample::Float(_)) => ValueType::Float,
                    Some(StorageSample::Histogram(_)) => ValueType::FloatHistogram,
                }
            }
            SeriesIteratorSource::Lazy(iter) => iter.next(),
            SeriesIteratorSource::Replay(iter) => iter.advance(),
        }
    }

    /// See [`StorageSeriesIterator::next_float_batch`].
    pub fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        self.last_is_current = false;
        match &mut self.source {
            SeriesIteratorSource::Slice { series, index } => {
                let samples = series.samples();
                let mut n = 0;
                while n < dst.len() {
                    *index += 1;
                    match samples.get(*index as usize) {
                        None => return (n, ValueType::None),
                        Some(StorageSample::Float(FPoint { t, f })) => {
                            dst[n] = (*t, *f);
                            n += 1;
                            if *t >= stop_after_t {
                                return (n, ValueType::Float);
                            }
                        }
                        Some(StorageSample::Histogram(_)) => return (n, ValueType::FloatHistogram),
                    }
                }
                (n, ValueType::Float)
            }
            SeriesIteratorSource::Lazy(iter) => iter.next_float_batch(dst, stop_after_t),
            SeriesIteratorSource::Replay(iter) => iter.next_float_batch(dst, stop_after_t),
        }
    }

    pub fn seek(&mut self, timestamp: i64) -> ValueType {
        self.last_is_current = false;
        match &mut self.source {
            SeriesIteratorSource::Slice { series, index } => {
                if let Some(sample) = Self::slice_sample(series, *index) {
                    if sample.timestamp() >= timestamp {
                        return match sample {
                            StorageSample::Float(_) => ValueType::Float,
                            StorageSample::Histogram(_) => ValueType::FloatHistogram,
                        };
                    }
                }
                let samples = series.samples();
                let mut low = (*index).max(0) as usize;
                let mut high = samples.len();
                while low < high {
                    let mid = low + (high - low) / 2;
                    if samples[mid].timestamp() < timestamp {
                        low = mid + 1;
                    } else {
                        high = mid;
                    }
                }
                if low >= samples.len() {
                    *index = samples.len() as isize;
                    return ValueType::None;
                }
                *index = low as isize;
                match &samples[low] {
                    StorageSample::Float(_) => ValueType::Float,
                    StorageSample::Histogram(_) => ValueType::FloatHistogram,
                }
            }
            SeriesIteratorSource::Lazy(iter) => iter.seek(timestamp),
            SeriesIteratorSource::Replay(iter) => iter.seek(timestamp),
        }
    }

    pub fn at_t(&self) -> i64 {
        match &self.source {
            SeriesIteratorSource::Slice { series, index } => {
                Self::slice_sample(series, *index).map_or(i64::MIN, StorageSample::timestamp)
            }
            SeriesIteratorSource::Lazy(iter) => iter.at_t(),
            SeriesIteratorSource::Replay(iter) => iter.at_t(),
        }
    }

    pub fn at_st(&self) -> i64 {
        match &self.source {
            SeriesIteratorSource::Slice { .. } => self.at_t(),
            SeriesIteratorSource::Lazy(iter) => iter.at_st(),
            SeriesIteratorSource::Replay(iter) => iter.at_st(),
        }
    }

    pub fn at(&self) -> (i64, f64) {
        match &self.source {
            SeriesIteratorSource::Slice { series, index } => {
                match Self::slice_sample(series, *index) {
                    Some(StorageSample::Float(FPoint { t, f })) => (*t, *f),
                    Some(StorageSample::Histogram(HPoint { t, .. })) => (*t, 0.0),
                    None => (i64::MIN, 0.0),
                }
            }
            SeriesIteratorSource::Lazy(iter) => iter.at(),
            SeriesIteratorSource::Replay(iter) => iter.at(),
        }
    }

    pub fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        if let SeriesIteratorSource::Replay(iter) = &mut self.source {
            return iter.at_float_histogram();
        }
        let (t, source) = match &mut self.source {
            SeriesIteratorSource::Slice { series, index } => {
                let Some(StorageSample::Histogram(point)) = Self::slice_sample(series, *index)
                else {
                    return (self.at_t(), None);
                };
                (point.t, point.h.clone())
            }
            SeriesIteratorSource::Lazy(iter) => iter.at_float_histogram(),
            SeriesIteratorSource::Replay(_) => unreachable!("handled above"),
        };
        if !self.skip_histogram_buckets {
            return (t, source);
        }

        let Some(source) = source else {
            return (t, None);
        };
        if self.last_is_current {
            if let Some(last) = &self.last_stats {
                return (
                    t,
                    Some(Arc::new(FloatHistogram {
                        counter_reset_hint: last.counter_reset_hint,
                        schema: last.schema,
                        count: last.count,
                        sum: last.sum,
                        ..FloatHistogram::default()
                    })),
                );
            }
        }

        let mut stats = FloatHistogram {
            counter_reset_hint: source.counter_reset_hint,
            schema: source.schema,
            count: source.count,
            sum: source.sum,
            ..FloatHistogram::default()
        };

        if source.sum.to_bits() != mimir_tsdb::chunkenc::STALE_NAN_BITS {
            stats.counter_reset_hint = self.reset_hint(source.counter_reset_hint, &source);
            self.current_stats = Some(stats.clone());
            // Keep the full histogram for counter reset detection: bucket-only
            // resets are invisible once the buckets are stripped.
            let mut last = Arc::unwrap_or_clone(source);
            last.counter_reset_hint = stats.counter_reset_hint;
            self.last_stats = Some(last);
            self.last_is_current = true;
        } else {
            self.current_stats = Some(stats.clone());
        }

        (t, Some(Arc::new(stats)))
    }

    fn reset_hint(&self, hint: CounterResetHint, current: &FloatHistogram) -> CounterResetHint {
        if hint != CounterResetHint::UnknownCounterReset {
            return hint;
        }
        let Some(last) = &self.last_stats else {
            return CounterResetHint::UnknownCounterReset;
        };
        if current.detect_reset(last) {
            CounterResetHint::CounterReset
        } else {
            CounterResetHint::NotCounterReset
        }
    }

    pub fn current_type(&self) -> ValueType {
        match &self.source {
            SeriesIteratorSource::Slice { series, index } => {
                match Self::slice_sample(series, *index) {
                    None => ValueType::None,
                    Some(StorageSample::Float(_)) => ValueType::Float,
                    Some(StorageSample::Histogram(_)) => ValueType::FloatHistogram,
                }
            }
            SeriesIteratorSource::Lazy(iter) => iter.current_type(),
            SeriesIteratorSource::Replay(iter) => iter.current_type(),
        }
    }
}

/// Replays already-buffered float samples before handing off to a live iterator.
///
/// Used when the instant-vector fast path has consumed samples in bulk and then meets a
/// histogram (or too many points): the buffered prefix must not be lost or duplicated.
pub struct ReplaySeriesIterator {
    replay: Vec<FPoint>,
    replay_index: isize,
    replay_active: bool,
    inner: SeriesIterator,
    /// True when `inner` sits on a sample already copied into `replay`, so replay
    /// exhaustion must advance it; false when it sits on an unconsumed sample (a
    /// histogram that ended the batch) or past the end of the series.
    inner_needs_advance: bool,
    started: bool,
}

impl ReplaySeriesIterator {
    pub fn new(replay: Vec<FPoint>, inner: SeriesIterator, status: ValueType) -> Self {
        let replay_active = !replay.is_empty();
        Self {
            replay,
            replay_index: -1,
            replay_active,
            inner,
            inner_needs_advance: status == ValueType::Float,
            started: false,
        }
    }

    fn enter_inner(&mut self) -> ValueType {
        self.replay_active = false;
        if self.inner_needs_advance {
            self.inner_needs_advance = false;
            self.inner.next()
        } else {
            self.inner.current_type()
        }
    }

    fn current(&self) -> ValueType {
        if !self.replay_active {
            return self.inner.current_type();
        }
        if self.replay_index < 0 {
            return ValueType::None;
        }
        if (self.replay_index as usize) < self.replay.len() {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    pub fn err(&self) -> Option<Error> {
        self.inner.err()
    }

    pub fn seek(&mut self, timestamp: i64) -> ValueType {
        if self.replay_active {
            let idx = self.replay_index.max(0) as usize;
            let mut low = idx;
            let mut high = self.replay.len();
            while low < high {
                let mid = low + (high - low) / 2;
                if self.replay[mid].t < timestamp {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            self.replay_index = low as isize;
            if (self.replay_index as usize) < self.replay.len() {
                return ValueType::Float;
            }
            let vt = self.enter_inner();
            if vt != ValueType::None && self.inner.at_t() >= timestamp {
                return vt;
            }
            if vt == ValueType::None {
                return ValueType::None;
            }
        }
        self.inner.seek(timestamp)
    }

    pub fn at_t(&self) -> i64 {
        if self.replay_active {
            return self
                .replay
                .get(self.replay_index.max(0) as usize)
                .map_or(i64::MIN, |p| p.t);
        }
        self.inner.at_t()
    }

    pub fn at_st(&self) -> i64 {
        if self.replay_active {
            return self.at_t();
        }
        self.inner.at_st()
    }

    pub fn at(&self) -> (i64, f64) {
        if self.replay_active {
            return self
                .replay
                .get(self.replay_index.max(0) as usize)
                .map_or((i64::MIN, 0.0), |p| (p.t, p.f));
        }
        self.inner.at()
    }

    pub fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        if self.replay_active {
            return (self.at_t(), None);
        }
        self.inner.at_float_histogram()
    }

    pub fn current_type(&self) -> ValueType {
        self.current()
    }

    pub fn advance(&mut self) -> ValueType {
        if !self.started {
            self.started = true;
            if !self.replay_active {
                return self.enter_inner();
            }
        }
        if self.replay_active {
            self.replay_index += 1;
            let vt = self.current();
            if vt != ValueType::None {
                return vt;
            }
            return self.enter_inner();
        }
        self.inner.next()
    }

    pub fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            match self.advance() {
                ValueType::Float => {
                    let (t, f) = self.at();
                    dst[n] = (t, f);
                    n += 1;
                    if t >= stop_after_t {
                        return (n, ValueType::Float);
                    }
                }
                other => return (n, other),
            }
        }
        (n, ValueType::Float)
    }
}

pub struct MemoizedSeriesIterator {
    iterator: SeriesIterator,
    delta: i64,
    last_time: i64,
    value_type: ValueType,
    prev_time: i64,
    prev_value: f64,
    prev_histogram: Option<Arc<FloatHistogram>>,
}

impl MemoizedSeriesIterator {
    pub fn new(mut iterator: SeriesIterator, delta: i64) -> Self {
        let value_type = iterator.next();
        Self {
            iterator,
            delta,
            last_time: i64::MIN,
            value_type,
            prev_time: i64::MIN,
            prev_value: 0.0,
            prev_histogram: None,
        }
    }

    pub fn value_type(&self) -> ValueType {
        self.value_type
    }

    pub fn err(&self) -> Option<Error> {
        self.iterator.err()
    }

    pub fn at_t(&self) -> i64 {
        self.iterator.at_t()
    }

    pub fn at(&self) -> (i64, f64) {
        self.iterator.at()
    }

    pub fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        self.iterator.at_float_histogram()
    }

    pub fn peek_prev(&self) -> Option<PreviousValue> {
        if self.prev_time == i64::MIN {
            return None;
        }
        Some(PreviousValue {
            t: self.prev_time,
            f: self.prev_value,
            histogram: self.prev_histogram.clone(),
        })
    }

    pub fn seek(&mut self, timestamp: i64) -> ValueType {
        let t0 = timestamp - self.delta;
        if self.value_type != ValueType::None && t0 > self.last_time {
            self.prev_time = i64::MIN;
            self.prev_histogram = None;
            self.value_type = self.iterator.seek(t0);
            if self.value_type == ValueType::None {
                return ValueType::None;
            }
            self.last_time = self.iterator.at_t();
        }
        if self.last_time >= timestamp {
            return self.value_type;
        }
        loop {
            let value_type = self.next();
            if value_type == ValueType::None {
                return ValueType::None;
            }
            if self.last_time >= timestamp {
                return value_type;
            }
        }
    }

    fn next(&mut self) -> ValueType {
        match self.value_type {
            ValueType::None => return ValueType::None,
            ValueType::Float => {
                let (t, f) = self.iterator.at();
                self.prev_time = t;
                self.prev_value = f;
                self.prev_histogram = None;
            }
            ValueType::FloatHistogram => {
                let (t, histogram) = self.iterator.at_float_histogram();
                self.prev_time = t;
                self.prev_value = 0.0;
                self.prev_histogram = histogram;
            }
        }

        self.value_type = self.iterator.next();
        if self.value_type != ValueType::None {
            self.last_time = self.iterator.at_t();
        }
        self.value_type
    }
}
