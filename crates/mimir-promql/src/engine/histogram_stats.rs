//! Ported from github.com/prometheus/prometheus/promql/histogram_stats_iterator.go
//!
//! Iterator that returns histogram objects with only sum and count populated.
//! Counter reset detection is performed on the fly when the wrapped iterator
//! does not provide an explicit reset hint.

use std::cell::{Cell, RefCell};

use mimir_tsdb::chunkenc::{is_stale_nan, CounterResetHint, FloatHistogram, Histogram, ValueType};
use mimir_tsdb::labels::Labels;

use super::storage::{ChunkIterator, Sample, SampleValueKind, Series};

/// Iterator adapter that returns histogram objects with only their sum and
/// count values populated. The iterator handles counter reset detection
/// internally and sets the counter reset hint accordingly in each returned
/// histogram object. Next and Seek never return `Histogram`, but
/// `FloatHistogram` instead, enforcing conversion of integer histograms to
/// float histograms. AtHistogram must not be called (and will panic).
pub struct HistogramStatsIterator<'a> {
    inner: RefCell<Box<dyn ChunkIterator + 'a>>,
    current: RefCell<FloatHistogram>,
    last: RefCell<Option<FloatHistogram>>,
    last_is_current: Cell<bool>,
}

impl<'a> HistogramStatsIterator<'a> {
    /// Creates a new HistogramStatsIterator wrapping the provided iterator.
    pub fn new(it: Box<dyn ChunkIterator + 'a>) -> Self {
        Self {
            inner: RefCell::new(it),
            current: RefCell::new(FloatHistogram::default()),
            last: RefCell::new(None),
            last_is_current: Cell::new(false),
        }
    }

    /// Resets this iterator for use with a new underlying iterator, reusing
    /// objects already allocated where possible.
    pub fn reset(&self, it: Box<dyn ChunkIterator + 'a>) {
        *self.inner.borrow_mut() = it;
        *self.last.borrow_mut() = None;
        self.last_is_current.set(false);
    }

    /// Mostly relays to the underlying iterator, but changes a `Histogram`
    /// return into a `FloatHistogram` return.
    pub fn next(&self) -> SampleValueKind {
        self.last_is_current.set(false);
        let vt = self.inner.borrow_mut().next();
        if vt == SampleValueKind::Histogram {
            return SampleValueKind::FloatHistogram;
        }
        vt
    }

    /// Mostly relays to the underlying iterator, but changes a `Histogram`
    /// return into a `FloatHistogram` return.
    pub fn seek(&self, t: i64) -> SampleValueKind {
        // If the Seek is going to move the iterator, we have to forget the
        // lastFH and mark the currentFH as not current anymore.
        if t > self.at_t() {
            *self.last.borrow_mut() = None;
            self.last_is_current.set(false);
        }
        let vt = self.inner.borrow_mut().seek(t);
        if vt == SampleValueKind::Histogram {
            return SampleValueKind::FloatHistogram;
        }
        vt
    }

    /// Must never be called.
    pub fn at_histogram(&self) -> (i64, Histogram) {
        panic!("HistogramStatsIterator.AtHistogram must never be called")
    }

    /// Returns the next timestamp/float histogram pair. The method performs a
    /// counter reset detection on the fly. It will return an explicit hint (not
    /// UnknownCounterReset) if the previous sample has been accessed with the
    /// same iterator.
    ///
    /// The returned histogram contains only Count, Sum, CounterResetHint, and
    /// Schema. Bucket data is intentionally omitted.
    pub fn at_float_histogram(&self) -> (i64, FloatHistogram) {
        if self.last_is_current.get() {
            // Nothing changed since last AtFloatHistogram call. Return a copy
            // of the stored last histogram rather than doing counter reset
            // detection again (which would yield a potentially wrong result
            // of "no counter reset").
            let mut fh = FloatHistogram::default();
            let last = self.last.borrow();
            if let Some(last) = last.as_ref() {
                self.populate_fh(last, false, &mut fh);
            }
            return (self.at_t(), fh);
        }

        let sample = self.inner.borrow().at();
        let t = sample.t;
        *self.current.borrow_mut() = if let Some(fh) = sample.fh {
            fh
        } else if let Some(h) = sample.h {
            h.to_float()
        } else {
            self.inner.borrow().at_float_histogram().unwrap_or_else(|| {
                panic!(
                    "HistogramStatsIterator.AtFloatHistogram called at {t} without a float histogram"
                )
            })
        };
        let current = self.current.borrow();
        if is_stale_nan(current.sum) {
            let mut fh = FloatHistogram::default();
            self.populate_fh(&current, false, &mut fh);
            return (t, fh);
        }
        let mut fh = FloatHistogram::default();
        self.populate_fh(&current, true, &mut fh);
        drop(current);
        self.set_last_from_current(fh.counter_reset_hint);
        (t, fh)
    }

    /// Populates a FloatHistogram with only CounterResetHint, Schema, Count,
    /// and Sum set.
    fn populate_fh(&self, src: &FloatHistogram, detect_reset: bool, fh: &mut FloatHistogram) {
        let mut h = FloatHistogram {
            counter_reset_hint: src.counter_reset_hint,
            schema: src.schema,
            count: src.count,
            sum: src.sum,
            ..FloatHistogram::default()
        };
        if detect_reset {
            h.counter_reset_hint = self.get_reset_hint(src.counter_reset_hint);
        }
        h.copy_to(fh);
    }

    /// Stores a copy of current as last. The CounterResetHint of last is set
    /// to the provided value, though. This is meant to store the value we have
    /// calculated on the fly so that we can return the same without
    /// re-calculation in case AtFloatHistogram is called multiple times.
    fn set_last_from_current(&self, hint: CounterResetHint) {
        let current = self.current.borrow();
        let mut last = self.last.borrow_mut();
        match last.as_mut() {
            Some(last) => current.copy_to(last),
            None => *last = Some(current.copy()),
        }
        if let Some(last) = last.as_mut() {
            last.counter_reset_hint = hint;
        }
        self.last_is_current.set(true);
    }

    fn get_reset_hint(&self, hint: CounterResetHint) -> CounterResetHint {
        if hint != CounterResetHint::UnknownCounterReset {
            return hint;
        }
        let last = self.last.borrow();
        let Some(last) = last.as_ref() else {
            // We don't know if there's a counter reset. Note that this
            // generally will trigger an explicit counter reset detection by
            // the PromQL engine, which in turn isn't as reliable in this case
            // because the PromQL engine will not see the buckets.
            return CounterResetHint::UnknownCounterReset;
        };
        if self.current.borrow().detect_reset(last) {
            return CounterResetHint::CounterReset;
        }
        CounterResetHint::NotCounterReset
    }

    /// Returns the current timestamp.
    pub fn at_t(&self) -> i64 {
        self.inner.borrow().at().t
    }

    /// Returns the current start timestamp.
    pub fn at_st(&self) -> i64 {
        self.inner.borrow().at().st
    }

    /// Returns the current error.
    pub fn err(&self) -> Option<String> {
        self.inner.borrow().err()
    }

    pub fn err_source(&self) -> Option<std::sync::Arc<dyn std::error::Error + Send + Sync>> {
        self.inner.borrow().err_source()
    }
}

impl ChunkIterator for HistogramStatsIterator<'_> {
    fn next(&mut self) -> SampleValueKind {
        HistogramStatsIterator::next(self)
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        HistogramStatsIterator::seek(self, t)
    }

    fn at(&self) -> super::storage::Sample {
        self.inner.borrow().at()
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        Some(HistogramStatsIterator::at_float_histogram(self).1)
    }

    fn at_histogram(&self) -> Option<Histogram> {
        HistogramStatsIterator::at_histogram(self);
        None
    }

    fn err(&self) -> Option<String> {
        HistogramStatsIterator::err(self)
    }

    fn err_source(&self) -> Option<std::sync::Arc<dyn std::error::Error + Send + Sync>> {
        HistogramStatsIterator::err_source(self)
    }
}

/// Samples of one series with only count and sum, plus the reset hints as stored. Go's
/// `HistogramStatsIterator` detects a reset only if the same iterator has read the previous
/// histogram, so the detected hint of a sample is used only if no seek skipped its predecessor.
pub struct HistogramStatsSeries {
    labels: Labels,
    samples: Vec<Sample>,
    stored_hints: Vec<CounterResetHint>,
}

impl HistogramStatsSeries {
    pub(super) fn read(series: &dyn Series) -> Result<Self, super::engine::ReadSamplesError> {
        let mut stored_hints = Vec::new();
        let samples = super::engine::read_all_samples_with(
            &mut HistogramStatsIterator::new(series.iterator()),
            |it, kind| {
                stored_hints.push(match kind {
                    SampleValueKind::Float => CounterResetHint::UnknownCounterReset,
                    _ => it.current.borrow().counter_reset_hint,
                });
            },
        )?;
        Ok(Self {
            labels: series.labels().clone(),
            samples,
            stored_hints,
        })
    }
}

impl Series for HistogramStatsSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(HistogramStatsSampleIterator {
            series: self,
            pos: None,
            last_read: Cell::new(None),
        })
    }
}

struct HistogramStatsSampleIterator<'a> {
    series: &'a HistogramStatsSeries,
    pos: Option<usize>,
    last_read: Cell<Option<(usize, CounterResetHint)>>,
}

impl HistogramStatsSampleIterator<'_> {
    fn current(&self) -> Option<&Sample> {
        self.series.samples.get(self.pos?)
    }

    fn kind(&self) -> SampleValueKind {
        self.current().map_or(SampleValueKind::None, Sample::kind)
    }
}

impl ChunkIterator for HistogramStatsSampleIterator<'_> {
    fn next(&mut self) -> SampleValueKind {
        self.pos = Some(self.pos.map_or(0, |p| p + 1));
        self.kind()
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        if self.pos.is_none() || self.current().is_some_and(|s| s.t < t) {
            self.last_read.set(None);
            let from = self.pos.unwrap_or(0);
            self.pos = Some(from + self.series.samples[from..].partition_point(|s| s.t < t));
        }
        self.kind()
    }

    fn at(&self) -> Sample {
        self.current().cloned().unwrap_or_default()
    }

    fn at_t(&self) -> i64 {
        self.current().map_or(0, |s| s.t)
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        let pos = self.pos?;
        let mut fh = self.series.samples.get(pos)?.fh.clone()?;
        if is_stale_nan(fh.sum) {
            return Some(fh);
        }
        fh.counter_reset_hint = match (self.last_read.get(), self.series.stored_hints[pos]) {
            (Some((p, hint)), _) if p == pos => hint,
            (None, CounterResetHint::UnknownCounterReset) => CounterResetHint::UnknownCounterReset,
            _ => fh.counter_reset_hint,
        };
        self.last_read.set(Some((pos, fh.counter_reset_hint)));
        Some(fh)
    }
}

/// Converts a mimir-tsdb ValueType into the engine's sample value kind.
pub fn sample_value_kind(vt: ValueType) -> SampleValueKind {
    match vt {
        ValueType::None => SampleValueKind::None,
        ValueType::Float => SampleValueKind::Float,
        ValueType::Histogram | ValueType::FloatHistogram => SampleValueKind::FloatHistogram,
    }
}
