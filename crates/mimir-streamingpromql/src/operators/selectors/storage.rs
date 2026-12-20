//! Storage abstraction used by selectors.
//!
//! The Go implementation depends on Prometheus' storage.SeriesSet. The Rust
//! TSDB has no equivalent trait, so selectors consume this small abstraction
//! instead. Implementations may be backed by a TSDB or by in-memory test data.

use std::sync::Arc;

use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use crate::types::{Error, FPoint, HPoint};

#[derive(Clone, Debug)]
pub enum StorageSample {
    Float(FPoint),
    Histogram(HPoint),
}

impl StorageSample {
    pub fn timestamp(&self) -> i64 {
        match self {
            Self::Float(point) => point.t,
            Self::Histogram(point) => point.t,
        }
    }
}

pub trait StorageSeriesIterator: Send {
    fn next(&mut self) -> super::iterator::ValueType;
    fn seek(&mut self, timestamp: i64) -> super::iterator::ValueType;
    fn at_t(&self) -> i64;
    fn at_st(&self) -> i64 {
        self.at_t()
    }
    fn at(&self) -> (i64, f64);
    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>);
    /// Go `AtFloatHistogram(fh)`: writes the current histogram into `slot`. Implementations may
    /// fill the pointee in place when `Arc::get_mut` succeeds; otherwise they must replace `*slot`.
    /// Returns the sample timestamp, with the same value `at_float_histogram().0` would return.
    fn at_float_histogram_into(&mut self, slot: &mut Option<Arc<FloatHistogram>>) -> i64 {
        let (t, h) = self.at_float_histogram();
        *slot = h;
        t
    }
    fn current_type(&self) -> super::iterator::ValueType;
    fn err(&self) -> Option<Error> {
        None
    }
    /// Reads consecutive float samples into `dst` plus their start timestamps into `st_dst`,
    /// with the same stopping and positioning contract as `next_float_batch`.
    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, super::iterator::ValueType) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, super::iterator::ValueType::Float);
        }
        let dst = &mut dst[..cap];
        let st_dst = &mut st_dst[..cap];
        let mut n = 0;
        while n < dst.len() {
            match self.next() {
                super::iterator::ValueType::Float => {
                    let (t, f) = self.at();
                    dst[n] = (t, f);
                    st_dst[n] = self.at_st();
                    n += 1;
                    if t >= stop_after_t {
                        return (n, super::iterator::ValueType::Float);
                    }
                }
                super::iterator::ValueType::None => {
                    return (n, super::iterator::ValueType::None);
                }
                super::iterator::ValueType::FloatHistogram => {
                    return (n, super::iterator::ValueType::FloatHistogram);
                }
            }
        }
        (n, super::iterator::ValueType::Float)
    }

    /// Reads consecutive float samples into `dst`, stopping right after writing a sample with
    /// `t >= stop_after_t`, when `dst` is full, or when the next sample is not a float.
    /// Returns `ValueType::Float` if stopped for the first two reasons, `None` at the end of
    /// the series, or `FloatHistogram` with the iterator positioned on that histogram.
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, super::iterator::ValueType) {
        let mut n = 0;
        while n < dst.len() {
            match self.next() {
                super::iterator::ValueType::Float => {
                    let (t, f) = self.at();
                    dst[n] = (t, f);
                    n += 1;
                    if t >= stop_after_t {
                        return (n, super::iterator::ValueType::Float);
                    }
                }
                other => return (n, other),
            }
        }
        (n, super::iterator::ValueType::Float)
    }
}

pub trait StorageSeries: Send + Sync {
    fn labels(&self) -> &Labels;
    fn samples(&self) -> &[StorageSample];
    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        None
    }
}

pub trait StorageSeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&self) -> Option<std::sync::Arc<dyn StorageSeries>>;
    fn err(&self) -> Option<Error> {
        None
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectHints {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub range: i64,
}

pub trait StorageQuerier: Send {
    fn select(
        &mut self,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, Error>;
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

pub trait Storage: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn StorageQuerier>, Error>;
}
