//! Concrete in-memory series sets, iterators, and adapters.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/series/series_set.go

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_proto::compat::{
    from_float_histogram_proto_to_float_histogram, from_histogram_proto_to_float_histogram,
    from_histogram_proto_to_histogram, PromFloatHistogram, PromHistogram,
};
use mimir_proto::cortexpb;
pub use mimir_tsdb::chunkenc::ValueType;
use mimir_tsdb::labels::ScratchBuilder;
pub use mimir_tsdb::labels::{Label, Labels};

use super::annotations::Annotations;
use super::StorageError;

/// Prometheus `model.SamplePair`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SamplePair {
    pub timestamp: i64,
    pub value: f64,
}

impl SamplePair {
    pub const fn new(timestamp: i64, value: f64) -> Self {
        Self { timestamp, value }
    }
}

pub type Histogram = PromHistogram;
pub type FloatHistogram = PromFloatHistogram;
pub type HistogramProto = cortexpb::Histogram;

/// Prometheus `storage.Series`.
pub trait Series: Send + Sync {
    fn labels(&self) -> Labels;
    fn iterator(&self) -> Box<dyn SeriesIterator>;

    fn labels_byte_size(&self) -> u64 {
        self.labels().byte_size()
    }

    fn labels_ref(&self) -> Option<&Labels> {
        None
    }
}

/// Prometheus `chunkenc.Iterator` specialized for the in-memory series types.
pub trait SeriesIterator: Send {
    fn next(&mut self) -> ValueType;
    fn seek(&mut self, timestamp: i64) -> ValueType;
    fn at(&self) -> (i64, f64);

    /// Whether this iterator may be speculatively read ahead by a chain merge. Composite
    /// iterators (e.g. another chain) must return false because their seek result depends on
    /// tie-breaking that sequential reads cannot reproduce.
    fn supports_float_prefetch(&self) -> bool {
        false
    }

    /// Pulls consecutive float samples into `dst`, stopping right after a sample with
    /// `t >= stop_after_t`. Returns the count and the type that ended the run; a non-float
    /// type leaves the iterator positioned on that sample.
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            let vt = self.next();
            if vt != ValueType::Float {
                return (n, vt);
            }
            let sample = self.at();
            dst[n] = sample;
            n += 1;
            if sample.0 >= stop_after_t {
                break;
            }
        }
        (n, ValueType::Float)
    }

    /// Like `next_float_batch`, but also writes the start timestamp of every emitted sample
    /// into `st_dst`. The effective capacity is `min(dst.len(), st_dst.len())`; when it is zero
    /// the cursor is left untouched. The default is exact but scalar; hot iterators override
    /// both together.
    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, ValueType::Float);
        }
        let dst = &mut dst[..cap];
        let st_dst = &mut st_dst[..cap];
        let mut n = 0;
        while n < dst.len() {
            let vt = self.next();
            if vt != ValueType::Float {
                return (n, vt);
            }
            let sample = self.at();
            dst[n] = sample;
            st_dst[n] = self.at_st();
            n += 1;
            if sample.0 >= stop_after_t {
                break;
            }
        }
        (n, ValueType::Float)
    }

    fn at_histogram(&self) -> (i64, PromHistogram);
    fn at_float_histogram(&self) -> (i64, PromFloatHistogram);
    /// Go AtFloatHistogram(fh): fills dst, reusing its capacity.
    fn at_tsdb_float_histogram_into(&self, dst: &mut mimir_tsdb::chunkenc::FloatHistogram) -> i64 {
        let (t, h) = self.at_tsdb_float_histogram();
        crate::chunk::histogram_pool::copy_float_histogram_at_into(&h, dst);
        t
    }
    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        let (t, h) = self.at_float_histogram();
        (
            t,
            mimir_tsdb::chunkenc::FloatHistogram {
                counter_reset_hint: match h.counter_reset_hint {
                    1 => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
                    2 => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
                    3 => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
                    _ => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
                },
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                zero_count: h.zero_count,
                count: h.count,
                sum: h.sum,
                positive_spans: h
                    .positive_spans
                    .iter()
                    .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                        offset: s.offset,
                        length: s.length,
                    })
                    .collect(),
                negative_spans: h
                    .negative_spans
                    .iter()
                    .map(|s| mimir_tsdb::chunkenc::HistogramSpan {
                        offset: s.offset,
                        length: s.length,
                    })
                    .collect(),
                positive_buckets: h.positive_buckets,
                negative_buckets: h.negative_buckets,
                custom_values: h.custom_values,
            },
        )
    }
    fn at_t(&self) -> i64;
    fn at_st(&self) -> i64 {
        0
    }
    fn err(&self) -> Option<StorageError>;
}

/// Prometheus `storage.SeriesSet`.
pub trait SeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&mut self) -> Option<Arc<dyn Series>>;
    fn err(&self) -> Option<StorageError>;
    fn warnings(&self) -> Annotations;
}

/// In-memory `storage.SeriesSet`, sorted by labels.
pub struct ConcreteSeriesSet {
    iter: std::vec::IntoIter<Arc<dyn Series>>,
    current: Option<Arc<dyn Series>>,
}

impl ConcreteSeriesSet {
    pub fn from_sorted_series(series: Vec<Arc<dyn Series>>) -> Self {
        Self {
            iter: series.into_iter(),
            current: None,
        }
    }
}

impl SeriesSet for ConcreteSeriesSet {
    fn next(&mut self) -> bool {
        self.current = self.iter.next();
        self.current.is_some()
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<StorageError> {
        None
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

pub fn compare_labels(a: &Labels, b: &Labels) -> Ordering {
    a.cmp(b)
}

fn sorted_series(mut series: Vec<Arc<dyn Series>>) -> Vec<Arc<dyn Series>> {
    series.sort_by(|a, b| compare_labels(&a.labels(), &b.labels()));
    series
}

/// Instantiates an in-memory series set from an unsorted vector, sorting by labels.
pub fn new_concrete_series_set_from_unsorted_series(
    series: Vec<Arc<dyn Series>>,
) -> Box<dyn SeriesSet> {
    Box::new(ConcreteSeriesSet::from_sorted_series(sorted_series(series)))
}

/// Instantiates an in-memory series set from series already sorted by labels.
pub fn new_concrete_series_set_from_sorted_series(
    series: Vec<Arc<dyn Series>>,
) -> Box<dyn SeriesSet> {
    Box::new(ConcreteSeriesSet::from_sorted_series(series))
}

/// In-memory `storage.Series` backed by float samples and native histograms.
#[derive(Clone, Debug)]
pub struct ConcreteSeries {
    labels: Labels,
    samples: Vec<SamplePair>,
    histograms: Vec<cortexpb::Histogram>,
}

impl ConcreteSeries {
    pub fn new(
        labels: Labels,
        samples: Vec<SamplePair>,
        histograms: Vec<cortexpb::Histogram>,
    ) -> Self {
        Self {
            labels,
            samples,
            histograms,
        }
    }

    pub fn labels(&self) -> Labels {
        self.labels.clone()
    }

    pub fn samples(&self) -> &[SamplePair] {
        &self.samples
    }

    pub fn histograms(&self) -> &[cortexpb::Histogram] {
        &self.histograms
    }

    pub fn iterator(&self) -> Box<dyn SeriesIterator> {
        Box::new(ConcreteSeriesIterator::new(self.clone()))
    }
}

impl Series for ConcreteSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn labels_byte_size(&self) -> u64 {
        self.labels.byte_size()
    }

    fn labels_ref(&self) -> Option<&Labels> {
        Some(&self.labels)
    }

    fn iterator(&self) -> Box<dyn SeriesIterator> {
        ConcreteSeries::iterator(self)
    }
}

pub fn new_concrete_series(
    labels: Labels,
    samples: Vec<SamplePair>,
    histograms: Vec<cortexpb::Histogram>,
) -> ConcreteSeries {
    ConcreteSeries::new(labels, samples, histograms)
}

fn histogram_value_type(histogram: &cortexpb::Histogram) -> ValueType {
    if histogram.is_float_histogram() {
        ValueType::FloatHistogram
    } else {
        ValueType::Histogram
    }
}

/// Iterator over a `ConcreteSeries`, merging float and histogram samples in
/// timestamp order exactly like the Go implementation.
pub struct ConcreteSeriesIterator {
    cur_float: isize,
    cur_histo: isize,
    at_histo: bool,
    series: ConcreteSeries,
}

impl ConcreteSeriesIterator {
    pub fn new(series: ConcreteSeries) -> Self {
        Self {
            cur_float: -1,
            cur_histo: -1,
            at_histo: false,
            series,
        }
    }

    fn at_type(&self) -> (i64, ValueType) {
        if self.at_histo {
            if self.cur_histo < 0 || self.cur_histo as usize >= self.series.histograms.len() {
                return (0, ValueType::None);
            }
            let histogram = &self.series.histograms[self.cur_histo as usize];
            return (histogram.timestamp, histogram_value_type(histogram));
        }
        if self.cur_float < 0 || self.cur_float as usize >= self.series.samples.len() {
            return (0, ValueType::None);
        }
        (
            self.series.samples[self.cur_float as usize].timestamp,
            ValueType::Float,
        )
    }

    fn at_type_histo(&self) -> ValueType {
        if self.cur_histo < 0 || self.cur_histo as usize >= self.series.histograms.len() {
            return ValueType::None;
        }
        histogram_value_type(&self.series.histograms[self.cur_histo as usize])
    }

    fn histogram_at(&self) -> &cortexpb::Histogram {
        &self.series.histograms[self.cur_histo as usize]
    }
}

impl SeriesIterator for ConcreteSeriesIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        let samples_left = self.cur_float + 1 < self.series.samples.len() as isize;
        let histos_left = self.cur_histo + 1 < self.series.histograms.len() as isize;

        if !samples_left && !histos_left {
            self.cur_float = self.series.samples.len() as isize;
            self.cur_histo = self.series.histograms.len() as isize;
            return ValueType::None;
        }
        if !samples_left {
            self.cur_histo += 1;
            self.at_histo = true;
            return self.at_type_histo();
        }
        if !histos_left {
            self.cur_float += 1;
            self.at_histo = false;
            return ValueType::Float;
        }
        let next_float = self.series.samples[(self.cur_float + 1) as usize].timestamp;
        let next_histo = self.series.histograms[(self.cur_histo + 1) as usize].timestamp;
        if next_float < next_histo {
            self.cur_float += 1;
            self.at_histo = false;
            return ValueType::Float;
        }
        self.cur_histo += 1;
        self.at_histo = true;
        self.at_type_histo()
    }

    fn seek(&mut self, t: i64) -> ValueType {
        let (old_time, old_type) = self.at_type();
        if old_time >= t {
            return old_type;
        }

        // Go sort.Search semantics: first index with timestamp >= t.
        self.cur_float = self
            .series
            .samples
            .partition_point(|sample| sample.timestamp < t) as isize;
        self.cur_histo = self
            .series
            .histograms
            .partition_point(|histogram| histogram.timestamp < t) as isize;

        let float_done = self.cur_float as usize >= self.series.samples.len();
        let histo_done = self.cur_histo as usize >= self.series.histograms.len();
        if float_done && histo_done {
            return ValueType::None;
        }
        if float_done {
            self.at_histo = true;
            return self.at_type_histo();
        }
        if histo_done {
            self.at_histo = false;
            return ValueType::Float;
        }
        if self.series.samples[self.cur_float as usize].timestamp
            < self.series.histograms[self.cur_histo as usize].timestamp
        {
            self.cur_histo -= 1;
            self.at_histo = false;
            ValueType::Float
        } else {
            self.cur_float -= 1;
            self.at_histo = true;
            self.at_type_histo()
        }
    }

    fn at(&self) -> (i64, f64) {
        assert!(
            !self.at_histo,
            "concreteSeriesIterator: Calling At() when cursor is at histogram"
        );
        let sample = self.series.samples[self.cur_float as usize];
        (sample.timestamp, sample.value)
    }

    fn at_histogram(&self) -> (i64, PromHistogram) {
        assert!(
            self.at_histo,
            "concreteSeriesIterator: Calling AtHistogram() when cursor is not at histogram"
        );
        let histogram = self.histogram_at();
        (
            histogram.timestamp,
            from_histogram_proto_to_histogram(histogram),
        )
    }

    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        assert!(
            self.at_histo,
            "concreteSeriesIterator: Calling AtFloatHistogram() when cursor is not at histogram"
        );
        let histogram = self.histogram_at();
        if histogram.is_float_histogram() {
            (
                histogram.timestamp,
                from_float_histogram_proto_to_float_histogram(histogram),
            )
        } else {
            (
                histogram.timestamp,
                from_histogram_proto_to_float_histogram(histogram),
            )
        }
    }

    fn at_t(&self) -> i64 {
        if self.at_histo {
            self.series.histograms[self.cur_histo as usize].timestamp
        } else {
            self.series.samples[self.cur_float as usize].timestamp
        }
    }

    fn err(&self) -> Option<StorageError> {
        None
    }
}

pub fn new_concrete_series_iterator(series: ConcreteSeries) -> Box<dyn SeriesIterator> {
    Box::new(ConcreteSeriesIterator::new(series))
}

/// Iterator that immediately returns an error.
pub struct ErrSeriesIterator {
    err: StorageError,
}

impl ErrSeriesIterator {
    pub fn new(err: impl Into<StorageError>) -> Self {
        Self { err: err.into() }
    }
}

impl SeriesIterator for ErrSeriesIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        ValueType::None
    }

    fn seek(&mut self, _timestamp: i64) -> ValueType {
        ValueType::None
    }

    fn at(&self) -> (i64, f64) {
        (0, 0.0)
    }

    fn at_histogram(&self) -> (i64, PromHistogram) {
        (0, PromHistogram::default())
    }

    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        (0, PromFloatHistogram::default())
    }

    fn at_t(&self) -> i64 {
        0
    }

    fn err(&self) -> Option<StorageError> {
        Some(self.err.clone())
    }
}

pub fn new_err_iterator(err: impl Into<StorageError>) -> Box<dyn SeriesIterator> {
    Box::new(ErrSeriesIterator::new(err))
}

/// A Prometheus `model.Matrix` equivalent used by `matrix_to_series_set`.
#[derive(Clone, Debug, Default)]
pub struct Matrix {
    pub metric: BTreeMap<String, String>,
    pub values: Vec<SamplePair>,
}

pub type MatrixSample = SamplePair;

/// Converts a metric map to sorted labels, matching the upstream scratch-builder path.
pub fn metric_to_labels(metric: &BTreeMap<String, String>) -> Labels {
    let mut builder = ScratchBuilder::new(metric.len());
    for (name, value) in metric {
        builder.add(name, value);
    }
    builder.sort();
    builder.labels()
}

/// Builds a series set from matrix samples, sorting metric labels.
pub fn matrix_to_series_set(matrix: &[Matrix]) -> Box<dyn SeriesSet> {
    let series = matrix
        .iter()
        .map(|sample| {
            Arc::new(ConcreteSeries::new(
                metric_to_labels(&sample.metric),
                sample.values.clone(),
                Vec::new(),
            )) as Arc<dyn Series>
        })
        .collect();
    new_concrete_series_set_from_unsorted_series(series)
}

/// Builds a series set containing only labels.
pub fn labels_to_series_set(labels: &[Labels]) -> Box<dyn SeriesSet> {
    let series = labels
        .iter()
        .cloned()
        .map(|labels| {
            Arc::new(ConcreteSeries::new(labels, Vec::new(), Vec::new())) as Arc<dyn Series>
        })
        .collect();
    new_concrete_series_set_from_unsorted_series(series)
}

pub fn concrete_series_labels_to_series_set(labels: &[Labels]) -> Box<dyn SeriesSet> {
    labels_to_series_set(labels)
}

/// Wraps a series set and merges warnings into its own warnings.
pub struct SeriesSetWithWarnings {
    wrapped: Box<dyn SeriesSet>,
    warnings: Annotations,
}

impl SeriesSetWithWarnings {
    pub fn new(wrapped: Box<dyn SeriesSet>, warnings: Annotations) -> Self {
        Self { wrapped, warnings }
    }
}

impl SeriesSet for SeriesSetWithWarnings {
    fn next(&mut self) -> bool {
        self.wrapped.next()
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.wrapped.at()
    }

    fn err(&self) -> Option<StorageError> {
        self.wrapped.err()
    }

    fn warnings(&self) -> Annotations {
        let mut warnings = self.warnings.clone();
        warnings.merge(&self.wrapped.warnings());
        warnings
    }
}

pub fn new_series_set_with_warnings(
    wrapped: Box<dyn SeriesSet>,
    warnings: Annotations,
) -> Box<dyn SeriesSet> {
    Box::new(SeriesSetWithWarnings::new(wrapped, warnings))
}

/// Re-export so callers can construct labels through the series module.
pub fn labels_from_strings(pairs: &[&str]) -> Labels {
    Labels::from_strings(pairs)
}

/// Helper for tests and other callers that need concrete series.
pub fn arc_series(series: ConcreteSeries) -> Arc<dyn Series> {
    Arc::new(series)
}

/// Helper that checks whether the series set labels are ordered.
pub fn concrete_series_are_sorted(series: &[Arc<dyn Series>]) -> bool {
    series
        .windows(2)
        .all(|pair| compare_labels(&pair[0].labels(), &pair[1].labels()) != Ordering::Greater)
}

/// Utility to build a label pair.
pub fn label(name: impl Into<String>, value: impl Into<String>) -> Label {
    Label::new(name, value)
}
