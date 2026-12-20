//! Ported from github.com/prometheus/prometheus/promql/engine.go (storage
//! traits) and promql/value.go (StorageSeries).
//!
//! Queryable/Querier/SeriesSet/Series/ChunkIterator bridge the classic PromQL
//! engine to mimir-tsdb Head/Block queriers and to mimir-storage's
//! Queryable implementation. Sample iterators expose float, integer histogram
//! and float histogram samples with start timestamps and StaleNaN filtering.

use std::fmt;
use std::sync::Arc;

use mimir_tsdb::chunkenc::{FloatHistogram, Histogram, STALE_NAN_BITS};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

pub const STALE_NAN: f64 = f64::from_bits(STALE_NAN_BITS);

#[inline]
pub fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleValueKind {
    None,
    Float,
    Histogram,
    FloatHistogram,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct StartTimestamps {
    pub floats: Vec<i64>,
    pub histograms: Vec<i64>,
}

impl StartTimestamps {
    pub fn reset(&mut self) {
        self.floats.clear();
        self.histograms.clear();
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Sample {
    pub t: i64,
    pub st: i64,
    pub f: f64,
    pub h: Option<Histogram>,
    pub fh: Option<FloatHistogram>,
}

impl Sample {
    pub fn kind(&self) -> SampleValueKind {
        if self.fh.is_some() {
            SampleValueKind::FloatHistogram
        } else if self.h.is_some() {
            SampleValueKind::Histogram
        } else {
            SampleValueKind::Float
        }
    }
}

/// Streaming sample iterator, equivalent to chunkenc.Iterator.
pub trait ChunkIterator {
    fn next(&mut self) -> SampleValueKind;
    fn seek(&mut self, t: i64) -> SampleValueKind;
    fn at(&self) -> Sample;
    fn at_t(&self) -> i64 {
        self.at().t
    }
    fn at_st(&self) -> i64 {
        self.at().st
    }
    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        let sample = self.at();
        sample
            .fh
            .or_else(|| sample.h.as_ref().map(|h| h.to_float()))
    }
    /// The sample immediately before the current one, if the iterator tracks it.
    fn peek_prev(&self) -> Option<Sample> {
        None
    }
    fn at_histogram(&self) -> Option<Histogram> {
        self.at().h.clone()
    }
    fn err(&self) -> Option<String> {
        None
    }
    fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
}

pub trait SeriesIterator: ChunkIterator {}
impl<T: ChunkIterator> SeriesIterator for T {}

/// A single series with labels and a fresh sample iterator.
pub trait Series: Send + Sync {
    fn labels(&self) -> &Labels;
    fn iterator(&self) -> Box<dyn ChunkIterator + '_>;
    fn drop_name(&self) -> bool {
        false
    }
}

pub trait SeriesSet: Send {
    fn next(&mut self) -> bool;
    fn at(&self) -> &dyn Series;
    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        None
    }
    fn next_arc(&mut self) -> Option<Arc<dyn Series>> {
        if self.next() {
            self.at_arc()
        } else {
            None
        }
    }
    fn err(&self) -> Option<String>;
    fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        None
    }
    fn warnings(&self) -> Vec<String> {
        Vec::new()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectHints {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub range: i64,
    pub func: String,
    pub grouping: Vec<String>,
    pub by: bool,
}

pub struct ChainedSeriesSet {
    sets: Vec<Box<dyn SeriesSet>>,
    current: usize,
    in_set: bool,
}

impl ChainedSeriesSet {
    pub fn new(sets: Vec<Box<dyn SeriesSet>>) -> Self {
        Self {
            sets,
            current: 0,
            in_set: false,
        }
    }
}

impl SeriesSet for ChainedSeriesSet {
    fn next(&mut self) -> bool {
        loop {
            let Some(set) = self.sets.get_mut(self.current) else {
                return false;
            };
            if set.next() {
                self.in_set = true;
                return true;
            }
            if self.current + 1 >= self.sets.len() {
                self.in_set = false;
                return false;
            }
            self.current += 1;
            self.in_set = false;
        }
    }

    fn at(&self) -> &dyn Series {
        self.sets[self.current].at()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.sets[self.current].at_arc()
    }

    fn err(&self) -> Option<String> {
        self.sets.iter().find_map(|set| set.err())
    }

    fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.sets.iter().find_map(|set| set.err_source())
    }

    fn warnings(&self) -> Vec<String> {
        self.sets.iter().flat_map(|set| set.warnings()).collect()
    }
}

pub trait Querier: Send {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet>;
    fn select_with_hints(
        &self,
        sort_series: bool,
        _hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.select(sort_series, matchers)
    }
    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        let _ = (name, matchers);
        Ok(Vec::new())
    }
    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        let _ = matchers;
        Ok(Vec::new())
    }
    fn close(&self) {}
}

pub type QuerierTypedError = (String, Option<Arc<dyn std::error::Error + Send + Sync>>);

pub trait Queryable: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String>;
    fn querier_typed(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, QuerierTypedError> {
        self.querier(mint, maxt).map_err(|err| (err, None))
    }
}

impl<T: Queryable + ?Sized> Queryable for Arc<T> {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        (**self).querier(mint, maxt)
    }

    fn querier_typed(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, QuerierTypedError> {
        (**self).querier_typed(mint, maxt)
    }
}

/// Iterator over already decoded samples. Both mimir-tsdb decoded samples and
/// Prometheus StorageSeries values convert into this canonical form.
pub struct VecSampleIterator {
    samples: Vec<Sample>,
    idx: isize,
    current: Option<Sample>,
    current_kind: SampleValueKind,
}

impl VecSampleIterator {
    pub fn new(samples: Vec<Sample>) -> Self {
        Self {
            samples,
            idx: -1,
            current: None,
            current_kind: SampleValueKind::None,
        }
    }

    fn load(&mut self, i: usize) -> SampleValueKind {
        self.current = Some(self.samples[i].clone());
        self.current_kind = self.samples[i].kind();
        self.current_kind
    }
}

impl ChunkIterator for VecSampleIterator {
    fn next(&mut self) -> SampleValueKind {
        let next = self.idx + 1;
        if next < 0 || next as usize >= self.samples.len() {
            self.idx = self.samples.len() as isize;
            self.current = None;
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        self.idx = next;
        self.load(next as usize)
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        let mut i = 0usize;
        while i < self.samples.len() && self.samples[i].t < t {
            i += 1;
        }
        if i >= self.samples.len() {
            self.idx = self.samples.len() as isize;
            self.current = None;
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        self.idx = i as isize;
        self.load(i)
    }

    fn at(&self) -> Sample {
        self.current.clone().unwrap_or(Sample {
            t: 0,
            st: 0,
            f: 0.0,
            h: None,
            fh: None,
        })
    }
}

/// Iterator wrapper that keeps the sample before the current one, matching
/// Prometheus' memoized series iterator. Seeks are amortized forward scans.
pub struct LookbackChunkIterator<'a> {
    inner: Box<dyn ChunkIterator + 'a>,
    current: Option<Sample>,
    current_kind: SampleValueKind,
    prev: Option<Sample>,
    started: bool,
}

impl<'a> LookbackChunkIterator<'a> {
    pub fn new(inner: Box<dyn ChunkIterator + 'a>) -> Self {
        Self {
            inner,
            current: None,
            current_kind: SampleValueKind::None,
            prev: None,
            started: false,
        }
    }

    pub fn prev(&self) -> Option<Sample> {
        self.prev.clone()
    }

    fn normalize_kind(kind: SampleValueKind) -> SampleValueKind {
        if kind == SampleValueKind::Histogram {
            SampleValueKind::FloatHistogram
        } else {
            kind
        }
    }

    fn sample_at_current(&mut self) -> Option<Sample> {
        if self.current_kind == SampleValueKind::None {
            return None;
        }
        let mut sample = self.inner.at();
        if matches!(
            self.current_kind,
            SampleValueKind::Histogram | SampleValueKind::FloatHistogram
        ) {
            sample.fh = self
                .inner
                .at_float_histogram()
                .or_else(|| sample.h.as_ref().map(|h| h.to_float()));
            sample.h = None;
        }
        Some(sample)
    }

    fn advance_to_next(&mut self) -> SampleValueKind {
        self.prev = self.current.take();
        let kind = Self::normalize_kind(self.inner.next());
        self.current_kind = kind;
        self.current = self.sample_at_current();
        kind
    }

    fn restart_and_seek(&mut self, t: i64) -> SampleValueKind {
        self.prev = None;
        self.current = None;
        self.current_kind = SampleValueKind::None;
        self.started = true;
        let mut kind = Self::normalize_kind(self.inner.seek(i64::MIN));
        if kind == SampleValueKind::None {
            return SampleValueKind::None;
        }
        self.current_kind = kind;
        self.current = self.sample_at_current();
        while self.current.as_ref().is_some_and(|s| s.t < t) {
            kind = self.advance_to_next();
            if kind == SampleValueKind::None {
                return SampleValueKind::None;
            }
        }
        self.current_kind = kind;
        kind
    }

    pub fn seek(&mut self, t: i64) -> SampleValueKind {
        if !self.started {
            return self.restart_and_seek(t);
        }
        match self.current.as_ref() {
            None => SampleValueKind::None,
            Some(sample) if sample.t == t => self.current_kind,
            Some(sample) if sample.t > t => self.restart_and_seek(t),
            Some(_) => {
                let mut kind = self.current_kind;
                while kind != SampleValueKind::None
                    && self.current.as_ref().is_some_and(|s| s.t < t)
                {
                    kind = self.advance_to_next();
                }
                kind
            }
        }
    }
}

impl ChunkIterator for LookbackChunkIterator<'_> {
    fn next(&mut self) -> SampleValueKind {
        if !self.started {
            self.started = true;
            self.prev = None;
            self.current_kind = Self::normalize_kind(self.inner.next());
            self.current = self.sample_at_current();
            return self.current_kind;
        }
        self.advance_to_next()
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        LookbackChunkIterator::seek(self, t)
    }

    fn at(&self) -> Sample {
        self.current.clone().unwrap_or_default()
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        self.current.as_ref().and_then(|sample| sample.fh.clone())
    }

    fn peek_prev(&self) -> Option<Sample> {
        self.prev.clone()
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

/// Forward-only iterator for range-vector scans. Each step continues where the
/// previous one stopped instead of seeking from the start of the series.
pub struct ForwardChunkIterator<'a> {
    inner: Box<dyn ChunkIterator + 'a>,
    current: Option<Sample>,
    current_kind: SampleValueKind,
    started: bool,
}

impl<'a> ForwardChunkIterator<'a> {
    pub fn new(inner: Box<dyn ChunkIterator + 'a>) -> Self {
        Self {
            inner,
            current: None,
            current_kind: SampleValueKind::None,
            started: false,
        }
    }

    fn normalize_kind(kind: SampleValueKind) -> SampleValueKind {
        if kind == SampleValueKind::Histogram {
            SampleValueKind::FloatHistogram
        } else {
            kind
        }
    }

    fn read_current(&mut self) -> SampleValueKind {
        if self.current_kind == SampleValueKind::None {
            self.current = None;
            return SampleValueKind::None;
        }
        let mut sample = self.inner.at();
        if matches!(
            self.current_kind,
            SampleValueKind::Histogram | SampleValueKind::FloatHistogram
        ) {
            sample.fh = self
                .inner
                .at_float_histogram()
                .or_else(|| sample.h.as_ref().map(|h| h.to_float()));
            sample.h = None;
        }
        self.current = Some(sample);
        self.current_kind
    }

    fn advance(&mut self) -> SampleValueKind {
        self.current_kind = Self::normalize_kind(self.inner.next());
        self.read_current()
    }

    pub fn seek_forward(&mut self, t: i64) -> SampleValueKind {
        if !self.started {
            self.started = true;
            self.advance();
        }
        while self.current.as_ref().is_some_and(|sample| sample.t < t) {
            self.advance();
        }
        self.current_kind
    }
}

impl ChunkIterator for ForwardChunkIterator<'_> {
    fn next(&mut self) -> SampleValueKind {
        if !self.started {
            self.started = true;
            return self.advance();
        }
        self.advance()
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        self.seek_forward(t)
    }

    fn at(&self) -> Sample {
        self.current.clone().unwrap_or_default()
    }

    fn at_float_histogram(&self) -> Option<FloatHistogram> {
        self.current.as_ref().and_then(|sample| sample.fh.clone())
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

#[derive(Clone)]
pub struct StorageSeries {
    metric: Labels,
    samples: Vec<Sample>,
    pub drop_name: bool,
}

impl StorageSeries {
    pub fn new(metric: Labels, samples: Vec<Sample>) -> Self {
        Self {
            metric,
            samples,
            drop_name: false,
        }
    }

    pub fn with_drop_name(mut self, drop_name: bool) -> Self {
        self.drop_name = drop_name;
        self
    }

    pub fn from_points(
        metric: Labels,
        floats: &[(i64, f64)],
        histograms: &[(i64, FloatHistogram)],
    ) -> Self {
        let mut samples = Vec::with_capacity(floats.len() + histograms.len());
        samples.extend(floats.iter().map(|&(t, f)| Sample {
            t,
            st: 0,
            f,
            h: None,
            fh: None,
        }));
        samples.extend(histograms.iter().map(|(t, h)| Sample {
            t: *t,
            st: 0,
            f: 0.0,
            h: None,
            fh: Some(h.clone()),
        }));
        samples.sort_by_key(|s| s.t);
        Self {
            metric,
            samples,
            drop_name: false,
        }
    }

    pub fn samples(&self) -> &[Sample] {
        &self.samples
    }
}

impl Series for StorageSeries {
    fn labels(&self) -> &Labels {
        &self.metric
    }

    fn drop_name(&self) -> bool {
        self.drop_name
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(VecSampleIterator::new(self.samples.clone()))
    }
}

pub struct VecSeriesSet {
    series: Vec<Arc<dyn Series>>,
    idx: isize,
    warnings: Vec<String>,
    err: Option<String>,
}

impl VecSeriesSet {
    pub fn new(series: Vec<Box<dyn Series>>) -> Self {
        Self {
            series: series.into_iter().map(Arc::from).collect(),
            idx: -1,
            warnings: Vec::new(),
            err: None,
        }
    }

    pub fn with_warnings(mut self, warnings: Vec<String>) -> Self {
        self.warnings = warnings;
        self
    }

    pub fn with_error(mut self, err: String) -> Self {
        self.err = Some(err);
        self
    }
}

impl SeriesSet for VecSeriesSet {
    fn next(&mut self) -> bool {
        let next = self.idx + 1;
        if next < 0 || next as usize >= self.series.len() {
            self.idx = self.series.len() as isize;
            return false;
        }
        self.idx = next;
        true
    }

    fn at(&self) -> &dyn Series {
        self.series[self.idx.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.series.get(self.idx.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

pub struct EmptySeriesSet;
impl SeriesSet for EmptySeriesSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&self) -> &dyn Series {
        panic!("EmptySeriesSet::at called")
    }
    fn err(&self) -> Option<String> {
        None
    }
}

/// Queryable built from a fixed set of in-memory series.
pub struct StaticSeries {
    series: Arc<Vec<Arc<dyn Series>>>,
}

impl StaticSeries {
    pub fn new(series: Vec<Box<dyn Series>>) -> Self {
        Self {
            series: Arc::new(series.into_iter().map(Arc::from).collect()),
        }
    }
}

impl Queryable for StaticSeries {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(StaticQuerier {
            series: self.series.clone(),
        }))
    }
}

struct StaticQuerier {
    series: Arc<Vec<Arc<dyn Series>>>,
}

impl Querier for StaticQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        let mut out: Vec<Box<dyn Series>> = Vec::new();
        for s in self.series.iter() {
            if labels_match(s.labels(), matchers) {
                out.push(Box::new(ArcSeries(s.clone())));
            }
        }
        if sort_series {
            out.sort_by(|a, b| a.labels().cmp(b.labels()));
        }
        Box::new(VecSeriesSet::new(out))
    }
}

struct ArcSeries(Arc<dyn Series>);
impl Series for ArcSeries {
    fn labels(&self) -> &Labels {
        self.0.labels()
    }
    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        self.0.iterator()
    }
    fn drop_name(&self) -> bool {
        self.0.drop_name()
    }
}

pub fn labels_match(labels: &Labels, matchers: &[LabelMatcher]) -> bool {
    matchers.iter().all(|m| m.matches(labels.get(&m.name)))
}

impl fmt::Display for SampleValueKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Float => "float",
            Self::Histogram => "histogram",
            Self::FloatHistogram => "float histogram",
        })
    }
}

/// Convert a mimir-tsdb decoded sample into the engine's sample representation.
pub fn from_tsdb_sample(sample: &mimir_tsdb::compact::DecodedSample) -> Sample {
    use mimir_tsdb::compact::SampleValue;
    match &sample.value {
        SampleValue::Float(f) => Sample {
            t: sample.t,
            st: sample.st,
            f: *f,
            h: None,
            fh: None,
        },
        SampleValue::Histogram(h) => Sample {
            t: sample.t,
            st: sample.st,
            f: 0.0,
            h: Some((**h).clone()),
            fh: None,
        },
        SampleValue::FloatHistogram(fh) => Sample {
            t: sample.t,
            st: sample.st,
            f: 0.0,
            h: None,
            fh: Some((**fh).clone()),
        },
    }
}

/// Adapter that exposes a mimir-tsdb Head/Block TsdbQuerier as a PromQL
/// queryable. The TSDB querier is created per query with the requested time
/// range, just like Prometheus's storage.Queryable contract.
pub struct TsdbQueryable {
    pub head: Option<Arc<mimir_tsdb::head::Head>>,
    pub blocks: Arc<Vec<Arc<mimir_tsdb::block::Block>>>,
}

impl TsdbQueryable {
    pub fn new(
        head: Option<Arc<mimir_tsdb::head::Head>>,
        blocks: Vec<Arc<mimir_tsdb::block::Block>>,
    ) -> Self {
        Self {
            head,
            blocks: Arc::new(blocks),
        }
    }
}

pub struct TsdbPromQuerier {
    head: Option<Arc<mimir_tsdb::head::Head>>,
    blocks: Arc<Vec<Arc<mimir_tsdb::block::Block>>>,
    mint: i64,
    maxt: i64,
}

impl Querier for TsdbPromQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        match mimir_tsdb::querier::TsdbQuerier::new(
            self.head.as_deref(),
            (*self.blocks).clone(),
            self.mint,
            self.maxt,
        )
        .select(sort_series, matchers)
        {
            Ok(series) => {
                let mut out: Vec<Box<dyn Series>> = Vec::with_capacity(series.len());
                for s in series {
                    let samples = s
                        .samples
                        .iter()
                        .map(from_tsdb_sample)
                        .filter(|s| !is_stale_nan(s.f))
                        .collect();
                    out.push(Box::new(StorageSeries::new(s.labels, samples)));
                }
                Box::new(VecSeriesSet::new(out))
            }
            Err(e) => Box::new(VecSeriesSet::new(Vec::new()).with_error(e.to_string())),
        }
    }

    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        mimir_tsdb::querier::TsdbQuerier::new(
            self.head.as_deref(),
            (*self.blocks).clone(),
            self.mint,
            self.maxt,
        )
        .label_values(name, None, matchers)
        .map_err(|e| e.to_string())
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        mimir_tsdb::querier::TsdbQuerier::new(
            self.head.as_deref(),
            (*self.blocks).clone(),
            self.mint,
            self.maxt,
        )
        .label_names(matchers)
        .map_err(|e| e.to_string())
    }
}

impl Queryable for TsdbQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(TsdbPromQuerier {
            head: self.head.clone(),
            blocks: self.blocks.clone(),
            mint,
            maxt,
        }))
    }
}
