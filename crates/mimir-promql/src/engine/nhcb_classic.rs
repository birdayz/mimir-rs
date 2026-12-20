//! Converts native histograms with custom buckets (NHCB) into classic
//! histogram series (`_bucket`, `_count`, `_sum`) for query evaluation.

use mimir_tsdb::chunkenc::histogram_model::{convert_nhcb_to_classic, ClassicSeriesCache, NhcbRef};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use super::storage::{
    ChainedSeriesSet, Querier, Queryable, Sample, SampleValueKind, SelectHints, Series, SeriesSet,
    StorageSeries, VecSeriesSet,
};

const BUCKET_LABEL: &str = "le";
const CLASSIC_BUCKET_SUFFIX: &str = "_bucket";
const CLASSIC_COUNT_SUFFIX: &str = "_count";
const CLASSIC_SUM_SUFFIX: &str = "_sum";

fn classic_histogram_suffix(name: &str) -> &'static str {
    if name.ends_with(CLASSIC_BUCKET_SUFFIX) {
        CLASSIC_BUCKET_SUFFIX
    } else if name.ends_with(CLASSIC_COUNT_SUFFIX) {
        CLASSIC_COUNT_SUFFIX
    } else if name.ends_with(CLASSIC_SUM_SUFFIX) {
        CLASSIC_SUM_SUFFIX
    } else {
        ""
    }
}

fn extract_classic_histogram_suffix(
    matchers: &[LabelMatcher],
) -> (String, &'static str, Vec<LabelMatcher>) {
    let mut name_matcher = None;
    for matcher in matchers {
        if matcher.name != METRIC_NAME {
            continue;
        }
        if name_matcher.is_some() || matcher.match_type != MatchType::Equal {
            return (String::new(), "", matchers.to_vec());
        }
        name_matcher = Some(matcher);
    }
    let Some(name_matcher) = name_matcher else {
        return (String::new(), "", matchers.to_vec());
    };
    let suffix = classic_histogram_suffix(&name_matcher.value);
    if suffix.is_empty() || suffix == name_matcher.value {
        return (String::new(), "", matchers.to_vec());
    }
    let base = name_matcher.value[..name_matcher.value.len() - suffix.len()].to_string();
    let rest = matchers
        .iter()
        .filter(|matcher| matcher.name != METRIC_NAME)
        .cloned()
        .collect();
    (base, suffix, rest)
}

fn matches_le(labels: &Labels, matchers: &[LabelMatcher]) -> bool {
    if matchers.is_empty() {
        return true;
    }
    let le = labels.get(BUCKET_LABEL);
    matchers.iter().all(|matcher| matcher.matches(le))
}

pub struct NativeHistogramsAsClassicQueryable {
    inner: std::sync::Arc<dyn Queryable>,
}

impl NativeHistogramsAsClassicQueryable {
    pub fn new(inner: std::sync::Arc<dyn Queryable>) -> Self {
        Self { inner }
    }
}

impl Queryable for NativeHistogramsAsClassicQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(NativeHistogramsAsClassicQuerier {
            inner: self.inner.querier(mint, maxt)?,
        }))
    }

    fn querier_typed(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn Querier>, super::storage::QuerierTypedError> {
        Ok(Box::new(NativeHistogramsAsClassicQuerier {
            inner: self.inner.querier_typed(mint, maxt)?,
        }))
    }
}

struct NativeHistogramsAsClassicQuerier {
    inner: Box<dyn Querier>,
}

impl NativeHistogramsAsClassicQuerier {
    fn select_inner(
        &self,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        match hints {
            Some(hints) => self.inner.select_with_hints(sort_series, hints, matchers),
            None => self.inner.select(sort_series, matchers),
        }
    }

    fn convert_select(
        &self,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let (base_name, suffix, base_matchers) = extract_classic_histogram_suffix(matchers);
        if suffix.is_empty() {
            return self.select_inner(sort_series, hints, matchers);
        }
        let metric_name_matcher =
            match LabelMatcher::new(MatchType::Equal, METRIC_NAME, base_name.as_str()) {
                Ok(matcher) => matcher,
                Err(err) => {
                    return Box::new(VecSeriesSet::new(Vec::new()).with_error(err.to_string()));
                }
            };

        let classic_set = self.select_inner(sort_series, hints, matchers);
        if classic_set.err().is_some() {
            return classic_set;
        }

        let mut le_matchers = Vec::new();
        let mut matchers_without_le = Vec::with_capacity(base_matchers.len() + 2);
        for matcher in &base_matchers {
            if matcher.name == BUCKET_LABEL {
                le_matchers.push(matcher.clone());
            } else {
                matchers_without_le.push(matcher.clone());
            }
        }
        if suffix != CLASSIC_BUCKET_SUFFIX {
            if !matches_le(&Labels::empty(), &le_matchers) {
                return classic_set;
            }
            le_matchers = Vec::new();
        }
        let empty_le_matcher = match LabelMatcher::new(MatchType::Equal, BUCKET_LABEL, "") {
            Ok(matcher) => matcher,
            Err(err) => {
                return Box::new(VecSeriesSet::new(Vec::new()).with_error(err.to_string()));
            }
        };
        matchers_without_le.push(metric_name_matcher);
        matchers_without_le.push(empty_le_matcher);

        let nhcb_set = self.select_inner(sort_series, hints, &matchers_without_le);
        if nhcb_set.err().is_some() {
            return nhcb_set;
        }
        Box::new(ChainedSeriesSet::new(vec![
            classic_set,
            Box::new(NhcbToClassicSeriesSet {
                nhcb_set,
                le_matchers,
                suffix,
                series: Vec::new(),
                idx: 0,
                err: None,
                err_source: None,
            }),
        ]))
    }
}

impl Querier for NativeHistogramsAsClassicQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.convert_select(sort_series, None, matchers)
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.convert_select(sort_series, Some(hints), matchers)
    }

    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_values(name, matchers)
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        self.inner.label_names(matchers)
    }

    fn close(&self) {
        self.inner.close();
    }
}

type ConvertSeriesError = (
    String,
    Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
);

struct NhcbToClassicSeriesSet {
    nhcb_set: Box<dyn SeriesSet>,
    le_matchers: Vec<LabelMatcher>,
    suffix: &'static str,
    series: Vec<std::sync::Arc<dyn Series>>,
    idx: usize,
    err: Option<String>,
    err_source: Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
}

impl NhcbToClassicSeriesSet {
    fn convert_series(
        nhcb_series: &dyn Series,
        le_matchers: &[LabelMatcher],
        suffix: &'static str,
    ) -> Result<Vec<std::sync::Arc<dyn Series>>, ConvertSeriesError> {
        let mut converted: Vec<(Labels, Vec<Sample>)> = Vec::new();
        let mut builder = LabelsBuilder::new(Labels::empty());
        let mut cache = ClassicSeriesCache::default();
        let mut iter = nhcb_series.iterator();
        let labels = nhcb_series.labels();
        let mut decoded = 0usize;
        loop {
            super::cancel_scope::check_every(decoded).map_err(|err| {
                let msg = err.to_string();
                (
                    msg,
                    Some(std::sync::Arc::new(err)
                        as std::sync::Arc<dyn std::error::Error + Send + Sync>),
                )
            })?;
            decoded += 1;
            let kind = iter.next();
            if kind == SampleValueKind::None {
                break;
            }
            let sample = iter.at();
            let nhcb = match kind {
                SampleValueKind::Histogram => sample.h.as_ref().map(NhcbRef::Histogram),
                SampleValueKind::FloatHistogram => sample.fh.as_ref().map(NhcbRef::FloatHistogram),
                _ => None,
            };
            let Some(nhcb) = nhcb else {
                continue;
            };
            let is_custom = match nhcb {
                NhcbRef::Histogram(h) => h.uses_custom_buckets(),
                NhcbRef::FloatHistogram(h) => h.uses_custom_buckets(),
            };
            if !is_custom {
                continue;
            }
            let t = sample.t;
            let st = sample.st;
            convert_nhcb_to_classic(
                Some(nhcb),
                labels,
                &mut builder,
                suffix,
                Some(&mut cache),
                |series_labels, value| {
                    let idx = converted
                        .iter()
                        .position(|(existing, _)| existing == &series_labels);
                    let idx = match idx {
                        Some(idx) => idx,
                        None => {
                            converted.push((series_labels, Vec::new()));
                            converted.len() - 1
                        }
                    };
                    converted[idx].1.push(Sample {
                        t,
                        st,
                        f: value,
                        h: None,
                        fh: None,
                    });
                    Ok(())
                },
            )
            .map_err(|err| (err, None))?;
        }
        if let Some(err) = iter.err() {
            return Err((err, iter.err_source()));
        }
        let mut series = Vec::new();
        for (series_labels, samples) in converted {
            if samples.is_empty() || !matches_le(&series_labels, le_matchers) {
                continue;
            }
            series.push(
                std::sync::Arc::new(StorageSeries::new(series_labels, samples))
                    as std::sync::Arc<dyn Series>,
            );
        }
        Ok(series)
    }
}

impl SeriesSet for NhcbToClassicSeriesSet {
    fn next(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if self.idx < self.series.len() {
            self.idx += 1;
            return true;
        }
        while self.nhcb_set.next() {
            let nhcb_series = self.nhcb_set.at();
            let converted = Self::convert_series(nhcb_series, &self.le_matchers, self.suffix);
            match converted {
                Ok(series) => self.series = series,
                Err((err, err_source)) => {
                    self.err = Some(err);
                    self.err_source = err_source;
                    return false;
                }
            }
            if !self.series.is_empty() {
                self.idx = 1;
                return true;
            }
        }
        self.err = self.nhcb_set.err();
        self.err_source = self.nhcb_set.err_source();
        false
    }

    fn at(&self) -> &dyn Series {
        self.series[self.idx - 1].as_ref()
    }

    fn at_arc(&self) -> Option<std::sync::Arc<dyn Series>> {
        self.series.get(self.idx.wrapping_sub(1)).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone().or_else(|| self.nhcb_set.err())
    }

    fn err_source(&self) -> Option<std::sync::Arc<dyn std::error::Error + Send + Sync>> {
        self.err_source
            .clone()
            .or_else(|| self.nhcb_set.err_source())
    }

    fn warnings(&self) -> Vec<String> {
        self.nhcb_set.warnings()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mimir_common::errors::{go_find, promql, PlainError};
    use mimir_tsdb::labels::{Labels, METRIC_NAME};
    use mimir_tsdb::matcher::{LabelMatcher, MatchType};

    use super::*;
    use crate::engine::storage::{
        ChunkIterator, Querier, Queryable, Series, SeriesSet, VecSeriesSet,
    };

    struct ErrIterSeries {
        labels: Labels,
        msg: String,
        src: Arc<dyn std::error::Error + Send + Sync>,
    }

    struct ErrIter {
        msg: String,
        src: Arc<dyn std::error::Error + Send + Sync>,
    }

    impl ChunkIterator for ErrIter {
        fn next(&mut self) -> SampleValueKind {
            SampleValueKind::None
        }

        fn seek(&mut self, _t: i64) -> SampleValueKind {
            SampleValueKind::None
        }

        fn at(&self) -> Sample {
            unreachable!()
        }

        fn err(&self) -> Option<String> {
            Some(self.msg.clone())
        }

        fn err_source(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
            Some(Arc::clone(&self.src))
        }
    }

    impl Series for ErrIterSeries {
        fn labels(&self) -> &Labels {
            &self.labels
        }

        fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
            Box::new(ErrIter {
                msg: self.msg.clone(),
                src: Arc::clone(&self.src),
            })
        }
    }

    struct NhcbIterErrQueryable;
    struct NhcbIterErrQuerier;

    impl Queryable for NhcbIterErrQueryable {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(NhcbIterErrQuerier))
        }
    }

    impl Querier for NhcbIterErrQuerier {
        fn select(&self, _sort: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
            let is_base = matchers
                .iter()
                .any(|m| m.name == METRIC_NAME && m.value == "req_dur");
            if !is_base {
                return Box::new(VecSeriesSet::new(Vec::new()));
            }
            let src: Arc<dyn std::error::Error + Send + Sync> =
                Arc::new(promql::ErrStorage::new(PlainError::new("nhcb iter failed")));
            let s: Box<dyn Series> = Box::new(ErrIterSeries {
                labels: Labels::from_pairs([(METRIC_NAME, "req_dur"), ("le", "")]),
                msg: src.to_string(),
                src,
            });
            Box::new(VecSeriesSet::new(vec![s]))
        }
    }

    #[test]
    fn nhcb_to_classic_preserves_iterator_err_source() {
        let q = NativeHistogramsAsClassicQueryable::new(Arc::new(NhcbIterErrQueryable));
        let querier = q.querier(0, 1000).unwrap();
        let matcher = LabelMatcher::new(MatchType::Equal, METRIC_NAME, "req_dur_bucket").unwrap();
        let mut set = querier.select(false, &[matcher]);
        assert!(!set.next());
        assert!(set.err().is_some());
        let src = set
            .err_source()
            .expect("NhcbToClassicSeriesSet must preserve iterator err_source");
        assert!(go_find::<promql::ErrStorage>(src.as_ref()).is_some());
    }
}
