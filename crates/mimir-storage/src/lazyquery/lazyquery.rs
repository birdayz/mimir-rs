//! Lazily initialized querier and queryable wrappers.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/lazyquery/lazyquery.go

use std::collections::BTreeMap;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use mimir_proto::compat::{PromFloatHistogram, PromHistogram, PromLabel, PromLabels};
use mimir_proto::cortexpb::MetricMetadata;
pub use mimir_tsdb::labels::Labels;
pub use mimir_tsdb::matcher::LabelMatcher;

pub use super::super::series::annotations::Annotations;
pub use super::super::series::series_set::{
    ConcreteSeries, SamplePair, Series, SeriesIterator, SeriesSet,
};
pub use super::super::series::StorageError;

/// Context handle passed to the queryable/querier APIs.
#[derive(Clone, Debug, Default)]
pub struct Context {
    pub tenant_id: Option<String>,
    pub propagation: mimir_common::propagation::Context,
}

impl Context {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn background() -> Self {
        Self::default()
    }
}

/// Prometheus `storage.SelectHints`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SelectHints {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub range: i64,
    pub func: String,
    pub grouping: Vec<String>,
    pub by: bool,
    pub limit: usize,
    pub shard_count: u64,
    pub shard_index: u64,
    pub disable_trimming: bool,
    pub projection_labels: Vec<String>,
    pub projection_include: bool,
}

/// Prometheus `storage.LabelHints`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelHints {
    pub limit: usize,
    pub limit_smallest: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchFuzzAlg {
    #[default]
    Subsequence,
    JaroWinkler,
    SubstringLeft,
    Substring,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchOrdering {
    #[default]
    ValueAsc,
    ValueDesc,
    ScoreDesc,
}

/// Prometheus `storage.SearchHints` combined with `streaminglabelvalues.Params`
/// fields used by Mimir's search APIs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchHints {
    pub terms: Vec<String>,
    pub case_sensitive: bool,
    pub fuzz_alg: SearchFuzzAlg,
    pub fuzz_threshold: i32,
    pub order_by: SearchOrdering,
    pub limit: usize,
}

/// `streaminglabelvalues.Params` equivalent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchParams {
    pub terms: Vec<String>,
    pub case_sensitive: bool,
    pub fuzz_alg: SearchFuzzAlg,
    pub fuzz_threshold: i32,
}

/// Prometheus `storage.SearchResult`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchResult {
    pub value: String,
    pub score: f64,
    pub metadata: Option<MetricMetadata>,
}

/// Prometheus `storage.SearchResultSet`.
pub trait SearchResultSet: Send + Sync {
    fn next(&self) -> bool;
    fn at(&self) -> SearchResult;
    fn warnings(&self) -> Annotations;
    fn err(&self) -> Option<StorageError>;
    fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Closes the child from another thread while the producer may be blocked
    /// in the next method. Mirrors Go where Close is safe to call concurrently.
    fn close_shared(&self) -> Result<(), StorageError> {
        self.close()
    }
}

/// A vector-backed `SearchResultSet`.
pub struct VecSearchResultSet {
    results: Vec<SearchResult>,
    index: std::sync::Mutex<usize>,
    warnings: Annotations,
    err: Option<StorageError>,
}

impl VecSearchResultSet {
    pub fn new(
        results: Vec<SearchResult>,
        warnings: Annotations,
        err: Option<StorageError>,
    ) -> Self {
        Self {
            results,
            index: std::sync::Mutex::new(0),
            warnings,
            err,
        }
    }

    pub fn from_slice(results: Vec<SearchResult>, warnings: Annotations) -> Self {
        Self::new(results, warnings, None)
    }
}

impl SearchResultSet for VecSearchResultSet {
    fn next(&self) -> bool {
        let mut index = self.index.lock().unwrap_or_else(|e| e.into_inner());
        if *index >= self.results.len() {
            return false;
        }
        *index += 1;
        true
    }

    fn at(&self) -> SearchResult {
        let index = *self.index.lock().unwrap_or_else(|e| e.into_inner());
        if index == 0 || index > self.results.len() {
            return SearchResult::default();
        }
        self.results[index - 1].clone()
    }

    fn warnings(&self) -> Annotations {
        self.warnings.clone()
    }

    fn err(&self) -> Option<StorageError> {
        self.err.clone()
    }
}

struct ErrSearchResultSet {
    err: StorageError,
    warnings: Annotations,
}

impl SearchResultSet for ErrSearchResultSet {
    fn next(&self) -> bool {
        false
    }

    fn at(&self) -> SearchResult {
        SearchResult::default()
    }

    fn warnings(&self) -> Annotations {
        self.warnings.clone()
    }

    fn err(&self) -> Option<StorageError> {
        Some(self.err.clone())
    }
}

pub fn new_search_result_set_from_slice(
    results: Vec<SearchResult>,
    warnings: Annotations,
) -> Box<dyn SearchResultSet> {
    Box::new(VecSearchResultSet::from_slice(results, warnings))
}

pub fn new_err_search_result_set(err: impl Into<StorageError>) -> Box<dyn SearchResultSet> {
    Box::new(ErrSearchResultSet {
        err: err.into(),
        warnings: Annotations::new(),
    })
}

pub fn new_empty_search_result_set() -> Box<dyn SearchResultSet> {
    Box::new(VecSearchResultSet::from_slice(
        Vec::new(),
        Annotations::new(),
    ))
}

/// Prometheus `storage.Querier`.
pub trait Querier: Send + Sync {
    /// Advertise search support through a type-erased querier.
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        None
    }

    /// Advertise metric metadata support through a type-erased querier.
    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        None
    }

    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet>;

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError>;

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError>;

    fn close(&self) -> Result<(), StorageError>;
}

/// Prometheus `storage.Queryable`.
pub trait Queryable: Send + Sync {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, StorageError>;
}

/// Search extension implemented by Mimir queriers.
pub trait SearchQuerier: Querier {
    fn search_label_names(
        &self,
        ctx: &Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet>;

    fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet>;
}

/// `querierapi.MetricMetadataFetcher` equivalent.
pub trait MetricMetadataFetcher: Send + Sync {
    fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String>;
}

/// Prometheus `storage.Queryable` wrapper that creates lazy queriers.
pub struct LazyQueryable {
    q: Arc<dyn Queryable>,
}

impl LazyQueryable {
    pub fn new(q: Arc<dyn Queryable>) -> Self {
        Self { q }
    }

    pub fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        <Self as Queryable>::querier(self, mint, maxt)
    }
}

impl Queryable for LazyQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        let querier = self.q.querier(mint, maxt)?;
        Ok(Box::new(LazyQuerier::from_plain_trait_object(querier)))
    }
}

pub fn new_lazy_queryable(q: Arc<dyn Queryable>) -> LazyQueryable {
    LazyQueryable::new(q)
}

/// Adapter around a `storage.Querier` whose `Select` runs in the background.
pub struct LazyQuerier {
    next: Arc<dyn Querier>,
    // Explicit constructors also support backends predating the capability accessors.
    search: Option<Arc<dyn SearchQuerier>>,
    metadata: Option<Arc<dyn MetricMetadataFetcher>>,
}

impl LazyQuerier {
    pub fn from_querier<T>(next: T) -> Self
    where
        T: Querier + SearchQuerier + MetricMetadataFetcher + 'static,
    {
        let next = Arc::new(next);
        Self {
            search: Some(next.clone()),
            metadata: Some(next.clone()),
            next,
        }
    }

    pub fn from_search_querier<T>(next: T) -> Self
    where
        T: SearchQuerier + 'static,
    {
        let next = Arc::new(next);
        Self {
            search: Some(next.clone()),
            metadata: None,
            next,
        }
    }

    pub fn from_metadata_querier<T>(next: T) -> Self
    where
        T: Querier + MetricMetadataFetcher + 'static,
    {
        let next = Arc::new(next);
        Self {
            search: None,
            metadata: Some(next.clone()),
            next,
        }
    }

    pub fn from_plain_querier<T>(next: T) -> Self
    where
        T: Querier + 'static,
    {
        Self::from_arc_plain_querier(Arc::new(next))
    }

    pub fn from_plain_trait_object(next: Box<dyn Querier>) -> Self {
        Self {
            next: Arc::from(next),
            search: None,
            metadata: None,
        }
    }

    pub fn from_arc_plain_querier<T>(next: Arc<T>) -> Self
    where
        T: Querier + 'static,
    {
        Self {
            next,
            search: None,
            metadata: None,
        }
    }

    pub fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        self.next.label_values(ctx, name, hints, matchers)
    }

    pub fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        self.next.label_names(ctx, hints, matchers)
    }

    pub fn search_label_names(
        &self,
        ctx: &Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self.as_search_querier() {
            Some(q) => q.search_label_names(ctx, params, hints, matchers),
            None => new_err_search_result_set("wrapped querier does not implement search"),
        }
    }

    pub fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self.as_search_querier() {
            Some(q) => q.search_label_values(ctx, name, params, hints, matchers),
            None => new_err_search_result_set("wrapped querier does not implement search"),
        }
    }

    pub fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        self.as_metadata_fetcher()
            .ok_or_else(|| "wrapped querier does not support metric metadata fetch".to_string())?
            .fetch_metric_metadata(ctx, names, matcher_sets)
    }

    pub fn close(&self) -> Result<(), StorageError> {
        self.next.close()
    }
}

impl Querier for LazyQuerier {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        self.search
            .as_deref()
            .or_else(|| self.next.as_search_querier())
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        self.metadata
            .as_deref()
            .or_else(|| self.next.as_metadata_fetcher())
    }

    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(self.select_lazy(ctx.clone(), sort_series, hints.cloned(), matchers.to_vec()))
    }

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        self.label_values(ctx, name, hints, matchers)
    }

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        self.label_names(ctx, hints, matchers)
    }

    fn close(&self) -> Result<(), StorageError> {
        self.close()
    }
}

pub fn new_lazy_querier<T>(next: T) -> LazyQuerier
where
    T: Querier + 'static,
{
    LazyQuerier::from_plain_querier(next)
}

pub fn new_lazy_querier_with_search<T>(next: T) -> LazyQuerier
where
    T: SearchQuerier + 'static,
{
    LazyQuerier::from_search_querier(next)
}

pub fn new_lazy_querier_with_metadata<T>(next: T) -> LazyQuerier
where
    T: Querier + MetricMetadataFetcher + 'static,
{
    LazyQuerier::from_metadata_querier(next)
}

pub fn new_lazy_querier_full<T>(next: T) -> LazyQuerier
where
    T: Querier + SearchQuerier + MetricMetadataFetcher + 'static,
{
    LazyQuerier::from_querier(next)
}

/// Copies the Go `SelectHints`, deep-copying reference fields.
pub fn copy_params(params: Option<&SelectHints>) -> Option<SelectHints> {
    params.map(|params| SelectHints {
        grouping: params.grouping.clone(),
        projection_labels: params.projection_labels.clone(),
        ..params.clone()
    })
}

/// A `storage.SeriesSet` that waits for the background `Select` on first access.
pub struct LazySeriesSet {
    next: Mutex<Option<Box<dyn SeriesSet>>>,
    rx: Mutex<mpsc::Receiver<Box<dyn SeriesSet>>>,
}

impl LazySeriesSet {
    fn resolve(&self) {
        let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
        if next.is_none() {
            let rx = self.rx.lock().unwrap_or_else(|e| e.into_inner());
            *next = rx.recv().ok();
        }
    }

    pub fn next(&self) -> bool {
        self.resolve();
        self.next
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_mut()
            .is_some_and(|set| set.next())
    }

    pub fn at(&self) -> Option<Arc<dyn Series>> {
        self.resolve();
        self.next
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_mut()
            .and_then(|set| set.at())
    }

    pub fn err(&self) -> Option<StorageError> {
        self.resolve();
        self.next
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .and_then(|set| set.err())
    }

    pub fn warnings(&self) -> Annotations {
        self.resolve();
        self.next
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|set| set.warnings())
            .unwrap_or_default()
    }
}

impl SeriesSet for LazySeriesSet {
    fn next(&mut self) -> bool {
        LazySeriesSet::next(self)
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        LazySeriesSet::at(self)
    }

    fn err(&self) -> Option<StorageError> {
        LazySeriesSet::err(self)
    }

    fn warnings(&self) -> Annotations {
        LazySeriesSet::warnings(self)
    }
}

impl LazyQuerier {
    fn select_lazy(
        &self,
        ctx: Context,
        select_sorted: bool,
        params: Option<SelectHints>,
        matchers: Vec<LabelMatcher>,
    ) -> LazySeriesSet {
        let (tx, rx) = mpsc::sync_channel(1);
        let next = Arc::clone(&self.next);
        thread::spawn(move || {
            let result = next.select(&ctx, select_sorted, params.as_ref(), &matchers);
            let _ = tx.send(result);
        });
        LazySeriesSet {
            next: Mutex::new(None),
            rx: Mutex::new(rx),
        }
    }
}

/// Builds a `SeriesSet` from concrete series.
pub fn concrete_series_set(series: Vec<ConcreteSeries>) -> Box<dyn SeriesSet> {
    let series = series
        .into_iter()
        .map(|series| Arc::new(series) as Arc<dyn Series>)
        .collect();
    super::super::series::series_set::new_concrete_series_set_from_unsorted_series(series)
}

/// Builds a `ConcreteSeries` from labels and float samples.
pub fn concrete_series(
    labels: PromLabels,
    samples: Vec<SamplePair>,
) -> (ConcreteSeries, Vec<PromLabel>) {
    let prom = labels.labels.clone();
    (
        ConcreteSeries::new(
            Labels::from_sorted_pairs(
                labels
                    .labels
                    .iter()
                    .map(|label| (label.name.as_str(), label.value.as_str())),
            ),
            samples,
            Vec::new(),
        ),
        prom,
    )
}

pub fn histogram_from_proto(histogram: &mimir_proto::cortexpb::Histogram) -> PromHistogram {
    mimir_proto::compat::from_histogram_proto_to_histogram(histogram)
}

pub fn float_histogram_from_proto(
    histogram: &mimir_proto::cortexpb::Histogram,
) -> PromFloatHistogram {
    mimir_proto::compat::from_float_histogram_proto_to_float_histogram(histogram)
}
