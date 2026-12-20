//! Queryable/querier wrapper for memory accounting and label deduplication.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/memory_tracking_queryable.go

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_proto::client::streaming::{
    memory_consumption_tracker_from_context, scope_series_labels_deduplicator,
    QueryContextSnapshot, SeriesDeduplicatorMetrics,
};
use mimir_proto::cortexpb::MetricMetadata;
use mimir_storage::lazyquery::{
    new_err_search_result_set, Context, LabelHints, MetricMetadataFetcher, Querier, Queryable,
    SearchHints, SearchParams, SearchQuerier, SearchResultSet, SelectHints,
};
use mimir_storage::series::{new_memory_tracking_series_set, Annotations, Series, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

/// Storage querier with Mimir's optional capabilities.
///
/// Go detects optional interfaces on the wrapped query at runtime. Rust models
/// those optional interfaces as default-method hooks that return errors.
pub trait InnerQuerier: Querier + Send {
    fn search_label_names(
        &self,
        _ctx: &Context,
        _params: Option<&SearchParams>,
        _hints: Option<&SearchHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set("inner querier does not implement search")
    }

    fn search_label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _params: Option<&SearchParams>,
        _hints: Option<&SearchHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set("inner querier does not implement search")
    }

    fn fetch_metric_metadata(
        &self,
        _ctx: &Context,
        _names: &[String],
        _matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        Err("inner querier does not support metric metadata fetch".into())
    }
}

/// Adapter for a plain storage querier.
pub struct PlainQuerier(pub Box<dyn Querier>);

impl Querier for PlainQuerier {
    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.0.select(ctx, sort_series, hints, matchers)
    }
    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.0.label_values(ctx, name, hints, matchers)
    }
    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.0.label_names(ctx, hints, matchers)
    }
    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.0.close()
    }
}
impl InnerQuerier for PlainQuerier {
    fn search_label_names(
        &self,
        ctx: &Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self.0.as_search_querier() {
            Some(s) => s.search_label_names(ctx, params, hints, matchers),
            None => new_err_search_result_set("inner querier does not implement search"),
        }
    }

    fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self.0.as_search_querier() {
            Some(s) => s.search_label_values(ctx, name, params, hints, matchers),
            None => new_err_search_result_set("inner querier does not implement search"),
        }
    }

    fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        self.0
            .as_metadata_fetcher()
            .ok_or_else(|| "inner querier does not support metric metadata fetch".to_string())?
            .fetch_metric_metadata(ctx, names, matcher_sets)
    }
}

pub trait InnerQueryable: Send + Sync {
    fn inner_querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn InnerQuerier>, mimir_storage::series::StorageError>;
}

struct PlainQueryable(Arc<dyn Queryable>);

impl InnerQueryable for PlainQueryable {
    fn inner_querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn InnerQuerier>, mimir_storage::series::StorageError> {
        Ok(Box::new(PlainQuerier(self.0.querier(mint, maxt)?)))
    }
}

pub struct MemoryTrackingQueryable {
    inner: Arc<dyn InnerQueryable>,
    metrics: SeriesDeduplicatorMetrics,
}

impl MemoryTrackingQueryable {
    pub fn new(inner: Arc<dyn Queryable>, registry: Option<&prometheus::Registry>) -> Self {
        Self {
            inner: Arc::new(PlainQueryable(inner)),
            metrics: SeriesDeduplicatorMetrics::new(registry),
        }
    }

    pub fn with_inner_queryable(
        inner: Arc<dyn InnerQueryable>,
        registry: Option<&prometheus::Registry>,
    ) -> Self {
        Self {
            inner,
            metrics: SeriesDeduplicatorMetrics::new(registry),
        }
    }

    pub fn inner_querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<MemoryTrackingQuerier, mimir_storage::series::StorageError> {
        Ok(MemoryTrackingQuerier {
            inner: self.inner.inner_querier(mint, maxt)?,
            metrics: self.metrics.clone(),
        })
    }

    pub fn metrics(&self) -> &SeriesDeduplicatorMetrics {
        &self.metrics
    }
}

impl Queryable for MemoryTrackingQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(self.inner_querier(mint, maxt)?))
    }
}

pub struct MemoryTrackingQuerier {
    inner: Box<dyn InnerQuerier>,
    metrics: SeriesDeduplicatorMetrics,
}

impl Drop for MemoryTrackingQuerier {
    fn drop(&mut self) {
        let _ = self.inner.close();
    }
}

impl MemoryTrackingQuerier {
    pub fn new(inner: Box<dyn InnerQuerier>, metrics: SeriesDeduplicatorMetrics) -> Self {
        Self { inner, metrics }
    }

    pub fn from_inner<T: InnerQuerier + 'static>(
        inner: T,
        metrics: SeriesDeduplicatorMetrics,
    ) -> Self {
        Self {
            inner: Box::new(inner),
            metrics,
        }
    }
}

impl Querier for MemoryTrackingQuerier {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &Context,
        sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let tracker = match memory_consumption_tracker_from_context() {
            Ok(tracker) => tracker,
            Err(err) => return error_series_set(err),
        };
        let (inner, snapshot) = scope_series_labels_deduplicator(self.metrics.clone(), || {
            let snapshot = QueryContextSnapshot::capture();
            let inner = self.inner.select(ctx, sort_series, hints, matchers);
            (inner, snapshot)
        });
        let scoped: Box<dyn SeriesSet> = Box::new(ScopedDeduplicatorSeriesSet { inner, snapshot });
        new_memory_tracking_series_set(scoped, tracker)
    }

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.inner.label_values(ctx, name, hints, matchers)
    }

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.inner.label_names(ctx, hints, matchers)
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.inner.close()
    }
}

impl SearchQuerier for MemoryTrackingQuerier {
    fn search_label_names(
        &self,
        ctx: &Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.inner.search_label_names(ctx, params, hints, matchers)
    }

    fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.inner
            .search_label_values(ctx, name, params, hints, matchers)
    }
}

impl MetricMetadataFetcher for MemoryTrackingQuerier {
    fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        self.inner.fetch_metric_metadata(ctx, names, matcher_sets)
    }
}

fn error_series_set(err: impl Into<mimir_storage::series::StorageError>) -> Box<dyn SeriesSet> {
    struct Err(mimir_storage::series::StorageError);
    impl SeriesSet for Err {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            None
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some(self.0.clone())
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    Box::new(Err(err.into()))
}

struct ScopedDeduplicatorSeriesSet {
    inner: Box<dyn SeriesSet>,
    snapshot: QueryContextSnapshot,
}

impl SeriesSet for ScopedDeduplicatorSeriesSet {
    fn next(&mut self) -> bool {
        let Self { inner, snapshot } = self;
        snapshot.sync_scope(|| inner.next())
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        let Self { inner, snapshot } = self;
        snapshot.sync_scope(|| inner.at())
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.inner.err()
    }

    fn warnings(&self) -> Annotations {
        self.inner.warnings()
    }
}
