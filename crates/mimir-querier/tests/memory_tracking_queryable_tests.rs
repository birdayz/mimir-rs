#![allow(warnings)]

//! Tests for pkg/querier/memory_tracking_queryable.go.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mimir_proto::client::streaming::SeriesDeduplicatorMetrics;
use mimir_proto::cortexpb::MetricMetadata;
use mimir_querier::memory_tracking_queryable::{InnerQuerier, MemoryTrackingQuerier, PlainQuerier};
use mimir_storage::lazyquery::{
    new_search_result_set_from_slice, Annotations, Context, LabelHints, Querier, SearchHints,
    SearchParams, SearchQuerier, SearchResult, SearchResultSet, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

#[derive(Default)]
struct PassThrough {
    names_calls: Arc<AtomicUsize>,
    values_calls: Arc<AtomicUsize>,
    values_name: Arc<std::sync::Mutex<String>>,
}

impl Querier for PassThrough {
    fn select(
        &self,
        _: &Context,
        _: bool,
        _: Option<&SelectHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
    }
    fn label_values(
        &self,
        _: &Context,
        _: &str,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn label_names(
        &self,
        _: &Context,
        _: Option<&LabelHints>,
        _: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

impl InnerQuerier for PassThrough {
    fn search_label_names(
        &self,
        _: &Context,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.names_calls.fetch_add(1, Ordering::SeqCst);
        new_search_result_set_from_slice(
            vec![SearchResult {
                value: "foo".into(),
                score: 1.0,
                metadata: None,
            }],
            Annotations::new(),
        )
    }

    fn search_label_values(
        &self,
        _: &Context,
        name: &str,
        _: Option<&SearchParams>,
        _: Option<&SearchHints>,
        _: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.values_calls.fetch_add(1, Ordering::SeqCst);
        *self.values_name.lock().unwrap_or_else(|e| e.into_inner()) = name.to_string();
        new_search_result_set_from_slice(
            vec![SearchResult {
                value: "prod".into(),
                score: 1.0,
                metadata: None,
            }],
            Annotations::new(),
        )
    }

    fn fetch_metric_metadata(
        &self,
        _: &Context,
        _: &[String],
        _: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, MetricMetadata>, String> {
        Err("unused".into())
    }
}

fn collect(rs: Box<dyn SearchResultSet>) -> (Vec<String>, Option<String>) {
    let mut out = Vec::new();
    while rs.next() {
        out.push(rs.at().value);
    }
    let _ = rs.close();
    (out, rs.err().map(|e| e.to_string()))
}

// Upstream: pkg/querier/memory_tracking_queryable_test.go::TestMemoryTrackingQuerier_SearchLabelNames_PassesThrough
#[test]
fn test_memory_tracking_querier_search_label_names_passes_through() {
    let inner = PassThrough::default();
    let calls = Arc::clone(&inner.names_calls);
    let q = MemoryTrackingQuerier::from_inner(inner, SeriesDeduplicatorMetrics::new(None));
    let (values, err) = collect(q.search_label_names(&Context::background(), None, None, &[]));
    assert_eq!(values, vec!["foo"]);
    assert!(err.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/querier/memory_tracking_queryable_test.go::TestMemoryTrackingQuerier_SearchLabelValues_PassesThroughLabelName
#[test]
fn test_memory_tracking_querier_search_label_values_passes_through_label_name() {
    let inner = PassThrough::default();
    let calls = Arc::clone(&inner.values_calls);
    let name = Arc::clone(&inner.values_name);
    let q = MemoryTrackingQuerier::from_inner(inner, SeriesDeduplicatorMetrics::new(None));
    let (values, err) =
        collect(q.search_label_values(&Context::background(), "env", None, None, &[]));
    assert_eq!(values, vec!["prod"]);
    assert!(err.is_none());
    assert_eq!(*name.lock().unwrap_or_else(|e| e.into_inner()), "env");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/querier/memory_tracking_queryable_test.go::TestMemoryTrackingQuerier_SearchLabelNames_InnerWithoutSearchReturnsErr
#[test]
fn test_memory_tracking_querier_search_label_names_inner_without_search_returns_err() {
    let inner = PlainQuerier(Box::new(PassThrough::default()));
    let q = MemoryTrackingQuerier::new(Box::new(inner), SeriesDeduplicatorMetrics::new(None));
    let (values, err) = collect(q.search_label_names(&Context::background(), None, None, &[]));
    assert!(values.is_empty());
    assert!(err.is_some());
}

// Upstream: pkg/querier/memory_tracking_queryable_test.go::TestMemoryTrackingQuerier_SearchLabelValues_InnerWithoutSearchReturnsErr
#[test]
fn test_memory_tracking_querier_search_label_values_inner_without_search_returns_err() {
    let inner = PlainQuerier(Box::new(PassThrough::default()));
    let q = MemoryTrackingQuerier::new(Box::new(inner), SeriesDeduplicatorMetrics::new(None));
    let (values, err) =
        collect(q.search_label_values(&Context::background(), "env", None, None, &[]));
    assert!(values.is_empty());
    assert!(err.is_some());
}
