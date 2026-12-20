//! Lazily initialized querier and queryable wrappers.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/lazyquery/lazyquery.go

#[allow(clippy::module_inception)]
pub mod lazyquery;
pub mod search_merge;

pub use crate::concurrent_searchresult::ConcurrentSearchResultSet;
pub use lazyquery::{
    concrete_series, concrete_series_set, copy_params, float_histogram_from_proto,
    histogram_from_proto, new_empty_search_result_set, new_err_search_result_set, new_lazy_querier,
    new_lazy_querier_full, new_lazy_querier_with_metadata, new_lazy_querier_with_search,
    new_lazy_queryable, new_search_result_set_from_slice, Annotations, Context, LabelHints,
    LabelMatcher, Labels, LazyQuerier, LazyQueryable, LazySeriesSet, MetricMetadataFetcher,
    Querier, Queryable, SearchFuzzAlg, SearchHints, SearchOrdering, SearchParams, SearchQuerier,
    SearchResult, SearchResultSet, SelectHints, StorageError, VecSearchResultSet,
};
pub use search_merge::merge_search_result_sets;
