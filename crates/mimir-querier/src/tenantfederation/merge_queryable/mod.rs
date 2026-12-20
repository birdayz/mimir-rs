mod lazy_merge;
mod series_set;
mod types;

pub use series_set::{AddLabelsSeriesSet, ErrorSeriesSet, MergeSeriesSet};
pub use types::{
    MergeQuerier, MergeQuerierUpstream, MetricMetadataMap, MultiTenantSelectFunc,
    SelectMergeQuerier, UpstreamQuerier, UpstreamQueryable,
};

use mimir_promql::engine::storage::{SelectHints, SeriesSet};
use mimir_tsdb::labels::Label;
use mimir_tsdb::matcher::LabelMatcher;

use super::search::SearchHints;
use super::TenantContext;

type LabelQueryResult = (Vec<String>, Vec<String>);

/// Hard cap on OS threads one `run_bounded` call spawns, so overlapping federated queries with
/// `max_concurrency == 0` (or a huge explicit limit) cannot exhaust the process/container pid limit.
pub const MAX_RUN_BOUNDED_WORKERS: usize = 64;

/// Runs `f` for every job on at most `max_concurrency` worker threads (never more than
/// [`MAX_RUN_BOUNDED_WORKERS`]), returning the results in job order. Like dskit
/// `concurrency.ForEachJob`, `max_concurrency == 0` means no explicit limit; the workers then share
/// the jobs instead of getting one OS thread per job.
pub fn run_bounded<J, T, F>(jobs: &[J], max_concurrency: usize, f: F) -> Vec<T>
where
    J: Sync,
    T: Send,
    F: Fn(&J) -> T + Sync,
{
    let limit = if max_concurrency == 0 {
        MAX_RUN_BOUNDED_WORKERS
    } else {
        max_concurrency.min(MAX_RUN_BOUNDED_WORKERS)
    };
    let workers = limit.min(jobs.len());
    if workers <= 1 {
        return jobs.iter().map(f).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let slots: Vec<parking_lot::Mutex<Option<T>>> =
        jobs.iter().map(|_| parking_lot::Mutex::new(None)).collect();
    let query_ctx = mimir_proto::client::streaming::QueryContextSnapshot::capture();
    let trace_ctx = mimir_common::tracing::current_propagation_context();
    let runtime = tokio::runtime::Handle::try_current().ok();
    let fan_out = || {
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let next = &next;
                let slots = &slots;
                let f = &f;
                let query_ctx = &query_ctx;
                let trace_ctx = trace_ctx.clone();
                let runtime = runtime.clone();
                scope.spawn(move || {
                    let _entered = runtime.as_ref().map(tokio::runtime::Handle::enter);
                    mimir_common::tracing::with_sync_trace_context(
                        trace_ctx.unwrap_or_default(),
                        || {
                            query_ctx.sync_scope(|| loop {
                                let i = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                if i >= jobs.len() {
                                    break;
                                }
                                let result = f(&jobs[i]);
                                *slots[i].lock() = Some(result);
                            })
                        },
                    )
                });
            }
        })
    };
    match runtime.as_ref() {
        Some(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(fan_out)
        }
        _ => fan_out(),
    }
    slots
        .into_iter()
        .map(|slot| slot.into_inner().expect("every job ran"))
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub fn default_multi_tenant_select_func(
    ctx: &TenantContext,
    jobs: &[String],
    upstream: &dyn SelectMergeQuerier,
    id_label_name: &str,
    max_concurrency: usize,
    sort_series: bool,
    hints: &SelectHints,
    matchers: &[LabelMatcher],
) -> Box<dyn SeriesSet> {
    super::tracing_hooks::record_tenant_span("mergeQuerier.Select", ctx);
    let max_concurrency = if super::tracing_hooks::is_capturing() {
        1
    } else {
        max_concurrency
    };
    let sets: Vec<Box<dyn SeriesSet>> = run_bounded(jobs, max_concurrency, |id| {
        let set = upstream.select(ctx, id, sort_series, hints, matchers);
        Box::new(AddLabelsSeriesSet::new(
            set,
            vec![Label::new(id_label_name, id)],
        )) as Box<dyn SeriesSet>
    });
    Box::new(MergeSeriesSet::new(sets, 0))
}

pub fn merge_distinct_string_slice_with_tenants<F>(
    ids: &[String],
    mut fetch: F,
) -> Result<LabelQueryResult, String>
where
    F: FnMut(&str) -> Result<LabelQueryResult, String>,
{
    let mut results = std::collections::BTreeSet::new();
    let mut warnings = Vec::new();
    for id in ids {
        let (values, mut new_warnings) = fetch(id).map_err(|err| {
            format!(
                "error querying {} {}: {}",
                super::labels::rewrite_label_name("__tenant_id__"),
                id,
                err
            )
        })?;
        results.extend(values);
        warnings.append(&mut new_warnings);
    }
    Ok((results.into_iter().collect(), warnings))
}

pub fn search_synthetic_ids(
    ids: &[String],
    matched_ids: &std::collections::BTreeSet<String>,
    params: Option<&crate::streaminglabelvalues::params::Params>,
    hints: &SearchHints,
) -> Box<dyn super::search::SearchResultSet> {
    super::search::search_synthetic_ids(ids, matched_ids, params, hints)
}

/// Concrete `mimir_storage::lazyquery::Queryable` implementing tenant federation across
/// pipe-separated multi-tenant IDs (e.g. `tenant-a|tenant-b`).
pub struct FederatedMergeQueryable {
    upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
    id_label_name: String,
    max_tenants: usize,
    resolver: super::MultiTenantResolver,
    tenants_queried: Option<prometheus::Histogram>,
    bypass_single_tenant: bool,
    max_concurrency: usize,
}

/// `tenantsQueried` histogram of NewMergeQueryable / NewMergeExemplarQueryable, registered with
/// the caller's constant labels (`prometheus.WrapRegistererWith`).
pub fn new_tenants_queried_histogram(
    name: &str,
    help: &str,
    registry: &prometheus::Registry,
    const_labels: std::collections::HashMap<String, String>,
) -> Result<prometheus::Histogram, prometheus::Error> {
    let histogram = prometheus::Histogram::with_opts(
        prometheus::HistogramOpts::new(name, help)
            .const_labels(const_labels)
            .buckets(vec![1.0, 2.0, 4.0, 8.0, 16.0, 32.0]),
    )?;
    registry.register(Box::new(histogram.clone()))?;
    Ok(histogram)
}

impl FederatedMergeQueryable {
    pub fn new(
        upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
        id_label_name: impl Into<String>,
        max_tenants: usize,
    ) -> Self {
        Self {
            upstream,
            id_label_name: id_label_name.into(),
            max_tenants,
            max_concurrency: 0,
            resolver: super::MultiTenantResolver::new(),
            tenants_queried: None,
            bypass_single_tenant: true,
        }
    }

    /// `bypassWithSingleID` of NewMergeQueryable. With `false`, a single-tenant request still goes
    /// through the merge path, so the id label is added and synthetic id matchers are honoured
    /// (the ruler's federated queryable).
    /// `-tenant-federation.max-concurrent`: workers used per federated query (0 = unbounded).
    pub fn with_max_concurrency(mut self, max_concurrency: usize) -> Self {
        self.max_concurrency = max_concurrency;
        self
    }

    pub fn with_bypass_single_tenant(mut self, bypass: bool) -> Self {
        self.bypass_single_tenant = bypass;
        self
    }

    /// Registers `cortex_querier_federation_tenants_queried` like NewMergeQueryable.
    pub fn with_registry(
        mut self,
        registry: &prometheus::Registry,
        const_labels: std::collections::HashMap<String, String>,
    ) -> Result<Self, prometheus::Error> {
        self.tenants_queried = Some(new_tenants_queried_histogram(
            "cortex_querier_federation_tenants_queried",
            "Number of tenants queried for a single standard query.",
            registry,
            const_labels,
        )?);
        Ok(self)
    }
}

impl mimir_storage::lazyquery::Queryable for FederatedMergeQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        Ok(Box::new(FederatedMergeQuerier {
            upstream: self.upstream.querier(mint, maxt)?,
            id_label_name: self.id_label_name.clone(),
            max_tenants: self.max_tenants,
            resolver: self.resolver.clone(),
            tenants_queried: self.tenants_queried.clone(),
            bypass_single_tenant: self.bypass_single_tenant,
            max_concurrency: self.max_concurrency,
        }))
    }
}

pub struct FederatedMergeQuerier {
    upstream: Box<dyn mimir_storage::lazyquery::Querier>,
    id_label_name: String,
    max_tenants: usize,
    resolver: super::MultiTenantResolver,
    tenants_queried: Option<prometheus::Histogram>,
    bypass_single_tenant: bool,
    max_concurrency: usize,
}

impl Drop for FederatedMergeQuerier {
    fn drop(&mut self) {
        let _ = self.upstream.close();
    }
}

impl FederatedMergeQuerier {
    fn bypasses(&self, tenants: &[String]) -> bool {
        tenants.is_empty() || (self.bypass_single_tenant && tenants.len() == 1)
    }

    fn resolve_tenants(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
    ) -> Result<Vec<String>, mimir_storage::series::StorageError> {
        use super::TenantResolver;
        let tenant_ctx = match ctx.tenant_id.as_deref() {
            Some(id) => TenantContext::new(id),
            None => TenantContext::default(),
        };
        let tenants = self
            .resolver
            .tenant_ids(&tenant_ctx)
            .map_err(mimir_storage::series::StorageError::new)?;
        if let Some(histogram) = &self.tenants_queried {
            histogram.observe(tenants.len() as f64);
        }
        if self.max_tenants > 0 && tenants.len() > self.max_tenants {
            return Err(mimir_storage::series::StorageError::msg(format!(
                "too many tenants, cross-tenant query not allowed for more than {} tenants",
                self.max_tenants
            )));
        }
        Ok(tenants)
    }
}

impl FederatedMergeQuerier {
    fn upstream_searcher(&self) -> Result<&dyn mimir_storage::lazyquery::SearchQuerier, String> {
        self.upstream
            .as_search_querier()
            .ok_or_else(|| "upstream does not support search".to_string())
    }

    fn upstream_search_label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        match self.upstream_searcher() {
            Ok(s) => s.search_label_names(&with_tenant(ctx, id), params, hints, matchers),
            Err(err) => mimir_storage::lazyquery::new_err_search_result_set(err),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn upstream_search_label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        name: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        match self.upstream_searcher() {
            Ok(s) => s.search_label_values(&with_tenant(ctx, id), name, params, hints, matchers),
            Err(err) => mimir_storage::lazyquery::new_err_search_result_set(err),
        }
    }

    fn upstream_fetch_metric_metadata(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        id: &str,
        names: &[String],
    ) -> Result<std::collections::BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String>
    {
        self.upstream
            .as_metadata_fetcher()
            .ok_or_else(|| "upstream does not support metric metadata fetch".to_string())?
            .fetch_metric_metadata(&with_tenant(ctx, id), names, &[])
    }
}

fn with_tenant(
    ctx: &mimir_storage::lazyquery::Context,
    id: &str,
) -> mimir_storage::lazyquery::Context {
    let mut sub_ctx = ctx.clone();
    sub_ctx.tenant_id = Some(id.to_string());
    sub_ctx
}

/// searchSyntheticIDs over the lazyquery search types.
fn search_synthetic_ids_set(
    ids: &[String],
    matched_ids: &std::collections::BTreeSet<String>,
    params: Option<&mimir_storage::lazyquery::SearchParams>,
    hints: Option<&mimir_storage::lazyquery::SearchHints>,
) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
    use mimir_storage::lazyquery::SearchOrdering;
    use mimir_tsdb::search::SearchOrdering as TsdbOrdering;
    let params = crate::blocks_store_queryable::search_params_to_streaming_params(params);
    let hints = SearchHints {
        order_by: match hints.map(|h| h.order_by).unwrap_or_default() {
            SearchOrdering::ValueAsc => TsdbOrdering::ValueAsc,
            SearchOrdering::ValueDesc => TsdbOrdering::ValueDesc,
            SearchOrdering::ScoreDesc => TsdbOrdering::ScoreDesc,
        },
        limit: hints.map(|h| h.limit).unwrap_or(0),
    };
    let mut set = search_synthetic_ids(ids, matched_ids, params.as_ref(), &hints);
    let mut results = Vec::new();
    while set.next() {
        let r = set.at();
        results.push(mimir_storage::lazyquery::SearchResult {
            value: r.value,
            score: r.score,
            metadata: None,
        });
    }
    let err = set.err().map(mimir_storage::series::StorageError::msg);
    let _ = set.close();
    Box::new(mimir_storage::lazyquery::VecSearchResultSet::new(
        results,
        mimir_storage::series::Annotations::new(),
        err,
    ))
}

impl mimir_storage::lazyquery::SearchQuerier for FederatedMergeQuerier {
    fn search_label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        let ids = match self.resolve_tenants(ctx) {
            Ok(ids) => ids,
            Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err),
        };
        if self.bypass_single_tenant && ids.len() == 1 {
            return self.upstream_search_label_names(ctx, &ids[0], params, hints, matchers);
        }
        let (jobs, filtered) =
            super::tenant::tenant_jobs_for_search(&self.id_label_name, &ids, matchers);
        if jobs.len() == 1 {
            return self.upstream_search_label_names(ctx, &jobs[0], params, hints, &filtered);
        }
        let sets = jobs
            .iter()
            .map(|id| self.upstream_search_label_names(ctx, id, params, hints, &filtered))
            .collect();
        mimir_storage::lazyquery::merge_search_result_sets(sets, hints)
    }

    fn search_label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        params: Option<&mimir_storage::lazyquery::SearchParams>,
        hints: Option<&mimir_storage::lazyquery::SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
        let ids = match self.resolve_tenants(ctx) {
            Ok(ids) => ids,
            Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err),
        };
        if self.bypass_single_tenant && ids.len() == 1 {
            return self.upstream_search_label_values(ctx, &ids[0], name, params, hints, matchers);
        }
        if name == self.id_label_name {
            let (matched, _) =
                super::filter_values_by_matchers(&self.id_label_name, &ids, matchers);
            return search_synthetic_ids_set(&ids, &matched, params, hints);
        }
        let retained = format!("{}{}", super::RETAIN_EXISTING_PREFIX, self.id_label_name);
        let name = if name == retained {
            self.id_label_name.as_str()
        } else {
            name
        };
        let (jobs, filtered) =
            super::tenant::tenant_jobs_for_search(&self.id_label_name, &ids, matchers);
        if jobs.len() == 1 {
            return self
                .upstream_search_label_values(ctx, &jobs[0], name, params, hints, &filtered);
        }
        let sets = jobs
            .iter()
            .map(|id| self.upstream_search_label_values(ctx, id, name, params, hints, &filtered))
            .collect();
        mimir_storage::lazyquery::merge_search_result_sets(sets, hints)
    }
}

impl mimir_storage::lazyquery::MetricMetadataFetcher for FederatedMergeQuerier {
    fn fetch_metric_metadata(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<std::collections::BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String>
    {
        use super::TenantResolver;
        let tenant_ctx = match ctx.tenant_id.as_deref() {
            Some(id) => TenantContext::new(id),
            None => TenantContext::default(),
        };
        let ids = self
            .resolver
            .tenant_ids(&tenant_ctx)
            .map_err(|err| err.to_string())?;
        let mut jobs = super::labels::metadata_tenant_jobs(&self.id_label_name, &ids, matcher_sets);
        jobs.sort();
        if jobs.len() == 1 {
            return self.upstream_fetch_metric_metadata(ctx, &jobs[0], names);
        }
        let mut out = std::collections::BTreeMap::new();
        let results = run_bounded(&jobs, self.max_concurrency, |id| {
            self.upstream_fetch_metric_metadata(ctx, id, names)
        });
        for result in results {
            let Ok(per_tenant) = result else {
                continue;
            };
            for (name, md) in per_tenant {
                out.entry(name).or_insert(md);
            }
        }
        Ok(out)
    }
}

impl mimir_storage::lazyquery::Querier for FederatedMergeQuerier {
    fn as_search_querier(&self) -> Option<&dyn mimir_storage::lazyquery::SearchQuerier> {
        Some(self)
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn mimir_storage::lazyquery::MetricMetadataFetcher> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        sort_series: bool,
        hints: Option<&mimir_storage::lazyquery::SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        let tenants = match self.resolve_tenants(ctx) {
            Ok(tenants) => tenants,
            Err(err) => return Box::new(FederatedErrSeriesSet(err)),
        };
        if self.bypasses(&tenants) {
            return self.upstream.select(ctx, sort_series, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        let selected: Vec<String> = tenants
            .into_iter()
            .filter(|tenant| matched.contains(tenant))
            .collect();
        let streams = run_bounded(&selected, self.max_concurrency, |tenant| {
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.clone());
            let set = self.upstream.select(&sub_ctx, true, hints, &rewritten);
            lazy_merge::TenantSeriesStream::new(set, tenant.clone(), &self.id_label_name)
        });
        if let Some(err) = streams.iter().find_map(|stream| stream.err()) {
            return Box::new(FederatedErrSeriesSet(err));
        }
        Box::new(lazy_merge::LazyMergeSeriesSet::new(streams))
    }

    fn label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        let tenants = self.resolve_tenants(ctx)?;
        if self.bypasses(&tenants) {
            return self.upstream.label_values(ctx, name, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        if name == self.id_label_name {
            let label_values: Vec<String> = tenants
                .into_iter()
                .filter(|id| matched.contains(id))
                .collect();
            return Ok((label_values, mimir_storage::series::Annotations::new()));
        }
        let retained = format!("{}{}", super::RETAIN_EXISTING_PREFIX, self.id_label_name);
        let query_name = if name == retained {
            self.id_label_name.as_str()
        } else {
            name
        };
        let active: Vec<String> = tenants
            .into_iter()
            .filter(|id| matched.contains(id))
            .collect();
        let fetched = run_bounded(&active, self.max_concurrency, |tenant| {
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.to_string());
            self.upstream
                .label_values(&sub_ctx, query_name, hints, &rewritten)
        });
        let mut results = std::collections::BTreeSet::new();
        let mut all_warnings = mimir_storage::series::Annotations::new();
        for (id, res) in active.iter().zip(fetched) {
            let (vals, w) = res.map_err(|err| {
                mimir_storage::series::StorageError::new(
                    mimir_common::errors::WrappedError::from_arc(
                        format!(
                            "error querying {} {}",
                            super::labels::rewrite_label_name(&self.id_label_name),
                            id
                        ),
                        err.into_arc(),
                    ),
                )
            })?;
            results.extend(vals);
            all_warnings.merge(&w);
        }
        Ok((results.into_iter().collect(), all_warnings))
    }

    fn label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        let tenants = self.resolve_tenants(ctx)?;
        if self.bypasses(&tenants) {
            return self.upstream.label_names(ctx, hints, matchers);
        }
        let (matched, rewritten) =
            super::filter_values_by_matchers(&self.id_label_name, &tenants, matchers);
        let active: Vec<String> = tenants
            .into_iter()
            .filter(|id| matched.contains(id))
            .collect();
        let fetched = run_bounded(&active, self.max_concurrency, |tenant| {
            let mut sub_ctx = ctx.clone();
            sub_ctx.tenant_id = Some(tenant.to_string());
            self.upstream.label_names(&sub_ctx, hints, &rewritten)
        });
        let mut results = std::collections::BTreeSet::new();
        let mut all_warnings = mimir_storage::series::Annotations::new();
        for (id, res) in active.iter().zip(fetched) {
            let (vals, w) = res.map_err(|err| {
                mimir_storage::series::StorageError::new(
                    mimir_common::errors::WrappedError::from_arc(
                        format!(
                            "error querying {} {}",
                            super::labels::rewrite_label_name(&self.id_label_name),
                            id
                        ),
                        err.into_arc(),
                    ),
                )
            })?;
            results.extend(vals);
            all_warnings.merge(&w);
        }
        let mut names: Vec<String> = results.into_iter().collect();
        if !names.is_empty() {
            let mut label_pos = names.partition_point(|n| n < &self.id_label_name);
            let id_label_exists = label_pos < names.len() && names[label_pos] == self.id_label_name;
            let label_to_add = if id_label_exists {
                let retained = format!("{}{}", super::RETAIN_EXISTING_PREFIX, self.id_label_name);
                label_pos = names.partition_point(|n| n < &retained);
                retained
            } else {
                self.id_label_name.clone()
            };
            names.insert(label_pos, label_to_add);
        }
        Ok((names, all_warnings))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.upstream.close()
    }
}

struct FederatedErrSeriesSet(mimir_storage::series::StorageError);

impl mimir_storage::series::SeriesSet for FederatedErrSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&mut self) -> Option<std::sync::Arc<dyn mimir_storage::series::Series>> {
        None
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        Some(self.0.clone())
    }

    fn warnings(&self) -> mimir_storage::series::Annotations {
        mimir_storage::series::Annotations::new()
    }
}

#[cfg(test)]
mod run_bounded_tests {
    use super::run_bounded;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn jobs(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("tenant-{i}")).collect()
    }

    #[test]
    fn preserves_order_and_bounds_parallelism() {
        for limit in [1usize, 3] {
            let running = AtomicUsize::new(0);
            let peak = AtomicUsize::new(0);
            let out = run_bounded(&jobs(12), limit, |id| {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(5));
                running.fetch_sub(1, Ordering::SeqCst);
                id.clone()
            });
            assert_eq!(out, jobs(12));
            assert!(peak.load(Ordering::SeqCst) <= limit, "limit {limit}");
        }
    }

    #[test]
    fn zero_max_concurrency_is_unbounded() {
        let running = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let out = run_bounded(&jobs(6), 0, |id| {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(200));
            running.fetch_sub(1, Ordering::SeqCst);
            id.clone()
        });
        assert_eq!(out, jobs(6));
        assert_eq!(peak.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn zero_max_concurrency_does_not_spawn_one_thread_per_job() {
        let jobs = jobs(1000);
        let running = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let threads = parking_lot::Mutex::new(std::collections::HashSet::new());
        let out = run_bounded(&jobs, 0, |id| {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            threads.lock().insert(std::thread::current().id());
            std::thread::sleep(std::time::Duration::from_millis(1));
            running.fetch_sub(1, Ordering::SeqCst);
            id.clone()
        });
        assert_eq!(out, jobs);
        assert!(
            peak.load(Ordering::SeqCst) > 1,
            "jobs must still run concurrently"
        );
        let spawned = threads.lock().len();
        assert!(
            spawned <= super::MAX_RUN_BOUNDED_WORKERS,
            "spawned {spawned} worker threads for 1000 jobs"
        );
    }

    #[test]
    fn explicit_max_concurrency_is_capped_by_worker_limit() {
        let jobs = jobs(300);
        let threads = parking_lot::Mutex::new(std::collections::HashSet::new());
        run_bounded(&jobs, 10_000, |_| {
            threads.lock().insert(std::thread::current().id());
            std::thread::sleep(std::time::Duration::from_millis(1));
        });
        assert!(threads.lock().len() <= super::MAX_RUN_BOUNDED_WORKERS);
    }

    #[test]
    fn runs_in_parallel_when_allowed() {
        let running = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        run_bounded(&jobs(8), 4, |_| {
            let now = running.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(30));
            running.fetch_sub(1, Ordering::SeqCst);
        });
        assert!(peak.load(Ordering::SeqCst) > 1);
    }

    #[test]
    fn federated_label_names_retains_original_tenant_id_when_present() {
        use mimir_storage::lazyquery::{
            Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
        };
        use mimir_storage::series::{Annotations, ConcreteSeriesSet, SeriesSet};
        use mimir_tsdb::matcher::LabelMatcher;

        struct StubQueryable;
        struct StubQuerier;
        impl Queryable for StubQueryable {
            fn querier(
                &self,
                _mint: i64,
                _maxt: i64,
            ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
                Ok(Box::new(StubQuerier))
            }
        }
        impl Querier for StubQuerier {
            fn select(
                &self,
                _: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[LabelMatcher],
            ) -> Box<dyn SeriesSet> {
                Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
            {
                Ok((Vec::new(), Annotations::new()))
            }
            fn label_names(
                &self,
                ctx: &LazyContext,
                _: Option<&LabelHints>,
                _: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
            {
                let names = match ctx.tenant_id.as_deref() {
                    Some("tenant-a") => {
                        vec!["__name__".into(), "__tenant_id__".into(), "env".into()]
                    }
                    Some("tenant-b") => vec!["__name__".into(), "job".into()],
                    _ => Vec::new(),
                };
                Ok((names, Annotations::new()))
            }
            fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
                Ok(())
            }
        }

        let federated = super::FederatedMergeQueryable::new(
            std::sync::Arc::new(StubQueryable),
            crate::tenantfederation::DEFAULT_TENANT_LABEL,
            0,
        );
        let q = federated.querier(0, 1000).unwrap();

        let conflict_ctx = LazyContext {
            tenant_id: Some("tenant-a|tenant-empty".to_string()),
            ..Default::default()
        };
        let (names, _) = q.label_names(&conflict_ctx, None, &[]).unwrap();
        assert_eq!(
            names,
            vec!["__name__", "__tenant_id__", "env", "original___tenant_id__"]
        );

        let no_conflict_ctx = LazyContext {
            tenant_id: Some("tenant-b|tenant-empty".to_string()),
            ..Default::default()
        };
        let (names, _) = q.label_names(&no_conflict_ctx, None, &[]).unwrap();
        assert_eq!(names, vec!["__name__", "__tenant_id__", "job"]);
    }

    #[test]
    fn federated_parallel_select_propagates_trace_and_baggage_to_concurrent_workers() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        use mimir_common::tracing::TraceContext;
        use mimir_storage::lazyquery::{
            Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
        };
        use mimir_storage::series::{Annotations, ConcreteSeriesSet, SeriesSet};
        use mimir_tsdb::matcher::LabelMatcher;

        struct BoundedRendezvous {
            arrived: AtomicUsize,
            met: AtomicBool,
        }
        impl BoundedRendezvous {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    arrived: AtomicUsize::new(0),
                    met: AtomicBool::new(false),
                })
            }
            fn meet(&self) {
                self.arrived.fetch_add(1, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(5);
                while Instant::now() < deadline {
                    if self.arrived.load(Ordering::SeqCst) >= 2 {
                        self.met.store(true, Ordering::SeqCst);
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }

        type CapturedTenants =
            Arc<parking_lot::Mutex<Vec<(String, std::thread::ThreadId, Option<TraceContext>)>>>;

        struct CaptureQueryable {
            rendezvous: Arc<BoundedRendezvous>,
            seen: CapturedTenants,
        }
        struct CaptureQuerier {
            rendezvous: Arc<BoundedRendezvous>,
            seen: CapturedTenants,
        }
        impl Queryable for CaptureQueryable {
            fn querier(
                &self,
                _mint: i64,
                _maxt: i64,
            ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
                Ok(Box::new(CaptureQuerier {
                    rendezvous: Arc::clone(&self.rendezvous),
                    seen: Arc::clone(&self.seen),
                }))
            }
        }
        impl Querier for CaptureQuerier {
            fn select(
                &self,
                ctx: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[LabelMatcher],
            ) -> Box<dyn SeriesSet> {
                self.rendezvous.meet();
                self.seen.lock().push((
                    ctx.tenant_id.clone().unwrap_or_default(),
                    std::thread::current().id(),
                    mimir_common::tracing::current_propagation_context(),
                ));
                Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
            {
                Ok((Vec::new(), Annotations::new()))
            }
            fn label_names(
                &self,
                _: &LazyContext,
                _: Option<&LabelHints>,
                _: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
            {
                Ok((Vec::new(), Annotations::new()))
            }
            fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
                Ok(())
            }
        }

        let caller_tid = std::thread::current().id();
        let fed_ctx = LazyContext {
            tenant_id: Some("tenant-a|tenant-b".to_string()),
            ..Default::default()
        };

        // 1. Traced request across 2 concurrent federated workers.
        let traced = TraceContext {
            trace_id: [0x71; 16],
            span_id: [0x72; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("fed=1".to_string()),
            baggage: Some("scope=federated".to_string()),
        };
        let rv1 = BoundedRendezvous::new();
        let seen1 = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fed1 = super::FederatedMergeQueryable::new(
            Arc::new(CaptureQueryable {
                rendezvous: Arc::clone(&rv1),
                seen: Arc::clone(&seen1),
            }),
            crate::tenantfederation::DEFAULT_TENANT_LABEL,
            0,
        )
        .with_max_concurrency(2);
        let q1 = fed1.querier(0, 1000).unwrap();
        let _ss = mimir_common::tracing::with_sync_trace_context(traced.clone(), || {
            q1.select(&fed_ctx, false, None, &[])
        });
        assert!(
            rv1.met.load(Ordering::SeqCst),
            "both tenants must run concurrently on parallel workers"
        );
        let mut records = seen1.lock().clone();
        records.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].0, "tenant-a");
        assert_eq!(records[1].0, "tenant-b");
        assert_ne!(records[0].1, caller_tid);
        assert_ne!(records[1].1, caller_tid);
        assert_ne!(records[0].1, records[1].1);
        assert_eq!(records[0].2.as_ref(), Some(&traced));
        assert_eq!(records[1].2.as_ref(), Some(&traced));

        // 2. Baggage-only request across 2 concurrent federated workers.
        let baggage_only = TraceContext {
            baggage: Some("tenant-bag=only".to_string()),
            ..TraceContext::default()
        };
        let rv2 = BoundedRendezvous::new();
        let seen2 = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let fed2 = super::FederatedMergeQueryable::new(
            Arc::new(CaptureQueryable {
                rendezvous: Arc::clone(&rv2),
                seen: Arc::clone(&seen2),
            }),
            crate::tenantfederation::DEFAULT_TENANT_LABEL,
            0,
        )
        .with_max_concurrency(2);
        let q2 = fed2.querier(0, 1000).unwrap();
        let _ss = mimir_common::tracing::with_sync_trace_context(baggage_only.clone(), || {
            q2.select(&fed_ctx, false, None, &[])
        });
        assert!(rv2.met.load(Ordering::SeqCst));
        let mut records2 = seen2.lock().clone();
        records2.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(records2.len(), 2);
        assert_eq!(records2[0].2.as_ref(), Some(&baggage_only));
        assert_eq!(records2[1].2.as_ref(), Some(&baggage_only));
    }
}
