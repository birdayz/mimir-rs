//! Ported from github.com/grafana/mimir/pkg/querier/labelaccess/queryable.go

use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use super::propagation::{LabelPolicy, LabelPolicySet};

pub trait LabelQuerier {
    fn label_values(&self, name: &str, matchers: &[LabelMatcher]) -> Result<Vec<String>, String>;
    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String>;
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromSelector {
    pub matchers: Vec<LabelMatcher>,
}

impl PromSelector {
    pub fn matches(&self, labels: &Labels) -> bool {
        self.matchers
            .iter()
            .all(|matcher| matcher.matches(labels.get(&matcher.name)))
    }
}

impl std::fmt::Display for PromSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let matchers: Vec<String> = self.matchers.iter().map(ToString::to_string).collect();
        write!(f, "{{{}}}", matchers.join(", "))
    }
}

pub fn label_policies_to_prom_selectors(policies: &[LabelPolicy]) -> Vec<PromSelector> {
    policies
        .iter()
        .map(|policy| PromSelector {
            matchers: policy.selector.clone(),
        })
        .collect()
}

pub fn merge_matchers(matchers: &[LabelMatcher], extra: &[LabelMatcher]) -> Vec<LabelMatcher> {
    let mut merged = matchers.to_vec();
    for candidate in extra {
        if !merged.iter().any(|existing| existing == candidate) {
            merged.push(candidate.clone());
        }
    }
    merged
}

pub struct LabelAccessQuerier<Q> {
    querier: Q,
    policies: LabelPolicySet,
    tenant_id: String,
}

impl<Q> LabelAccessQuerier<Q> {
    pub fn new(querier: Q, policies: LabelPolicySet, tenant_id: impl Into<String>) -> Self {
        Self {
            querier,
            policies,
            tenant_id: tenant_id.into(),
        }
    }

    pub fn selectors(&self) -> Vec<PromSelector> {
        self.policies
            .get(&self.tenant_id)
            .map(label_policies_to_prom_selectors)
            .unwrap_or_default()
    }
}

impl<Q: LabelQuerier> LabelAccessQuerier<Q> {
    pub fn label_values(
        &self,
        name: &str,
        matchers: &[LabelMatcher],
    ) -> Result<Vec<String>, String> {
        let selectors = self.selectors();
        if selectors.is_empty() {
            return self.querier.label_values(name, matchers);
        }
        if selectors.len() == 1 {
            let merged = merge_matchers(matchers, &selectors[0].matchers);
            return self.querier.label_values(name, &merged);
        }
        let mut values = std::collections::BTreeSet::new();
        for selector in selectors {
            let merged = merge_matchers(matchers, &selector.matchers);
            let batch = self.querier.label_values(name, &merged).map_err(|err| {
                format!("unable to get label values for {name} with selector {selector}: {err}")
            })?;
            values.extend(batch);
        }
        Ok(values.into_iter().collect())
    }

    pub fn label_names(&self, matchers: &[LabelMatcher]) -> Result<Vec<String>, String> {
        let selectors = self.selectors();
        if selectors.is_empty() {
            return self.querier.label_names(matchers);
        }
        if selectors.len() == 1 {
            let merged = merge_matchers(matchers, &selectors[0].matchers);
            return self.querier.label_names(&merged);
        }
        let mut names = std::collections::BTreeSet::new();
        for selector in selectors {
            let merged = merge_matchers(matchers, &selector.matchers);
            let batch = self.querier.label_names(&merged).map_err(|err| {
                format!("unable to get label names with selector {selector}: {err}")
            })?;
            names.extend(batch);
        }
        Ok(names.into_iter().collect())
    }
}

pub struct LabelAccessSeriesSet<S> {
    selectors: Vec<PromSelector>,
    upstream: Vec<S>,
    index: usize,
    current: Option<S>,
}

impl<S: Clone> LabelAccessSeriesSet<S> {
    pub fn new(selectors: Vec<PromSelector>, upstream: Vec<S>) -> Self {
        Self {
            selectors,
            upstream,
            index: 0,
            current: None,
        }
    }

    pub fn next(&mut self, labels: impl Fn(&S) -> Labels) -> bool {
        while let Some(series) = self.upstream.get(self.index) {
            self.index += 1;
            let series_labels = labels(series);
            if self.selectors.is_empty()
                || self
                    .selectors
                    .iter()
                    .any(|selector| selector.matches(&series_labels))
            {
                self.current = Some(series.clone());
                return true;
            }
        }
        self.current = None;
        false
    }

    pub fn at(&self) -> Option<&S> {
        self.current.as_ref()
    }
}

/// Storage `Queryable` wrapper (`WrapQueryable`) enforcing the label access control policies
/// carried by the request context on `Select`, `LabelValues`, and `LabelNames`, including
/// `skipPreviousSeries` protection when LBAC filters out series from a streaming upstream
/// `SeriesSet`.
pub struct LabelAccessQueryable {
    upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
}

impl LabelAccessQueryable {
    pub fn new(upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>) -> Self {
        Self { upstream }
    }
}

pub fn wrap_queryable(
    upstream: std::sync::Arc<dyn mimir_storage::lazyquery::Queryable>,
) -> std::sync::Arc<dyn mimir_storage::lazyquery::Queryable> {
    std::sync::Arc::new(LabelAccessQueryable::new(upstream))
}

/// Port of `labelAccessQuerier.selectors`: the policy set must be present in the context and
/// the org ID selects the instance policies.
pub fn selectors_from_context(
    ctx: &mimir_common::propagation::Context,
    tenant_id: Option<&str>,
) -> Result<Vec<PromSelector>, mimir_storage::series::StorageError> {
    let policies = super::propagation::extract_label_matchers_propagation(ctx)
        .map_err(mimir_storage::series::StorageError::new)?;
    let Some(instance_name) = tenant_id else {
        return Err(mimir_storage::series::StorageError::new(
            mimir_common::tenant::TenantError::NoOrgID,
        ));
    };
    Ok(policies
        .get(instance_name)
        .map(label_policies_to_prom_selectors)
        .unwrap_or_default())
}

impl mimir_storage::lazyquery::Queryable for LabelAccessQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        Ok(Box::new(LabelAccessStorageQuerier {
            upstream: self.upstream.querier(mint, maxt)?,
        }))
    }
}

pub struct LabelAccessStorageQuerier {
    upstream: Box<dyn mimir_storage::lazyquery::Querier>,
}

impl Drop for LabelAccessStorageQuerier {
    fn drop(&mut self) {
        let _ = self.upstream.close();
    }
}

impl LabelAccessStorageQuerier {
    pub fn new(upstream: Box<dyn mimir_storage::lazyquery::Querier>) -> Self {
        Self { upstream }
    }

    fn selectors_for(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
    ) -> Result<Vec<PromSelector>, mimir_storage::series::StorageError> {
        selectors_from_context(&ctx.propagation, ctx.tenant_id.as_deref())
    }
}

impl mimir_storage::lazyquery::Querier for LabelAccessStorageQuerier {
    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        sort_series: bool,
        hints: Option<&mimir_storage::lazyquery::SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        let selectors = match self.selectors_for(ctx) {
            Ok(selectors) => selectors,
            Err(err) => {
                return Box::new(LabelAccessStorageSeriesSet {
                    upstream: Box::new(
                        mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()),
                    ),
                    selectors: Vec::new(),
                    current: None,
                    err: Some(err),
                })
            }
        };
        if selectors.is_empty() {
            return self.upstream.select(ctx, sort_series, hints, matchers);
        }
        if selectors.len() == 1 {
            let merged = merge_matchers(matchers, &selectors[0].matchers);
            let inner = self.upstream.select(ctx, sort_series, hints, &merged);
            return Box::new(LabelAccessStorageSeriesSet::new(inner, selectors));
        }
        let inner = self.upstream.select(ctx, sort_series, hints, matchers);
        Box::new(LabelAccessStorageSeriesSet::new(inner, selectors))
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
        let selectors = self.selectors_for(ctx)?;
        if selectors.is_empty() {
            return self.upstream.label_values(ctx, name, hints, matchers);
        }
        if selectors.len() == 1 {
            let merged = merge_matchers(matchers, &selectors[0].matchers);
            return self.upstream.label_values(ctx, name, hints, &merged);
        }
        let mut values = std::collections::BTreeSet::new();
        let mut warnings = mimir_storage::series::Annotations::new();
        for selector in selectors {
            let merged = merge_matchers(matchers, &selector.matchers);
            let (batch, w) = self
                .upstream
                .label_values(ctx, name, hints, &merged)
                .map_err(|err| {
                    mimir_storage::series::StorageError::new(
                        mimir_common::errors::WrappedError::from_arc(
                            format!(
                                "unable to get label values for {name} with selector {selector}"
                            ),
                            err.into_arc(),
                        ),
                    )
                })?;
            values.extend(batch);
            warnings.merge(&w);
        }
        Ok((values.into_iter().collect(), warnings))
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
        let selectors = self.selectors_for(ctx)?;
        if selectors.is_empty() {
            return self.upstream.label_names(ctx, hints, matchers);
        }
        if selectors.len() == 1 {
            let merged = merge_matchers(matchers, &selectors[0].matchers);
            return self.upstream.label_names(ctx, hints, &merged);
        }
        let mut names = std::collections::BTreeSet::new();
        let mut warnings = mimir_storage::series::Annotations::new();
        for selector in selectors {
            let merged = merge_matchers(matchers, &selector.matchers);
            let (batch, w) = self
                .upstream
                .label_names(ctx, hints, &merged)
                .map_err(|err| {
                    mimir_storage::series::StorageError::new(
                        mimir_common::errors::WrappedError::from_arc(
                            format!("unable to get label names with selector {selector}"),
                            err.into_arc(),
                        ),
                    )
                })?;
            names.extend(batch);
            warnings.merge(&w);
        }
        Ok((names.into_iter().collect(), warnings))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.upstream.close()
    }
}

/// Filtering `SeriesSet` enforcing LBAC selectors and draining skipped streaming
/// series iterators (`skipPreviousSeries`) so downstream streaming readers never desync.
pub struct LabelAccessStorageSeriesSet {
    upstream: Box<dyn mimir_storage::series::SeriesSet>,
    selectors: Vec<PromSelector>,
    current: Option<std::sync::Arc<dyn mimir_storage::series::Series>>,
    err: Option<mimir_storage::series::StorageError>,
}

impl LabelAccessStorageSeriesSet {
    pub fn new(
        upstream: Box<dyn mimir_storage::series::SeriesSet>,
        selectors: Vec<PromSelector>,
    ) -> Self {
        Self {
            upstream,
            selectors,
            current: None,
            err: None,
        }
    }
}

struct SkipPreviousSeries {
    series_to_skip: Vec<std::sync::Arc<dyn mimir_storage::series::Series>>,
    inner: std::sync::Arc<dyn mimir_storage::series::Series>,
}

impl mimir_storage::series::Series for SkipPreviousSeries {
    fn labels(&self) -> Labels {
        self.inner.labels()
    }

    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        for series in &self.series_to_skip {
            let iter = series.iterator();
            if let Some(err) = iter.err() {
                return mimir_storage::series::new_err_iterator(err);
            }
        }
        self.inner.iterator()
    }
}

impl mimir_storage::series::SeriesSet for LabelAccessStorageSeriesSet {
    fn next(&mut self) -> bool {
        if self.err.is_some() {
            self.current = None;
            return false;
        }
        let mut series_to_skip = Vec::new();
        while self.upstream.next() {
            let Some(series) = self.upstream.at() else {
                continue;
            };
            let labels = series.labels();
            if self.selectors.is_empty()
                || self
                    .selectors
                    .iter()
                    .any(|selector| selector.matches(&labels))
            {
                self.current = Some(if series_to_skip.is_empty() {
                    series
                } else {
                    std::sync::Arc::new(SkipPreviousSeries {
                        series_to_skip,
                        inner: series,
                    })
                });
                return true;
            }
            series_to_skip.push(series);
        }
        self.current = None;
        false
    }

    fn at(&mut self) -> Option<std::sync::Arc<dyn mimir_storage::series::Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone().or_else(|| self.upstream.err())
    }

    fn warnings(&self) -> mimir_storage::series::Annotations {
        self.upstream.warnings()
    }
}
