//! Ported from github.com/grafana/mimir/pkg/querier/labelaccess/queryable_exemplar.go

use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use super::queryable::{label_policies_to_prom_selectors, PromSelector};

#[derive(Clone, Debug, PartialEq)]
pub struct Exemplar {
    pub labels: Labels,
    pub value: f64,
    pub timestamp_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    pub series_labels: Labels,
    pub exemplars: Vec<Exemplar>,
}

pub trait ExemplarQuerier {
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String>;
}

pub struct LabelAccessExemplarQuerier<Q> {
    selectors: Vec<PromSelector>,
    upstream: Q,
}

impl<Q> LabelAccessExemplarQuerier<Q> {
    pub fn new(selectors: Vec<PromSelector>, upstream: Q) -> Self {
        Self {
            selectors,
            upstream,
        }
    }

    pub fn selectors(&self) -> &[PromSelector] {
        &self.selectors
    }
}

impl<Q: ExemplarQuerier> LabelAccessExemplarQuerier<Q> {
    pub fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<QueryResult>, String> {
        if self.selectors.is_empty() {
            return self.upstream.select(start_ms, end_ms, matchers);
        }
        if self.selectors.len() == 1 {
            let mut merged = matchers.to_vec();
            for matcher_set in &mut merged {
                for matcher in &self.selectors[0].matchers {
                    if !matcher_set.contains(matcher) {
                        matcher_set.push(matcher.clone());
                    }
                }
            }
            return self.upstream.select(start_ms, end_ms, &merged);
        }
        let results = self.upstream.select(start_ms, end_ms, matchers)?;
        Ok(results
            .into_iter()
            .filter(|result| {
                self.selectors
                    .iter()
                    .any(|selector| selector.matches(&result.series_labels))
            })
            .collect())
    }
}

/// Port of `labelAccessExemplarQueryable.ExemplarQuerier`: the policy set and org ID come from
/// the request context before the upstream querier is created.
pub fn wrap_exemplar_querier<Q>(
    ctx: &mimir_common::propagation::Context,
    tenant_id: Option<&str>,
    next: impl FnOnce() -> Result<Q, String>,
) -> Result<LabelAccessExemplarQuerier<Q>, String> {
    let selectors =
        super::queryable::selectors_from_context(ctx, tenant_id).map_err(|err| err.to_string())?;
    Ok(LabelAccessExemplarQuerier::new(selectors, next()?))
}

pub fn policies_to_selectors(policies: &[super::propagation::LabelPolicy]) -> Vec<PromSelector> {
    label_policies_to_prom_selectors(policies)
}
