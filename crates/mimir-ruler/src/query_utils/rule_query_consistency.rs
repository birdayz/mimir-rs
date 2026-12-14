//! Read-consistency helpers for rule evaluation queries.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/rule_query_consistency.go.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;

use mimir_promql::engine::storage::SeriesSet;
use mimir_promql::engine::storage::{Querier, SelectHints};
use mimir_promql::engine::Queryable;
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

pub const ALERT_FOR_STATE_METRIC_NAME: &str = "ALERTS_FOR_STATE";
pub const READ_CONSISTENCY_HEADER: &str = "X-Read-Consistency";
pub const READ_CONSISTENCY_MAX_DELAY_HEADER: &str = "X-Read-Consistency-Max-Delay";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadConsistency {
    pub level: Option<crate::query_utils::ReadConsistencyLevel>,
    pub max_delay: Option<Duration>,
}

pub fn wrap_query_func_with_read_consistency<F>(
    ctx: &crate::query_utils::QueryContext,
    max_delay: Duration,
    query: F,
) -> Result<mimir_promql::engine::Vector, String>
where
    F: FnOnce(&crate::query_utils::QueryContext) -> Result<mimir_promql::engine::Vector, String>,
{
    let mut ctx = ctx.clone();
    if !ctx.rule_detail.no_dependency_rules {
        ctx.read_consistency = Some(crate::query_utils::ReadConsistencyLevel::Strong);
    } else if max_delay > Duration::ZERO {
        ctx.read_consistency_max_delay = Some(max_delay);
    }
    query(&ctx)
}

pub fn is_querying_alerts_for_state_metric(metric_name: &str, matchers: &[LabelMatcher]) -> bool {
    if metric_name == ALERT_FOR_STATE_METRIC_NAME {
        return true;
    }
    matchers
        .iter()
        .any(|matcher| matcher.name == METRIC_NAME && matcher.matches(ALERT_FOR_STATE_METRIC_NAME))
}

pub fn force_strong_read_consistency_if_querying_alerts_for_state_metric(
    ctx: &crate::query_utils::QueryContext,
    matchers: &[LabelMatcher],
) -> crate::query_utils::QueryContext {
    if is_querying_alerts_for_state_metric("", matchers) {
        let mut ctx = ctx.clone();
        ctx.read_consistency = Some(crate::query_utils::ReadConsistencyLevel::Strong);
        return ctx;
    }
    ctx.clone()
}

pub struct ReadConsistencyQueryable<Q> {
    inner: Q,
}

impl<Q> ReadConsistencyQueryable<Q> {
    pub fn new(inner: Q) -> Self {
        Self { inner }
    }
}

pub fn wrap_queryable_with_read_consistency<Q>(queryable: Q) -> ReadConsistencyQueryable<Q> {
    ReadConsistencyQueryable::new(queryable)
}

impl<Q: Queryable> Queryable for ReadConsistencyQueryable<Q> {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(ReadConsistencyQuerier {
            inner: self.inner.querier(mint, maxt)?,
        }))
    }
}

pub struct ReadConsistencyQuerier {
    inner: Box<dyn Querier>,
}

impl Querier for ReadConsistencyQuerier {
    fn select(&self, sort_series: bool, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.inner.select(sort_series, matchers)
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.inner.select_with_hints(sort_series, hints, matchers)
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

pub fn parse_read_consistency_level(
    value: &str,
) -> Option<crate::query_utils::ReadConsistencyLevel> {
    match value {
        "strong" => Some(crate::query_utils::ReadConsistencyLevel::Strong),
        "eventual" => Some(crate::query_utils::ReadConsistencyLevel::Eventual),
        _ => None,
    }
}

pub fn is_alerts_for_state_matcher(matcher: &LabelMatcher) -> bool {
    matcher.name == METRIC_NAME && matcher.match_type != MatchType::RegexNotMatch
}

pub fn apply_read_consistency_for_rule(
    ctx: &crate::query_utils::QueryContext,
    max_delay: Duration,
) -> crate::query_utils::QueryContext {
    let mut ctx = ctx.clone();
    if !ctx.rule_detail.no_dependency_rules {
        ctx.read_consistency = Some(crate::query_utils::ReadConsistencyLevel::Strong);
    } else if max_delay > Duration::ZERO {
        ctx.read_consistency_max_delay = Some(max_delay);
    }
    ctx
}

pub fn apply_read_consistency_for_selector(
    ctx: &crate::query_utils::QueryContext,
    selector_query: &str,
) -> crate::query_utils::QueryContext {
    let (expr, err) = mimir_promql::parse_expr(selector_query);
    let (Some(expr), Ok(())) = (expr, err) else {
        return ctx.clone();
    };
    let mut matchers: Vec<LabelMatcher> = Vec::new();
    mimir_promql::ast::inspect(&expr, |node, _path| {
        if let mimir_promql::ast::Expr::VectorSelector(vs) = node {
            if !vs.name.is_empty() {
                if let Ok(m) = LabelMatcher::new(MatchType::Equal, METRIC_NAME, vs.name.as_str()) {
                    matchers.push(m);
                }
            }
            matchers.extend(vs.label_matchers.iter().cloned());
        }
        Ok(())
    });
    force_strong_read_consistency_if_querying_alerts_for_state_metric(ctx, &matchers)
}

pub fn inject_read_consistency_headers(
    ctx: &crate::query_utils::QueryContext,
    headers: &mut BTreeMap<String, String>,
) {
    if let Some(level) = ctx.read_consistency {
        headers.insert(READ_CONSISTENCY_HEADER.to_string(), level.as_str().to_string());
    }
    if let Some(delay) = ctx.read_consistency_max_delay {
        if !delay.is_zero() {
            headers.insert(
                READ_CONSISTENCY_MAX_DELAY_HEADER.to_string(),
                mimir_config::format_go_duration(delay.as_nanos().min(i64::MAX as u128) as i64),
            );
        }
    }
}

pub struct ReadConsistencyRuleQueryable<Q> {
    pub inner: Q,
    pub max_delay: Duration,
}

impl<Q> ReadConsistencyRuleQueryable<Q> {
    pub fn new(inner: Q, max_delay: Duration) -> Self {
        Self { inner, max_delay }
    }
}

#[async_trait]
impl<Q: crate::query::RuleQueryable> crate::query::RuleQueryable for ReadConsistencyRuleQueryable<Q> {
    async fn instant_query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<crate::query::QueryResult, String> {
        self.instant_query_with_context(&crate::query_utils::QueryContext::default(), query, timestamp_ms)
            .await
    }

    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        self.inner.failed_query_reason(err)
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<crate::query::RuleSeries>, String> {
        self.select_series_with_context(&crate::query_utils::QueryContext::default(), query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<crate::query::RuleSeries>, String> {
        self.select_series_for_tenant_with_context(
            &crate::query_utils::QueryContext::default(),
            tenant,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<crate::query::QueryResult, String> {
        self.instant_query_for_tenant_with_context(
            &crate::query_utils::QueryContext::default(),
            tenant,
            source_tenants,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<crate::query::QueryResult, String> {
        let updated = apply_read_consistency_for_rule(ctx, self.max_delay);
        self.inner
            .instant_query_with_context(&updated, query, timestamp_ms)
            .await
    }

    async fn instant_query_for_tenant_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<crate::query::QueryResult, String> {
        let updated = apply_read_consistency_for_rule(ctx, self.max_delay);
        self.inner
            .instant_query_for_tenant_with_context(&updated, tenant, source_tenants, query, timestamp_ms)
            .await
    }

    async fn select_series_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<crate::query::RuleSeries>, String> {
        let updated = apply_read_consistency_for_selector(ctx, query);
        self.inner
            .select_series_with_context(&updated, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<crate::query::RuleSeries>, String> {
        let updated = apply_read_consistency_for_selector(ctx, query);
        self.inner
            .select_series_for_tenant_with_context(&updated, tenant, query, timestamp_ms)
            .await
    }
}
