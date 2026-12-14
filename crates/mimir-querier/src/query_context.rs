//! The request context the querier evaluates MQE queries with: Go's `context.Context` carrying
//! the org ID (`user.InjectOrgID`), the label policies and the query stats (`stats.FromContext`).

use std::sync::Arc;

use mimir_streamingpromql::planning::QueryContextValue;

use crate::block_streaming::StreamContext;
use crate::stats::SafeStats;

pub const QUERY_CANCEL_CONTEXT_KEY: &str = "querier.cancel";

struct QueryCancelKey;

/// Attaches the query's cancellation to a propagation context so queriers created below it can
/// abort their store-gateway streams when the query is cancelled.
pub fn with_query_cancellation(
    ctx: &mimir_common::propagation::Context,
    cancel: StreamContext,
) -> mimir_common::propagation::Context {
    ctx.with_typed_value::<QueryCancelKey, StreamContext>(QUERY_CANCEL_CONTEXT_KEY, cancel)
}

pub fn query_cancellation(ctx: &mimir_common::propagation::Context) -> Option<StreamContext> {
    ctx.typed_value::<QueryCancelKey, StreamContext>(QUERY_CANCEL_CONTEXT_KEY)
        .cloned()
}

pub const QUERY_STATS_CONTEXT_KEY: &str = "querier.stats";

struct QueryStatsKey;

pub fn with_query_stats(
    ctx: &mimir_common::propagation::Context,
    stats: Arc<SafeStats>,
) -> mimir_common::propagation::Context {
    ctx.with_typed_value::<QueryStatsKey, Arc<SafeStats>>(QUERY_STATS_CONTEXT_KEY, stats)
}

pub fn query_stats(ctx: &mimir_common::propagation::Context) -> Option<Arc<SafeStats>> {
    ctx.typed_value::<QueryStatsKey, Arc<SafeStats>>(QUERY_STATS_CONTEXT_KEY)
        .cloned()
}

pub struct TenantQueryContext {
    org_id: String,
    label_policy_hash: String,
    stats: Option<Arc<SafeStats>>,
}

impl TenantQueryContext {
    pub fn new(
        org_id: impl Into<String>,
        propagation: &mimir_common::propagation::Context,
        stats: Option<Arc<SafeStats>>,
    ) -> Self {
        let label_policy_hash = crate::labelaccess::extract_label_matchers_propagation(propagation)
            .map(|policies| if policies.is_empty() { String::new() } else { policies.hash() })
            .unwrap_or_default();
        Self {
            org_id: org_id.into(),
            label_policy_hash,
            stats,
        }
    }

    /// Go `labelaccess.getPolicyHash` on a querier: the hash of the request's label policies.
    pub fn label_policy_hash(&self) -> &str {
        &self.label_policy_hash
    }

    pub fn from_query_context(
        ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
    ) -> Option<&Self> {
        ctx.and_then(|ctx| ctx.as_any().downcast_ref::<Self>())
    }
}

impl QueryContextValue for TenantQueryContext {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn org_id(&self) -> Option<&str> {
        Some(&self.org_id)
    }

    fn add_split_range_vectors(&self, count: u32) {
        if let Some(stats) = &self.stats {
            stats.add_split_range_vectors(count);
        }
    }
}
