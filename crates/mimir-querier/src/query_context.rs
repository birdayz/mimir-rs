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

/// Runs synchronous query work on a blocking-pool thread while the awaiting runtime thread keeps
/// polling, so tasks the work spawns and then waits on (series producers, streams) can make
/// progress even on a current-thread runtime. The query's task-local context and the last error
/// classification travel with the work.
pub async fn run_blocking<R, F>(work: F) -> R
where
    R: Send + 'static,
    F: FnOnce() -> R + Send + 'static,
{
    let context = mimir_proto::client::streaming::QueryContextSnapshot::capture();
    let trace_ctx = mimir_common::tracing::current_propagation_context();
    let joined = tokio::task::spawn_blocking(move || {
        let result = match trace_ctx {
            Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, || {
                context.sync_scope(work)
            }),
            None => context.sync_scope(work),
        };
        (result, crate::error_translate_queryable::take_last_error_classification())
    })
    .await;
    match joined {
        Ok((result, classification)) => {
            crate::error_translate_queryable::restore_last_error_classification(classification);
            result
        }
        Err(err) => match err.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(err) => panic!("query worker was cancelled: {err}"),
        },
    }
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

/// Operator-side counters already folded into the worker's stats.
#[derive(Default)]
struct FlushedOperatorStats {
    equivalent_samples_read: u64,
    physical_samples_read: u64,
    split_range_vectors: u32,
    seen_selector_cardinalities: usize,
    estimated_selector_cardinalities: usize,
}

pub struct TenantQueryContext {
    org_id: String,
    label_policy_hash: String,
    stats: Option<Arc<SafeStats>>,
    operator_stats: Option<mimir_proto::statspb::SafeStats>,
    flushed: std::sync::Mutex<FlushedOperatorStats>,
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
        let operator_stats = stats
            .as_ref()
            .map(|_| mimir_proto::statspb::SafeStats::new());
        Self {
            org_id: org_id.into(),
            label_policy_hash,
            stats,
            operator_stats,
            flushed: std::sync::Mutex::new(FlushedOperatorStats::default()),
        }
    }

    /// Go's selectors write into `stats.FromContext(ctx)` directly; the operators here write into
    /// their own sink, which this folds into the worker's stats. Only the growth since the last
    /// call is added, so it can be called any number of times.
    pub fn flush_stats(&self) {
        let (Some(worker), Some(operators)) = (&self.stats, &self.operator_stats) else {
            return;
        };
        let operators = operators.snapshot();
        let mut flushed = self.flushed.lock().unwrap_or_else(|e| e.into_inner());
        worker.add_equivalent_samples_read(
            operators.equivalent_samples_read - flushed.equivalent_samples_read,
        );
        worker.add_physical_samples_read(
            operators.physical_samples_read - flushed.physical_samples_read,
        );
        worker.add_split_range_vectors(
            operators.split_range_vectors - flushed.split_range_vectors,
        );
        for cardinality in &operators.seen_selector_cardinalities
            [flushed.seen_selector_cardinalities..]
        {
            worker.add_seen_selector_cardinality(cardinality.into());
        }
        for cardinality in &operators.estimated_selector_cardinalities
            [flushed.estimated_selector_cardinalities..]
        {
            worker.add_estimated_selector_cardinality(cardinality.into());
        }
        *flushed = FlushedOperatorStats {
            equivalent_samples_read: operators.equivalent_samples_read,
            physical_samples_read: operators.physical_samples_read,
            split_range_vectors: operators.split_range_vectors,
            seen_selector_cardinalities: operators.seen_selector_cardinalities.len(),
            estimated_selector_cardinalities: operators.estimated_selector_cardinalities.len(),
        };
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

    fn query_stats(&self) -> Option<mimir_proto::statspb::SafeStats> {
        self.operator_stats.clone()
    }
}

#[cfg(test)]
mod run_blocking_trace_tests {
    use super::*;

    #[tokio::test]
    async fn run_blocking_propagates_valid_trace_and_baggage_only_contexts() {
        let valid_tc = mimir_common::tracing::TraceContext {
            trace_id: [0x31; 16],
            span_id: [0x42; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=blk".to_string()),
            baggage: Some("region=west".to_string()),
        };
        let observed = mimir_common::tracing::with_trace_context(valid_tc.clone(), async {
            run_blocking(|| {
                (
                    mimir_common::tracing::current_trace_context(),
                    mimir_common::tracing::current_propagation_context(),
                )
            })
            .await
        })
        .await;
        assert_eq!(observed, (Some(valid_tc.clone()), Some(valid_tc)));

        let bag_only = mimir_common::tracing::TraceContext {
            baggage: Some("tenant=bag-only".to_string()),
            ..Default::default()
        };
        let observed_bag = mimir_common::tracing::with_trace_context(bag_only.clone(), async {
            run_blocking(|| {
                (
                    mimir_common::tracing::current_trace_context(),
                    mimir_common::tracing::current_propagation_context(),
                )
            })
            .await
        })
        .await;
        assert_eq!(observed_bag, (None, Some(bag_only)));
    }
}
