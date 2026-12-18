//! Mimir Query Engine (MQE) public entry point.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mimir_promql::ValueType;
use mimir_proto::client::streaming::{
    InflightMemoryConsumptionTracker, MemoryConsumptionTracker, QueryMetrics,
};

use crate::evaluator::{Evaluator, NodeEvaluationRequest};
use crate::expression::build_plan_with_extensions;
pub use crate::expression::{EngineOptions, QueryLimits};
use crate::materialize::{
    materialize_node, CustomMaterializerFn, MaterializeContext, MaterializedOperator, Queryable,
};
pub use crate::operators::selectors::MemoryStorage;
use crate::operators::selectors::Storage;

/// Deregisters a tracker created by `Engine` if query construction exits before the tracker
/// is handed to `Query` (which owns deregistration from then on).
struct DeregisterTrackerOnDrop {
    factory: Arc<InflightMemoryConsumptionTracker>,
    tracker: Arc<MemoryConsumptionTracker>,
    armed: bool,
}

impl DeregisterTrackerOnDrop {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DeregisterTrackerOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.factory.deregister(&self.tracker);
        }
    }
}

pub trait IntoStorage {
    fn into_storage(self) -> Arc<dyn Storage>;
}

impl<T: Storage + 'static> IntoStorage for T {
    fn into_storage(self) -> Arc<dyn Storage> {
        Arc::new(self)
    }
}

impl<T: Storage + 'static> IntoStorage for Arc<T> {
    fn into_storage(self) -> Arc<dyn Storage> {
        self
    }
}

impl IntoStorage for Arc<dyn Storage> {
    fn into_storage(self) -> Arc<dyn Storage> {
        self
    }
}
use crate::planning::{Node, NodeType, QueryParameters, QueryPlan};
use crate::query::Query;
use crate::types::{MimirQueryOpts, QueryTimeRange};

pub const DEFAULT_LOOKBACK_DELTA_MS: i64 = 5 * 60 * 1000;

#[derive(Clone)]
pub struct QueryPlanner {
    options: EngineOptions,
    active_query_tracker: Arc<dyn QueryTracker>,
    metrics_tracker: Option<crate::planning::metrics::MetricsTracker>,
    plan_stage_latency: Option<prometheus::HistogramVec>,
    generated_plans: Option<prometheus::CounterVec>,
    extensions: crate::planning::PlannerExtensions,
}

impl QueryPlanner {
    pub fn new(options: EngineOptions) -> Self {
        let const_labels = options.metrics_const_labels.clone();
        let (metrics_tracker, plan_stage_latency, generated_plans) = if let Some(registry) =
            options.metrics_registry.as_ref()
        {
            let passes = crate::planning::metrics::OptimizationPassMetrics::new(
                registry,
                &const_labels,
                crate::planning::metrics::EnabledOptimizationPasses {
                    reduce_matchers: options.enable_reduce_matchers,
                    eliminate_deduplicate_and_merge: options.enable_eliminate_deduplicate_and_merge,
                    remove_statically_empty_expressions: options
                        .enable_remove_statically_empty_expressions,
                    common_subexpression_elimination: options
                        .enable_common_subexpression_elimination,
                    multi_aggregation: options.enable_multi_aggregation
                        && options.enable_common_subexpression_elimination,
                },
            );
            let tracker = crate::planning::metrics::new_metrics_tracker_with_const_labels(
                registry,
                const_labels.clone(),
            )
            .with_optimization_passes(passes);
            let stage_latency = prometheus::HistogramVec::new(
                prometheus::HistogramOpts::new(
                    "cortex_mimir_query_engine_plan_stage_latency_seconds",
                    "Latency of each stage of the query planning process.",
                )
                .const_labels(const_labels.clone()),
                &["stage_type", "stage"],
            )
            .ok()
            .inspect(|m| {
                let _ = registry.register(Box::new(m.clone()));
            });
            let plans = prometheus::CounterVec::new(
                prometheus::Opts::new(
                    "cortex_mimir_query_engine_plans_generated_total",
                    "Total number of query plans generated.",
                )
                .const_labels(const_labels),
                &["version"],
            )
            .ok()
            .inspect(|m| {
                let _ = registry.register(Box::new(m.clone()));
            });
            (Some(tracker), stage_latency, plans)
        } else {
            (None, None, None)
        };
        let mut extensions = crate::planning::PlannerExtensions::default();
        if options.range_vector_splitting.enabled {
            match crate::optimize::plan::rangevectorsplitting::planning::OptimizationPass::new(
                options.range_vector_splitting.split_interval,
                options.range_vector_splitting.enable_subquery_splitting,
                options.metrics_registry.as_ref(),
                &options.metrics_const_labels,
            ) {
                Ok(pass) => extensions.range_vector_splitting = Some(Arc::new(pass)),
                Err(err) => {
                    tracing::warn!(%err, "failed to register range vector splitting metrics")
                }
            }
        }
        Self {
            options,
            active_query_tracker: Arc::new(NoopQueryTracker),
            metrics_tracker,
            plan_stage_latency,
            generated_plans,
            extensions,
        }
    }

    /// Go `NewQueryPlanner`, including its option validation.
    pub fn try_new(options: EngineOptions) -> Result<Self, String> {
        options.validate_range_vector_splitting()?;
        Ok(Self::new(options))
    }

    /// Go `RegisterASTOptimizationPass`: runs after the built-in AST passes, in registration
    /// order.
    pub fn register_ast_optimization_pass(
        &mut self,
        pass: Arc<dyn crate::planning::AstOptimizationPass>,
    ) {
        self.extensions.ast_passes.push(pass);
    }

    /// Go `RegisterQueryPlanOptimizationPass`: runs after the built-in plan passes, in
    /// registration order.
    pub fn register_query_plan_optimization_pass(
        &mut self,
        pass: Arc<dyn crate::planning::QueryPlanOptimizationPass>,
    ) {
        self.extensions.plan_passes.push(pass);
    }

    /// Go `NewQueryPlanner(opts, versionProvider)`.
    pub fn set_query_plan_version_provider(
        &mut self,
        provider: Arc<dyn crate::planning::QueryPlanVersionProvider>,
    ) {
        self.extensions.version_provider = Some(provider);
    }

    pub fn with_active_query_tracker(mut self, tracker: Arc<dyn QueryTracker>) -> Self {
        self.active_query_tracker = tracker;
        self
    }

    pub fn set_active_query_tracker(&mut self, tracker: Arc<dyn QueryTracker>) {
        self.active_query_tracker = tracker;
    }

    pub fn options(&self) -> &EngineOptions {
        &self.options
    }

    /// The option combinations Go `NewQueryPlanner` rejects.
    pub fn validate_options(&self) -> Result<(), String> {
        let o = &self.options;
        if o.enable_subset_selector_elimination && !o.enable_common_subexpression_elimination {
            return Err("cannot enable subset selector elimination without common subexpression elimination".into());
        }
        if o.enable_range_query_range_vector_cse && !o.enable_common_subexpression_elimination {
            return Err("cannot enable range query range vector common subexpression elimination without common subexpression elimination".into());
        }
        if o.enable_multi_aggregation && !o.enable_common_subexpression_elimination {
            return Err(
                "cannot enable multi-aggregation without common subexpression elimination".into(),
            );
        }
        Ok(())
    }

    pub fn new_query_plan(
        &self,
        expression: &str,
        time_range: QueryTimeRange,
        lookback_delta_ms: i64,
        enable_delayed_name_removal: bool,
        explain: Vec<String>,
    ) -> Result<QueryPlan, String> {
        self.new_query_plan_with_context(
            expression,
            time_range,
            lookback_delta_ms,
            enable_delayed_name_removal,
            explain,
            None,
        )
    }

    pub fn new_query_plan_with_context(
        &self,
        expression: &str,
        time_range: QueryTimeRange,
        lookback_delta_ms: i64,
        enable_delayed_name_removal: bool,
        explain: Vec<String>,
        ctx: Option<&crate::planning::QueryContext>,
    ) -> Result<QueryPlan, String> {
        let tracking_id = self
            .active_query_tracker
            .insert(expression, "planning", time_range)?;
        let stage_latency = self.plan_stage_latency.clone();
        let result =
            crate::planning::metrics::with_metrics_tracker(self.metrics_tracker.clone(), || {
                build_plan_with_extensions(
                    expression,
                    time_range,
                    lookback_delta_ms,
                    enable_delayed_name_removal,
                    explain,
                    &self.options,
                    &self.extensions,
                    ctx,
                    &mut |stage_type, stage, elapsed| {
                        if let Some(metric) = &stage_latency {
                            metric
                                .with_label_values(&[stage_type, stage])
                                .observe(elapsed.as_secs_f64());
                        }
                    },
                )
            });
        self.active_query_tracker.delete(tracking_id);
        if let Ok(plan) = &result {
            if let Some(metric) = &self.generated_plans {
                metric.with_label_values(&[&plan.version.to_string()]).inc();
            }
        }
        result
    }
}

impl Default for QueryPlanner {
    fn default() -> Self {
        Self::new(EngineOptions::default())
    }
}

pub trait NodeMaterializer: Send + Sync {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        context: &MaterializeContext,
    ) -> Result<MaterializedOperator, crate::types::Error>;
}

impl<F> NodeMaterializer for F
where
    F: Fn(
            &dyn Node,
            QueryTimeRange,
            &MaterializeContext,
        ) -> Result<MaterializedOperator, crate::types::Error>
        + Send
        + Sync,
{
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        context: &MaterializeContext,
    ) -> Result<MaterializedOperator, crate::types::Error> {
        self(node, time_range, context)
    }
}

pub trait QueryTracker: Send + Sync {
    fn insert(
        &self,
        _query: &str,
        _stage: &str,
        _time_range: QueryTimeRange,
    ) -> Result<u64, String> {
        Ok(0)
    }

    fn delete(&self, _id: u64) {}
}

#[derive(Clone, Debug, Default)]
pub struct NoopQueryTracker;

impl QueryTracker for NoopQueryTracker {}

pub struct Engine {
    options: EngineOptions,
    limits: QueryLimits,
    planner: QueryPlanner,
    memory_tracker_factory: Arc<InflightMemoryConsumptionTracker>,
    active_query_tracker: Arc<dyn QueryTracker>,
    materializers: Arc<Mutex<HashMap<NodeType, Arc<dyn NodeMaterializer>>>>,
    query_metrics: Option<Arc<QueryMetrics>>,
    timeout: Option<Duration>,
    default_lookback_delta_ms: i64,
    metrics: EngineMetrics,
}

/// Go `NewEngine` metrics: `estimatedPeakMemoryConsumption` and the range vector splitting
/// node materializer counters (rangevectorsplitting/node.go `NewMaterializer`).
#[derive(Clone, Default)]
pub struct EngineMetrics {
    pub estimated_peak_memory_consumption: Option<mimir_common::native_histogram::SingleHistogram>,
    pub range_vector_splitting_nodes_materialized_split: Option<prometheus::Counter>,
    pub range_vector_splitting_nodes_materialized_unsplit: Option<prometheus::CounterVec>,
    pub supported_queries: Option<prometheus::Counter>,
    pub unsupported_queries: Option<prometheus::CounterVec>,
}

impl EngineMetrics {
    pub fn new(
        registry: &prometheus::Registry,
        const_labels: &HashMap<String, String>,
    ) -> Result<Self, String> {
        let peak = mimir_common::native_histogram::SingleHistogram::new(
            mimir_common::native_histogram::HistogramOpts::new(
                "cortex_mimir_query_engine_estimated_query_peak_memory_consumption",
                "Estimated peak memory consumption of each query (in bytes)",
            )
            .const_labels(const_labels.clone())
            .native(1.1, 0, Duration::ZERO),
        )
        .map_err(|e| e.to_string())?;
        let split = prometheus::Counter::with_opts(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_split_total",
                "Total number of range vector splitting nodes materialized as split operators.",
            )
            .const_labels(const_labels.clone()),
        )
        .map_err(|e| e.to_string())?;
        let unsplit = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_range_vector_splitting_nodes_materialized_unsplit_total",
                "Total number of range vector splitting nodes that fell back to unsplit execution at materialize time.",
            )
            .const_labels(const_labels.clone()),
            &["reason"],
        )
        .map_err(|e| e.to_string())?;
        registry
            .register(Box::new(peak.clone()))
            .map_err(|e| e.to_string())?;
        registry
            .register(Box::new(split.clone()))
            .map_err(|e| e.to_string())?;
        registry
            .register(Box::new(unsplit.clone()))
            .map_err(|e| e.to_string())?;
        Ok(Self {
            estimated_peak_memory_consumption: Some(peak),
            range_vector_splitting_nodes_materialized_split: Some(split),
            range_vector_splitting_nodes_materialized_unsplit: Some(unsplit),
            supported_queries: None,
            unsupported_queries: None,
        })
    }
}

impl Clone for Engine {
    fn clone(&self) -> Self {
        Self {
            options: self.options.clone(),
            limits: self.limits.clone(),
            planner: self.planner.clone(),
            memory_tracker_factory: Arc::clone(&self.memory_tracker_factory),
            active_query_tracker: Arc::clone(&self.active_query_tracker),
            materializers: Arc::clone(&self.materializers),
            query_metrics: self.query_metrics.clone(),
            timeout: self.timeout,
            default_lookback_delta_ms: self.default_lookback_delta_ms,
            metrics: self.metrics.clone(),
        }
    }
}

impl Engine {
    pub fn new(options: EngineOptions, limits: QueryLimits) -> Result<Self, String> {
        let planner = QueryPlanner::new(options.clone());
        Self::new_with_planner(options, limits, planner)
    }

    /// Go `streamingpromql.NewEngine(opts, metrics, planner)` with a planner owned elsewhere
    /// (the ruler's engine shares the querier's planner).
    pub fn new_with_planner(
        options: EngineOptions,
        limits: QueryLimits,
        planner: QueryPlanner,
    ) -> Result<Self, String> {
        planner.validate_options()?;
        let lookback_delta_ms = if options.lookback_delta_ms == 0 {
            DEFAULT_LOOKBACK_DELTA_MS
        } else {
            options.lookback_delta_ms
        };
        let metrics = match options.metrics_registry.as_ref() {
            Some(registry) => EngineMetrics::new(registry, &options.metrics_const_labels)?,
            None => EngineMetrics::default(),
        };
        let mut materializers: HashMap<NodeType, Arc<dyn NodeMaterializer>> = HashMap::new();
        materializers.insert(
            NodeType::SplitFunctionOverRangeVector,
            Arc::new(Self::range_vector_splitting_materializer(
                &options, &metrics, None, None,
            )),
        );
        Ok(Self {
            metrics,
            options,
            limits,
            planner,
            memory_tracker_factory: InflightMemoryConsumptionTracker::new(None, None),
            active_query_tracker: Arc::new(NoopQueryTracker),
            materializers: Arc::new(Mutex::new(materializers)),
            query_metrics: None,
            timeout: None,
            default_lookback_delta_ms: lookback_delta_ms,
        })
    }

    pub fn options(&self) -> &EngineOptions {
        &self.options
    }

    pub fn limits(&self) -> &QueryLimits {
        &self.limits
    }

    pub fn planner(&self) -> &QueryPlanner {
        &self.planner
    }

    pub fn with_memory_tracker_factory(
        mut self,
        factory: Arc<InflightMemoryConsumptionTracker>,
    ) -> Self {
        self.memory_tracker_factory = factory;
        self
    }

    pub fn set_memory_tracker_factory(&mut self, factory: Arc<InflightMemoryConsumptionTracker>) {
        self.memory_tracker_factory = factory;
    }

    pub fn memory_tracker_factory(&self) -> Arc<InflightMemoryConsumptionTracker> {
        Arc::clone(&self.memory_tracker_factory)
    }

    pub fn with_active_query_tracker(mut self, tracker: Arc<dyn QueryTracker>) -> Self {
        self.active_query_tracker = Arc::clone(&tracker);
        self.planner = self.planner.with_active_query_tracker(tracker);
        self
    }

    pub fn set_active_query_tracker(&mut self, tracker: Arc<dyn QueryTracker>) {
        self.active_query_tracker = Arc::clone(&tracker);
        self.planner.set_active_query_tracker(tracker);
    }

    pub fn active_query_tracker(&self) -> Arc<dyn QueryTracker> {
        Arc::clone(&self.active_query_tracker)
    }

    pub fn with_query_metrics(mut self, metrics: Arc<QueryMetrics>) -> Self {
        self.query_metrics = Some(metrics);
        self
    }

    pub fn set_query_metrics(&mut self, metrics: Arc<QueryMetrics>) {
        self.query_metrics = Some(metrics);
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn set_timeout(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
    }

    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    fn range_vector_splitting_materializer(
        options: &EngineOptions,
        metrics: &EngineMetrics,
        cache: Option<crate::optimize::plan::rangevectorsplitting::planning::CacheFactory>,
        time_now: Option<crate::optimize::plan::rangevectorsplitting::planning::TimeNow>,
    ) -> crate::optimize::plan::rangevectorsplitting::planning::Materializer {
        crate::optimize::plan::rangevectorsplitting::planning::Materializer::new(
            options.range_vector_splitting.enabled,
            options.range_vector_splitting.split_interval,
            options.range_vector_splitting.enable_subquery_splitting,
            time_now,
            cache,
            metrics
                .range_vector_splitting_nodes_materialized_split
                .clone(),
            metrics
                .range_vector_splitting_nodes_materialized_unsplit
                .clone(),
        )
    }

    /// Go `NewEngine` with `opts.RangeVectorSplitting.Enabled`: the SplitFunctionCall
    /// materializer reads and writes `cache`.
    pub fn set_range_vector_splitting_cache(
        &self,
        cache: crate::optimize::plan::rangevectorsplitting::planning::CacheFactory,
        time_now: Option<crate::optimize::plan::rangevectorsplitting::planning::TimeNow>,
    ) -> Result<(), String> {
        let materializer = Self::range_vector_splitting_materializer(
            &self.options,
            &self.metrics,
            Some(cache),
            time_now,
        );
        self.materializers
            .lock()
            .map_err(|_| "node materializer registry lock poisoned".to_string())?
            .insert(
                NodeType::SplitFunctionOverRangeVector,
                Arc::new(materializer),
            );
        Ok(())
    }

    pub fn register_node_materializer(
        &self,
        node_type: NodeType,
        materializer: Arc<dyn NodeMaterializer>,
    ) -> Result<(), String> {
        let mut materializers = self
            .materializers
            .lock()
            .map_err(|_| "node materializer registry lock poisoned".to_string())?;
        if materializers.contains_key(&node_type) {
            return Err(format!(
                "materializer for node type {node_type:?} already registered"
            ));
        }
        materializers.insert(node_type, materializer);
        Ok(())
    }

    pub fn unregister_node_materializer(&self, node_type: NodeType) -> Result<(), String> {
        self.materializers
            .lock()
            .map_err(|_| "node materializer registry lock poisoned".to_string())?
            .remove(&node_type);
        Ok(())
    }

    pub fn new_instant_query(
        &self,
        storage: impl IntoStorage,
        expression: &str,
        time_ms: i64,
    ) -> Result<Query, String> {
        self.new_instant_query_with_options(storage.into_storage(), expression, time_ms, None)
    }

    pub fn new_instant_query_typed(
        &self,
        storage: impl IntoStorage,
        expression: &str,
        time_ms: i64,
    ) -> Result<Query, crate::compat::EngineError> {
        self.new_query_from_planner_typed(
            storage.into_storage(),
            expression,
            QueryTimeRange::new_instant(time_ms),
            None,
            None,
        )
    }

    pub fn new_range_query_typed(
        &self,
        storage: impl IntoStorage,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> Result<Query, crate::compat::EngineError> {
        validate_range(start_ms, end_ms, interval_ms).map_err(crate::compat::EngineError::Other)?;
        self.new_query_from_planner_typed(
            storage.into_storage(),
            expression,
            QueryTimeRange::new_range(start_ms, end_ms, interval_ms),
            None,
            None,
        )
    }

    pub fn new_instant_query_with_context_typed(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        time_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
        ctx: crate::planning::QueryContext,
    ) -> Result<Query, crate::compat::EngineError> {
        self.new_query_from_planner_typed(
            storage,
            expression,
            QueryTimeRange::new_instant(time_ms),
            query_opts,
            Some(ctx),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_range_query_with_context_typed(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
        ctx: crate::planning::QueryContext,
    ) -> Result<Query, crate::compat::EngineError> {
        validate_range(start_ms, end_ms, interval_ms).map_err(crate::compat::EngineError::Other)?;
        self.new_query_from_planner_typed(
            storage,
            expression,
            QueryTimeRange::new_range(start_ms, end_ms, interval_ms),
            query_opts,
            Some(ctx),
        )
    }

    pub fn new_instant_query_with_options(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        time_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
    ) -> Result<Query, String> {
        self.new_query_from_planner(
            storage,
            expression,
            QueryTimeRange::new_instant(time_ms),
            query_opts,
            None,
        )
    }

    /// Go `Engine.NewInstantQuery(ctx, ...)`: `ctx` reaches the planner passes and the
    /// materializers.
    pub fn new_instant_query_with_context(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        time_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
        ctx: crate::planning::QueryContext,
    ) -> Result<Query, String> {
        self.new_query_from_planner(
            storage,
            expression,
            QueryTimeRange::new_instant(time_ms),
            query_opts,
            Some(ctx),
        )
    }

    /// Go `Engine.NewRangeQuery(ctx, ...)`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_range_query_with_context(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
        ctx: crate::planning::QueryContext,
    ) -> Result<Query, String> {
        validate_range(start_ms, end_ms, interval_ms)?;
        self.new_query_from_planner(
            storage,
            expression,
            QueryTimeRange::new_range(start_ms, end_ms, interval_ms),
            query_opts,
            Some(ctx),
        )
    }

    pub fn new_range_query(
        &self,
        storage: impl IntoStorage,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
    ) -> Result<Query, String> {
        self.new_range_query_with_options(
            storage.into_storage(),
            expression,
            start_ms,
            end_ms,
            interval_ms,
            None,
        )
    }

    pub fn new_range_query_with_options(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        interval_ms: i64,
        query_opts: Option<&MimirQueryOpts>,
    ) -> Result<Query, String> {
        validate_range(start_ms, end_ms, interval_ms)?;
        self.new_query_from_planner(
            storage,
            expression,
            QueryTimeRange::new_range(start_ms, end_ms, interval_ms),
            query_opts,
            None,
        )
    }

    fn new_query_from_planner(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        time_range: QueryTimeRange,
        query_opts: Option<&MimirQueryOpts>,
        query_context: Option<crate::planning::QueryContext>,
    ) -> Result<Query, String> {
        self.new_query_from_planner_typed(
            storage,
            expression,
            time_range,
            query_opts,
            query_context,
        )
        .map_err(|error| error.to_string())
    }

    fn new_query_from_planner_typed(
        &self,
        storage: Arc<dyn Storage>,
        expression: &str,
        time_range: QueryTimeRange,
        query_opts: Option<&MimirQueryOpts>,
        query_context: Option<crate::planning::QueryContext>,
    ) -> Result<Query, crate::compat::EngineError> {
        use crate::compat::EngineError;
        let enable_delayed_name_removal = self.limits.enable_delayed_name_removal;
        let lookback_delta_ms = query_opts
            .map(|opts| opts.lookback_delta_ms())
            .filter(|value| *value > 0)
            .unwrap_or(self.default_lookback_delta_ms);
        let mut explain = self.options.explain.clone();
        if let Some(opts) = query_opts {
            for value in opts.explain() {
                let value = format!("{value:?}");
                if !explain.contains(&value) {
                    explain.push(value);
                }
            }
        }
        let plan = self
            .planner
            .new_query_plan_with_context(
                expression,
                time_range,
                lookback_delta_ms,
                enable_delayed_name_removal,
                explain,
                query_context.as_ref(),
            )
            .map_err(classify_planner_error)?;
        let parameters = plan
            .parameters
            .clone()
            .ok_or_else(|| EngineError::Other("query plan has no parameters".to_string()))?;
        let root = plan
            .root
            .ok_or_else(|| EngineError::Other("query plan has no root node".to_string()))?;
        let top_level_value_type = root.result_type().map_err(classify_planner_error)?;
        if !time_range.is_instant {
            match top_level_value_type {
                ValueType::Matrix => {
                    return Err(EngineError::Other("query expression produces a range vector, but expression for range queries must produce an instant vector or scalar".into()));
                }
                ValueType::String => {
                    return Err(EngineError::Other("query expression produces a string, but expression for range queries must produce an instant vector or scalar".into()));
                }
                _ => {}
            }
        }

        let materialization_query_id = self
            .active_query_tracker
            .insert(expression, "materialization", time_range)
            .map_err(EngineError::Other)?;
        let memory_tracker = self.memory_tracker_factory.new_memory_consumption_tracker(
            self.limits.max_estimated_memory_consumption_per_query,
            expression,
            None,
        );
        let mut deregister_on_drop = DeregisterTrackerOnDrop {
            factory: Arc::clone(&self.memory_tracker_factory),
            tracker: Arc::clone(&memory_tracker),
            armed: true,
        };
        let post_processing_context = query_context.clone();
        let materialize_result = mimir_proto::client::streaming::with_memory_tracker_sync(
            Arc::clone(&memory_tracker),
            || {
                self.materialize_root(
                    root.as_ref(),
                    parameters,
                    Arc::clone(&memory_tracker),
                    storage,
                    query_context,
                )
            },
        );
        let request = match materialize_result {
            Ok(request) => request,
            Err(error) => {
                self.active_query_tracker.delete(materialization_query_id);
                return Err(match error {
                    crate::types::Error::NotSupported(reason) => {
                        EngineError::NotSupported(strip_not_supported_prefix(reason))
                    }
                    other => EngineError::Other(other.to_string()),
                });
            }
        };
        self.active_query_tracker.delete(materialization_query_id);
        let mut evaluator = Evaluator::new(vec![request], expression)
            .map_err(|error| EngineError::Other(error.to_string()))?;
        evaluator.set_deadline(self.timeout.map(|duration| Instant::now() + duration));
        let statement_expr =
            crate::expression::parse_expression(expression).map_err(EngineError::Other)?;
        let mut query = Query::new(
            evaluator,
            statement_expr,
            expression.to_string(),
            time_range,
            top_level_value_type,
            lookback_delta_ms,
            enable_delayed_name_removal,
            self.options.enable_per_step_stats
                || query_opts.is_some_and(|opts| opts.enable_per_step_stats()),
            self.limits.max_fetched_series_per_query,
            memory_tracker,
            Arc::clone(&self.memory_tracker_factory),
            Arc::clone(&self.active_query_tracker),
        );
        deregister_on_drop.disarm();
        query.estimated_peak_memory_consumption =
            self.metrics.estimated_peak_memory_consumption.clone();
        query.post_processors = self.options.query_post_processors.0.clone();
        query.query_context = post_processing_context;
        if let Some(supported) = &self.metrics.supported_queries {
            supported.inc();
        }
        Ok(query)
    }

    /// Go `compat.NewEngineWithFallback(preferred, fallback, reg, logger)`: registers
    /// `cortex_mimir_query_engine_{supported,unsupported}_queries_total`; every query this engine
    /// accepts counts as supported.
    pub fn with_fallback_metrics(
        mut self,
        registry: &prometheus::Registry,
    ) -> Result<Self, String> {
        let supported = prometheus::Counter::with_opts(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_supported_queries_total",
                "Total number of queries that were supported by the Mimir query engine.",
            )
            .const_labels(self.options.metrics_const_labels.clone()),
        )
        .map_err(|e| e.to_string())?;
        let unsupported = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_mimir_query_engine_unsupported_queries_total",
                "Total number of queries that were not supported by the Mimir query engine and so fell back to Prometheus' engine.",
            )
            .const_labels(self.options.metrics_const_labels.clone()),
            &["reason"],
        )
        .map_err(|e| e.to_string())?;
        registry
            .register(Box::new(supported.clone()))
            .map_err(|e| e.to_string())?;
        registry
            .register(Box::new(unsupported.clone()))
            .map_err(|e| e.to_string())?;
        self.metrics.supported_queries = Some(supported);
        self.metrics.unsupported_queries = Some(unsupported);
        Ok(self)
    }

    pub fn metrics(&self) -> &EngineMetrics {
        &self.metrics
    }

    fn materialize_root(
        &self,
        root: &dyn Node,
        parameters: QueryParameters,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        storage: Arc<dyn Storage>,
        query_context: Option<crate::planning::QueryContext>,
    ) -> Result<NodeEvaluationRequest, crate::types::Error> {
        let custom = self.custom_materializer();
        let context = MaterializeContext::new(
            storage,
            parameters,
            Arc::clone(&memory_tracker),
            self.options.eager_load_selectors,
        )
        .with_custom_materializer(custom)
        .with_query_context(query_context);
        let operator = materialize_node(root, parameters_time_range(&context), &context)?;
        Ok(NodeEvaluationRequest::new(
            root.clone_box(),
            context.query_params.time_range,
            operator,
            memory_tracker,
        ))
    }

    pub fn custom_materializer(&self) -> Option<Arc<CustomMaterializerFn>> {
        let materializers = Arc::clone(&self.materializers);
        Some(Arc::new(move |node, time_range, ctx| {
            let materializer = materializers
                .lock()
                .ok()
                .and_then(|map| map.get(&node.node_type()).cloned());
            match materializer {
                Some(materializer) => materializer.materialize(node, time_range, ctx).map(Some),
                None => Ok(None),
            }
        }))
    }
}

pub(crate) fn strip_not_supported_prefix(reason: String) -> String {
    let prefix = format!("{}: ", crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE);
    match reason.strip_prefix(&prefix) {
        Some(rest) => rest.to_string(),
        None => reason,
    }
}

/// Planner and expression conversion produce unsupported-feature failures as strings prefixed
/// with the not-supported marker; nothing else in planning emits that prefix.
fn classify_planner_error(message: String) -> crate::compat::EngineError {
    let prefix = format!("{}: ", crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE);
    match message.strip_prefix(&prefix) {
        Some(rest) => crate::compat::EngineError::NotSupported(rest.to_string()),
        None => crate::compat::EngineError::Other(message),
    }
}

fn validate_range(start_ms: i64, end_ms: i64, interval_ms: i64) -> Result<(), String> {
    if interval_ms <= 0 {
        return Err(format!(
            "{interval_ms}ms is not a valid interval for a range query, must be greater than 0"
        ));
    }
    if end_ms < start_ms {
        return Err(format!(
            "range query time range is invalid: end time {end_ms} is before start time {start_ms}"
        ));
    }
    Ok(())
}

fn parameters_time_range(context: &MaterializeContext) -> QueryTimeRange {
    context.query_params.time_range
}

pub type EngineStorage = Queryable;
