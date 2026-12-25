//! Materializes planning nodes into MQE operators.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning/materializer.go
//! and planning/core/*.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::streamingpromqlpb::core::{AggregationOperation, BinaryOperation, UnaryOperation};

use crate::operators::aggregations::count_values::CountValues;
use crate::operators::aggregations::limitklimitratio::operator::Operator as LimitOperator;
use crate::operators::aggregations::topkbottomk::topk_bottomk;
use crate::operators::aggregations::{Aggregation, QuantileAggregation};
use crate::operators::binops::and_unless::AndUnlessBinaryOperation;
use crate::operators::binops::binary_operation::Hints;
use crate::operators::binops::grouped::GroupedVectorVectorBinaryOperation;
use crate::operators::binops::one_to_one::OneToOneVectorVectorBinaryOperation;
use crate::operators::binops::or::OrBinaryOperation;
use crate::operators::binops::scalar_scalar::ScalarScalarBinaryOperation;
use crate::operators::binops::vector_scalar::VectorScalarBinaryOperation;
use crate::operators::functions::info::DataLabelSelector as InfoDataLabelSelector;
use crate::operators::functions::{registered_functions, FunctionOperator};
use crate::operators::scalars::{ScalarConstant, UnaryNegationOfScalar};
use crate::operators::selectors::{
    InstantVectorSelector, RangeVectorSelector, Selector, Storage, Subset,
};
use crate::operators::step_invariant::{
    StepInvariantInstantVectorOperator, StepInvariantScalarOperator,
};
use crate::operators::{
    DeduplicateAndMerge, DropNameInstant, DropNameRange, NoOpInstant, NoOpRange,
    StringLiteral as StringOperator, Subquery, Time,
};
use crate::optimize::plan::commonsubexpressionelimination::planning_nodes as cse;
use crate::optimize::plan::multiaggregation::planning_nodes as multiagg;
use crate::planning::core::{
    AggregateExpression, BinaryExpression, DataLabelSelector, DeduplicateAndMerge as DedupNode,
    DropName, EvaluationRoot, FunctionCall, MatrixSelector, NoOp, NumberLiteral,
    StepInvariantExpression, StringLiteral, Subquery as SubqueryNode, UnaryExpression,
    VectorSelector,
};
use crate::planning::{Node, QueryParameters, RangeParams};
use crate::types::{
    Error, InstantVectorOperator, Operator, QueryTimeRange, RangeVectorOperator, ScalarOperator,
    StringOperator as StringOperatorTrait,
};

pub type CustomMaterializerFn = dyn Fn(
        &dyn Node,
        QueryTimeRange,
        &MaterializeContext,
    ) -> Result<Option<MaterializedOperator>, Error>
    + Send
    + Sync;

/// Go `planning.OperatorFactory`: produces operators for a node referenced by several parents.
pub trait OperatorFactory: Send + Sync {
    fn produce(&self) -> Result<MaterializedOperator, Error>;
    fn as_any(&self) -> &dyn std::any::Any;
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct OperatorFactoryKey {
    node: usize,
    start_t: i64,
    end_t: i64,
    interval_milliseconds: i64,
    is_instant: bool,
    override_time_params: RangeParams,
}

pub struct MaterializeContext {
    pub storage: Arc<dyn Storage>,
    pub query_params: QueryParameters,
    pub memory_tracker: Arc<MemoryConsumptionTracker>,
    pub eager_load_selectors: bool,
    pub custom_materializer: Option<Arc<CustomMaterializerFn>>,
    pub query_context: Option<crate::planning::QueryContext>,
    operator_factories: Arc<Mutex<HashMap<OperatorFactoryKey, Arc<dyn OperatorFactory>>>>,
}

/// Clones share the operator factory cache, like Go operators holding the query's `*Materializer`.
impl Clone for MaterializeContext {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            query_params: self.query_params.clone(),
            memory_tracker: Arc::clone(&self.memory_tracker),
            eager_load_selectors: self.eager_load_selectors,
            custom_materializer: self.custom_materializer.clone(),
            query_context: self.query_context.clone(),
            operator_factories: Arc::clone(&self.operator_factories),
        }
    }
}

impl MaterializeContext {
    pub fn new(
        storage: Arc<dyn Storage>,
        query_params: QueryParameters,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        eager_load_selectors: bool,
    ) -> Self {
        Self {
            storage,
            query_params,
            memory_tracker,
            eager_load_selectors,
            custom_materializer: None,
            query_context: None,
            operator_factories: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Go `Materializer.FactoryForNode`: returns the factory cached for `node` and `time_range`,
    /// creating it with `create` on first use.
    pub fn factory_for_node(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        create: impl FnOnce() -> Result<Arc<dyn OperatorFactory>, Error>,
    ) -> Result<Arc<dyn OperatorFactory>, Error> {
        self.factory_for_node_with_sub_range(node, time_range, RangeParams::default(), create)
    }

    /// Go `Materializer.FactoryForNodeWithSubRange`.
    pub fn factory_for_node_with_sub_range(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        override_time_params: RangeParams,
        create: impl FnOnce() -> Result<Arc<dyn OperatorFactory>, Error>,
    ) -> Result<Arc<dyn OperatorFactory>, Error> {
        let key = OperatorFactoryKey {
            node: crate::planning::node_key(node),
            start_t: time_range.start_t,
            end_t: time_range.end_t,
            interval_milliseconds: time_range.interval_milliseconds,
            is_instant: time_range.is_instant,
            override_time_params,
        };
        if let Some(factory) = self
            .operator_factories
            .lock()
            .map_err(|_| Error::Message("operator factory cache lock poisoned".into()))?
            .get(&key)
        {
            return Ok(Arc::clone(factory));
        }
        let factory = create()?;
        self.operator_factories
            .lock()
            .map_err(|_| Error::Message("operator factory cache lock poisoned".into()))?
            .insert(key, Arc::clone(&factory));
        Ok(factory)
    }

    pub fn with_query_context(
        mut self,
        query_context: Option<crate::planning::QueryContext>,
    ) -> Self {
        self.query_context = query_context;
        self
    }

    pub fn with_custom_materializer(
        mut self,
        custom_materializer: Option<Arc<CustomMaterializerFn>>,
    ) -> Self {
        self.custom_materializer = custom_materializer;
        self
    }

    fn lookback_delta_ms(&self) -> i64 {
        i64::try_from(self.query_params.lookback_delta.as_millis()).unwrap_or(i64::MAX)
    }

    fn explain_cost(&self) -> bool {
        self.query_params.explain.iter().any(|v| {
            *v == mimir_proto::streamingpromqlpb::types::ExplainValue::EXPLAIN_VALUE_COST as i32
        })
    }

    fn matchers(
        &self,
        matchers: &[mimir_proto::streamingpromqlpb::core::LabelMatcher],
    ) -> Result<crate::types::Matchers, Error> {
        matchers
            .iter()
            .map(crate::planning::core::label_matcher_to_prometheus)
            .map(|result| {
                result
                    .map(|matcher| crate::types::Matcher::from_prometheus(&matcher))
                    .map_err(Error::from)
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn selector(
        &self,
        time_range: QueryTimeRange,
        matchers: &[mimir_proto::streamingpromqlpb::core::LabelMatcher],
        timestamp_ms: Option<i64>,
        offset: &mimir_proto::well_known::GoDuration,
        range_ms: i64,
        skip_histogram_buckets: bool,
        smoothed: bool,
        anchored: bool,
        counter_aware: bool,
        anchored_resets_changes: bool,
        subsets: &[mimir_proto::streamingpromqlpb::core::SubsetMatchers],
        expression_position: PositionRange,
        lookback_delta_ms: i64,
    ) -> Result<Selector, Error> {
        let mut selector = Selector::new(
            Arc::clone(&self.storage),
            time_range,
            self.matchers(matchers)?,
            Arc::clone(&self.memory_tracker),
        );
        selector.query_stats = self
            .query_context
            .as_ref()
            .and_then(|ctx| ctx.query_stats());
        selector.timestamp = timestamp_ms;
        selector.offset_ms = offset.0 / 1_000_000;
        selector.range_ms = range_ms;
        selector.eager_load = self.eager_load_selectors;
        selector.skip_histogram_buckets = skip_histogram_buckets;
        selector.expression_position = expression_position;
        selector.lookback_delta_ms = lookback_delta_ms;
        selector.smoothed = smoothed;
        selector.anchored = anchored;
        selector.counter_aware = counter_aware;
        selector.anchored_resets_changes = anchored_resets_changes;
        selector.subsets = subsets
            .iter()
            .map(|subset| {
                Ok(Subset::new(
                    subset
                        .filter
                        .iter()
                        .map(crate::planning::core::label_matcher_to_prometheus)
                        .collect::<Result<Vec<_>, _>>()?,
                    self.matchers(&subset.all_matchers)?,
                ))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok(selector)
    }
}

pub fn materialize_node(
    node: &dyn Node,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    if let Some(custom) = &ctx.custom_materializer {
        if let Some(operator) = custom(node, time_range, ctx)? {
            return Ok(operator);
        }
    }
    if let Some(n) = node.as_any().downcast_ref::<VectorSelector>() {
        let selector = ctx.selector(
            time_range,
            &n.details.matchers,
            n.details
                .timestamp
                .as_ref()
                .map(crate::planning::core::timestamp_ms),
            &n.details.offset,
            0,
            n.details.skip_histogram_buckets,
            n.details.smoothed,
            false,
            false,
            false,
            &n.details.subsets,
            position_range(&n.details.expression_position),
            ctx.lookback_delta_ms(),
        )?;
        let node_id = if ctx.explain_cost() { n.node_id } else { 0 };
        return Ok(MaterializedOperator::Instant(Box::new(
            InstantVectorSelector::new(
                selector,
                Arc::clone(&ctx.memory_tracker),
                n.details.return_sample_timestamps,
                n.details.return_sample_timestamps_preserve_histograms,
                node_id,
            ),
        )));
    }
    if let Some(n) = node.as_any().downcast_ref::<MatrixSelector>() {
        return materialize_matrix_selector(n, time_range, RangeParams::default(), ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<NumberLiteral>() {
        return Ok(MaterializedOperator::Scalar(Box::new(ScalarConstant::new(
            n.details.value,
            time_range,
            Arc::clone(&ctx.memory_tracker),
            position_range(&n.details.expression_position),
        ))));
    }
    if let Some(n) = node.as_any().downcast_ref::<StringLiteral>() {
        return Ok(MaterializedOperator::String(Box::new(StringOperator::new(
            n.details.value.clone(),
            time_range,
            Arc::clone(&ctx.memory_tracker),
            position_range(&n.details.expression_position),
        ))));
    }
    if let Some(n) = node.as_any().downcast_ref::<UnaryExpression>() {
        let inner = materialize_node(child(n, 0, "UnaryExpression")?, time_range, ctx)?;
        if n.details.op != UnaryOperation::UNARY_SUB as i32 {
            return Err(Error::NotSupported(format!(
                "unary expression with '{}'",
                n.details.op
            )));
        }
        return match inner {
            MaterializedOperator::Instant(inner) => Ok(MaterializedOperator::Instant(Box::new(
                crate::operators::functions::function_over_instant_vector::FunctionOverInstantVector::new(
                    inner,
                    Vec::new(),
                    Arc::clone(&ctx.memory_tracker),
                    crate::operators::functions::common::FunctionOverInstantVectorDefinition {
                        series_data_func: Arc::new(crate::operators::functions::math::unary_negation),
                        series_metadata_function:
                            crate::operators::functions::common::drop_series_name_definition(),
                    },
                    position_range(&n.details.expression_position),
                    time_range,
                    ctx.query_params.enable_delayed_name_removal,
                ),
            ))),
            MaterializedOperator::Scalar(inner) => Ok(MaterializedOperator::Scalar(Box::new(
                UnaryNegationOfScalar::new(inner, position_range(&n.details.expression_position)),
            ))),
            _ => Err(Error::Message(
                "expected InstantVectorOperator or ScalarOperator as child of UnaryExpression"
                    .into(),
            )),
        };
    }
    if let Some(n) = node.as_any().downcast_ref::<DedupNode>() {
        let inner = materialize_instant(child(n, 0, "DeduplicateAndMerge")?, time_range, ctx)?;
        return Ok(MaterializedOperator::Instant(Box::new(
            DeduplicateAndMerge::new(inner, Arc::clone(&ctx.memory_tracker)),
        )));
    }
    if let Some(n) = node.as_any().downcast_ref::<DropName>() {
        let inner_node = child(n, 0, "DropName")?;
        return match materialize_node(inner_node, time_range, ctx)? {
            MaterializedOperator::Instant(inner) => Ok(MaterializedOperator::Instant(Box::new(
                DropNameInstant::new(inner, Arc::clone(&ctx.memory_tracker)),
            ))),
            MaterializedOperator::Range(inner) => Ok(MaterializedOperator::Range(Box::new(
                DropNameRange::new(inner, Arc::clone(&ctx.memory_tracker)),
            ))),
            _ => Err(Error::Message(format!(
                "unexpected inner operator type for &{{NodeIdentifier:{{NodeId:{}}} DropNameDetails:&DropNameDetails{{}} Inner:{:p}}} DropName node, this is a bug: {}",
                n.node_id,
                std::ptr::from_ref(inner_node).cast::<()>(),
                match inner_node.node_type() {
                    crate::planning::NodeType::UnaryExpression => "*scalars.UnaryNegationOfScalar",
                    crate::planning::NodeType::StepInvariantExpression => {
                        "*operators.StepInvariantScalarOperator"
                    }
                    _ => "types.Operator",
                }
            ))),
        };
    }
    if let Some(n) = node.as_any().downcast_ref::<StepInvariantExpression>() {
        let inner_node = child(n, 0, "StepInvariantExpression")?;
        if inner_node.result_type()? == mimir_promql::ValueType::Matrix {
            return materialize_node(inner_node, time_range, ctx);
        }
        return match materialize_node(inner_node, n.children_time_range(time_range), ctx)? {
            MaterializedOperator::Instant(inner) => Ok(MaterializedOperator::Instant(Box::new(
                StepInvariantInstantVectorOperator::new(
                    inner,
                    time_range,
                    Arc::clone(&ctx.memory_tracker),
                ),
            ))),
            MaterializedOperator::Scalar(inner) => Ok(MaterializedOperator::Scalar(Box::new(
                StepInvariantScalarOperator::new(
                    inner,
                    time_range,
                    Arc::clone(&ctx.memory_tracker),
                ),
            ))),
            _ => Err(Error::Message(
                "expected InstantVectorOperator or ScalarOperator as child of StepInvariantExpression"
                    .into(),
            )),
        };
    }
    if let Some(n) = node.as_any().downcast_ref::<SubqueryNode>() {
        return materialize_subquery(n, time_range, RangeParams::default(), ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<NoOp>() {
        return if n.details.matrix_selector {
            Ok(MaterializedOperator::Range(Box::new(NoOpRange::new(
                time_range,
                Arc::clone(&ctx.memory_tracker),
            ))))
        } else {
            Ok(MaterializedOperator::Instant(Box::new(NoOpInstant::new(
                time_range,
                Arc::clone(&ctx.memory_tracker),
            ))))
        };
    }
    if let Some(n) = node.as_any().downcast_ref::<EvaluationRoot>() {
        return materialize_node(child(n, 0, "EvaluationRoot")?, time_range, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<DataLabelSelector>() {
        let selector = ctx.selector(
            time_range,
            &n.details.matchers,
            None,
            &mimir_proto::well_known::GoDuration(0),
            0,
            false,
            false,
            false,
            false,
            false,
            &[],
            position_range(&n.details.expression_position),
            ctx.lookback_delta_ms(),
        )?;
        let node_id = if ctx.explain_cost() { n.node_id } else { 0 };
        let inner = InstantVectorSelector::new(
            selector,
            Arc::clone(&ctx.memory_tracker),
            false,
            true,
            node_id,
        );
        return Ok(MaterializedOperator::Info(InfoDataLabelSelector::new(
            Box::new(inner),
            ctx.matchers(&n.details.matchers)?,
        )));
    }
    if let Some(n) = node.as_any().downcast_ref::<AggregateExpression>() {
        return materialize_aggregate(n, time_range, ctx).map(MaterializedOperator::Instant);
    }
    if let Some(n) = node.as_any().downcast_ref::<BinaryExpression>() {
        return materialize_binary(n, time_range, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<FunctionCall>() {
        return materialize_function(n, time_range, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<cse::Duplicate>() {
        return cse::materialize_duplicate(n, time_range, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<cse::DuplicateFilter>() {
        return cse::materialize_duplicate_filter(n, time_range, ctx);
    }
    if let Some(n) = node
        .as_any()
        .downcast_ref::<multiagg::MultiAggregationGroup>()
    {
        return multiagg::materialize_multi_aggregation_group(n, time_range, ctx);
    }
    if let Some(n) = node
        .as_any()
        .downcast_ref::<multiagg::MultiAggregationInstance>()
    {
        return multiagg::materialize_multi_aggregation_instance(n, time_range, ctx);
    }
    Err(Error::NotSupported(format!(
        "materialization for node type {} is not supported",
        node.type_name()
    )))
}

/// Go `Materializer.ConvertNodeToOperatorWithSubRange`: only the range-aware node materializers
/// (matrix selectors, subqueries, `Duplicate` and `DuplicateFilter`) accept `override_time_params`.
pub fn materialize_node_with_sub_range(
    node: &dyn Node,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    if !override_time_params.is_set {
        return materialize_node(node, time_range, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<MatrixSelector>() {
        return materialize_matrix_selector(n, time_range, override_time_params, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<SubqueryNode>() {
        return materialize_subquery(n, time_range, override_time_params, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<cse::Duplicate>() {
        return cse::materialize_duplicate_with_sub_range(n, time_range, override_time_params, ctx);
    }
    if let Some(n) = node.as_any().downcast_ref::<cse::DuplicateFilter>() {
        return cse::materialize_duplicate_filter_with_sub_range(
            n,
            time_range,
            override_time_params,
            ctx,
        );
    }
    Err(Error::Message(
        "overrideRangeParams is not supported for NodeMaterializerFunc".into(),
    ))
}

/// Go `core.MaterializeMatrixSelector`.
fn materialize_matrix_selector(
    n: &MatrixSelector,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let mut selector_range = duration_ms(&n.details.range);
    let mut selector_ts = n
        .details
        .timestamp
        .as_ref()
        .map(crate::planning::core::timestamp_ms);
    let mut selector_offset = n.details.offset;
    if override_time_params.is_set {
        selector_range = i64::try_from(override_time_params.range.as_millis()).unwrap_or(i64::MAX);
        selector_ts = override_time_params
            .has_timestamp
            .then_some(override_time_params.timestamp_ms);
        selector_offset =
            mimir_proto::well_known::GoDuration(override_time_params.offset_ms * 1_000_000);
    }
    let selector = ctx.selector(
        time_range,
        &n.details.matchers,
        selector_ts,
        &selector_offset,
        selector_range,
        n.details.skip_histogram_buckets,
        n.details.smoothed,
        n.details.anchored,
        n.details.counter_aware,
        n.details.anchored_resets_changes,
        &n.details.subsets,
        position_range(&n.details.expression_position),
        if n.details.anchored || n.details.smoothed {
            ctx.lookback_delta_ms()
        } else {
            0
        },
    )?;
    let node_id = if ctx.explain_cost() { n.node_id } else { 0 };
    Ok(MaterializedOperator::Range(Box::new(
        RangeVectorSelector::new(selector, Arc::clone(&ctx.memory_tracker), node_id),
    )))
}

/// Go `core.MaterializeSubquery`.
fn materialize_subquery(
    n: &SubqueryNode,
    time_range: QueryTimeRange,
    override_time_params: RangeParams,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let mut range_ms = duration_ms(&n.details.range);
    let mut offset_ms = n.details.offset.0 / 1_000_000;
    let mut timestamp_ms = n
        .details
        .timestamp
        .as_ref()
        .map(crate::planning::core::timestamp_ms);
    if override_time_params.is_set {
        range_ms = i64::try_from(override_time_params.range.as_millis()).unwrap_or(i64::MAX);
        offset_ms = override_time_params.offset_ms;
        timestamp_ms = override_time_params
            .has_timestamp
            .then_some(override_time_params.timestamp_ms);
    }
    let step_ms = duration_ms(&n.details.step);
    let inner_range = crate::planning::core::subquery_children_time_range_with_offset_ms(
        time_range,
        Duration::from_millis(range_ms.max(0) as u64),
        Duration::from_millis(step_ms.max(0) as u64),
        offset_ms,
        timestamp_ms,
    );
    let inner = materialize_instant(child(n, 0, "Subquery")?, inner_range, ctx)?;
    Ok(MaterializedOperator::Range(Box::new(Subquery::new(
        inner,
        time_range,
        inner_range,
        timestamp_ms,
        offset_ms,
        range_ms,
        position_range(&n.details.expression_position),
        Arc::clone(&ctx.memory_tracker),
    )?)))
}

fn child<'a>(node: &'a dyn Node, idx: usize, name: &str) -> Result<&'a dyn Node, Error> {
    node.child(idx)
        .ok_or_else(|| Error::Message(format!("child index {idx} out of range for {name}")))
}

fn duration_ms(d: &mimir_proto::well_known::GoDuration) -> i64 {
    d.0 / 1_000_000
}

fn position_range(pos: &mimir_proto::streamingpromqlpb::core::PositionRange) -> PositionRange {
    PositionRange::new(pos.start, pos.end)
}

pub(crate) fn materialize_instant(
    node: &dyn Node,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    match materialize_node(node, time_range, ctx)? {
        MaterializedOperator::Instant(op) => Ok(op),
        _ => Err(Error::Message(format!(
            "expected an instant vector operator for node {}",
            node.type_name()
        ))),
    }
}

pub(crate) fn materialize_scalar(
    node: &dyn Node,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<Box<dyn ScalarOperator>, Error> {
    match materialize_node(node, time_range, ctx)? {
        MaterializedOperator::Scalar(op) => Ok(op),
        _ => Err(Error::Message(format!(
            "expected a scalar operator for node {}",
            node.type_name()
        ))),
    }
}

fn materialize_string(
    node: &dyn Node,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<Box<dyn StringOperatorTrait>, Error> {
    match materialize_node(node, time_range, ctx)? {
        MaterializedOperator::String(op) => Ok(op),
        _ => Err(Error::Message(format!(
            "expected a string operator for node {}",
            node.type_name()
        ))),
    }
}

fn materialize_aggregate(
    node: &AggregateExpression,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    let inner = materialize_instant(child(node, 0, "AggregateExpression")?, time_range, ctx)?;
    let pos = position_range(&node.details.expression_position);
    let op = node.details.op;
    use AggregationOperation as A;
    if op == A::AGGREGATION_TOPK as i32 || op == A::AGGREGATION_BOTTOMK as i32 {
        let param = materialize_scalar(child(node, 1, "AggregateExpression")?, time_range, ctx)?;
        return Ok(topk_bottomk::new(
            inner,
            param,
            time_range,
            node.details.grouping.clone(),
            node.details.without,
            op == A::AGGREGATION_TOPK as i32,
            Arc::clone(&ctx.memory_tracker),
            pos,
        ));
    }
    if op == A::AGGREGATION_LIMITK as i32 || op == A::AGGREGATION_LIMIT_RATIO as i32 {
        let param = materialize_scalar(child(node, 1, "AggregateExpression")?, time_range, ctx)?;
        return Ok(if op == A::AGGREGATION_LIMITK as i32 {
            Box::new(LimitOperator::new_limitk(
                inner,
                param,
                time_range,
                node.details.grouping.clone(),
                node.details.without,
                Arc::clone(&ctx.memory_tracker),
                pos,
            ))
        } else {
            Box::new(LimitOperator::new_limit_ratio(
                inner,
                param,
                time_range,
                node.details.grouping.clone(),
                node.details.without,
                Arc::clone(&ctx.memory_tracker),
                pos,
            ))
        });
    }
    if op == A::AGGREGATION_COUNT_VALUES as i32 {
        let label_name =
            materialize_string(child(node, 1, "AggregateExpression")?, time_range, ctx)?;
        return Ok(Box::new(CountValues::new(
            inner,
            label_name,
            time_range,
            node.details.grouping.clone(),
            node.details.without,
            Arc::clone(&ctx.memory_tracker),
            pos,
        )));
    }
    let item = aggregation_item(op)
        .ok_or_else(|| Error::NotSupported(format!("unknown aggregation operation {op}")))?;
    if op == A::AGGREGATION_QUANTILE as i32 {
        let param = materialize_scalar(child(node, 1, "AggregateExpression")?, time_range, ctx)?;
        return Ok(Box::new(QuantileAggregation::new(
            inner,
            param,
            time_range,
            node.details.grouping.clone(),
            node.details.without,
            Arc::clone(&ctx.memory_tracker),
            pos,
        )?));
    }
    Ok(Box::new(Aggregation::new(
        inner,
        time_range,
        node.details.grouping.clone(),
        node.details.without,
        item,
        Arc::clone(&ctx.memory_tracker),
        pos,
    )?))
}

pub(crate) fn aggregation_item(op: i32) -> Option<ItemType> {
    use AggregationOperation as A;
    Some(match op {
        x if x == A::AGGREGATION_SUM as i32 => ItemType::Sum,
        x if x == A::AGGREGATION_AVG as i32 => ItemType::Avg,
        x if x == A::AGGREGATION_COUNT as i32 => ItemType::Count,
        x if x == A::AGGREGATION_MIN as i32 => ItemType::Min,
        x if x == A::AGGREGATION_MAX as i32 => ItemType::Max,
        x if x == A::AGGREGATION_GROUP as i32 => ItemType::Group,
        x if x == A::AGGREGATION_STDDEV as i32 => ItemType::Stddev,
        x if x == A::AGGREGATION_STDVAR as i32 => ItemType::Stdvar,
        x if x == A::AGGREGATION_QUANTILE as i32 => ItemType::Quantile,
        _ => return None,
    })
}

fn materialize_binary(
    node: &BinaryExpression,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let op = binary_item(node.details.op)
        .ok_or_else(|| Error::NotSupported(format!("'{}' binary expression", node.details.op)))?;
    let lhs_node = child(node, 0, "BinaryExpression")?;
    let rhs_node = child(node, 1, "BinaryExpression")?;
    let lhs_type = lhs_node.result_type().map_err(Error::Message)?;
    let rhs_type = rhs_node.result_type().map_err(Error::Message)?;
    if lhs_type == mimir_promql::ValueType::Scalar && rhs_type == mimir_promql::ValueType::Scalar {
        let lhs = materialize_scalar(lhs_node, time_range, ctx)?;
        let rhs = materialize_scalar(rhs_node, time_range, ctx)?;
        return Ok(MaterializedOperator::Scalar(Box::new(
            ScalarScalarBinaryOperation::new(
                lhs,
                rhs,
                op,
                Arc::clone(&ctx.memory_tracker),
                position_range(&node.details.expression_position),
            )?,
        )));
    }
    if lhs_type == mimir_promql::ValueType::Vector && rhs_type == mimir_promql::ValueType::Vector {
        let lhs = materialize_instant(lhs_node, time_range, ctx)?;
        let rhs = materialize_instant(rhs_node, time_range, ctx)?;
        let matching = vector_matching(&node.details.vector_matching)?;
        let hints = node.details.hints.as_ref().map(|h| Hints {
            include: h.include.clone(),
            exclude: h.exclude.clone(),
        });
        let pos = position_range(&node.details.expression_position);
        let op_box: Box<dyn InstantVectorOperator> = match op {
            ItemType::Land | ItemType::Lunless => Box::new(AndUnlessBinaryOperation::new(
                lhs,
                rhs,
                matching,
                Arc::clone(&ctx.memory_tracker),
                op == ItemType::Lunless,
                time_range,
                pos,
                hints,
            )),
            ItemType::Lor => Box::new(OrBinaryOperation::new(
                lhs,
                rhs,
                matching,
                Arc::clone(&ctx.memory_tracker),
                time_range,
                pos,
            )),
            _ => match matching.card {
                VectorMatchCardinality::ManyToOne | VectorMatchCardinality::OneToMany => {
                    Box::new(GroupedVectorVectorBinaryOperation::new(
                        lhs,
                        rhs,
                        matching,
                        op,
                        node.details.return_bool,
                        Arc::clone(&ctx.memory_tracker),
                        pos,
                        time_range,
                        hints,
                    )?)
                }
                VectorMatchCardinality::OneToOne => {
                    Box::new(OneToOneVectorVectorBinaryOperation::new(
                        lhs,
                        rhs,
                        matching,
                        op,
                        node.details.return_bool,
                        Arc::clone(&ctx.memory_tracker),
                        pos,
                        time_range,
                        hints,
                    )?)
                }
                VectorMatchCardinality::ManyToMany => {
                    return Err(Error::NotSupported(format!(
                        "binary expression with many-to-many matching for '{}'",
                        binary_operation_name(node.details.op)
                    )));
                }
            },
        };
        return Ok(MaterializedOperator::Instant(op_box));
    }
    let scalar_is_left = lhs_type == mimir_promql::ValueType::Scalar;
    let scalar_node = if scalar_is_left { lhs_node } else { rhs_node };
    let vector_node = if scalar_is_left { rhs_node } else { lhs_node };
    let scalar = materialize_scalar(scalar_node, time_range, ctx)?;
    let vector = materialize_instant(vector_node, time_range, ctx)?;
    Ok(MaterializedOperator::Instant(Box::new(
        VectorScalarBinaryOperation::new(
            scalar,
            vector,
            scalar_is_left,
            op,
            node.details.return_bool,
            time_range,
            Arc::clone(&ctx.memory_tracker),
            position_range(&node.details.expression_position),
            ctx.query_params.enable_delayed_name_removal,
        )?,
    )))
}

fn binary_operation_name(op: i32) -> String {
    mimir_proto::streamingpromqlpb::core::BinaryOperation::try_from(op)
        .map(|op| format!("{op:?}"))
        .unwrap_or_else(|_| op.to_string())
}

fn binary_item(op: i32) -> Option<ItemType> {
    use BinaryOperation as B;
    Some(match op {
        x if x == B::BINARY_LAND as i32 => ItemType::Land,
        x if x == B::BINARY_LOR as i32 => ItemType::Lor,
        x if x == B::BINARY_LUNLESS as i32 => ItemType::Lunless,
        x if x == B::BINARY_ATAN2 as i32 => ItemType::Atan2,
        x if x == B::BINARY_SUB as i32 => ItemType::Sub,
        x if x == B::BINARY_ADD as i32 => ItemType::Add,
        x if x == B::BINARY_MUL as i32 => ItemType::Mul,
        x if x == B::BINARY_MOD as i32 => ItemType::Mod,
        x if x == B::BINARY_DIV as i32 => ItemType::Div,
        x if x == B::BINARY_POW as i32 => ItemType::Pow,
        x if x == B::BINARY_EQLC as i32 => ItemType::Eqlc,
        x if x == B::BINARY_NEQ as i32 => ItemType::Neq,
        x if x == B::BINARY_LTE as i32 => ItemType::Lte,
        x if x == B::BINARY_LSS as i32 => ItemType::Lss,
        x if x == B::BINARY_GTE as i32 => ItemType::Gte,
        x if x == B::BINARY_GTR as i32 => ItemType::Gtr,
        x if x == B::BINARY_TRIM_UPPER as i32 => ItemType::TrimUpper,
        x if x == B::BINARY_TRIM_LOWER as i32 => ItemType::TrimLower,
        _ => return None,
    })
}

fn vector_matching(
    matching: &Option<mimir_proto::streamingpromqlpb::core::VectorMatching>,
) -> Result<VectorMatching, Error> {
    let Some(matching) = matching else {
        return Err(Error::Message(
            "vector matching is required for vector-vector binary expressions".into(),
        ));
    };
    let card = match matching.card {
        0 => VectorMatchCardinality::OneToOne,
        1 => VectorMatchCardinality::ManyToOne,
        2 => VectorMatchCardinality::OneToMany,
        3 => VectorMatchCardinality::ManyToMany,
        other => {
            return Err(Error::Message(format!(
                "unknown vector matching cardinality {other}"
            )));
        }
    };
    Ok(VectorMatching {
        card,
        matching_labels: matching.matching_labels.clone(),
        on: matching.on,
        include: matching.include.clone(),
        fill_values: mimir_promql::VectorMatchFillValues {
            lhs: matching
                .fill_values
                .lhs_set
                .then_some(matching.fill_values.lhs),
            rhs: matching
                .fill_values
                .rhs_set
                .then_some(matching.fill_values.rhs),
        },
    })
}

/// Whether Go's operator for `node` is an InstantVectorSelector. sort_by_label() over a range with a
/// single point in time returns the operator of its argument.
fn materializes_to_vector_selector(node: &dyn Node, time_range: QueryTimeRange) -> bool {
    use crate::operators::functions::Function;
    if node.as_any().is::<VectorSelector>() {
        return true;
    }
    let Some(call) = node.as_any().downcast_ref::<FunctionCall>() else {
        return false;
    };
    matches!(
        Function::from_i32(call.details.function),
        Some(Function::SortByLabel | Function::SortByLabelDesc)
    ) && !time_range.is_instant
        && time_range.start_t >= time_range.end_t
        && call
            .args
            .first()
            .is_some_and(|arg| materializes_to_vector_selector(arg.as_ref(), time_range))
}

fn materialize_function(
    node: &FunctionCall,
    time_range: QueryTimeRange,
    ctx: &MaterializeContext,
) -> Result<MaterializedOperator, Error> {
    let function = crate::operators::functions::Function::from_i32(node.details.function)
        .ok_or_else(|| Error::NotSupported(format!("'{}' function", node.details.function)))?;
    let metadata = registered_functions()
        .get(&function)
        .ok_or_else(|| Error::NotSupported(format!("'{}' function", function.promql_name())))?;

    // time() needs the per-step scalar operator, not the zero-argument constant
    // factory currently registered in the function registry.
    if function == crate::operators::functions::Function::Time {
        if !node.args.is_empty() {
            return Err(Error::Message(
                "expected exactly 0 arguments for time".into(),
            ));
        }
        return Ok(MaterializedOperator::Scalar(Box::new(Time::new(
            time_range,
            Arc::clone(&ctx.memory_tracker),
            position_range(&node.details.expression_position),
        ))));
    }

    let mut args = Vec::with_capacity(node.args.len());
    for arg in &node.args {
        args.push(match materialize_node(arg.as_ref(), time_range, ctx)? {
            MaterializedOperator::Instant(op) => FunctionOperator::Instant(op),
            MaterializedOperator::Range(op) => FunctionOperator::Range(op),
            MaterializedOperator::Scalar(op) => FunctionOperator::Scalar(op),
            MaterializedOperator::String(op) => FunctionOperator::String(op),
            MaterializedOperator::Info(op) => FunctionOperator::Info(op),
        });
    }

    if function == crate::operators::functions::Function::Info && node.args.len() == 2 {
        let (timestamp, offset, uniform) =
            crate::planning::core::info_select_timestamp_and_offset(node.args[0].as_ref());
        if uniform {
            if let Some(FunctionOperator::Info(info)) = args.get_mut(1) {
                info.set_timestamp_and_offset(timestamp, offset / 1_000_000);
            }
        }
    }

    let mut absent_labels = mimir_tsdb::labels::Labels::empty();
    if function == crate::operators::functions::Function::Absent
        || function == crate::operators::functions::Function::AbsentOverTime
    {
        let pairs: Vec<(&str, &str)> = node
            .details
            .absent_labels
            .iter()
            .map(|label| (label.name.as_str(), label.value.as_str()))
            .collect();
        absent_labels = mimir_tsdb::labels::Labels::from_pairs(pairs);
    }

    let factory_ctx = crate::operators::functions::FactoryContext {
        memory_consumption_tracker: Arc::clone(&ctx.memory_tracker),
        enable_delayed_name_removal: ctx.query_params.enable_delayed_name_removal,
        time_range,
        expression_position: position_range(&node.details.expression_position),
        absent_labels,
        direct_vector_selector: function == crate::operators::functions::Function::Timestamp
            && node.args.len() == 1
            && materializes_to_vector_selector(node.args[0].as_ref(), time_range),
    };
    match metadata.operator_factory.create(args, factory_ctx)? {
        FunctionOperator::Instant(op) => Ok(MaterializedOperator::Instant(op)),
        FunctionOperator::Range(op) => Ok(MaterializedOperator::Range(op)),
        FunctionOperator::Scalar(op) => Ok(MaterializedOperator::Scalar(op)),
        FunctionOperator::String(op) => Ok(MaterializedOperator::String(op)),
        FunctionOperator::Info(op) => Ok(MaterializedOperator::Info(op)),
    }
}

pub enum MaterializedOperator {
    Instant(Box<dyn InstantVectorOperator>),
    Range(Box<dyn RangeVectorOperator>),
    Scalar(Box<dyn ScalarOperator>),
    String(Box<dyn StringOperatorTrait>),
    Info(InfoDataLabelSelector),
}

impl MaterializedOperator {
    pub fn as_operator(&mut self) -> &mut dyn Operator {
        match self {
            Self::Instant(op) => op.as_mut(),
            Self::Range(op) => op.as_mut(),
            Self::Scalar(op) => op.as_mut(),
            Self::String(op) => op.as_mut(),
            Self::Info(op) => op,
        }
    }

    pub fn kind(&self) -> MaterializedOperatorKind {
        match self {
            Self::Instant(_) => MaterializedOperatorKind::Instant,
            Self::Range(_) => MaterializedOperatorKind::Range,
            Self::Scalar(_) => MaterializedOperatorKind::Scalar,
            Self::String(_) => MaterializedOperatorKind::String,
            Self::Info(_) => MaterializedOperatorKind::Info,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaterializedOperatorKind {
    Instant,
    Range,
    Scalar,
    String,
    Info,
}

pub type Queryable = dyn Storage;
