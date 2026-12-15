//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remoteexec/node.go
//! and node_gen.go.

mod executor;
mod operators;
mod optimization_pass;

use std::sync::Arc;
use std::time::Duration;

use mimir_promql::{PositionRange, ValueType};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::streamingpromqlpb::remoteexec::{
    RemoteExecutionConsumerDetails, RemoteExecutionGroupDetails,
};
use prost::Message;

pub use executor::*;
pub use operators::*;
pub use optimization_pass::*;

use crate::engine::{Engine, NodeMaterializer};
use crate::materialize::{MaterializeContext, MaterializedOperator, OperatorFactory};
use crate::planning::{
    Node, NodeFactory, NodeType, QueriedTimeRange, QueryContext, QueryParameters,
    QueryPlanVersion, QUERY_PLAN_V3, QUERY_PLAN_VERSION_ZERO,
};
use crate::types::{Error, QueryTimeRange};

pub const ERR_SHOULD_NOT_CALL_PRODUCE_DIRECTLY: &str = "should not call Produce() directly on RemoteExecutionGroupOperatorFactory: call ProduceForNode() instead";

pub fn node_factories() -> Vec<NodeFactory> {
    vec![
        || Box::new(RemoteExecutionGroup::default()),
        || Box::new(RemoteExecutionConsumer::default()),
    ]
}

pub(crate) fn go_type_name(node: &dyn Node) -> String {
    let package = match node.node_type() {
        NodeType::RemoteExecGroup | NodeType::RemoteExecConsumer => "remoteexec",
        NodeType::Duplicate | NodeType::DuplicateFilter => "commonsubexpressionelimination",
        NodeType::TimeRangeSplit | NodeType::Cache => "splitandcache",
        NodeType::MultiAggregationGroup | NodeType::MultiAggregationInstance => "multiaggregation",
        NodeType::SplitFunctionOverRangeVector => "rangevectorsplitting",
        _ => "core",
    };
    format!("*{package}.{}", node.type_name())
}

pub struct RemoteExecutionGroup {
    pub node_id: i64,
    pub details: RemoteExecutionGroupDetails,
    pub nodes: Vec<Box<dyn Node>>,
    graph_id: usize,
}

impl Default for RemoteExecutionGroup {
    fn default() -> Self {
        Self {
            node_id: 0,
            details: RemoteExecutionGroupDetails::default(),
            nodes: Vec::new(),
            graph_id: crate::planning::next_graph_id(),
        }
    }
}

impl RemoteExecutionGroup {
    pub fn new(eager_load: bool) -> Self {
        Self {
            details: RemoteExecutionGroupDetails { eager_load },
            ..Self::default()
        }
    }

    pub fn eager_load(&self) -> bool {
        self.details.eager_load
    }
}

impl Clone for RemoteExecutionGroup {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            nodes: self.nodes.iter().map(|node| node.clone_box()).collect(),
            graph_id: self.graph_id,
        }
    }
}

impl Node for RemoteExecutionGroup {
    fn node_type(&self) -> NodeType {
        NodeType::RemoteExecGroup
    }

    fn graph_id(&self) -> usize {
        self.graph_id
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        self.nodes.get(idx).map(|node| node.as_ref())
    }

    fn child_count(&self) -> usize {
        self.nodes.len()
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        if children.is_empty() {
            return Err(format!(
                "node of type RemoteExecutionGroup expects at least one child, but got {}",
                children.len()
            ));
        }
        self.nodes = children;
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        if idx >= self.nodes.len() {
            return Err(format!(
                "this RemoteExecutionGroup node has {} children, but attempted to replace child at index {idx}",
                self.nodes.len()
            ));
        }
        self.nodes[idx] = child;
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other.as_any().is::<RemoteExecutionGroup>()
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        let Some(other_group) = other.as_any().downcast_ref::<RemoteExecutionGroup>() else {
            return Err(format!(
                "cannot merge hints from {} into *remoteexec.RemoteExecutionGroup",
                go_type_name(other)
            ));
        };
        if self.details.eager_load != other_group.details.eager_load {
            return Err(
                "cannot merge RemoteExecutionGroup nodes with different eager load values".into(),
            );
        }
        Ok(())
    }

    fn describe(&self) -> String {
        if self.details.eager_load {
            "eager load".to_string()
        } else {
            String::new()
        }
    }

    fn children_labels(&self) -> Vec<String> {
        (0..self.nodes.len()).map(|i| format!("node {i}")).collect()
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        Err("cannot call ResultType on RemoteExecutionGroup node directly, call ResultType on consumer node instead".into())
    }

    fn queried_time_range(
        &self,
        _query_time_range: QueryTimeRange,
        _lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        Err("cannot call QueriedTimeRange on RemoteExecutionGroup node directly, call ResultType on consumer node instead".into())
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        Err("cannot call ExpressionPosition on RemoteExecutionGroup node directly, call ExpressionPosition on consumer node instead".into())
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        if self.nodes.len() > 1 {
            return Ok(QUERY_PLAN_V3);
        }
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "RemoteExecutionGroup"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details = RemoteExecutionGroupDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

#[derive(Default)]
pub struct RemoteExecutionConsumer {
    pub node_id: i64,
    pub details: RemoteExecutionConsumerDetails,
    group: Option<Box<dyn Node>>,
}

impl Clone for RemoteExecutionConsumer {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id,
            details: self.details.clone(),
            group: self.group.as_ref().map(|group| group.clone_box()),
        }
    }
}

impl RemoteExecutionConsumer {
    pub fn new(node_index: u64, group: RemoteExecutionGroup) -> Self {
        Self {
            node_id: 0,
            details: RemoteExecutionConsumerDetails { node_index },
            group: Some(Box::new(group)),
        }
    }

    pub fn node_index(&self) -> u64 {
        self.details.node_index
    }

    pub fn group(&self) -> Option<&RemoteExecutionGroup> {
        self.group
            .as_deref()
            .and_then(|group| group.as_any().downcast_ref::<RemoteExecutionGroup>())
    }

    fn get_evaluated_node(&self) -> Result<&dyn Node, String> {
        let group = self
            .group()
            .ok_or_else(|| "remote execution consumer has no group".to_string())?;
        let idx = self.details.node_index;
        if idx >= group.nodes.len() as u64 {
            return Err(format!(
                "remote execution group has {} nodes, but attempted to get node at index {idx}",
                group.nodes.len()
            ));
        }
        Ok(group.nodes[idx as usize].as_ref())
    }

    fn check_group_type(node: &dyn Node) -> Result<(), String> {
        if node.as_any().is::<RemoteExecutionGroup>() {
            return Ok(());
        }
        Err(format!(
            "node of type RemoteExecutionConsumer expects child Group to be of type *RemoteExecutionGroup, but got {}",
            go_type_name(node)
        ))
    }
}

impl Node for RemoteExecutionConsumer {
    fn node_type(&self) -> NodeType {
        NodeType::RemoteExecConsumer
    }

    fn child(&self, idx: usize) -> Option<&dyn Node> {
        if idx == 0 {
            self.group.as_deref()
        } else {
            None
        }
    }

    fn child_count(&self) -> usize {
        1
    }

    fn set_children(&mut self, children: Vec<Box<dyn Node>>) -> Result<(), String> {
        if children.len() != 1 {
            return Err(format!(
                "node of type RemoteExecutionConsumer expects one child, but got {}",
                children.len()
            ));
        }
        let mut children = children;
        let child = children.remove(0);
        Self::check_group_type(child.as_ref())?;
        self.group = Some(child);
        Ok(())
    }

    fn replace_child(&mut self, idx: usize, child: Box<dyn Node>) -> Result<(), String> {
        if idx != 0 {
            return Err(format!(
                "node of type RemoteExecutionConsumer supports 1 child, but attempted to replace child at index {idx}"
            ));
        }
        Self::check_group_type(child.as_ref())?;
        self.group = Some(child);
        Ok(())
    }

    fn equivalent_to_ignoring_hints_and_children(&self, other: &dyn Node) -> bool {
        other
            .as_any()
            .downcast_ref::<RemoteExecutionConsumer>()
            .is_some_and(|other| self.details.node_index == other.details.node_index)
    }

    fn merge_hints(&mut self, other: &dyn Node) -> Result<(), String> {
        let Some(other_consumer) = other.as_any().downcast_ref::<RemoteExecutionConsumer>() else {
            return Err(format!(
                "cannot merge hints from {} into *remoteexec.RemoteExecutionConsumer",
                go_type_name(other)
            ));
        };
        if self.details.node_index != other_consumer.details.node_index {
            return Err(
                "cannot merge RemoteExecutionConsumer nodes with different node indices".into(),
            );
        }
        Ok(())
    }

    fn describe(&self) -> String {
        format!("node {}", self.details.node_index)
    }

    fn children_labels(&self) -> Vec<String> {
        vec![String::new()]
    }

    fn children_time_range(&self, time_range: QueryTimeRange) -> QueryTimeRange {
        time_range
    }

    fn result_type(&self) -> Result<ValueType, String> {
        self.get_evaluated_node()?.result_type()
    }

    fn queried_time_range(
        &self,
        query_time_range: QueryTimeRange,
        lookback_delta: Duration,
    ) -> Result<QueriedTimeRange, String> {
        self.get_evaluated_node()?
            .queried_time_range(query_time_range, lookback_delta)
    }

    fn expression_position(&self) -> Result<PositionRange, String> {
        self.get_evaluated_node()?.expression_position()
    }

    fn minimum_required_plan_version(
        &self,
        _time_range: QueryTimeRange,
    ) -> Result<QueryPlanVersion, String> {
        Ok(QUERY_PLAN_VERSION_ZERO)
    }

    fn get_node_id(&self) -> i64 {
        self.node_id
    }

    fn set_node_id(&mut self, id: i64) {
        self.node_id = id;
    }

    fn type_name(&self) -> &'static str {
        "RemoteExecutionConsumer"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn to_proto_details(&self) -> Result<Vec<u8>, String> {
        Ok(self.details.encode_to_vec())
    }

    fn decode_proto_details(&mut self, details: &[u8]) -> Result<(), String> {
        self.details =
            RemoteExecutionConsumerDetails::decode(details).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn clone_box(&self) -> Box<dyn Node> {
        Box::new(self.clone())
    }
}

/// Go `GroupEvaluatorFactory`. The query context carries what Go passes as `ctx` to the
/// evaluator's methods.
pub type GroupEvaluatorFactory = Arc<
    dyn Fn(
            bool,
            &QueryParameters,
            Arc<MemoryConsumptionTracker>,
            Option<&QueryContext>,
        ) -> Arc<dyn GroupEvaluator>
        + Send
        + Sync,
>;

pub struct RemoteExecutionGroupMaterializer {
    group_evaluator_factory: GroupEvaluatorFactory,
}

impl RemoteExecutionGroupMaterializer {
    pub fn new(group_evaluator_factory: GroupEvaluatorFactory) -> Self {
        Self {
            group_evaluator_factory,
        }
    }

    pub fn factory_for_node(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<RemoteExecutionGroupOperatorFactory, Error> {
        let group = node
            .as_any()
            .downcast_ref::<RemoteExecutionGroup>()
            .ok_or_else(|| {
                Error::Message(format!(
                    "expected node of type RemoteExecutionGroup, got {}",
                    go_type_name(node)
                ))
            })?;
        let factory = ctx.factory_for_node(group, time_range, || {
            let evaluator = (self.group_evaluator_factory)(
                group.details.eager_load,
                &ctx.query_params,
                Arc::clone(&ctx.memory_tracker),
                ctx.query_context.as_ref(),
            );
            Ok(Arc::new(RemoteExecutionGroupOperatorFactory {
                group_evaluator: evaluator,
            }) as Arc<dyn OperatorFactory>)
        })?;
        let group_factory = factory
            .as_any()
            .downcast_ref::<RemoteExecutionGroupOperatorFactory>()
            .ok_or_else(|| {
                Error::Message(
                    "expected factory of type RemoteExecutionGroupOperatorFactory".into(),
                )
            })?;
        Ok(group_factory.clone())
    }
}

impl NodeMaterializer for RemoteExecutionGroupMaterializer {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<MaterializedOperator, Error> {
        self.factory_for_node(node, time_range, ctx)?;
        Err(Error::Message(ERR_SHOULD_NOT_CALL_PRODUCE_DIRECTLY.into()))
    }
}

#[derive(Clone)]
pub struct RemoteExecutionGroupOperatorFactory {
    pub group_evaluator: Arc<dyn GroupEvaluator>,
}

impl OperatorFactory for RemoteExecutionGroupOperatorFactory {
    fn produce(&self) -> Result<MaterializedOperator, Error> {
        Err(Error::Message(ERR_SHOULD_NOT_CALL_PRODUCE_DIRECTLY.into()))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl RemoteExecutionGroupOperatorFactory {
    pub fn produce_operator_for_consuming_node(
        &self,
        consumer: &RemoteExecutionConsumer,
        time_range: QueryTimeRange,
    ) -> Result<MaterializedOperator, Error> {
        let group = consumer
            .group()
            .ok_or_else(|| Error::Message("remote execution consumer has no group".into()))?;
        let idx = consumer.details.node_index;
        if idx >= group.nodes.len() as u64 {
            return Err(Error::Message(format!(
                "tried to produce an operator for a RemoteExecutionConsumer with node index {idx}, but the RemoteExecutionGroup only has {} children",
                group.nodes.len()
            )));
        }
        let node = group.nodes[idx as usize].as_ref();
        let expression_position = node.expression_position()?;
        let result_type = node.result_type()?;
        let evaluator = Arc::clone(&self.group_evaluator);
        match result_type {
            ValueType::Scalar => Ok(MaterializedOperator::Scalar(Box::new(
                ScalarRemoteExec::new(node.clone_box(), time_range, evaluator, expression_position),
            ))),
            ValueType::Vector => Ok(MaterializedOperator::Instant(Box::new(
                InstantVectorRemoteExec::new(
                    node.clone_box(),
                    time_range,
                    evaluator,
                    expression_position,
                ),
            ))),
            ValueType::Matrix => Ok(MaterializedOperator::Range(Box::new(
                RangeVectorRemoteExec::new(
                    node.clone_box(),
                    time_range,
                    evaluator,
                    expression_position,
                ),
            ))),
            other => Err(Error::Message(format!(
                "unsupported child result type for RemoteExecutionGroup: got {}",
                other.as_str()
            ))),
        }
    }
}

pub struct RemoteExecutionConsumerMaterializer {
    group_materializer: Arc<RemoteExecutionGroupMaterializer>,
}

impl RemoteExecutionConsumerMaterializer {
    pub fn new(group_materializer: Arc<RemoteExecutionGroupMaterializer>) -> Self {
        Self { group_materializer }
    }
}

impl NodeMaterializer for RemoteExecutionConsumerMaterializer {
    fn materialize(
        &self,
        node: &dyn Node,
        time_range: QueryTimeRange,
        ctx: &MaterializeContext,
    ) -> Result<MaterializedOperator, Error> {
        let consumer = node
            .as_any()
            .downcast_ref::<RemoteExecutionConsumer>()
            .ok_or_else(|| {
                Error::Message(format!(
                    "expected node of type RemoteExecutionConsumer, got {}",
                    go_type_name(node)
                ))
            })?;
        let group = consumer
            .child(0)
            .ok_or_else(|| Error::Message("remote execution consumer has no group".into()))?;
        let factory = self
            .group_materializer
            .factory_for_node(group, time_range, ctx)?;
        factory.produce_operator_for_consuming_node(consumer, time_range)
    }
}

/// Registers the group and consumer materializers on `engine`, like the two
/// `RegisterNodeMaterializer` calls in Go `v2.RegisterRemoteExecutionMaterializers`.
pub fn register_remote_execution_materializers(
    engine: &Engine,
    group_evaluator_factory: GroupEvaluatorFactory,
) -> Result<(), String> {
    let group = Arc::new(RemoteExecutionGroupMaterializer::new(group_evaluator_factory));
    engine
        .register_node_materializer(NodeType::RemoteExecGroup, group.clone())
        .map_err(|err| format!("unable to register remote execution group materializer: {err}"))?;
    engine
        .register_node_materializer(
            NodeType::RemoteExecConsumer,
            Arc::new(RemoteExecutionConsumerMaterializer::new(group)),
        )
        .map_err(|err| {
            format!("unable to register remote execution consumer materializer: {err}")
        })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use mimir_proto::client::streaming::MemoryConsumptionTracker;
    use mimir_proto::statspb::{SafeStats, Stats};

    use super::*;
    use crate::operators::selectors::MemoryStorage;
    use crate::planning::core::VectorSelector;
    use crate::planning::QueryParameters;
    use crate::types::{
        Annotations, InstantVectorSeriesData, OperatorEvaluationStats, SeriesMetadata,
    };

    struct DummyInstantResp;
    impl RemoteExecutionResponse for DummyInstantResp {
        fn start(&mut self) -> Result<(), Error> {
            Ok(())
        }
        fn finished_reading(&mut self) -> Result<Stats, Error> {
            Ok(Stats::default())
        }
        fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
            Ok((
                OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, SafeStats::default()),
                Annotations::default(),
            ))
        }
        fn close(&mut self) {}
    }
    impl InstantVectorRemoteExecutionResponse for DummyInstantResp {
        fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
            Ok(Vec::new())
        }
        fn get_next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
            Ok(InstantVectorSeriesData {
                floats: Vec::new(),
                histograms: Vec::new(),
            })
        }
    }

    struct CountingEvaluator {
        nodes: Mutex<Vec<String>>,
    }
    impl GroupEvaluator for CountingEvaluator {
        fn create_scalar_execution(
            &self,
            _node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error> {
            Err(Error::Message("unexpected scalar".into()))
        }
        fn create_instant_vector_execution(
            &self,
            node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn InstantVectorRemoteExecutionResponse>, Error> {
            self.nodes.lock().unwrap().push(node.describe());
            Ok(Box::new(DummyInstantResp))
        }
        fn create_range_vector_execution(
            &self,
            _node: Box<dyn Node>,
            _time_range: QueryTimeRange,
        ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
            Err(Error::Message("unexpected range".into()))
        }
        fn local_stats(&self) -> Option<SafeStats> {
            None
        }
    }

    #[test]
    fn remote_execution_consumers_share_group_evaluator_within_one_materialize_context() {
        let created = Arc::new(AtomicUsize::new(0));
        let created_clone = Arc::clone(&created);
        let group_mat = Arc::new(RemoteExecutionGroupMaterializer::new(Arc::new(
            move |_eager, _params, _mem, _ctx| {
                created_clone.fetch_add(1, Ordering::SeqCst);
                Arc::new(CountingEvaluator {
                    nodes: Mutex::new(Vec::new()),
                })
            },
        )));
        let consumer_mat = RemoteExecutionConsumerMaterializer::new(Arc::clone(&group_mat));

        let mut group = RemoteExecutionGroup::new(true);
        group.nodes = vec![
            Box::new(VectorSelector::default()),
            Box::new(VectorSelector::default()),
        ];
        // Both consumers hold clones of the same RemoteExecutionGroup (preserving graph_id).
        let c0 = RemoteExecutionConsumer::new(0, group.clone());
        let c1 = RemoteExecutionConsumer::new(1, group.clone());

        let range = QueryTimeRange::new_range(0, 60_000, 15_000);
        let ctx1 = MaterializeContext::new(
            Arc::new(MemoryStorage::default()),
            QueryParameters::default(),
            Arc::new(MemoryConsumptionTracker::unlimited()),
            false,
        );
        let f0 = group_mat.factory_for_node(&group, range, &ctx1).unwrap();
        let _op0 = consumer_mat.materialize(&c0, range, &ctx1).unwrap();
        let _op1 = consumer_mat.materialize(&c1, range, &ctx1).unwrap();
        let f1 = group_mat.factory_for_node(&group, range, &ctx1).unwrap();

        assert_eq!(
            created.load(Ordering::SeqCst),
            1,
            "multiple consumers of the same RemoteExecutionGroup must share one GroupEvaluator"
        );
        assert!(Arc::ptr_eq(&f0.group_evaluator, &f1.group_evaluator));

        // Within the same ctx1, a second evaluation range must produce a distinct GroupEvaluator,
        // and repeating the original range must reuse f0.
        let range2 = QueryTimeRange::new_range(60_000, 120_000, 15_000);
        let _op_r2 = consumer_mat.materialize(&c0, range2, &ctx1).unwrap();
        let f_range2 = group_mat.factory_for_node(&group, range2, &ctx1).unwrap();
        assert_eq!(created.load(Ordering::SeqCst), 2);
        assert!(!Arc::ptr_eq(&f0.group_evaluator, &f_range2.group_evaluator));

        let f_repeat = group_mat.factory_for_node(&group, range, &ctx1).unwrap();
        assert_eq!(created.load(Ordering::SeqCst), 2);
        assert!(Arc::ptr_eq(&f0.group_evaluator, &f_repeat.group_evaluator));

        // A second query uses a fresh MaterializeContext and must not share state with ctx1.
        let ctx2 = MaterializeContext::new(
            Arc::new(MemoryStorage::default()),
            QueryParameters::default(),
            Arc::new(MemoryConsumptionTracker::unlimited()),
            false,
        );
        let f2 = group_mat.factory_for_node(&group, range, &ctx2).unwrap();
        assert_eq!(created.load(Ordering::SeqCst), 3);
        assert!(!Arc::ptr_eq(&f0.group_evaluator, &f2.group_evaluator));
    }
}
