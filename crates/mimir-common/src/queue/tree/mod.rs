//! Hierarchical multi-algorithm request queue.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/queue/tree/multi_algorithm_tree_queue.go
//! - github.com/grafana/mimir/pkg/queue/tree/round_robin_queuing_algorithm.go
//! - github.com/grafana/mimir/pkg/queue/tree/tenant_consumer_queuing_algorithm.go
//! - github.com/grafana/mimir/pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority.go

use std::any::Any;
use std::sync::Arc;

use parking_lot::Mutex;

pub mod multi_algorithm_tree_queue;
pub mod round_robin_queuing_algorithm;
pub mod tenant_consumer_queuing_algorithm;
pub mod tree_queue_algo_consumer_worker_queue_priority;

pub use multi_algorithm_tree_queue::{
    enqueue_back_nil, enqueue_front_nil, get_or_add_node as GetOrAddNode,
    multi_algorithm_tree_queue_delete_node as DeleteNode, root_node as RootNode,
    tenant_queue_count as TenantQueueCount, DequeueArgs, MultiAlgorithmTreeQueue, Node, QueueIndex,
    QueuePath, Tree,
};
pub use round_robin_queuing_algorithm::RoundRobinState;
pub use tenant_consumer_queuing_algorithm::{
    current_consumer as CurrentConsumer, ConsumerID, TenantConsumerQueuingAlgorithm, TenantID,
    EMPTY_TENANT_ID, NEW_CONSUMER_TENANT_INDEX,
};
pub use tree_queue_algo_consumer_worker_queue_priority::ConsumerWorkerQueuePriorityAlgo;

/// Creates a round-robin algorithm, matching Go's NewRoundRobinState.
#[allow(non_snake_case)]
pub fn NewRoundRobinState() -> Arc<RoundRobinState> {
    Arc::new(RoundRobinState::new())
}

/// Creates a tenant-consumer algorithm, matching Go's NewTenantConsumerQueuingAlgorithm.
#[allow(non_snake_case)]
pub fn NewTenantConsumerQueuingAlgorithm() -> Arc<TenantConsumerQueuingAlgorithm> {
    Arc::new(TenantConsumerQueuingAlgorithm::new())
}

/// Creates a consumer-worker priority algorithm, matching Go's
/// NewConsumerWorkerQueuePriorityAlgo.
#[allow(non_snake_case)]
pub fn NewConsumerWorkerQueuePriorityAlgo() -> Arc<ConsumerWorkerQueuePriorityAlgo> {
    Arc::new(ConsumerWorkerQueuePriorityAlgo::new())
}

/// Opaque queued item. Go uses any; ownership is transferred through the queue.
pub type QueueItem = Box<dyn Any + Send>;

pub type NodeRef = Arc<Mutex<Node>>;

/// Queuing algorithm applied at one tree depth.
///
/// Implementations use interior mutability because one algorithm instance is shared by every
/// node at a depth, matching the Go pointer semantics.
pub trait QueuingAlgorithm: Send + Sync {
    fn setup(&self, dequeue_args: &DequeueArgs);
    fn add_child_node(&self, parent: &NodeRef, child: &NodeRef);
    fn dequeue_select_node(&self, node: &NodeRef) -> Option<NodeRef>;
    fn dequeue_update_state(&self, node: &NodeRef, dequeued_from: Option<&NodeRef>);
    fn as_any(&self) -> &dyn std::any::Any;
}

pub(crate) fn node_is_empty(node: &NodeRef) -> bool {
    node.lock().is_empty()
}

pub(crate) fn node_name(node: &NodeRef) -> String {
    node.lock().name.clone()
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_priority;
