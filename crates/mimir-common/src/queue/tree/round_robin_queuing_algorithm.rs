//! Round-robin child selection.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/tree/round_robin_queuing_algorithm.go

use super::{node_is_empty, node_name, DequeueArgs, NodeRef, QueuingAlgorithm};

#[derive(Debug, Default)]
pub struct RoundRobinState;

impl RoundRobinState {
    pub fn new() -> Self {
        Self
    }
}

impl QueuingAlgorithm for RoundRobinState {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn setup(&self, _dequeue_args: &DequeueArgs) {}

    fn add_child_node(&self, parent: &NodeRef, child: &NodeRef) {
        let child_name = node_name(child);
        let mut parent = parent.lock();
        parent.queue_map.insert(child_name.clone(), child.clone());
        let position = parent.queue_position.min(parent.queue_order.len());
        parent.queue_order.insert(position, child_name);
        if parent.queue_order.len() > 1 {
            parent.queue_position += 1;
        }
    }

    fn dequeue_select_node(&self, node: &NodeRef) -> Option<NodeRef> {
        let guard = node.lock();
        if guard.is_leaf() || guard.queue_order.is_empty() {
            drop(guard);
            return Some(node.clone());
        }
        let current_name = guard
            .queue_order
            .get(guard.queue_position)
            .cloned()
            .unwrap_or_default();
        guard.queue_map.get(&current_name).cloned()
    }

    fn dequeue_update_state(&self, node_to_update: &NodeRef, dequeued_from: Option<&NodeRef>) {
        let Some(dequeued_from) = dequeued_from else {
            return;
        };
        let mut node = node_to_update.lock();
        if node.is_leaf() {
            return;
        }
        let child_is_empty =
            !std::sync::Arc::ptr_eq(dequeued_from, node_to_update) && node_is_empty(dequeued_from);
        if child_is_empty {
            let child_name = node_name(dequeued_from);
            node.queue_map.remove(&child_name);
            if let Some(index) = node.queue_order.iter().position(|name| name == &child_name) {
                node.queue_order.remove(index);
            }
        } else {
            node.queue_position += 1;
        }
        if node.queue_position >= node.queue_order.len() {
            node.queue_position = 0;
        }
    }
}
