//! Consumer-worker-to-query-component priority.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/tree/tree_queue_algo_consumer_worker_queue_priority.go

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::{node_is_empty, node_name, DequeueArgs, NodeRef, QueuingAlgorithm};

#[derive(Debug, Default)]
pub struct ConsumerWorkerQueuePriorityAlgo {
    state: Mutex<PriorityState>,
}

#[derive(Debug, Default)]
struct PriorityState {
    current_consumer_worker: i64,
    current_node_order_index: usize,
    node_order: Vec<String>,
    node_counts: HashMap<String, usize>,
}

impl ConsumerWorkerQueuePriorityAlgo {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(PriorityState::default()),
        }
    }

    fn wrap_current_node_order_index(state: &mut PriorityState, increment: bool) {
        if increment {
            state.current_node_order_index += 1;
        }
        if state.current_node_order_index >= state.node_order.len() {
            state.current_node_order_index = 0;
        }
    }
}

impl QueuingAlgorithm for ConsumerWorkerQueuePriorityAlgo {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn setup(&self, dequeue_args: &DequeueArgs) {
        let mut state = self.state.lock();
        state.current_consumer_worker = dequeue_args.worker_id;
        if state.node_order.is_empty() {
            state.current_node_order_index = 0;
        } else {
            state.current_node_order_index = (state
                .current_consumer_worker
                .rem_euclid(state.node_order.len() as i64))
                as usize;
        }
    }

    fn add_child_node(&self, parent: &NodeRef, child: &NodeRef) {
        let child_name = node_name(child);
        let mut parent = parent.lock();
        parent.queue_map.insert(child_name.clone(), child.clone());
        drop(parent);

        let mut state = self.state.lock();
        let count = state.node_counts.get(&child_name).copied().unwrap_or(0);
        if count == 0 {
            if state.current_node_order_index == 0 {
                state.node_order.push(child_name.clone());
            } else {
                let index = state.current_node_order_index.min(state.node_order.len());
                state.node_order.insert(index, child_name.clone());
                Self::wrap_current_node_order_index(&mut state, true);
            }
        }
        state.node_counts.insert(child_name, count + 1);
    }

    fn dequeue_select_node(&self, node: &NodeRef) -> Option<NodeRef> {
        let state = self.state.lock();
        let name = state
            .node_order
            .get(state.current_node_order_index)?
            .clone();
        node.lock().queue_map.get(&name).cloned()
    }

    fn dequeue_update_state(&self, node: &NodeRef, dequeued_from: Option<&NodeRef>) {
        let Some(dequeued_from) = dequeued_from else {
            return;
        };
        if Arc::ptr_eq(dequeued_from, node) || !node_is_empty(dequeued_from) {
            return;
        }
        let child_name = node_name(dequeued_from);
        let mut state = self.state.lock();
        if let Some(count) = state.node_counts.get_mut(&child_name) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                if let Some(index) = state.node_order.iter().position(|name| name == &child_name) {
                    state.node_order.remove(index);
                    Self::wrap_current_node_order_index(&mut state, false);
                }
            }
        }
        node.lock().queue_map.remove(&child_name);
    }
}

impl ConsumerWorkerQueuePriorityAlgo {
    pub fn node_order(&self) -> Vec<String> {
        self.state.lock().node_order.clone()
    }

    pub fn current_node_order_index(&self) -> usize {
        self.state.lock().current_node_order_index
    }

    pub fn node_counts(&self) -> HashMap<String, usize> {
        self.state.lock().node_counts.clone()
    }
}
