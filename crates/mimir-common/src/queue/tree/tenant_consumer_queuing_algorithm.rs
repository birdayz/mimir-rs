//! Shuffle-shard-aware tenant round-robin.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/tree/tenant_consumer_queuing_algorithm.go

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::Mutex;

use super::{node_name, DequeueArgs, NodeRef, QueuingAlgorithm};

pub type TenantID = String;
pub type ConsumerID = String;

pub const EMPTY_TENANT_ID: &str = "";
pub const NEW_CONSUMER_TENANT_INDEX: i64 = -1;

#[derive(Debug)]
pub struct TenantConsumerQueuingAlgorithm {
    state: Mutex<TenantConsumerState>,
}

#[derive(Debug, Default)]
struct TenantConsumerState {
    tenant_consumer_ids: HashMap<TenantID, Option<HashSet<ConsumerID>>>,
    tenant_id_order: Vec<String>,
    current_consumer: ConsumerID,
    tenant_nodes: HashMap<String, Vec<NodeRef>>,
    tenant_order_index: i64,
}

impl Default for TenantConsumerQueuingAlgorithm {
    fn default() -> Self {
        Self::new()
    }
}

impl TenantConsumerQueuingAlgorithm {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(TenantConsumerState::default()),
        }
    }

    pub fn add_tenant(&self, tenant_id: String) -> usize {
        let mut state = self.state.lock();
        for (index, id) in state.tenant_id_order.iter().enumerate() {
            if id.is_empty() {
                state.tenant_id_order[index] = tenant_id;
                return index;
            }
        }
        state.tenant_id_order.push(tenant_id);
        state.tenant_id_order.len() - 1
    }

    pub fn tenant_order_index(&self) -> i64 {
        self.state.lock().tenant_order_index
    }

    pub fn tenant_id_order(&self) -> Vec<String> {
        self.state.lock().tenant_id_order.clone()
    }

    pub fn consumers_for_tenant(&self, tenant_id: &str) -> Option<HashSet<ConsumerID>> {
        self.state
            .lock()
            .tenant_consumer_ids
            .get(tenant_id)
            .cloned()
            .flatten()
    }

    pub fn consumers_for_tenant_ref(&self, tenant_id: &str) -> Option<Option<HashSet<ConsumerID>>> {
        self.state
            .lock()
            .tenant_consumer_ids
            .get(tenant_id)
            .cloned()
    }

    pub fn set_consumers_for_tenant(
        &self,
        tenant_id: &str,
        consumer_set: Option<HashSet<ConsumerID>>,
    ) {
        self.state
            .lock()
            .tenant_consumer_ids
            .insert(tenant_id.to_string(), consumer_set);
    }

    pub fn total_queue_size_for_tenant(&self, tenant_id: &str) -> usize {
        let nodes = self
            .state
            .lock()
            .tenant_nodes
            .get(tenant_id)
            .cloned()
            .unwrap_or_default();
        nodes.iter().map(|node| node.lock().item_count()).sum()
    }

    pub fn current_consumer(&self) -> String {
        self.state.lock().current_consumer.clone()
    }

    /// Creates the algorithm with initial state, for tests that mirror direct
    /// construction of the upstream struct.
    pub fn new_with_state_for_tests(
        tenant_consumer_ids: HashMap<TenantID, Option<HashSet<ConsumerID>>>,
        tenant_nodes: HashMap<String, Vec<NodeRef>>,
        current_consumer: ConsumerID,
    ) -> Self {
        Self {
            state: Mutex::new(TenantConsumerState {
                tenant_consumer_ids,
                tenant_id_order: Vec::new(),
                current_consumer,
                tenant_nodes,
                tenant_order_index: 0,
            }),
        }
    }

    /// Returns the tenant order for crate-internal consistency checks.
    pub fn tenant_id_order_snapshot(&self) -> Vec<String> {
        self.tenant_id_order()
    }

    pub fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl QueuingAlgorithm for TenantConsumerQueuingAlgorithm {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn setup(&self, dequeue_args: &DequeueArgs) {
        let mut state = self.state.lock();
        state.current_consumer = dequeue_args.consumer_id.clone();
        state.tenant_order_index = dequeue_args.last_tenant_index;
    }

    fn add_child_node(&self, parent: &NodeRef, child: &NodeRef) {
        let child_name = node_name(child);
        let mut state = self.state.lock();
        let tenant_has_any_queue = state.tenant_nodes.contains_key(&child_name);

        parent
            .lock()
            .queue_map
            .insert(child_name.clone(), child.clone());
        state
            .tenant_nodes
            .entry(child_name.clone())
            .or_default()
            .push(child.clone());

        if tenant_has_any_queue {
            return;
        }

        for element in &mut state.tenant_id_order {
            if *element == child_name {
                return;
            }
            if element.is_empty() {
                *element = child_name.clone();
                return;
            }
        }
        state.tenant_id_order.push(child_name);
    }

    fn dequeue_select_node(&self, node: &NodeRef) -> Option<NodeRef> {
        let mut state = self.state.lock();
        {
            let guard = node.lock();
            if guard.is_leaf() || guard.queue_map.is_empty() {
                drop(guard);
                return Some(node.clone());
            }
        }
        if state.current_consumer.is_empty() {
            return None;
        }

        state.tenant_order_index += 1;
        if state.tenant_order_index >= state.tenant_id_order.len() as i64 {
            state.tenant_order_index = 0;
        }
        let mut check_index = state.tenant_order_index;

        for _ in 0..state.tenant_id_order.len() {
            if check_index >= state.tenant_id_order.len() as i64 {
                check_index = 0;
            }
            let tenant_name = state.tenant_id_order[check_index as usize].clone();
            let tenant_id = tenant_name.clone();

            let child = node.lock().queue_map.get(&tenant_name).cloned();
            if child.is_none() {
                check_index += 1;
                continue;
            }

            let assigned = state.tenant_consumer_ids.get(&tenant_id).cloned().flatten();
            match assigned {
                None => {
                    state.tenant_order_index = check_index;
                    return child;
                }
                Some(consumer_set) => {
                    if consumer_set.contains(&state.current_consumer) {
                        state.tenant_order_index = check_index;
                        return child;
                    }
                }
            }
            check_index += 1;
        }
        None
    }

    fn dequeue_update_state(&self, node: &NodeRef, dequeued_from: Option<&NodeRef>) {
        let Some(dequeued_from) = dequeued_from else {
            return;
        };
        if !super::node_is_empty(dequeued_from) {
            return;
        }

        let child_name = node_name(dequeued_from);
        node.lock().queue_map.remove(&child_name);

        let mut state = self.state.lock();
        let mut removed_index = None;
        if let Some(nodes) = state.tenant_nodes.get_mut(&child_name) {
            for (index, tenant_node) in nodes.iter().enumerate() {
                if Arc::ptr_eq(tenant_node, dequeued_from) {
                    nodes.remove(index);
                    break;
                }
            }
        }
        if state
            .tenant_nodes
            .get(&child_name)
            .is_some_and(Vec::is_empty)
        {
            for (index, name) in state.tenant_id_order.iter_mut().enumerate() {
                if *name == child_name {
                    *name = EMPTY_TENANT_ID.to_string();
                    removed_index = Some(index);
                    break;
                }
            }

            let mut empty_at_end = 0;
            for name in state.tenant_id_order.iter().rev() {
                if name.is_empty() {
                    empty_at_end += 1;
                } else {
                    break;
                }
            }
            let new_len = state.tenant_id_order.len() - empty_at_end;
            state.tenant_id_order.truncate(new_len);
            let _ = removed_index;
        }
    }
}

pub fn current_consumer(qa: &TenantConsumerQueuingAlgorithm) -> String {
    qa.current_consumer()
}
