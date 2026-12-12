//! Multi-algorithm hierarchical queue.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/tree/multi_algorithm_tree_queue.go

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use parking_lot::Mutex;

use super::{node_name, NodeRef, QueueItem, QueuingAlgorithm};

pub type QueuePath = Vec<String>;
pub type QueueIndex = i64;

#[derive(Debug, Clone)]
pub struct DequeueArgs {
    pub consumer_id: String,
    pub worker_id: i64,
    pub last_tenant_index: i64,
}

pub trait Tree {
    fn enqueue_front_by_path(&self, path: QueuePath, item: QueueItem) -> Result<(), String>;
    fn enqueue_back_by_path(&self, path: QueuePath, item: QueueItem) -> Result<(), String>;
    fn dequeue(&self, dequeue_args: Option<&DequeueArgs>) -> (QueuePath, Option<QueueItem>);
    fn get_node(&self, path: &[String]) -> Option<NodeRef>;
    fn get_or_add_node(&self, path: &[String]) -> Result<NodeRef, String>;
    fn item_count(&self) -> usize;
    fn is_empty(&self) -> bool;
}

pub struct MultiAlgorithmTreeQueue {
    pub(crate) root_node: NodeRef,
    pub(crate) algos_by_depth: Vec<Option<Arc<dyn QueuingAlgorithm>>>,
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("name", &self.name)
            .field("height", &self.height)
            .field("queue_position", &self.queue_position)
            .field("children_checked", &self.children_checked)
            .finish()
    }
}

pub struct Node {
    pub name: String,
    /// Queue entries are None for Go nil values: they occupy a slot but do not
    /// satisfy a dequeue.
    pub local_queue: Option<VecDeque<Option<QueueItem>>>,
    pub queue_position: usize,
    pub queue_order: Vec<String>,
    pub queue_map: HashMap<String, NodeRef>,
    pub height: i64,
    pub queuing_algorithm: Option<Arc<dyn QueuingAlgorithm>>,
    pub children_checked: usize,
}

impl Node {
    pub fn new(
        name: String,
        height: i64,
        queuing_algorithm: Option<Arc<dyn QueuingAlgorithm>>,
    ) -> Result<Self, String> {
        if height < 0 {
            return Err("cannot create a node at negative height".to_string());
        }
        let is_leaf = queuing_algorithm.is_none();
        Ok(Self {
            name,
            local_queue: is_leaf.then(VecDeque::new),
            queue_position: 0,
            queue_order: Vec::new(),
            queue_map: if is_leaf {
                HashMap::new()
            } else {
                HashMap::with_capacity(1)
            },
            height,
            queuing_algorithm,
            children_checked: 0,
        })
    }

    pub fn is_leaf(&self) -> bool {
        self.queuing_algorithm.is_none()
    }

    pub fn is_empty(&self) -> bool {
        if self.is_leaf() {
            return self.local_queue.as_ref().is_none_or(VecDeque::is_empty);
        }
        self.queue_map.is_empty()
    }

    pub fn item_count(&self) -> usize {
        if self.is_leaf() {
            return self.local_queue.as_ref().map_or(0, VecDeque::len);
        }
        self.queue_map.values().map(node_count).sum()
    }

    /// Gets a descendant node relative to this node.
    pub fn get_node(&self, path_from_node: &[String]) -> Option<NodeRef> {
        if path_from_node.is_empty() {
            return None;
        }
        let child = self.queue_map.get(&path_from_node[0])?.clone();
        if path_from_node.len() == 1 {
            return Some(child);
        }
        let child_guard = child.lock();
        child_guard.get_node(&path_from_node[1..])
    }
}

fn node_count(node: &NodeRef) -> usize {
    node.lock().item_count()
}

impl MultiAlgorithmTreeQueue {
    pub fn new(queuing_algorithms: Vec<Arc<dyn QueuingAlgorithm>>) -> Result<Self, String> {
        let options = queuing_algorithms.into_iter().map(Some).collect();
        Self::new_from_options(options)
    }

    /// Creates a tree from optional algorithms. A None entry is the Go nil algorithm and
    /// is rejected, matching NewTree.
    pub fn new_from_options(
        queuing_algorithms: Vec<Option<Arc<dyn QueuingAlgorithm>>>,
    ) -> Result<Self, String> {
        if queuing_algorithms.iter().any(Option::is_none) {
            return Err("cannot pass a nil QueuingAlgorithm".to_string());
        }
        let mut algos_by_depth = queuing_algorithms;
        algos_by_depth.push(None);
        let root = Node::new(
            "root".to_string(),
            algos_by_depth.len() as i64 - 1,
            algos_by_depth[0].clone(),
        )?;
        Ok(Self {
            root_node: Arc::new(Mutex::new(root)),
            algos_by_depth,
        })
    }

    pub fn root_node(&self) -> NodeRef {
        self.root_node.clone()
    }

    /// Dequeues without running QueuingAlgorithm setup.
    pub fn dequeue_without_setup(&self) -> (QueuePath, Option<QueueItem>) {
        let (mut path, item) = dequeue_node(&self.root_node);
        if !path.is_empty() {
            path.remove(0);
        }
        (path, item)
    }
}

impl Tree for MultiAlgorithmTreeQueue {
    fn enqueue_front_by_path(&self, path: QueuePath, item: QueueItem) -> Result<(), String> {
        let node = get_or_add_node_from_root(&self.root_node, &path, &self.algos_by_depth)?;
        let mut guard = node.lock();
        let queue = guard
            .local_queue
            .as_mut()
            .ok_or_else(|| "can't enqueue object to non-leaf node".to_string())?;
        queue.push_front(Some(item));
        Ok(())
    }

    fn enqueue_back_by_path(&self, path: QueuePath, item: QueueItem) -> Result<(), String> {
        if path.len() != self.algos_by_depth.len() - 1 {
            return Err("can't enqueue object to non-leaf node".to_string());
        }
        let node = get_or_add_node_from_root(&self.root_node, &path, &self.algos_by_depth)?;
        let mut guard = node.lock();
        let queue = guard
            .local_queue
            .as_mut()
            .ok_or_else(|| "can't enqueue object to non-leaf node".to_string())?;
        queue.push_back(Some(item));
        Ok(())
    }

    fn dequeue(&self, dequeue_args: Option<&DequeueArgs>) -> (QueuePath, Option<QueueItem>) {
        if let Some(args) = dequeue_args {
            for algo in self.algos_by_depth.iter().flatten() {
                algo.setup(args);
            }
        }
        let (mut path, item) = dequeue_node(&self.root_node);
        if !path.is_empty() {
            path.remove(0);
        }
        (path, item)
    }

    fn get_node(&self, path: &[String]) -> Option<NodeRef> {
        if path.is_empty() {
            return Some(self.root_node.clone());
        }
        let mut current = self.root_node.clone();
        for segment in path {
            let next = current.lock().queue_map.get(segment).cloned()?;
            current = next;
        }
        Some(current)
    }

    fn get_or_add_node(&self, path: &[String]) -> Result<NodeRef, String> {
        get_or_add_node_from_root(&self.root_node, path, &self.algos_by_depth)
    }

    fn item_count(&self) -> usize {
        self.root_node.lock().item_count()
    }

    fn is_empty(&self) -> bool {
        self.root_node.lock().is_empty()
    }
}

fn get_or_add_node_from_root(
    root: &NodeRef,
    path: &[String],
    algos_by_depth: &[Option<Arc<dyn QueuingAlgorithm>>],
) -> Result<NodeRef, String> {
    let mut current = root.clone();
    for segment in path {
        let (child, parent_height) = {
            let guard = current.lock();
            if guard.is_leaf() {
                return Err("can't enqueue object to non-leaf node".to_string());
            }
            (guard.queue_map.get(segment).cloned(), guard.height)
        };
        let child = match child {
            Some(child) => child,
            None => {
                let child_height = parent_height - 1;
                let child_depth = algos_by_depth.len() as i64 - child_height - 1;
                let algo = algos_by_depth.get(child_depth as usize).cloned().flatten();
                let new_child =
                    Arc::new(Mutex::new(Node::new(segment.clone(), child_height, algo)?));
                let parent_algo = current
                    .lock()
                    .queuing_algorithm
                    .clone()
                    .ok_or_else(|| "cannot add child to leaf node".to_string())?;
                parent_algo.add_child_node(&current, &new_child);
                new_child
            }
        };
        current = child;
    }
    Ok(current)
}

fn dequeue_node(node: &NodeRef) -> (Vec<String>, Option<QueueItem>) {
    let mut value = None;
    let mut child_path = Vec::new();
    let mut path = vec![node_name(node)];
    let mut checked_all_nodes = false;

    while value.is_none() && !checked_all_nodes {
        let (is_empty, is_leaf, children_checked, queue_len) = {
            let guard = node.lock();
            (
                guard.is_empty(),
                guard.is_leaf(),
                guard.children_checked,
                guard.queue_map.len(),
            )
        };
        if is_empty {
            break;
        }

        let dequeue_node_ref = if is_leaf {
            checked_all_nodes = true;
            Some(node.clone())
        } else {
            checked_all_nodes = children_checked == queue_len;
            let algo = node.lock().queuing_algorithm.clone();
            algo.and_then(|algo| algo.dequeue_select_node(node))
        };

        match &dequeue_node_ref {
            Some(selected_node) if Arc::ptr_eq(selected_node, node) => {
                if is_leaf {
                    let mut guard = node.lock();
                    if let Some(queue) = guard.local_queue.as_mut() {
                        value = queue.pop_front().flatten();
                    }
                }
            }
            None => {
                checked_all_nodes = true;
            }
            Some(selected_node) => {
                let (sub_path, sub_value) = dequeue_node(selected_node);
                child_path = sub_path;
                value = sub_value;
            }
        }

        if value.is_none() {
            let mut guard = node.lock();
            guard.children_checked += 1;
        }
        let algo = node.lock().queuing_algorithm.clone();
        if let Some(algo) = algo {
            algo.dequeue_update_state(node, dequeue_node_ref.as_ref());
        }
    }

    node.lock().children_checked = 0;
    path.extend(child_path);
    (path, value)
}

pub fn tenant_queue_count(tree: &MultiAlgorithmTreeQueue) -> usize {
    let mut count = 0;
    for algo in tree.algos_by_depth.iter().flatten() {
        if let Some(tqqa) = algo
            .as_any()
            .downcast_ref::<super::TenantConsumerQueuingAlgorithm>()
        {
            for tenant in tqqa.tenant_id_order() {
                if !tenant.is_empty() {
                    count += 1;
                }
            }
        }
    }
    count
}

pub fn get_or_add_node(path: QueuePath, tree: &dyn Tree) -> Result<(), String> {
    tree.get_or_add_node(&path).map(|_| ())
}

pub fn root_node(tree: &MultiAlgorithmTreeQueue) -> NodeRef {
    tree.root_node.clone()
}

pub fn multi_algorithm_tree_queue_delete_node(
    starting_node: &NodeRef,
    path_from_node: &[String],
) -> bool {
    if path_from_node.is_empty() {
        return false;
    }
    let mut parent = starting_node.clone();
    for segment in &path_from_node[..path_from_node.len() - 1] {
        let next = parent.lock().queue_map.get(segment).cloned();
        let Some(next) = next else {
            return false;
        };
        parent = next;
    }
    let delete_name = &path_from_node[path_from_node.len() - 1];
    let delete_node = parent.lock().queue_map.get(delete_name).cloned();
    let Some(delete_node) = delete_node else {
        return false;
    };
    {
        let mut guard = delete_node.lock();
        guard.queue_map.clear();
        if let Some(queue) = guard.local_queue.as_mut() {
            queue.clear();
        }
    }
    let algo = parent.lock().queuing_algorithm.clone();
    if let Some(algo) = algo {
        algo.dequeue_update_state(&parent, Some(&delete_node));
    }
    true
}

/// Enqueues a nil queue value at the back of path, creating missing nodes.
pub fn enqueue_back_nil(tree: &dyn Tree, path: QueuePath) -> Result<(), String> {
    let node = tree.get_or_add_node(&path)?;
    let mut guard = node.lock();
    let queue = guard
        .local_queue
        .as_mut()
        .ok_or_else(|| "can't enqueue object to non-leaf node".to_string())?;
    queue.push_back(None);
    Ok(())
}

/// Enqueues a nil queue value at the front of path, creating missing nodes.
pub fn enqueue_front_nil(tree: &dyn Tree, path: QueuePath) -> Result<(), String> {
    let node = tree.get_or_add_node(&path)?;
    let mut guard = node.lock();
    let queue = guard
        .local_queue
        .as_mut()
        .ok_or_else(|| "can't enqueue object to non-leaf node".to_string())?;
    queue.push_front(None);
    Ok(())
}
