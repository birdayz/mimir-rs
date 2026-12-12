//! Broker between the queue tree and tenant-consumer assignments.
//!
//! Ported from github.com/grafana/mimir/pkg/queue/queue_broker.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::queue::consumer_connections::{
    ConsumerConnections, ConsumerWorkerConn, ConsumerWorkerDequeueRequest,
};
use crate::queue::queue::{QueueError, ReservationRejectedError};
use crate::queue::reservation::Reservation;
use crate::queue::tenant_consumer_shards::{QueueTenant, TenantConsumerShards};
use crate::queue::tree::{
    ConsumerWorkerQueuePriorityAlgo, DequeueArgs, MultiAlgorithmTreeQueue, QueueItem,
    TenantConsumerQueuingAlgorithm, Tree,
};

pub const UNKNOWN_DIMENSION: &str = "unknown";
#[allow(non_upper_case_globals)]
pub const UnknownDimension: &str = UNKNOWN_DIMENSION;

#[derive(Debug)]
pub struct TenantItem {
    pub tenant_id: String,
    pub queue_dimension: String,
    pub item: QueueItem,
    pub reservation: Option<Arc<Reservation>>,
}

impl TenantItem {
    pub fn new(
        tenant_id: String,
        queue_dimension: String,
        item: QueueItem,
        reservation: Option<Arc<Reservation>>,
    ) -> Self {
        Self {
            tenant_id,
            queue_dimension,
            item,
            reservation,
        }
    }
}

pub struct QueueBroker {
    pub tree: MultiAlgorithmTreeQueue,
    pub tenant_consumer_assignments: TenantConsumerShards,
    pub consumer_connections: ConsumerConnections,
    pub max_tenant_queue_size: usize,
    pub idle_slots_by_tenant: HashMap<String, usize>,
    pub(crate) tenant_consumer_algorithm: Arc<TenantConsumerQueuingAlgorithm>,
}

impl QueueBroker {
    pub fn new(max_tenant_queue_size: usize, forget_delay: Duration) -> Self {
        let consumer_connections = ConsumerConnections::new(forget_delay);
        let tenant_consumer_assignments = TenantConsumerShards::new();
        let tenant_consumer_algorithm = tenant_consumer_assignments.queuing_algorithm.clone();
        let tree = MultiAlgorithmTreeQueue::new(vec![
            Arc::new(ConsumerWorkerQueuePriorityAlgo::new()),
            tenant_consumer_algorithm.clone(),
        ])
        .unwrap_or_else(|error| panic!("error creating the tree queue: {error}"));
        Self {
            tree,
            tenant_consumer_assignments,
            consumer_connections,
            max_tenant_queue_size,
            idle_slots_by_tenant: HashMap::new(),
            tenant_consumer_algorithm,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.tree.is_empty()
    }

    pub fn item_count(&self) -> usize {
        self.tree.item_count()
    }

    pub fn enqueue_item_back(
        &mut self,
        item: TenantItem,
        tenant_max_consumers: usize,
    ) -> Result<(), QueueError> {
        if item.tenant_id.is_empty() {
            return Err(QueueError::InvalidTenantID);
        }
        if self.tenant_occupancy(&item.tenant_id) >= self.max_tenant_queue_size {
            return Err(QueueError::TooManyRequests);
        }
        self.tenant_consumer_assignments
            .create_or_update_tenant(&item.tenant_id, tenant_max_consumers)?;
        self.tree
            .enqueue_back_by_path(self.queue_path(&item), Box::new(item))
            .map_err(QueueError::Other)
    }

    pub fn tenant_occupancy(&self, tenant_id: &str) -> usize {
        self.tenant_consumer_algorithm
            .total_queue_size_for_tenant(tenant_id)
            .saturating_add(
                self.idle_slots_by_tenant
                    .get(tenant_id)
                    .copied()
                    .unwrap_or(0),
            )
    }

    pub fn enqueue_item_front(
        &mut self,
        item: TenantItem,
        tenant_max_consumers: usize,
    ) -> Result<(), QueueError> {
        self.tenant_consumer_assignments
            .create_or_update_tenant(&item.tenant_id, tenant_max_consumers)?;
        self.tree
            .enqueue_front_by_path(self.queue_path(&item), Box::new(item))
            .map_err(QueueError::Other)
    }

    pub fn reserve_for_tenant(&mut self, tenant_id: &str, slots: usize) -> Result<(), QueueError> {
        if tenant_id.is_empty() {
            return Err(QueueError::InvalidTenantID);
        }
        if slots == 0 {
            return Err(QueueError::InvalidReservationSlots);
        }
        if slots > self.max_tenant_queue_size {
            return Err(QueueError::ReservationExceedsCap);
        }
        let queued = self
            .tenant_consumer_algorithm
            .total_queue_size_for_tenant(tenant_id);
        let idle = self
            .idle_slots_by_tenant
            .get(tenant_id)
            .copied()
            .unwrap_or(0);
        if slots
            > self
                .max_tenant_queue_size
                .saturating_sub(queued)
                .saturating_sub(idle)
        {
            return Err(QueueError::ReservationRejected(ReservationRejectedError {
                requested: slots,
                queued,
                idle,
                max_tenant_queue_size: self.max_tenant_queue_size,
            }));
        }
        *self
            .idle_slots_by_tenant
            .entry(tenant_id.to_string())
            .or_insert(0) += slots;
        Ok(())
    }

    pub fn release_for_tenant(&mut self, tenant_id: &str, slots: usize) -> usize {
        let idle = self
            .idle_slots_by_tenant
            .get(tenant_id)
            .copied()
            .unwrap_or(0);
        if slots >= idle {
            self.idle_slots_by_tenant.remove(tenant_id);
            return slots - idle;
        }
        self.idle_slots_by_tenant
            .insert(tenant_id.to_string(), idle - slots);
        0
    }

    pub fn enqueue_reserved_item_back(
        &mut self,
        item: TenantItem,
        tenant_max_consumers: usize,
    ) -> Result<bool, QueueError> {
        self.tenant_consumer_assignments
            .create_or_update_tenant(&item.tenant_id, tenant_max_consumers)?;
        let tenant_id = item.tenant_id.clone();
        self.tree
            .enqueue_back_by_path(self.queue_path(&item), Box::new(item))
            .map_err(QueueError::Other)?;
        let idle = self
            .idle_slots_by_tenant
            .get(&tenant_id)
            .copied()
            .unwrap_or(0);
        if idle <= 1 {
            self.idle_slots_by_tenant.remove(&tenant_id);
        } else {
            self.idle_slots_by_tenant.insert(tenant_id, idle - 1);
        }
        Ok(idle < 1)
    }

    pub fn return_slot_for_tenant(&mut self, tenant_id: &str) {
        *self
            .idle_slots_by_tenant
            .entry(tenant_id.to_string())
            .or_insert(0) += 1;
    }

    pub fn queue_path(&self, item: &TenantItem) -> Vec<String> {
        let dimension = if item.queue_dimension.is_empty() {
            UNKNOWN_DIMENSION
        } else {
            &item.queue_dimension
        };
        vec![dimension.to_string(), item.tenant_id.clone()]
    }

    pub fn dequeue_item_for_consumer(
        &mut self,
        dequeue_req: &ConsumerWorkerDequeueRequest,
    ) -> (
        Option<TenantItem>,
        Option<QueueTenant>,
        i64,
        Result<(), QueueError>,
    ) {
        if !self
            .consumer_connections
            .consumer_is_available(&dequeue_req.conn.consumer_id)
        {
            return (
                None,
                None,
                self.tenant_consumer_algorithm.tenant_order_index(),
                Err(QueueError::ConsumerShuttingDown),
            );
        }
        if dequeue_req.conn.worker_id()
            == crate::queue::consumer_connections::UNREGISTERED_WORKER_ID
        {
            return (
                None,
                None,
                self.tenant_consumer_algorithm.tenant_order_index(),
                Err(QueueError::ConsumerWorkerDisconnected),
            );
        }

        let (path, value) = self.tree.dequeue(Some(&DequeueArgs {
            consumer_id: dequeue_req.conn.consumer_id.clone(),
            worker_id: dequeue_req.conn.worker_id(),
            last_tenant_index: dequeue_req.last_tenant_index.last,
        }));
        let Some(value) = value else {
            return (
                None,
                None,
                self.tenant_consumer_algorithm.tenant_order_index(),
                Ok(()),
            );
        };
        let item = match value.downcast::<TenantItem>() {
            Ok(item) => *item,
            Err(_) => {
                return (
                    None,
                    None,
                    self.tenant_consumer_algorithm.tenant_order_index(),
                    Err(QueueError::Other("queued item has wrong type".to_string())),
                )
            }
        };
        let tenant = self
            .tenant_consumer_assignments
            .tenants_by_id
            .get(&item.tenant_id)
            .cloned();
        let tenant_is_empty = self
            .tenant_consumer_algorithm
            .total_queue_size_for_tenant(&item.tenant_id)
            == 0;
        if self.tree.get_node(&path).is_none() && tenant_is_empty {
            self.tenant_consumer_assignments
                .remove_tenant(&item.tenant_id);
        }
        (
            Some(item),
            tenant,
            self.tenant_consumer_algorithm.tenant_order_index(),
            Ok(()),
        )
    }

    pub fn consumer_connections_worker_id(&self, consumer_id: &str) -> i64 {
        self.consumer_connections
            .worker_id_for_consumer(consumer_id)
            .unwrap_or(crate::queue::consumer_connections::UNREGISTERED_WORKER_ID)
    }

    pub fn add_consumer_worker_conn(&mut self, conn: &mut ConsumerWorkerConn) -> bool {
        if self.consumer_connections.add_consumer_worker_conn(conn) {
            self.tenant_consumer_assignments
                .add_consumer(&conn.consumer_id);
            return self
                .tenant_consumer_assignments
                .recompute_tenant_consumers();
        }
        false
    }

    pub fn remove_consumer_worker_conn(
        &mut self,
        conn: &mut ConsumerWorkerConn,
        now: Instant,
    ) -> bool {
        if self
            .consumer_connections
            .remove_consumer_worker_conn(conn, now)
        {
            return self
                .tenant_consumer_assignments
                .remove_consumers(std::slice::from_ref(&conn.consumer_id));
        }
        false
    }

    pub fn notify_consumer_shutdown(&mut self, consumer_id: &str) -> bool {
        if self.consumer_connections.shutdown_consumer(consumer_id) {
            return self
                .tenant_consumer_assignments
                .remove_consumers(&[consumer_id.to_string()]);
        }
        false
    }

    pub fn forget_disconnected_consumers(&mut self, now: Instant) -> bool {
        let removed = self.consumer_connections.remove_forgettable_consumers(now);
        self.tenant_consumer_assignments.remove_consumers(&removed)
    }
}
