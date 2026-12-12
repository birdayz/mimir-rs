//! Request queue: fair multi-tenant dispatch between producers and consumer-workers.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/queue/queue.go
//! - github.com/grafana/mimir/pkg/queue/queue_broker.go
//! - github.com/grafana/mimir/pkg/queue/consumer_connections.go
//! - github.com/grafana/mimir/pkg/queue/max_queue_length.go
//! - github.com/grafana/mimir/pkg/queue/reservation.go
//! - github.com/grafana/mimir/pkg/queue/tenant_consumer_shards.go

pub mod consumer_connections;
pub mod max_queue_length;
#[allow(clippy::module_inception)]
pub mod queue;
pub mod queue_broker;
pub mod reservation;
pub mod tenant_consumer_shards;
pub mod tree;

pub use consumer_connections::{
    ConsumerWorkerConn, ConsumerWorkerConn as ConsumerWorkerConnection,
};
pub use max_queue_length::MaxQueueLengthGauge;
pub use queue::*;
pub use queue_broker::{QueueBroker, UnknownDimension};
pub use reservation::{
    ClosedReservation, IdleSlotsGauge, Reservation, ReservationKey, ReservationMetrics,
    ReservationOutcome,
};
pub use tenant_consumer_shards::QueueTenant;
