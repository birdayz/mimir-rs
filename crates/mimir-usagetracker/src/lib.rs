//! Usage tracker: tracks active series per tenant and enforces series limits.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker

pub mod clock;
pub mod config;
pub mod debug_http;
pub mod kafka_metrics;
pub mod partition_handler;
pub mod tenantshard;
pub mod tracker;
pub mod tracker_instance_ring;
pub mod tracker_partition_ring;
pub mod tracker_store;
pub mod tracker_store_collector;
pub mod tracker_store_snapshot;
pub mod trackerop;
pub mod usagetrackerclient;
pub mod usagetrackerpb;

pub use config::Config;
pub use tracker::UsageTracker;
