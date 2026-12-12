//! Usage-tracker partition ring configuration and helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_partition_ring.go

use std::time::Duration;

use mimir_config::KVStoreConfig;
use serde::{Deserialize, Serialize};

pub const PARTITION_RING_KEY: &str = "usage-tracker-partitions";
pub const PARTITION_RING_NAME: &str = "usage-tracker-partitions";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PartitionRingConfig {
    pub kvstore: KVStoreConfig,
    #[serde(skip)]
    pub lifecycler_polling_interval: Duration,
    #[serde(skip)]
    pub wait_owners_duration_on_pending: Duration,
}

impl Default for PartitionRingConfig {
    fn default() -> Self {
        Self {
            kvstore: KVStoreConfig::default(),
            lifecycler_polling_interval: Duration::ZERO,
            wait_owners_duration_on_pending: Duration::ZERO,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PartitionLifecyclerParams {
    pub partition_id: i32,
    pub instance_id: String,
    pub wait_owners_count_on_pending: usize,
    pub wait_owners_duration_on_pending: Duration,
    pub delete_inactive_partition_after: Duration,
    pub polling_interval: Duration,
}

impl PartitionRingConfig {
    pub fn to_lifecycler_config(
        &self,
        partition_id: i32,
        instance_id: &str,
    ) -> PartitionLifecyclerParams {
        let wait = if self.wait_owners_duration_on_pending.is_zero() {
            Duration::from_secs(10)
        } else {
            self.wait_owners_duration_on_pending
        };
        PartitionLifecyclerParams {
            partition_id,
            instance_id: instance_id.to_string(),
            wait_owners_count_on_pending: 1,
            wait_owners_duration_on_pending: wait,
            delete_inactive_partition_after: Duration::from_secs(3600),
            polling_interval: self.lifecycler_polling_interval,
        }
    }
}
