//! Usage tracker configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker.go (Config)

use std::time::Duration;

use mimir_config::{BackoffConfig, BucketConfig, KafkaConfig, StorageBackendConfig};
use serde::{Deserialize, Serialize};

use crate::tenantshard::{self, DEFAULT_IMPL_VERSION, DEFAULT_NUM_SHARDS, MAX_NUM_SHARDS};
use crate::tracker_instance_ring::InstanceRingConfig;
use crate::tracker_partition_ring::PartitionRingConfig;

pub const SNAPSHOTS_STORAGE_PREFIX: &str = "usage-tracker-snapshots";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,

    pub partitions: i64,
    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub partition_reconcile_interval: Duration,
    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub lost_partitions_shutdown_grace_period: Duration,
    pub max_partitions_to_create_per_reconcile: i64,

    pub instance_ring: InstanceRingConfig,
    pub partition_ring: PartitionRingConfig,

    pub events_storage_writer: KafkaConfig,
    pub events_storage_reader: KafkaConfig,

    pub snapshots_metadata_writer: KafkaConfig,
    pub snapshots_metadata_reader: KafkaConfig,
    pub snapshots_storage: BucketConfig,
    pub snapshots_load_backoff: BackoffConfig,

    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub idle_timeout: Duration,
    pub max_pending_created_series_events: i64,
    pub created_series_events_max_batch_size_bytes: i64,
    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub created_series_events_batch_ttl: Duration,
    pub created_series_events_publish_concurrency: i64,

    pub skip_snapshot_loading_at_startup: bool,
    pub snapshot_interval_jitter: f64,
    pub target_snapshot_file_size_bytes: i64,

    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub snapshot_cleanup_interval: Duration,
    pub snapshot_cleanup_interval_jitter: f64,

    pub max_events_fetch_size: i64,

    pub user_close_to_limit_percentage_threshold: i64,

    pub enable_verbose_series_creation_deletion_prometheus_metrics: bool,

    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub min_time_between_shards_cleanup: Duration,

    pub tenantshard_impl_version: i64,

    pub num_shards: i64,
}

impl Default for Config {
    fn default() -> Self {
        let mut snapshots_backend = StorageBackendConfig::default();
        snapshots_backend.filesystem.dir = "usagetrackersnapshots".to_string();
        Self {
            enabled: false,
            partitions: 64,
            partition_reconcile_interval: Duration::from_secs(10),
            lost_partitions_shutdown_grace_period: Duration::from_secs(30),
            max_partitions_to_create_per_reconcile: 1,
            instance_ring: InstanceRingConfig::default(),
            partition_ring: PartitionRingConfig::default(),
            events_storage_writer: KafkaConfig::default(),
            events_storage_reader: KafkaConfig::default(),
            snapshots_metadata_writer: KafkaConfig::default(),
            snapshots_metadata_reader: KafkaConfig::default(),
            snapshots_storage: BucketConfig {
                backend_cfg: snapshots_backend,
                storage_prefix: String::new(),
            },
            snapshots_load_backoff: BackoffConfig::default(),
            idle_timeout: Duration::from_secs(20 * 60),
            max_pending_created_series_events: 10_000,
            created_series_events_max_batch_size_bytes: 1 << 20,
            created_series_events_batch_ttl: Duration::from_millis(250),
            created_series_events_publish_concurrency: 10,
            skip_snapshot_loading_at_startup: false,
            snapshot_interval_jitter: 0.1,
            target_snapshot_file_size_bytes: 100 * 1024 * 1024,
            snapshot_cleanup_interval: Duration::from_secs(3600),
            snapshot_cleanup_interval_jitter: 0.25,
            max_events_fetch_size: 100,
            user_close_to_limit_percentage_threshold: 90,
            enable_verbose_series_creation_deletion_prometheus_metrics: false,
            min_time_between_shards_cleanup: Duration::from_millis(25),
            tenantshard_impl_version: i64::from(DEFAULT_IMPL_VERSION),
            num_shards: i64::from(DEFAULT_NUM_SHARDS),
        }
    }
}

impl Config {
    pub fn validate_for_client(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        self.validate_common()
    }

    fn validate_common(&self) -> Result<(), String> {
        if !is_power_of_two(self.partitions) {
            return Err(format!(
                "invalid number of partitions {}, must be a power of 2",
                self.partitions
            ));
        }
        if !is_power_of_two(self.num_shards) || self.num_shards > i64::from(MAX_NUM_SHARDS) {
            return Err(format!(
                "invalid number of shards {}, must be a power of 2 between 1 and {}",
                self.num_shards, MAX_NUM_SHARDS
            ));
        }
        tenantshard::Factory::new(self.tenantshard_impl_version as i32, self.num_shards as i32)?;
        Ok(())
    }

    pub fn validate_for_usage_tracker(&self) -> Result<(), String> {
        self.validate_common()?;
        self.events_storage_writer
            .validate()
            .map_err(|e| format!("Events Kafka writer: {e}"))?;
        self.events_storage_reader
            .validate()
            .map_err(|e| format!("Events Kafka reader: {e}"))?;
        self.snapshots_metadata_writer
            .validate()
            .map_err(|e| format!("Snapshots metadata Kafka writer: {e}"))?;
        self.snapshots_metadata_reader
            .validate()
            .map_err(|e| format!("Snapshots metadata Kafka reader: {e}"))?;
        if self.events_storage_writer.auto_create_topic_enabled
            && self
                .events_storage_writer
                .auto_create_topic_default_partitions
                < self.partitions
        {
            return Err(format!(
                "number of configured partitions for events storage {} must be less or equal than the default number of partitions to be auto created {} for the Kafka topic",
                self.partitions, self.events_storage_writer.auto_create_topic_default_partitions
            ));
        }
        if self.snapshots_metadata_writer.auto_create_topic_enabled
            && self
                .snapshots_metadata_writer
                .auto_create_topic_default_partitions
                < self.partitions
        {
            return Err(format!(
                "number of configured partitions for snapshots metadata {} must be less or equal than the default number of partitions to be auto created {} for the Kafka topic",
                self.partitions,
                self.snapshots_metadata_writer.auto_create_topic_default_partitions
            ));
        }
        self.snapshots_storage
            .validate()
            .map_err(|e| e.to_string())?;
        if self.idle_timeout <= Duration::ZERO || self.idle_timeout > Duration::from_secs(3600) {
            return Err(format!(
                "invalid usage-tracker idle timeout {:?}, should be greater than 0 and less than 1 hour",
                self.idle_timeout
            ));
        }
        if !(0.0..=1.0).contains(&self.snapshot_interval_jitter) {
            return Err(format!(
                "invalid usage-tracker snapshot interval jitter {}, should be between 0 and 1",
                self.snapshot_interval_jitter
            ));
        }
        Ok(())
    }

    /// Deserialize from the usage_tracker YAML block of Mimir's config.
    pub fn from_mimir_yaml(value: &serde_yaml::Value) -> Result<Config, String> {
        serde_yaml::from_value(value.clone()).map_err(|e| e.to_string())
    }

    pub fn partition_count(&self) -> i32 {
        self.partitions as i32
    }
}

pub fn is_power_of_two(n: i64) -> bool {
    n > 0 && (n & (n - 1)) == 0
}
