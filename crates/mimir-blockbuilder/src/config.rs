//! Block-builder and block-builder-scheduler configuration.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/blockbuilder/config.go
//! - github.com/grafana/mimir/pkg/blockbuilder/scheduler/config.go

use mimir_config::{BlocksStorageConfig, GRPCClientConfig, GoDuration, KafkaConfig};
use serde::{Deserialize, Serialize};

/// Write compartments configuration (pkg/compartments/config.go).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompartmentsConfig {
    pub enabled: bool,
    pub read: ReadCompartmentConfig,
    pub write: WriteCompartmentConfig,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadCompartmentConfig {
    pub num_compartments: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WriteCompartmentConfig {
    pub num_compartments: i64,
}

impl CompartmentsConfig {
    pub fn num_write_compartments(&self) -> usize {
        self.write.num_compartments.max(0) as usize
    }
}

/// Block-builder scheduler client configuration (pkg/blockbuilder/config.go SchedulerConfig).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockBuilderSchedulerClientConfig {
    pub address: String,
    pub grpc_client_config: GRPCClientConfig,
    pub update_interval: GoDuration,
    pub max_update_age: GoDuration,
}

impl Default for BlockBuilderSchedulerClientConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            grpc_client_config: GRPCClientConfig::default(),
            update_interval: GoDuration::from_secs(20),
            max_update_age: GoDuration::from_secs(30 * 60),
        }
    }
}

/// Block-builder configuration (pkg/blockbuilder/config.go Config).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockBuilderConfig {
    pub instance_id: String,
    pub data_dir: String,
    pub scheduler_config: BlockBuilderSchedulerClientConfig,
    pub apply_max_global_series_per_user_below: i64,
    pub generate_sparse_index_headers: bool,
    pub verify_blocks_before_upload: bool,

    // Injected dynamically by the target config.
    #[serde(skip)]
    pub kafka: KafkaConfig,
    #[serde(skip)]
    pub blocks_storage: BlocksStorageConfig,
    #[serde(skip)]
    pub compartments: CompartmentsConfig,
}

impl Default for BlockBuilderConfig {
    fn default() -> Self {
        Self {
            instance_id: String::new(),
            data_dir: "./data-block-builder/".to_string(),
            scheduler_config: BlockBuilderSchedulerClientConfig::default(),
            apply_max_global_series_per_user_below: 0,
            generate_sparse_index_headers: false,
            verify_blocks_before_upload: false,
            kafka: KafkaConfig::default(),
            blocks_storage: BlocksStorageConfig::default(),
            compartments: CompartmentsConfig::default(),
        }
    }
}

impl BlockBuilderConfig {
    /// kafkaClientConfigs returns one Kafka config per write compartment.
    pub fn kafka_client_configs(&self) -> Vec<KafkaConfig> {
        if !self.compartments.enabled {
            return vec![self.kafka.clone()];
        }
        mimir_storage::ingest::write_compartment_configs(
            &self.kafka,
            self.compartments.num_write_compartments(),
            &self.kafka.topic,
        )
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Err(err) = self.kafka.validate() {
            return Err(format!("kafka: {err}"));
        }
        if let Err(err) = self.scheduler_config.grpc_client_config.validate() {
            return Err(format!("scheduler grpc config: {err}"));
        }
        if self.instance_id.is_empty() {
            return Err("instance id is required".into());
        }
        if self.data_dir.is_empty() {
            return Err("data-dir is required".into());
        }
        Ok(())
    }
}

/// Block-builder-scheduler configuration (pkg/blockbuilder/scheduler/config.go Config).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BlockBuilderSchedulerConfig {
    pub consumer_group: String,
    pub scheduling_interval: GoDuration,
    pub job_size: GoDuration,
    pub startup_observe_time: GoDuration,
    pub job_lease_expiry: GoDuration,
    pub lookback_on_no_commit: GoDuration,
    pub max_scan_age: GoDuration,
    pub max_jobs_per_partition: i64,
    pub enqueue_interval: GoDuration,
    pub job_failures_allowed: i64,

    // Injected dynamically by the target config.
    #[serde(skip)]
    pub kafka: KafkaConfig,
    #[serde(skip)]
    pub compartments: CompartmentsConfig,
}

impl Default for BlockBuilderSchedulerConfig {
    fn default() -> Self {
        Self {
            consumer_group: "block-builder".to_string(),
            scheduling_interval: GoDuration::from_secs(60),
            job_size: GoDuration::from_secs(3600),
            startup_observe_time: GoDuration::from_secs(60),
            job_lease_expiry: GoDuration::from_secs(120),
            lookback_on_no_commit: GoDuration::from_secs(6 * 3600),
            max_scan_age: GoDuration::from_secs(12 * 3600),
            max_jobs_per_partition: 1,
            enqueue_interval: GoDuration::from_secs(2),
            job_failures_allowed: 2,
            kafka: KafkaConfig::default(),
            compartments: CompartmentsConfig::default(),
        }
    }
}

impl BlockBuilderSchedulerConfig {
    pub fn num_clusters(&self) -> usize {
        if self.compartments.enabled {
            self.compartments.num_write_compartments()
        } else {
            1
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if let Err(err) = self.kafka.validate() {
            return Err(err.to_string());
        }
        if self.consumer_group.is_empty() {
            return Err("consumer group cannot be empty".into());
        }
        if self.scheduling_interval.0 <= 0 {
            return Err("scheduling interval must be positive".into());
        }
        if self.job_size.0 <= 0 {
            return Err("job size must be positive".into());
        }
        if self.startup_observe_time.0 <= 0 {
            return Err("startup observe time must be positive".into());
        }
        if self.job_lease_expiry.0 <= 0 {
            return Err("job lease expiry must be positive".into());
        }
        if self.lookback_on_no_commit.0 <= 0 {
            return Err("lookback on no commit must be positive".into());
        }
        if self.max_scan_age.0 <= 0 {
            return Err("max scan age must be positive".into());
        }
        if self.max_jobs_per_partition < 0 {
            return Err("max jobs per partition cannot be negative".into());
        }
        if self.enqueue_interval.0 <= 0 {
            return Err("enqueue interval must be positive".into());
        }
        if self.job_failures_allowed < 0 {
            return Err("job failures allowed cannot be negative".into());
        }
        Ok(())
    }
}
