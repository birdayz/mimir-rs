//! Compactor and scheduler configuration.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/compactor/compactor.go
//! - github.com/grafana/mimir/pkg/compactor/compactor_ring.go
//! - github.com/grafana/mimir/pkg/compactor/executor.go
//! - github.com/grafana/mimir/pkg/compactor/scheduler/scheduler.go
//! - github.com/grafana/mimir/pkg/compactor/scheduler/persistence_bbolt.go

use mimir_config::{GRPCClientConfig, GoDuration};
use serde::{Deserialize, Serialize};

pub const COMPACTION_ORDER_OLDEST_FIRST: &str = "smallest-range-oldest-blocks-first";
pub const COMPACTION_ORDER_NEWEST_FIRST: &str = "newest-blocks-first";
pub const COMPACTION_ORDERS: [&str; 2] =
    [COMPACTION_ORDER_OLDEST_FIRST, COMPACTION_ORDER_NEWEST_FIRST];

pub const MODE_STANDALONE: &str = "standalone";
pub const MODE_SCHEDULER: &str = "scheduler";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct DurationList(pub Vec<GoDuration>);

impl DurationList {
    pub fn parse_csv(s: &str) -> Result<Self, String> {
        s.split(',')
            .filter(|p| !p.trim().is_empty())
            .map(|p| {
                p.trim()
                    .parse::<GoDuration>()
                    .map_err(|e| format!("invalid duration {p:?}: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Self)
    }

    pub fn to_milliseconds(&self) -> Vec<i64> {
        self.0.iter().map(|d| d.as_millis()).collect()
    }

    pub fn max(&self) -> Option<GoDuration> {
        self.0.iter().copied().max_by_key(|d| d.0)
    }
}

impl std::fmt::Display for DurationList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let parts: Vec<String> = self.0.iter().map(ToString::to_string).collect();
        f.write_str(&parts.join(","))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RingConfig {
    #[serde(flatten)]
    pub common: CommonRingConfig,
    pub wait_stability_min_duration: GoDuration,
    pub wait_stability_max_duration: GoDuration,
    pub wait_active_instance_timeout: GoDuration,
    #[serde(skip)]
    pub observe_period: GoDuration,
    pub auto_forget_unhealthy_periods: i64,
    /// Effective gRPC listen port, set by the server module before ring registration.
    #[serde(skip)]
    pub listen_port: u16,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            common: CommonRingConfig::default(),
            wait_stability_min_duration: GoDuration::ZERO,
            wait_stability_max_duration: GoDuration::from_secs(5 * 60),
            wait_active_instance_timeout: GoDuration::from_secs(10 * 60),
            observe_period: GoDuration::ZERO,
            auto_forget_unhealthy_periods: 10,
            listen_port: 0,
        }
    }
}

/// Common subset of util.CommonRingConfig used by compactors.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CommonRingConfig {
    pub kvstore: mimir_config::KVStoreConfig,
    pub heartbeat_period: GoDuration,
    pub heartbeat_timeout: GoDuration,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_enable_ipv6: bool,
}

impl Default for CommonRingConfig {
    fn default() -> Self {
        Self {
            kvstore: mimir_config::KVStoreConfig::default(),
            heartbeat_period: GoDuration::from_secs(15),
            heartbeat_timeout: GoDuration::from_secs(60),
            instance_id: hostname(),
            instance_interface_names: mimir_common::netutil::default_instance_interface_names(),
            instance_port: 0,
            instance_addr: String::new(),
            instance_enable_ipv6: false,
        }
    }
}

fn hostname() -> String {
    std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetadataCacheConfig {
    pub backend: String,
    pub memcached: mimir_config::MemcachedClientConfig,
    pub metafile_content_ttl: GoDuration,
}

impl Default for MetadataCacheConfig {
    fn default() -> Self {
        Self {
            backend: String::new(),
            memcached: mimir_config::MemcachedClientConfig::default(),
            metafile_content_ttl: GoDuration::from_secs(24 * 3600),
        }
    }
}

impl MetadataCacheConfig {
    pub fn validate(&self) -> Result<(), String> {
        match self.backend.as_str() {
            "" => Ok(()),
            "memcached" => self.memcached.validate().map_err(|e| e.to_string()),
            other => Err(format!("unsupported cache backend: {other}")),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SchedulerClientConfig {
    pub enabled: bool,
    pub enable_ring_based_cleanup: bool,
    pub scheduler_endpoint: String,
    pub grpc_client_config: GRPCClientConfig,
    pub leasing_min_backoff: GoDuration,
    pub leasing_max_backoff: GoDuration,
    pub update_interval: GoDuration,
    pub update_min_backoff: GoDuration,
    pub update_max_backoff: GoDuration,
    pub compaction_dir_cleanup_interval: GoDuration,
    pub metadata_cache: MetadataCacheConfig,
    pub terminating_final_status_timeout: GoDuration,
    pub lanes: Vec<String>,
    pub enable_interrupted_reassign: bool,
}

impl Default for SchedulerClientConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            enable_ring_based_cleanup: true,
            scheduler_endpoint: String::new(),
            grpc_client_config: GRPCClientConfig::default(),
            leasing_min_backoff: GoDuration::from_millis(100),
            leasing_max_backoff: GoDuration::from_secs(2 * 60),
            update_interval: GoDuration::from_secs(15),
            update_min_backoff: GoDuration::from_secs(1),
            update_max_backoff: GoDuration::from_secs(32),
            compaction_dir_cleanup_interval: GoDuration::from_secs(30 * 60),
            metadata_cache: MetadataCacheConfig::default(),
            terminating_final_status_timeout: GoDuration::from_secs(30),
            lanes: vec!["compact+plan".to_string(), "plan".to_string()],
            enable_interrupted_reassign: true,
        }
    }
}

impl SchedulerClientConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            if !self.enable_ring_based_cleanup {
                return Err("invalid compactor.scheduler-client.enable-ring-based-cleanup, can only be disabled when compactor.scheduler-client.enabled is true".into());
            }
            return Ok(());
        }
        if self.scheduler_endpoint.trim().is_empty() {
            return Err("invalid compactor.scheduler-client.scheduler-endpoint, required when compactor.scheduler-client.enabled is true".into());
        }
        if self.update_interval.0 <= 0 {
            return Err(
                "invalid compactor.scheduler-client.update-interval, interval must be positive"
                    .into(),
            );
        }
        if self.leasing_min_backoff.0 <= 0 {
            return Err(
                "invalid compactor.scheduler-client.leasing-min-backoff, must be positive".into(),
            );
        }
        if self.leasing_max_backoff.0 <= self.leasing_min_backoff.0 {
            return Err("invalid compactor.scheduler-client.leasing-max-backoff, must be greater than min backoff".into());
        }
        if self.update_min_backoff.0 <= 0 {
            return Err(
                "invalid compactor.scheduler-client.update-min-backoff, must be positive".into(),
            );
        }
        if self.update_max_backoff.0 <= self.update_min_backoff.0 {
            return Err("invalid compactor.scheduler-client.update-max-backoff, must be greater than min backoff".into());
        }
        self.metadata_cache.validate()?;
        if self.terminating_final_status_timeout.0 <= 0 {
            return Err("invalid compactor.scheduler-client.terminating-final-status-timeout, must be positive".into());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub block_ranges: DurationList,
    pub block_sync_concurrency: i64,
    pub block_health_validation_concurrency: i64,
    pub meta_sync_concurrency: i64,
    pub data_dir: String,
    pub compaction_interval: GoDuration,
    pub compaction_retries: i64,
    pub compaction_concurrency: i64,
    pub first_level_compaction_wait_period: GoDuration,
    pub first_level_compaction_ooo_wait_period: GoDuration,
    pub first_level_compaction_skip_future_max_time: bool,
    pub cleanup_interval: GoDuration,
    pub cleanup_concurrency: i64,
    pub deletion_delay: GoDuration,
    pub tenant_cleanup_delay: GoDuration,
    pub max_compaction_time: GoDuration,
    pub max_opening_blocks_concurrency: i64,
    pub max_closing_blocks_concurrency: i64,
    pub symbols_flushers_concurrency: i64,
    pub max_block_upload_validation_concurrency: i64,
    pub update_blocks_concurrency: i64,
    pub block_symbol_table_size_threshold: u64,
    pub enabled_tenants: Vec<String>,
    pub disabled_tenants: Vec<String>,
    pub sharding_ring: RingConfig,
    pub compaction_jobs_order: String,
    #[serde(skip)]
    pub retry_min_backoff: GoDuration,
    #[serde(skip)]
    pub retry_max_backoff: GoDuration,
    #[serde(skip)]
    pub sparse_index_headers_sampling_rate: i64,
    pub scheduler_client: SchedulerClientConfig,
    pub read_compartment_id: i64,
    #[serde(skip)]
    pub compartments_enabled: bool,
    #[serde(skip)]
    pub compartments_read_num: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            block_ranges: DurationList(vec![
                GoDuration::from_secs(2 * 3600),
                GoDuration::from_secs(12 * 3600),
                GoDuration::from_secs(24 * 3600),
            ]),
            block_sync_concurrency: 8,
            block_health_validation_concurrency: 0,
            meta_sync_concurrency: 20,
            data_dir: "./data-compactor/".to_string(),
            compaction_interval: GoDuration::from_secs(3600),
            compaction_retries: 3,
            compaction_concurrency: 1,
            first_level_compaction_wait_period: GoDuration::from_secs(25 * 60),
            first_level_compaction_ooo_wait_period: GoDuration::from_secs(5 * 60),
            first_level_compaction_skip_future_max_time: true,
            cleanup_interval: GoDuration::from_secs(15 * 60),
            cleanup_concurrency: 20,
            deletion_delay: GoDuration::from_secs(12 * 3600),
            tenant_cleanup_delay: GoDuration::from_secs(6 * 3600),
            max_compaction_time: GoDuration::from_secs(3600),
            max_opening_blocks_concurrency: 1,
            max_closing_blocks_concurrency: 1,
            symbols_flushers_concurrency: 1,
            max_block_upload_validation_concurrency: 1,
            update_blocks_concurrency: 16,
            block_symbol_table_size_threshold: 0,
            enabled_tenants: Vec::new(),
            disabled_tenants: Vec::new(),
            sharding_ring: RingConfig::default(),
            compaction_jobs_order: COMPACTION_ORDER_OLDEST_FIRST.to_string(),
            retry_min_backoff: GoDuration::from_secs(10),
            retry_max_backoff: GoDuration::from_secs(60),
            sparse_index_headers_sampling_rate: 0,
            scheduler_client: SchedulerClientConfig::default(),
            read_compartment_id: 0,
            compartments_enabled: false,
            compartments_read_num: 0,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        for pair in self.block_ranges.0.windows(2) {
            if pair[0].0 == 0 || pair[1].0 % pair[0].0 != 0 {
                return Err(format!(
                    "compactor block range periods should be divisible by the previous one, but {} is not divisible by {}",
                    pair[1], pair[0]
                ));
            }
        }
        if self.max_opening_blocks_concurrency < 1 {
            return Err("invalid max-opening-blocks-concurrency value, must be positive".into());
        }
        if self.max_closing_blocks_concurrency < 1 {
            return Err("invalid max-closing-blocks-concurrency value, must be positive".into());
        }
        if self.symbols_flushers_concurrency < 1 {
            return Err("invalid symbols-flushers-concurrency value, must be positive".into());
        }
        if self.max_block_upload_validation_concurrency < 0 {
            return Err(
                "invalid max-block-upload-validation-concurrency value, can't be negative".into(),
            );
        }
        if !COMPACTION_ORDERS.contains(&self.compaction_jobs_order.as_str()) {
            return Err(format!(
                "unsupported compaction order (supported values: {})",
                COMPACTION_ORDERS.join(", ")
            ));
        }
        self.scheduler_client.validate()?;
        if self.compartments_enabled {
            if self.read_compartment_id < 0
                || self.read_compartment_id >= self.compartments_read_num
            {
                return Err(format!(
                    "compactor read compartment ID {} is out of range [0, {})",
                    self.read_compartment_id, self.compartments_read_num
                ));
            }
        } else if self.read_compartment_id != 0 {
            return Err(
                "compactor read compartment ID must be 0 when compartments are disabled".into(),
            );
        }
        Ok(())
    }
}
