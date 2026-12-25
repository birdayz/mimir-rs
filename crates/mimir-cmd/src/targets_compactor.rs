//! compactor and compactor-scheduler modules (pkg/mimir/modules.go
//! initCompactor/initCompactorScheduler, pkg/api/api.go
//! RegisterCompactor/RegisterCompactorScheduler).

#![allow(clippy::field_reassign_with_default)]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{ManagedBasicService, Service};
use mimir_compactor::block_upload::{
    BlockUploadConfigProvider, BlockUploadSettings, BlockUploadState,
};
use mimir_compactor::blocks_cleaner::BlocksCleanerConfigProvider;
use mimir_compactor::compactor::{
    MultitenantCompactor, MultitenantCompactorDeps, MultitenantConfigProvider,
    TenantSseConfigProvider,
};
use mimir_compactor::config::{Config, SchedulerClientConfig};
use mimir_compactor::http::{CompactorHttpState, CompactorRingStatus};
use mimir_compactor::scheduler::config::Config as SchedulerConfig;
use mimir_compactor::scheduler::Scheduler;
use mimir_compactor::split_merge_grouper::CompactorConfigProvider;
use mimir_compactor::tenant_deletion_api::TenantDeletionState;
use mimir_config::{GoDuration, MimirConfig, Overrides};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, Registerer,
};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_storage::bucket::TenantConfigProvider;
use mimir_storage::BucketClient;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener, start_service,
    stop_service,
};

pub(crate) const MODULE_NAME: &str = "compactor";
pub(crate) const SCHEDULER_MODULE_NAME: &str = "compactor-scheduler";

pub(crate) struct CompactorModule {
    // Keeps the compactor alive: its service closures hold only a Weak reference.
    #[allow(dead_code)]
    pub compactor: Arc<MultitenantCompactor>,
    pub service: Arc<dyn Service>,
    pub http_state: Arc<CompactorHttpState>,
    pub deletion_state: Arc<TenantDeletionState>,
    pub block_upload_state: Arc<BlockUploadState>,
    pub tenant_auth: crate::activity_tracking::TenantValidationConfig,
}

pub(crate) struct CompactorSchedulerModule {
    pub scheduler: Arc<Scheduler>,
    pub service: Arc<dyn Service>,
}

struct OverridesCompactorConfig {
    overrides: Overrides,
}

fn duration(value: mimir_config::ModelDuration) -> Duration {
    value.as_std().unwrap_or(Duration::ZERO)
}

impl CompactorConfigProvider for OverridesCompactorConfig {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .compactor_split_and_merge_shards
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .compactor_ooo_split_and_merge_shards
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        self.overrides.for_tenant(user_id).compactor_split_groups
    }
}

const MIN_COMPACTOR_PARTIAL_BLOCK_DELETION_DELAY: Duration = Duration::from_secs(4 * 3600);

fn partial_block_deletion_delay(delay: Duration) -> (Duration, bool) {
    if delay > Duration::ZERO && delay < MIN_COMPACTOR_PARTIAL_BLOCK_DELETION_DELAY {
        return (Duration::ZERO, false);
    }
    (delay, true)
}

impl BlocksCleanerConfigProvider for OverridesCompactorConfig {
    fn compactor_blocks_retention_period(&self, user_id: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(user_id)
                .compactor_blocks_retention_period,
        )
    }

    fn compactor_partial_block_deletion_delay(&self, user_id: &str) -> (Duration, bool) {
        let delay = duration(
            self.overrides
                .for_tenant(user_id)
                .compactor_partial_block_deletion_delay,
        );
        partial_block_deletion_delay(delay)
    }
}

impl BlockUploadConfigProvider for OverridesCompactorConfig {
    fn compactor_block_upload_enabled(&self, tenant_id: &str) -> bool {
        self.overrides
            .for_tenant(tenant_id)
            .compactor_block_upload_enabled
    }

    fn compactor_block_upload_validation_enabled(&self, tenant_id: &str) -> bool {
        self.overrides
            .for_tenant(tenant_id)
            .compactor_block_upload_validation_enabled
    }

    fn compactor_block_upload_verify_chunks(&self, tenant_id: &str) -> bool {
        self.overrides
            .for_tenant(tenant_id)
            .compactor_block_upload_verify_chunks
    }

    fn compactor_block_upload_max_block_size_bytes(&self, tenant_id: &str) -> i64 {
        self.overrides
            .for_tenant(tenant_id)
            .compactor_block_upload_max_block_size_bytes
    }

    fn compactor_blocks_retention_period(&self, tenant_id: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(tenant_id)
                .compactor_blocks_retention_period,
        )
    }
}

impl MultitenantConfigProvider for OverridesCompactorConfig {
    fn compactor_tenant_shard_size(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .compactor_tenant_shard_size
    }

    fn compactor_max_per_block_upload_concurrency(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .compactor_max_per_block_upload_concurrency
    }

    fn compactor_max_lookback(&self, user_id: &str) -> Duration {
        duration(self.overrides.for_tenant(user_id).compactor_max_lookback)
    }

    fn compactor_block_upload_enabled(&self, user_id: &str) -> bool {
        self.overrides
            .for_tenant(user_id)
            .compactor_block_upload_enabled
    }

    fn compactor_block_upload_validation_enabled(&self, user_id: &str) -> bool {
        self.overrides
            .for_tenant(user_id)
            .compactor_block_upload_validation_enabled
    }

    fn compactor_block_upload_verify_chunks(&self, user_id: &str) -> bool {
        self.overrides
            .for_tenant(user_id)
            .compactor_block_upload_verify_chunks
    }

    fn compactor_block_upload_max_block_size_bytes(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .compactor_block_upload_max_block_size_bytes
    }

    fn float_chunk_encoding(&self, user_id: &str) -> Option<String> {
        Some(
            self.overrides
                .for_tenant(user_id)
                .float_chunk_encoding
                .clone(),
        )
    }

    fn s3_sse_type(&self, user_id: &str) -> String {
        self.overrides.for_tenant(user_id).s3_sse_type.clone()
    }

    fn s3_sse_kms_key_id(&self, user_id: &str) -> String {
        self.overrides.for_tenant(user_id).s3_sse_kms_key_id.clone()
    }

    fn s3_sse_kms_encryption_context(&self, user_id: &str) -> String {
        self.overrides
            .for_tenant(user_id)
            .s3_sse_kms_encryption_context
            .clone()
    }
}

fn duration_field(cfg: &MimirConfig, path: &[&str], flag: &str, default: Duration) -> GoDuration {
    GoDuration::from_nanos(extra_duration(cfg, path, flag, default).as_nanos() as i64)
}

pub(crate) fn compactor_config(cfg: &MimirConfig) -> Result<Config> {
    let mut c = Config::default();
    let block_ranges = match cfg.extra_cli_flag_value("compactor.block-ranges") {
        Some(v) => Some(v.to_string()),
        None => match cfg
            .extra_sections
            .get("compactor")
            .and_then(|c| c.get("block_ranges"))
        {
            Some(serde_yaml::Value::Sequence(items)) => Some(
                items
                    .iter()
                    .filter_map(serde_yaml::Value::as_str)
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            Some(serde_yaml::Value::String(s)) => Some(s.clone()),
            _ => None,
        },
    };
    if let Some(block_ranges) = block_ranges {
        c.block_ranges = mimir_compactor::config::DurationList::parse_csv(&block_ranges)
            .map_err(|e| anyhow!("invalid value for -compactor.block-ranges: {e}"))?;
    }
    c.data_dir = extra_str(
        cfg,
        &["compactor", "data_dir"],
        "compactor.data-dir",
        "./data-compactor/",
    );
    c.compaction_interval = duration_field(
        cfg,
        &["compactor", "compaction_interval"],
        "compactor.compaction-interval",
        Duration::from_secs(3600),
    );
    c.compaction_retries = extra_i64(
        cfg,
        &["compactor", "compaction_retries"],
        "compactor.compaction-retries",
        3,
    );
    c.compaction_concurrency = extra_i64(
        cfg,
        &["compactor", "compaction_concurrency"],
        "compactor.compaction-concurrency",
        1,
    );
    c.block_sync_concurrency = extra_i64(
        cfg,
        &["compactor", "block_sync_concurrency"],
        "compactor.block-sync-concurrency",
        8,
    );
    c.block_health_validation_concurrency = extra_i64(
        cfg,
        &["compactor", "block_health_validation_concurrency"],
        "compactor.block-health-validation-concurrency",
        0,
    );
    c.meta_sync_concurrency = extra_i64(
        cfg,
        &["compactor", "meta_sync_concurrency"],
        "compactor.meta-sync-concurrency",
        20,
    );
    c.first_level_compaction_wait_period = duration_field(
        cfg,
        &["compactor", "first_level_compaction_wait_period"],
        "compactor.first-level-compaction-wait-period",
        Duration::from_secs(25 * 60),
    );
    c.first_level_compaction_ooo_wait_period = duration_field(
        cfg,
        &["compactor", "first_level_compaction_ooo_wait_period"],
        "compactor.first-level-compaction-ooo-wait-period",
        Duration::from_secs(5 * 60),
    );
    c.first_level_compaction_skip_future_max_time = extra_bool(
        cfg,
        &["compactor", "first_level_compaction_skip_future_max_time"],
        "compactor.first-level-compaction-skip-future-max-time",
        true,
    );
    c.cleanup_interval = duration_field(
        cfg,
        &["compactor", "cleanup_interval"],
        "compactor.cleanup-interval",
        Duration::from_secs(15 * 60),
    );
    c.cleanup_concurrency = extra_i64(
        cfg,
        &["compactor", "cleanup_concurrency"],
        "compactor.cleanup-concurrency",
        20,
    );
    c.deletion_delay = duration_field(
        cfg,
        &["compactor", "deletion_delay"],
        "compactor.deletion-delay",
        Duration::from_secs(12 * 3600),
    );
    c.tenant_cleanup_delay = duration_field(
        cfg,
        &["compactor", "tenant_cleanup_delay"],
        "compactor.tenant-cleanup-delay",
        Duration::from_secs(6 * 3600),
    );
    c.max_compaction_time = duration_field(
        cfg,
        &["compactor", "max_compaction_time"],
        "compactor.max-compaction-time",
        Duration::from_secs(3600),
    );
    c.max_opening_blocks_concurrency = extra_i64(
        cfg,
        &["compactor", "max_opening_blocks_concurrency"],
        "compactor.max-opening-blocks-concurrency",
        1,
    );
    c.max_closing_blocks_concurrency = extra_i64(
        cfg,
        &["compactor", "max_closing_blocks_concurrency"],
        "compactor.max-closing-blocks-concurrency",
        1,
    );
    c.symbols_flushers_concurrency = extra_i64(
        cfg,
        &["compactor", "symbols_flushers_concurrency"],
        "compactor.symbols-flushers-concurrency",
        1,
    );
    c.max_block_upload_validation_concurrency = extra_i64(
        cfg,
        &["compactor", "max_block_upload_validation_concurrency"],
        "compactor.max-block-upload-validation-concurrency",
        1,
    );
    c.update_blocks_concurrency = extra_i64(
        cfg,
        &["compactor", "update_blocks_concurrency"],
        "compactor.update-blocks-concurrency",
        1,
    );
    c.block_symbol_table_size_threshold = extra_i64(
        cfg,
        &["compactor", "block_symbol_table_size_threshold"],
        "compactor.block-symbol-table-size-threshold",
        0,
    )
    .max(0) as u64;
    c.compaction_jobs_order = extra_str(
        cfg,
        &["compactor", "compaction_jobs_order"],
        "compactor.compaction-jobs-order",
        mimir_compactor::config::COMPACTION_ORDER_OLDEST_FIRST,
    );
    c.enabled_tenants = extra_str(
        cfg,
        &["compactor", "enabled_tenants"],
        "compactor.enabled-tenants",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    c.disabled_tenants = extra_str(
        cfg,
        &["compactor", "disabled_tenants"],
        "compactor.disabled-tenants",
        "",
    )
    .split(',')
    .filter(|s| !s.is_empty())
    .map(str::to_string)
    .collect();
    c.read_compartment_id = extra_i64(
        cfg,
        &["compactor", "read_compartment_id"],
        "compactor.read-compartment-id",
        0,
    );
    c.compartments_enabled = cfg.compartments.enabled;
    c.compartments_read_num = cfg.compartments.read.num_compartments;
    c.sparse_index_headers_sampling_rate = cfg
        .blocks_storage
        .bucket_store
        .postings_offsets_in_mem_sampling;
    c.sharding_ring.common.kvstore = sharding_ring_kvstore(cfg)?;
    c.sharding_ring.common.instance_interface_names =
        crate::targets_storegateway::effective_string_list(
            cfg,
            &["compactor", "sharding_ring", "instance_interface_names"],
        )
        .map_err(|e| anyhow!("compactor init: {e}"))?;
    c.sharding_ring.listen_port = cfg.server.grpc_listen_port.clamp(0, u16::MAX as i64) as u16;
    c.sharding_ring.common.instance_id = extra_str(
        cfg,
        &["compactor", "sharding_ring", "instance_id"],
        "compactor.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    c.sharding_ring.common.instance_addr = extra_str(
        cfg,
        &["compactor", "sharding_ring", "instance_addr"],
        "compactor.ring.instance-addr",
        "",
    );
    c.sharding_ring.common.instance_port = extra_i64(
        cfg,
        &["compactor", "sharding_ring", "instance_port"],
        "compactor.ring.instance-port",
        0,
    );
    c.sharding_ring.common.heartbeat_period = duration_field(
        cfg,
        &["compactor", "sharding_ring", "heartbeat_period"],
        "compactor.ring.heartbeat-period",
        Duration::from_secs(15),
    );
    c.sharding_ring.common.heartbeat_timeout = duration_field(
        cfg,
        &["compactor", "sharding_ring", "heartbeat_timeout"],
        "compactor.ring.heartbeat-timeout",
        Duration::from_secs(60),
    );
    c.sharding_ring.common.instance_enable_ipv6 = extra_bool(
        cfg,
        &["compactor", "sharding_ring", "instance_enable_ipv6"],
        "compactor.ring.instance-enable-ipv6",
        false,
    );
    c.sharding_ring.auto_forget_unhealthy_periods = extra_i64(
        cfg,
        &[
            "compactor",
            "sharding_ring",
            "auto_forget_unhealthy_periods",
        ],
        "compactor.ring.auto-forget-unhealthy-periods",
        10,
    );
    c.sharding_ring.wait_stability_min_duration = duration_field(
        cfg,
        &["compactor", "sharding_ring", "wait_stability_min_duration"],
        "compactor.ring.wait-stability-min-duration",
        Duration::ZERO,
    );
    c.sharding_ring.wait_stability_max_duration = duration_field(
        cfg,
        &["compactor", "sharding_ring", "wait_stability_max_duration"],
        "compactor.ring.wait-stability-max-duration",
        Duration::from_secs(5 * 60),
    );
    c.sharding_ring.wait_active_instance_timeout = duration_field(
        cfg,
        &["compactor", "sharding_ring", "wait_active_instance_timeout"],
        "compactor.ring.wait-active-instance-timeout",
        Duration::from_secs(10 * 60),
    );
    c.scheduler_client = scheduler_client_config(cfg)?;
    c.validate().map_err(|e| anyhow!("compactor init: {e}"))?;
    Ok(c)
}

fn sharding_ring_kvstore(cfg: &MimirConfig) -> Result<mimir_config::KVStoreConfig> {
    let section = cfg
        .effective_section_value_unmasked("compactor")
        .map_err(|e| anyhow!("compactor init: {e}"))?;
    match section.get("sharding_ring").and_then(|r| r.get("kvstore")) {
        Some(kv) => serde_yaml::from_value(kv.clone())
            .map_err(|e| anyhow!("compactor init: invalid compactor.sharding_ring.kvstore: {e}")),
        None => Ok(mimir_config::KVStoreConfig::default()),
    }
}

/// Resolves the ring address like Go `RingConfig.ToBasicLifecyclerConfig`:
/// `GetInstanceAddr(instance_addr, instance_interface_names, enable_ipv6)`,
/// `GetInstancePort(instance_port, -server.grpc-listen-port)` and `net.JoinHostPort`.
fn resolve_ring_instance_addr(
    c: &mut Config,
    get_first_address_of: impl FnOnce(bool) -> Result<String, mimir_common::netutil::NetutilError>,
) -> Result<()> {
    let ring = &mut c.sharding_ring;
    let addr = mimir_ring::ring::util::get_instance_addr_with(
        &ring.common.instance_addr,
        ring.common.instance_enable_ipv6,
        get_first_address_of,
    )
    .map_err(|e| anyhow!("compactor init: {e}"))?;
    ring.common.instance_port = mimir_ring::ring::util::get_instance_port(
        ring.common.instance_port,
        i64::from(ring.listen_port),
    );
    ring.common.instance_addr = if addr.contains(':') && !addr.starts_with('[') {
        format!("[{addr}]")
    } else {
        addr
    };
    Ok(())
}

fn scheduler_client_config(cfg: &MimirConfig) -> Result<SchedulerClientConfig> {
    let mut c = SchedulerClientConfig::default();
    c.enabled = extra_bool(
        cfg,
        &["compactor", "scheduler_client", "enabled"],
        "compactor.scheduler-client.enabled",
        false,
    );
    c.enable_ring_based_cleanup = extra_bool(
        cfg,
        &["compactor", "scheduler_client", "enable_ring_based_cleanup"],
        "compactor.scheduler-client.enable-ring-based-cleanup",
        true,
    );
    c.scheduler_endpoint = extra_str(
        cfg,
        &["compactor", "scheduler_client", "scheduler_endpoint"],
        "compactor.scheduler-client.scheduler-endpoint",
        "",
    );
    c.grpc_client_config = crate::targets_querier::querier_config::grpc_client(
        cfg,
        &["compactor", "scheduler_client", "grpc_client_config"],
        "compactor.scheduler-client.grpc-client-config",
    );
    let lanes = crate::targets_querier::querier_config::extra_csv(
        cfg,
        &["compactor", "scheduler_client", "lanes"],
        "compactor.scheduler-client.lanes",
    );
    if !lanes.is_empty() {
        c.lanes = lanes;
    }
    c.leasing_min_backoff = duration_field(
        cfg,
        &["compactor", "scheduler_client", "leasing_min_backoff"],
        "compactor.scheduler-client.leasing-min-backoff",
        Duration::from_millis(100),
    );
    c.leasing_max_backoff = duration_field(
        cfg,
        &["compactor", "scheduler_client", "leasing_max_backoff"],
        "compactor.scheduler-client.leasing-max-backoff",
        Duration::from_secs(120),
    );
    c.update_interval = duration_field(
        cfg,
        &["compactor", "scheduler_client", "update_interval"],
        "compactor.scheduler-client.update-interval",
        Duration::from_secs(15),
    );
    c.update_min_backoff = duration_field(
        cfg,
        &["compactor", "scheduler_client", "update_min_backoff"],
        "compactor.scheduler-client.update-min-backoff",
        Duration::from_secs(1),
    );
    c.update_max_backoff = duration_field(
        cfg,
        &["compactor", "scheduler_client", "update_max_backoff"],
        "compactor.scheduler-client.update-max-backoff",
        Duration::from_secs(32),
    );
    c.compaction_dir_cleanup_interval = duration_field(
        cfg,
        &[
            "compactor",
            "scheduler_client",
            "compaction_dir_cleanup_interval",
        ],
        "compactor.scheduler-client.compaction-dir-cleanup-interval",
        Duration::from_secs(30 * 60),
    );
    c.terminating_final_status_timeout = duration_field(
        cfg,
        &[
            "compactor",
            "scheduler_client",
            "terminating_final_status_timeout",
        ],
        "compactor.scheduler-client.terminating-final-status-timeout",
        Duration::from_secs(30),
    );
    c.enable_interrupted_reassign = extra_bool(
        cfg,
        &[
            "compactor",
            "scheduler_client",
            "enable_interrupted_reassign",
        ],
        "compactor.scheduler-client.enable-interrupted-reassign",
        true,
    );
    c.metadata_cache.metafile_content_ttl = duration_field(
        cfg,
        &[
            "compactor",
            "scheduler_client",
            "metadata_cache",
            "metafile_content_ttl",
        ],
        "compactor.scheduler-client.metadata-cache.metafile-content-ttl",
        Duration::from_secs(24 * 3600),
    );
    c.metadata_cache.backend = extra_str(
        cfg,
        &["compactor", "scheduler_client", "metadata_cache", "backend"],
        "compactor.scheduler-client.metadata-cache.backend",
        "",
    );
    // Go: cache.BackendConfig is embedded in MetadataCacheConfig, so the
    // memcached sub-config is part of the scheduler metadata cache too.
    c.metadata_cache.memcached = crate::targets::effective_value(
        cfg,
        "compactor",
        &["scheduler_client", "metadata_cache", "memcached"],
    )
    .map(serde_yaml::from_value)?
    .map_err(|e| anyhow!("compactor scheduler metadata cache memcached config: {e}"))?;

    Ok(c)
}

fn build_sharding_kv(
    _cfg: &MimirConfig,
    compactor_cfg: &Config,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<dyn mimir_ring::kv::KvClient>> {
    let kv_cfg = compactor_cfg.sharding_ring.common.kvstore.clone();
    build_kv_client_with_multi_config_provider(
        &kv_cfg,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(
            Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
            "compactor-ring",
        )
        .as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating compactor ring KV client")
}

fn block_upload_settings(compactor_cfg: &Config) -> BlockUploadSettings {
    BlockUploadSettings {
        block_ranges: compactor_cfg
            .block_ranges
            .0
            .iter()
            .map(|d| d.as_std().unwrap_or_default())
            .collect(),
        data_dir: compactor_cfg.data_dir.clone(),
        max_validation_concurrency: compactor_cfg.max_block_upload_validation_concurrency.max(0),
    }
}

pub(crate) fn init_compactor(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<CompactorModule> {
    let bucket = BucketClient::new_client(&cfg.blocks_storage.bucket, "compactor", Some(registry))
        .context("creating compactor bucket client")?;
    init_compactor_with_bucket(
        cfg,
        bucket,
        overrides,
        memberlist,
        runtime_config,
        logger,
        registry,
    )
}

pub(crate) fn init_compactor_with_bucket(
    cfg: &MimirConfig,
    bucket: BucketClient,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    _logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<CompactorModule> {
    let mut compactor_cfg = compactor_config(cfg)?;
    if !compactor_cfg.scheduler_client.enabled
        || compactor_cfg.scheduler_client.enable_ring_based_cleanup
    {
        let names = compactor_cfg
            .sharding_ring
            .common
            .instance_interface_names
            .clone();
        resolve_ring_instance_addr(&mut compactor_cfg, |inet6| {
            mimir_common::netutil::get_first_address_of(&names, inet6)
        })?;
    }
    let cfg_provider = Arc::new(OverridesCompactorConfig {
        overrides: overrides.clone(),
    });
    let multitenant_cfg_provider: Arc<dyn MultitenantConfigProvider> = cfg_provider.clone();
    let mut deps =
        MultitenantCompactorDeps::new(bucket.clone(), Arc::clone(&multitenant_cfg_provider));
    deps.sharding_kv = Some(build_sharding_kv(
        cfg,
        &compactor_cfg,
        memberlist,
        runtime_config,
        registry,
    )?);
    let compactor =
        MultitenantCompactor::new(compactor_cfg.clone(), Arc::new(registry.clone()), deps)
            .map_err(|e| anyhow!("compactor init: {e}"))?;
    let service = compactor.service();
    let sse_provider: Arc<dyn TenantConfigProvider> = Arc::new(TenantSseConfigProvider(
        Arc::clone(&multitenant_cfg_provider),
    ));
    let mut http_state = CompactorHttpState::new(
        bucket.clone(),
        cfg_provider.clone(),
        compactor_cfg
            .block_ranges
            .0
            .iter()
            .map(|d| d.as_std().unwrap_or(Duration::ZERO))
            .collect(),
        compactor_cfg.scheduler_client.enabled,
    );
    let ring_status: Arc<dyn CompactorRingStatus> = compactor.clone();
    http_state.ring = Some(ring_status);
    let (federation, max_tenants) = cfg.tenant_federation_config();
    let block_upload_state = Arc::new(
        compactor
            .build_block_upload_state(cfg_provider.clone(), block_upload_settings(&compactor_cfg))
            .with_auth(cfg.multitenancy_enabled, &cfg.no_auth_tenant)
            .with_tenant_config_provider(Arc::clone(&sse_provider)),
    );
    Ok(CompactorModule {
        compactor,
        service,
        http_state: Arc::new(http_state),
        deletion_state: Arc::new(
            TenantDeletionState::new(bucket)
                .with_auth(cfg.multitenancy_enabled, &cfg.no_auth_tenant)
                .with_tenant_config_provider(sse_provider),
        ),
        block_upload_state,
        tenant_auth: crate::activity_tracking::TenantValidationConfig {
            federation,
            max_tenants: max_tenants.max(0) as usize,
        },
    })
}

pub(crate) fn scheduler_config(cfg: &MimirConfig) -> SchedulerConfig {
    let mut c = SchedulerConfig::default();
    c.max_leases = extra_i64(
        cfg,
        &["compactor_scheduler", "max_leases"],
        "compactor-scheduler.max-leases",
        3,
    );
    c.lease_duration = duration_field(
        cfg,
        &["compactor_scheduler", "lease_duration"],
        "compactor-scheduler.lease-duration",
        Duration::from_secs(10 * 60),
    );
    c.planning_interval = duration_field(
        cfg,
        &["compactor_scheduler", "planning_interval"],
        "compactor-scheduler.planning-interval",
        Duration::from_secs(30 * 60),
    );
    c.maintenance_interval = duration_field(
        cfg,
        &["compactor_scheduler", "maintenance_interval"],
        "compactor-scheduler.maintenance-interval",
        Duration::from_secs(2 * 60),
    );
    c.maintenance_intervals_before_lease_expiration = extra_i64(
        cfg,
        &[
            "compactor_scheduler",
            "maintenance_intervals_before_lease_expiration",
        ],
        "compactor-scheduler.maintenance-intervals-before-lease-expiration",
        3,
    );
    c.maintenance_intervals_before_cold_start_planning = extra_i64(
        cfg,
        &[
            "compactor_scheduler",
            "maintenance_intervals_before_cold_start_planning",
        ],
        "compactor-scheduler.maintenance-intervals-before-cold-start-planning",
        5,
    );
    c.tenant_discovery_interval = duration_field(
        cfg,
        &["compactor_scheduler", "tenant_discovery_interval"],
        "compactor-scheduler.tenant-discovery-interval",
        Duration::from_secs(10 * 60),
    );
    c.tenant_discovery_backoff.min_period = duration_field(
        cfg,
        &[
            "compactor_scheduler",
            "tenant_discovery_backoff",
            "min_period",
        ],
        "compactor-scheduler.tenant-discovery-backoff.backoff-min-period",
        Duration::from_millis(100),
    );
    c.tenant_discovery_backoff.max_period = duration_field(
        cfg,
        &[
            "compactor_scheduler",
            "tenant_discovery_backoff",
            "max_period",
        ],
        "compactor-scheduler.tenant-discovery-backoff.backoff-max-period",
        Duration::from_secs(10),
    );
    c.tenant_discovery_backoff.max_retries = extra_i64(
        cfg,
        &[
            "compactor_scheduler",
            "tenant_discovery_backoff",
            "max_retries",
        ],
        "compactor-scheduler.tenant-discovery-backoff.backoff-retries",
        10,
    );
    c.persistence_type = extra_str(
        cfg,
        &["compactor_scheduler", "persistence_type"],
        "compactor-scheduler.persistence-type",
        "bbolt",
    );
    c.repeated_failure_report_threshold = extra_i64(
        cfg,
        &["compactor_scheduler", "repeated_failure_report_threshold"],
        "compactor-scheduler.repeated-failure-report-threshold",
        2,
    );
    c.bbolt.dir = extra_str(
        cfg,
        &["compactor_scheduler", "bbolt", "dir"],
        "compactor-scheduler.bbolt.dir",
        "./data-compactor-scheduler",
    );
    c.bbolt.shard_count = extra_i64(
        cfg,
        &["compactor_scheduler", "bbolt", "shard_count"],
        "compactor-scheduler.bbolt.shard-count",
        16,
    )
    .max(1) as usize;
    c.lane_policy.policy = extra_str(
        cfg,
        &["compactor_scheduler", "lane_policy", "policy"],
        "compactor-scheduler.lane-policy.policy",
        "simple",
    );
    c
}

pub(crate) fn init_compactor_scheduler(
    cfg: &MimirConfig,
    _logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<CompactorSchedulerModule> {
    let compactor_cfg = compactor_config(cfg)?;
    let scheduler_cfg = scheduler_config(cfg);
    scheduler_cfg
        .validate()
        .map_err(|e| anyhow!("compactor-scheduler init: {e}"))?;
    let bucket = BucketClient::new_client(
        &cfg.blocks_storage.bucket,
        "compactor-scheduler",
        Some(registry),
    )
    .context("creating compactor-scheduler bucket client")?;
    let scheduler = Scheduler::new(&compactor_cfg, scheduler_cfg, bucket, Some(registry))
        .map_err(|e| anyhow!("compactor-scheduler init: {e}"))?;
    let service: Arc<dyn Service> = scheduler.service().clone();
    Ok(CompactorSchedulerModule { scheduler, service })
}

pub(crate) async fn start_compactor(
    module: &CompactorModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    modules.add(MODULE_NAME, {
        let service = Arc::clone(&module.service);
        Arc::new(move || service.state())
    });
    start_service(logger, MODULE_NAME, &module.service).await?;
    module_failure_listener(&module.service, MODULE_NAME.to_string(), module_failed_tx);
    Ok(())
}

pub(crate) async fn stop_compactor(module: &CompactorModule, logger: &dyn Logger) {
    stop_service(logger, MODULE_NAME, &module.service).await;
}

pub(crate) async fn start_scheduler(
    module: &CompactorSchedulerModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    modules.add(SCHEDULER_MODULE_NAME, {
        let service = Arc::clone(&module.service);
        Arc::new(move || service.state())
    });
    start_service(logger, SCHEDULER_MODULE_NAME, &module.service).await?;
    module_failure_listener(
        &module.service,
        SCHEDULER_MODULE_NAME.to_string(),
        module_failed_tx,
    );
    Ok(())
}

pub(crate) async fn stop_scheduler(module: &CompactorSchedulerModule, logger: &dyn Logger) {
    stop_service(logger, SCHEDULER_MODULE_NAME, &module.service).await;
}

pub(crate) fn router(module: &CompactorModule) -> Router {
    let compactor_routes =
        mimir_compactor::http::compactor_http_routes().with_state(Arc::clone(&module.http_state));
    let deletion_routes = mimir_compactor::tenant_deletion_api::tenant_deletion_routes()
        .with_state(Arc::clone(&module.deletion_state));
    let block_upload_routes = mimir_compactor::block_upload::block_upload_routes()
        .with_state(Arc::clone(&module.block_upload_state));
    let auth_routes = Router::new()
        .merge(deletion_routes)
        .merge(block_upload_routes)
        .route_layer(axum::middleware::from_fn_with_state(
            module.tenant_auth,
            crate::activity_tracking::tenant_auth_and_validation_middleware,
        ));
    Router::new().merge(compactor_routes).merge(auth_routes)
}

pub(crate) fn grpc_scheduler(
    module: &CompactorSchedulerModule,
) -> mimir_proto::compactorschedulerpb::compactor_scheduler_server::CompactorSchedulerServer<
    Scheduler,
> {
    mimir_compactor::scheduler::scheduler::compactor_scheduler_server(Arc::clone(&module.scheduler))
}

pub(crate) fn index_links(_module: &CompactorModule) -> Vec<crate::http::IndexPageLink> {
    vec![
        crate::http::IndexPageLink {
            desc: "Ring status".to_string(),
            path: "compactor/ring".to_string(),
            dangerous: false,
        },
        crate::http::IndexPageLink {
            desc: "Tenants & compaction jobs".to_string(),
            path: "compactor/tenants".to_string(),
            dangerous: false,
        },
    ]
}

#[allow(dead_code)]
fn _assert_service(_: &Arc<ManagedBasicService>) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_from_yaml(yaml: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
        cfg
    }

    #[test]
    fn compactor_block_ranges_from_yaml_and_flag() {
        let c = compactor_config(&MimirConfig::default()).unwrap();
        assert_eq!(c.block_ranges.to_string(), "2h0m0s,12h0m0s,24h0m0s");

        let cfg = cfg_from_yaml("compactor:\n  block_ranges: [30m0s, 6h0m0s, 24h0m0s]\n");
        let c = compactor_config(&cfg).unwrap();
        assert_eq!(
            c.block_ranges.to_milliseconds(),
            vec![1_800_000, 21_600_000, 86_400_000]
        );

        let cfg = cfg_from_yaml("compactor:\n  block_ranges: [30m, 6h]\n");
        assert_eq!(
            compactor_config(&cfg).unwrap().block_ranges.to_string(),
            "30m0s,6h0m0s"
        );
    }

    #[test]
    fn partial_block_deletion_delay_matches_go() {
        let h = |s| Duration::from_secs(s);
        assert_eq!(partial_block_deletion_delay(h(0)), (h(0), true));
        assert_eq!(partial_block_deletion_delay(h(3600)), (h(0), false));
        assert_eq!(
            partial_block_deletion_delay(h(3 * 3600 + 59 * 60 + 59)),
            (h(0), false)
        );
        assert_eq!(
            partial_block_deletion_delay(h(4 * 3600)),
            (h(4 * 3600), true)
        );
        assert_eq!(
            partial_block_deletion_delay(h(24 * 3600)),
            (h(24 * 3600), true)
        );
    }

    #[test]
    fn block_upload_validation_concurrency_zero_is_unlimited() {
        for n in [0i64, 1, 3] {
            let mut c = compactor_config(&MimirConfig::default()).unwrap();
            c.max_block_upload_validation_concurrency = n;
            assert_eq!(block_upload_settings(&c).max_validation_concurrency, n);
        }
    }

    #[test]
    fn compactor_defaults_match_go() {
        let c = compactor_config(&MimirConfig::default()).unwrap();
        assert_eq!(c.update_blocks_concurrency, 1);
        assert_eq!(c.sharding_ring.listen_port, 9095);
        assert_eq!(
            c.sharding_ring.common.instance_interface_names,
            mimir_common::netutil::default_instance_interface_names()
        );
        assert_eq!(c.sharding_ring.common.kvstore.store, "memberlist");
        assert_eq!(c.sharding_ring.common.kvstore.prefix, "collectors/");
    }

    #[test]
    fn compactor_ring_kvstore_reads_backend_options() {
        let cfg = cfg_from_yaml(
            "compactor:\n  sharding_ring:\n    kvstore:\n      store: consul\n      prefix: p/\n      consul:\n        host: consul:8500\n      etcd:\n        endpoints: [a:2379, b:2379]\n      multi:\n        primary: consul\n        secondary: etcd\n    instance_interface_names: [ethZ]\n",
        );
        let c = compactor_config(&cfg).unwrap();
        let kv = &c.sharding_ring.common.kvstore;
        assert_eq!(kv.store, "consul");
        assert_eq!(kv.prefix, "p/");
        assert_eq!(kv.consul.host, "consul:8500");
        assert_eq!(kv.etcd.endpoints, vec!["a:2379", "b:2379"]);
        assert_eq!(kv.multi.primary, "consul");
        assert_eq!(kv.multi.secondary, "etcd");
        assert_eq!(
            c.sharding_ring.common.instance_interface_names,
            vec!["ethZ"]
        );
    }

    #[test]
    fn compactor_ring_addr_resolves_like_go() {
        let mut c = compactor_config(&MimirConfig::default()).unwrap();
        resolve_ring_instance_addr(&mut c, |_| Ok("10.1.2.3".to_string())).unwrap();
        assert_eq!(c.sharding_ring.common.instance_addr, "10.1.2.3");
        assert_eq!(c.sharding_ring.common.instance_port, 9095);

        let mut c = compactor_config(&MimirConfig::default()).unwrap();
        c.sharding_ring.common.instance_enable_ipv6 = true;
        resolve_ring_instance_addr(&mut c, |inet6| {
            assert!(inet6);
            Ok("fd00::1".to_string())
        })
        .unwrap();
        assert_eq!(c.sharding_ring.common.instance_addr, "[fd00::1]");

        let mut c = compactor_config(&MimirConfig::default()).unwrap();
        c.sharding_ring.common.instance_addr = "1.2.3.4".to_string();
        c.sharding_ring.common.instance_port = 7000;
        resolve_ring_instance_addr(&mut c, |_| panic!("must not look up interfaces")).unwrap();
        assert_eq!(c.sharding_ring.common.instance_addr, "1.2.3.4");
        assert_eq!(c.sharding_ring.common.instance_port, 7000);

        let mut c = compactor_config(&MimirConfig::default()).unwrap();
        let err = resolve_ring_instance_addr(&mut c, |_| {
            Err(mimir_common::netutil::NetutilError(
                "no address found".to_string(),
            ))
        })
        .unwrap_err();
        assert!(err.to_string().contains("no address found"));
    }

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    #[test]
    fn compactor_scheduler_tenant_discovery_backoff_flags() {
        let c = scheduler_config(&MimirConfig::default());
        assert_eq!(c.tenant_discovery_backoff.max_retries, 10);
        let cfg = cfg_from_args(&[
            "-compactor-scheduler.tenant-discovery-backoff.backoff-min-period=1s",
            "-compactor-scheduler.tenant-discovery-backoff.backoff-max-period=20s",
            "-compactor-scheduler.tenant-discovery-backoff.backoff-retries=4",
        ]);
        let c = scheduler_config(&cfg);
        assert_eq!(
            c.tenant_discovery_backoff.min_period,
            GoDuration::from_secs(1)
        );
        assert_eq!(
            c.tenant_discovery_backoff.max_period,
            GoDuration::from_secs(20)
        );
        assert_eq!(c.tenant_discovery_backoff.max_retries, 4);
    }

    #[test]
    fn compactor_ring_flags_reach_config() {
        let cfg = cfg_from_args(&[
            "-compactor.ring.store=etcd",
            "-compactor.ring.etcd.endpoints=e1:2379",
            "-compactor.ring.instance-interface-names=ethA",
            "-compactor.ring.instance-interface-names=ethB",
            "-compactor.update-blocks-concurrency=3",
            "-server.grpc-listen-port=9999",
        ]);
        let c = compactor_config(&cfg).unwrap();
        assert_eq!(c.sharding_ring.common.kvstore.store, "etcd");
        assert_eq!(
            c.sharding_ring.common.kvstore.etcd.endpoints,
            vec!["e1:2379"]
        );
        let mut expected = mimir_common::netutil::default_instance_interface_names();
        expected.extend(["ethA".to_string(), "ethB".to_string()]);
        assert_eq!(c.sharding_ring.common.instance_interface_names, expected);
        assert_eq!(c.update_blocks_concurrency, 3);
        assert_eq!(c.sharding_ring.listen_port, 9999);
    }

    #[test]
    fn compactor_config_provider_exposes_tenant_sse() {
        let mut limits = mimir_config::LimitsConfig::default();
        limits.s3_sse_type = "SSE-KMS".to_string();
        limits.s3_sse_kms_key_id = "key-1".to_string();
        limits.s3_sse_kms_encryption_context = r#"{"a":"b"}"#.to_string();
        let provider: Arc<dyn MultitenantConfigProvider> = Arc::new(OverridesCompactorConfig {
            overrides: Overrides::new(limits),
        });
        let sse = TenantSseConfigProvider(provider);
        assert_eq!(sse.s3_sse_type("user-1"), "SSE-KMS");
        assert_eq!(sse.s3_sse_kms_key_id("user-1"), "key-1");
        assert_eq!(sse.s3_sse_kms_encryption_context("user-1"), r#"{"a":"b"}"#);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compactor_ring_route_is_served_by_the_compactor() {
        use tower::ServiceExt;
        let blocks = tempfile::tempdir().unwrap();
        let data = tempfile::tempdir().unwrap();
        let cfg = cfg_from_yaml(&format!(
            "blocks_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\ncompactor:\n  data_dir: {}\n  sharding_ring:\n    instance_addr: 127.0.0.1\n    kvstore:\n      store: inmemory\n",
            blocks.path().display(),
            data.path().display()
        ));
        let logger: Arc<dyn Logger> = Arc::new(mimir_common::logging::StructuredLogger::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ));
        let module = init_compactor(
            &cfg,
            Overrides::new(mimir_config::LimitsConfig::default()),
            None,
            None,
            logger,
            &Registry::new(),
        )
        .unwrap();
        assert!(module.http_state.ring.is_some());
        for method in ["GET", "POST"] {
            let resp = router(&module)
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri("/compactor/ring")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), axum::http::StatusCode::OK, "{method}");
            let bytes = http_body_util::BodyExt::collect(resp.into_body())
                .await
                .unwrap()
                .to_bytes();
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            assert!(
                text.contains("<h1>Compactor Ring</h1>\n<p>Compactor is not running yet.</p>"),
                "{method}: {text}"
            );
        }
    }

    #[test]
    fn compactor_scheduler_client_grpc_flags_and_lanes_reach_config() {
        let cfg = cfg_from_args(&[
            "-compactor.scheduler-client.lanes=compact,plan+compact",
            "-compactor.scheduler-client.grpc-client-config.grpc-max-recv-msg-size=1000",
            "-compactor.scheduler-client.grpc-client-config.grpc-compression=snappy",
            "-compactor.scheduler-client.grpc-client-config.tls-enabled=true",
            "-compactor.scheduler-client.grpc-client-config.tls-cert-path=/tls/cert",
            "-compactor.scheduler-client.grpc-client-config.tls-key-path=/tls/key",
            "-compactor.scheduler-client.grpc-client-config.tls-ca-path=/tls/ca",
            "-compactor.scheduler-client.grpc-client-config.tls-server-name=sched.example.com",
            "-compactor.scheduler-client.grpc-client-config.tls-insecure-skip-verify=true",
            "-compactor.scheduler-client.grpc-client-config.tls-min-version=VersionTLS12",
            "-compactor.scheduler-client.grpc-client-config.connect-timeout=7s",
            "-compactor.scheduler-client.grpc-client-config.cluster-validation.label=cluster-a",
        ]);
        let c = scheduler_client_config(&cfg).unwrap();
        assert_eq!(c.lanes, vec!["compact", "plan+compact"]);
        let g = &c.grpc_client_config;
        assert_eq!(g.max_recv_msg_size, 1000);
        assert_eq!(g.grpc_compression, "snappy");
        assert!(g.tls_enabled);
        assert_eq!(g.tls_cert_path, "/tls/cert");
        assert_eq!(g.tls_key_path, "/tls/key");
        assert_eq!(g.tls_ca_path, "/tls/ca");
        assert_eq!(g.tls_server_name, "sched.example.com");
        assert!(g.tls_insecure_skip_verify);
        assert_eq!(g.tls_min_version, "VersionTLS12");
        assert_eq!(g.connect_timeout, GoDuration::from_secs(7));
        assert_eq!(g.cluster_validation.label, "cluster-a");
        let d = scheduler_client_config(&MimirConfig::default()).unwrap();
        assert_eq!(d.lanes, vec!["compact+plan", "plan"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn init_compactor_wires_live_block_upload_validations_gauge_through_router() {
        use futures::stream::BoxStream;
        use mimir_compactor::block_upload::UPLOADING_META_FILENAME;
        use mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir;
        use object_store::path::Path as ObjPath;
        use object_store::{
            GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
            PutMultipartOpts, PutOptions, PutPayload, PutResult,
        };
        use tokio::sync::Notify;
        use tower::ServiceExt;

        struct BlockingIndexStore {
            inner: Arc<object_store::memory::InMemory>,
            entered: Arc<Notify>,
            /// Closed to let the downloads continue. Unlike a notification, a download that waits later
            /// sees it as well.
            release: Arc<tokio::sync::Semaphore>,
        }

        impl std::fmt::Display for BlockingIndexStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("BlockingIndexStore")
            }
        }
        impl std::fmt::Debug for BlockingIndexStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("BlockingIndexStore")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for BlockingIndexStore {
            async fn put_opts(
                &self,
                location: &ObjPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &ObjPath,
                opts: PutMultipartOpts,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                location: &ObjPath,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                if !options.head && location.as_ref().ends_with("/index") {
                    self.entered.notify_waiters();
                    let _ = self.release.acquire().await;
                }
                self.inner.get_opts(location, options).await
            }
            async fn head(&self, location: &ObjPath) -> object_store::Result<ObjectMeta> {
                self.inner.head(location).await
            }
            async fn delete(&self, location: &ObjPath) -> object_store::Result<()> {
                self.inner.delete(location).await
            }
            fn list(
                &self,
                prefix: Option<&ObjPath>,
            ) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjPath>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
                self.inner.copy(from, to).await
            }
            async fn copy_if_not_exists(
                &self,
                from: &ObjPath,
                to: &ObjPath,
            ) -> object_store::Result<()> {
                self.inner.copy_if_not_exists(from, to).await
            }
        }

        let gauge_val = |reg: &Registry| -> Option<f64> {
            reg.gather()
                .into_iter()
                .find(|mf| mf.get_name() == "cortex_block_upload_validations_in_progress")
                .and_then(|mf| mf.get_metric().first().map(|m| m.get_gauge().get_value()))
        };

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let prepare = dir.path().join("prepare");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&prepare).unwrap();

        let entered = Arc::new(Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let store = Arc::new(BlockingIndexStore {
            inner: Arc::new(object_store::memory::InMemory::new()),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let bucket = BucketClient::from_object_store(store, "compactor-test", "INMEMORY");

        let cfg = cfg_from_yaml(&format!(
            "multitenancy_enabled: true\ncompactor:\n  data_dir: {}\n  max_block_upload_validation_concurrency: 1\n  sharding_ring:\n    instance_addr: 127.0.0.1\n    kvstore:\n      store: inmemory\n",
            data.display()
        ));
        let mut limits = mimir_config::LimitsConfig::default();
        limits.compactor_block_upload_enabled = true;
        limits.compactor_block_upload_validation_enabled = true;
        let logger: Arc<dyn Logger> = Arc::new(mimir_common::logging::StructuredLogger::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        ));
        let reg = Registry::new();
        let module = init_compactor_with_bucket(
            &cfg,
            bucket.clone(),
            Overrides::new(limits),
            None,
            None,
            logger,
            &reg,
        )
        .unwrap();

        assert_eq!(gauge_val(&reg), Some(0.0));

        // Build a real TSDB block and upload its uploading-meta.json + index to the tenant bucket.
        let mut chunk = mimir_tsdb::chunkenc::XorChunk::new();
        {
            let mut app = chunk.appender().unwrap();
            app.append(0, 1_000, 1.0).unwrap();
            app.append(0, 2_000, 2.0).unwrap();
        }
        let block_id = mimir_tsdb::compact::write_block_from_series(
            &prepare,
            0,
            7_200_000,
            vec![mimir_tsdb::compact::CompactionSeries {
                labels: mimir_tsdb::labels::Labels::from_pairs([("__name__", "up"), ("job", "t")]),
                chunks: vec![mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 0,
                    min_time: 1_000,
                    max_time: 2_000,
                    chunk: Some(mimir_tsdb::chunkenc::EncodedChunk::Xor(chunk)),
                }],
                tombstones: Vec::new(),
            }],
            mimir_tsdb::block::BlockMetaCompaction {
                level: 1,
                ..Default::default()
            },
            false,
            0,
        )
        .unwrap()
        .expect("block written")
        .ulid;
        let bdir = prepare.join(block_id.to_string());
        let bmeta = block_meta_from_tsdb_dir(&bdir).unwrap();
        let user_bucket = bucket.for_user("tenant-1");
        user_bucket
            .upload(
                &format!("{block_id}/{UPLOADING_META_FILENAME}"),
                serde_json::to_vec(&bmeta).unwrap(),
            )
            .await
            .unwrap();
        user_bucket
            .upload(
                &format!("{block_id}/index"),
                std::fs::read(bdir.join("index")).unwrap(),
            )
            .await
            .unwrap();

        let app = router(&module);
        let entered_wait = entered.notified();
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/upload/block/{block_id}/finish"))
                    .header("X-Scope-OrgID", "tenant-1")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        tokio::time::timeout(Duration::from_secs(5), entered_wait)
            .await
            .expect("validation task should reach blocked index download");
        assert_eq!(
            gauge_val(&reg),
            Some(1.0),
            "production init_compactor wiring must export gauge=1 during live validation"
        );

        // Second concurrent finish must return 429 and keep gauge=1.
        let block_id_2 = ulid::Ulid::new();
        let mut bmeta_2 = bmeta.clone();
        bmeta_2.ulid = block_id_2;
        user_bucket
            .upload(
                &format!("{block_id_2}/{UPLOADING_META_FILENAME}"),
                serde_json::to_vec(&bmeta_2).unwrap(),
            )
            .await
            .unwrap();
        let resp_429 = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/upload/block/{block_id_2}/finish"))
                    .header("X-Scope-OrgID", "tenant-1")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_429.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(gauge_val(&reg), Some(1.0));

        release.close();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while gauge_val(&reg) != Some(0.0) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "exported gauge did not return to 0"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
