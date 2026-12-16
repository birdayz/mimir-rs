//! Construction and lifecycle of the Wave 0/1/2 targets wired into mimir-cmd.
//!
//! Ported from pkg/mimir/modules.go (setupModuleManager + init* functions) and
//! pkg/api/api.go Register* methods.

use std::sync::Arc;

use anyhow::{anyhow, Result};
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{ManagedBasicService, Service};
use mimir_config::{MimirConfig, Overrides};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::partition_ring::{PartitionRingWatcher, PartitionRingWatchers};
use mimir_ring::ring::Ring;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    self, extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener,
    start_service, stop_service, timer_service, VaultModule,
};
use crate::targets_alertmanager::{self, AlertmanagerGrpc, AlertmanagerModule};
use crate::targets_blockbuilder::{self, BlockBuilderModule, BlockBuilderSchedulerModule};
use crate::targets_compactor::{self, CompactorModule, CompactorSchedulerModule};
use crate::targets_continuous_test::{self, ContinuousTestModule};
use crate::targets_distributor::{self, DistributorModule, IngesterRingAccess};
use crate::targets_frontend::{self, QueryFrontendModule};
use crate::targets_overrides::{self, OverridesExporterModule};
use crate::targets_querier::{self, QuerierModule};
use crate::targets_ruler::{self, RulerModule};
use crate::targets_scheduler::{self, QuerySchedulerModule};
use crate::targets_storegateway::{self, StoreGatewayModule};
use crate::targets_usage_tracker::{self, UsageTrackerModule};

pub(crate) struct WaveTargets {
    pub vault: Option<VaultModule>,
    pub overrides_exporter: Option<OverridesExporterModule>,
    pub continuous_test: Option<ContinuousTestModule>,
    pub distributor: Option<DistributorModule>,
    pub usage_tracker: Option<UsageTrackerModule>,
    pub block_builder: Option<BlockBuilderModule>,
    pub block_builder_scheduler: Option<BlockBuilderSchedulerModule>,
    pub alertmanager: Option<AlertmanagerModule>,
    pub store_gateway: Option<StoreGatewayModule>,
    pub compactor: Option<CompactorModule>,
    pub compactor_scheduler: Option<CompactorSchedulerModule>,
    pub query_scheduler: Option<QuerySchedulerModule>,
    pub query_frontend: Option<QueryFrontendModule>,
    pub querier: Option<QuerierModule>,
    pub ruler: Option<RulerModule>,
    pub usage_tracker_partition_editor:
        Option<Arc<mimir_ring::partition_ring::PartitionRingEditor>>,
    pub continuous_test_done: Option<tokio::sync::mpsc::UnboundedReceiver<bool>>,
}

pub(crate) struct WaveConfig<'a> {
    pub cfg: &'a MimirConfig,
    pub overrides: Overrides,
    pub runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    pub memberlist: Option<Arc<MemberlistKv>>,
    pub ingester_ring: Option<Arc<Ring>>,
    pub ingester_partition_ring: Option<Arc<PartitionRingWatcher>>,
    pub ingester_partition_ring_watchers: Option<Arc<PartitionRingWatchers>>,
    pub registry: &'a Registry,
    pub logger: Arc<dyn Logger>,
    pub grpc_port: u16,
    /// The ingester's cost-attribution manager owns the process-wide cost-attribution
    /// metrics and module.
    pub ingester_cost_attribution: bool,
}

pub(crate) fn enabled(cfg: &MimirConfig) -> bool {
    cfg.is_module_explicitly_targeted("all")
        || cfg.is_module_explicitly_targeted("overrides-exporter")
        || cfg.is_module_explicitly_targeted("continuous-test")
        || cfg.is_module_explicitly_targeted("distributor")
        || cfg.is_module_explicitly_targeted("usage-tracker")
        || cfg.is_module_explicitly_targeted("block-builder")
        || cfg.is_module_explicitly_targeted("block-builder-scheduler")
        || cfg.is_module_explicitly_targeted("alertmanager")
        || cfg.is_module_explicitly_targeted("store-gateway")
        || cfg.is_module_explicitly_targeted("compactor")
        || cfg.is_module_explicitly_targeted("compactor-scheduler")
        || cfg.is_query_scheduler_enabled()
        || cfg.is_query_frontend_enabled()
        || cfg.is_querier_enabled()
        || cfg.is_ruler_enabled()
        || cfg.vault_enabled().unwrap_or(false)
}

pub(crate) fn kv_uses_memberlist(kv: &mimir_config::ingester::KVStoreConfig) -> bool {
    kv.store == "memberlist"
        || (kv.store == "multi"
            && (kv.multi.primary == "memberlist" || kv.multi.secondary == "memberlist"))
}

fn kv_section_uses_memberlist(cfg: &MimirConfig, section: &str, path: &[&str]) -> bool {
    targets::kv_store_config(cfg, section, path)
        .map(|kv| kv_uses_memberlist(&kv))
        .unwrap_or(false)
}

fn query_scheduler_uses_ring(cfg: &MimirConfig) -> bool {
    extra_str(
        cfg,
        &["query_scheduler", "service_discovery_mode"],
        "query-scheduler.service-discovery-mode",
        mimir_scheduler::schedulerdiscovery::config::MODE_DNS,
    ) == mimir_frontend::v2::frontend::QUERY_SCHEDULER_MODE_RING
}

/// Returns true only when at least one active non-ingester target/module actually configures
/// `memberlist` (directly or as a `multi` primary/secondary) for one of its KV clients.
pub(crate) fn needs_memberlist(cfg: &MimirConfig) -> bool {
    if (cfg.is_distributor_enabled()
        || cfg.is_querier_enabled()
        || targets_ruler::ruler_needs_distributor_service(cfg)
        || cfg.is_query_frontend_enabled())
        && (kv_uses_memberlist(&cfg.ingester.ring.kvstore)
            || (cfg.ingest_storage.enabled
                && kv_uses_memberlist(&cfg.ingester.partition_ring.kvstore)))
    {
        return true;
    }

    if cfg.is_module_explicitly_targeted("overrides-exporter") {
        let oc = targets_overrides::build_config(cfg);
        if oc.ring.enabled && kv_uses_memberlist(&oc.ring.common.kvstore) {
            return true;
        }
    }

    if usage_tracker_wiring(cfg).0 {
        let ut = targets_usage_tracker::build_config(cfg);
        if kv_uses_memberlist(&ut.instance_ring.kvstore)
            || kv_uses_memberlist(&ut.partition_ring.kvstore)
        {
            return true;
        }
    }

    if cfg.is_distributor_enabled() {
        if kv_section_uses_memberlist(cfg, "distributor", &["ring"]) {
            return true;
        }
        let ha_enabled = extra_bool(
            cfg,
            &["distributor", "ha_tracker", "enable_ha_tracker"],
            "distributor.ha-tracker.enable",
            false,
        );
        if ha_enabled && kv_section_uses_memberlist(cfg, "distributor", &["ha_tracker"]) {
            return true;
        }
    }

    if cfg.is_module_explicitly_targeted("alertmanager")
        && kv_section_uses_memberlist(cfg, "alertmanager", &["sharding_ring"])
    {
        return true;
    }

    if cfg.is_store_gateway_enabled()
        && kv_section_uses_memberlist(cfg, "store_gateway", &["sharding_ring"])
    {
        return true;
    }

    if cfg.is_compactor_enabled()
        && kv_section_uses_memberlist(cfg, "compactor", &["sharding_ring"])
    {
        return true;
    }

    let scheduler_ring = query_scheduler_uses_ring(cfg);
    if (cfg.is_query_scheduler_enabled()
        || cfg.is_query_frontend_enabled()
        || cfg.is_querier_enabled())
        && scheduler_ring
        && kv_section_uses_memberlist(cfg, "query_scheduler", &["ring"])
    {
        return true;
    }

    if (cfg.is_query_frontend_enabled() || cfg.is_querier_enabled())
        && kv_section_uses_memberlist(cfg, "querier", &["ring"])
    {
        return true;
    }

    if (cfg.is_querier_enabled() || targets_ruler::ruler_needs_store_queryable(cfg))
        && kv_section_uses_memberlist(cfg, "store_gateway", &["sharding_ring"])
    {
        return true;
    }

    let ruler_active = cfg.is_ruler_enabled()
        && (!cfg.is_module_explicitly_targeted("all")
            || targets_ruler::has_explicit_ruler_storage(cfg));
    ruler_active && kv_section_uses_memberlist(cfg, "ruler", &["ring"])
}

/// Go `initUsageTrackerInstanceRing` / `initUsageTrackerPartitionRing` and, when `with_tracker`
/// (the `usage-tracker` target), `initUsageTracker`.
fn build_usage_tracker(
    cfg: &MimirConfig,
    wc: &WaveConfig<'_>,
    with_tracker: bool,
) -> Result<(UsageTrackerModule, Arc<mimir_ring::partition_ring::PartitionRingEditor>)> {
    let ut_cfg = targets_usage_tracker::build_config_checked(cfg)?;
    if with_tracker {
        ut_cfg.validate_for_usage_tracker()
    } else {
        ut_cfg.validate_for_client()
    }
    .map_err(|e| anyhow!("{e}"))?;
    let (instance_ring, instance_ring_service, instance_kv) =
        targets_usage_tracker::init_instance_ring(
            cfg,
            &ut_cfg,
            wc.memberlist.clone(),
            wc.registry,
            wc.runtime_config.clone(),
        )?;
    let (partition_ring, partition_watcher, partition_ring_service, _partition_kv, editor) =
        targets_usage_tracker::init_partition_ring(
            cfg,
            &ut_cfg,
            Arc::clone(&instance_ring),
            wc.memberlist.clone(),
            wc.registry,
            wc.runtime_config.clone(),
        )?;
    let tracker = if with_tracker {
        Some(targets_usage_tracker::init_tracker(
            &ut_cfg,
            Arc::clone(&instance_ring),
            Arc::clone(&partition_ring),
            Arc::clone(&_partition_kv),
            Arc::clone(&instance_kv),
            Arc::clone(&partition_watcher),
            Arc::new(wc.overrides.clone()),
            wc.registry,
        )?)
    } else {
        None
    };
    let service = tracker
        .as_ref()
        .map(|t| -> Arc<dyn Service> { t.service().clone() });
    Ok((
        UsageTrackerModule {
            tracker,
            service,
            heartbeat_timeout: ut_cfg.instance_ring.heartbeat_timeout,
            instance_ring,
            partition_ring,
            instance_ring_service,
            partition_ring_watcher: partition_watcher,
            partition_ring_service,
        },
        editor,
    ))
}

/// `(ring clients, tracker)`: Go only puts `UsageTracker` in the graph when targeted, while
/// `DistributorService` (distributor, querier, ruler) depends on the two usage-tracker ring
/// clients. All of them are no-ops unless `-usage-tracker.enabled` is set.
fn usage_tracker_wiring(cfg: &MimirConfig) -> (bool, bool) {
    if !extra_bool(cfg, &["usage_tracker", "enabled"], "usage-tracker.enabled", false) {
        return (false, false);
    }
    let targeted = cfg.is_module_explicitly_targeted("usage-tracker");
    let rings = targeted
        || cfg.is_distributor_enabled()
        || cfg.is_querier_enabled()
        || targets_ruler::ruler_needs_distributor_service(cfg);
    (rings, targeted)
}

/// Builds all configured extra targets and their module services. No service is started here.
pub(crate) async fn build(wc: WaveConfig<'_>) -> Result<WaveTargets> {
    let cfg = wc.cfg;
    let logger = Arc::clone(&wc.logger);
    let registry = wc.registry;

    let vault = if cfg.vault_enabled().unwrap_or(false) {
        let v = targets::init_vault(cfg, Arc::clone(&logger), registry).await?;
        v
    } else {
        None
    };

    let overrides_exporter = if cfg.is_module_explicitly_targeted("overrides-exporter") {
        Some(targets_overrides::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let continuous_test = if cfg.is_module_explicitly_targeted("continuous-test") {
        Some(targets_continuous_test::init(cfg, Arc::clone(&logger), registry).await?)
    } else {
        None
    };

    let (usage_tracker_rings, usage_tracker_targeted) = usage_tracker_wiring(cfg);
    let (usage_tracker, usage_tracker_partition_editor) = if usage_tracker_rings {
        let (m, editor) = build_usage_tracker(cfg, &wc, usage_tracker_targeted)?;
        (Some(m), Some(editor))
    } else {
        (None, None)
    };

    let distributor = if cfg.is_distributor_enabled()
        || cfg.is_querier_enabled()
        || targets_ruler::ruler_needs_distributor_service(cfg)
    {
        let access = IngesterRingAccess {
            ring: wc
                .ingester_ring
                .clone()
                .ok_or_else(|| anyhow!("distributor requires the ingester ring"))?,
            _partition_ring: wc.ingester_partition_ring.clone(),
            _partition_lifecycler: None,
            _partition_ring_watchers: wc.ingester_partition_ring_watchers.clone(),
        };
        Some(targets_distributor::init(
            cfg,
            wc.overrides.clone(),
            access,
            usage_tracker.as_ref(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            wc.ingester_cost_attribution,
            Arc::clone(&logger),
            registry,
            wc.grpc_port,
        )?)
    } else {
        None
    };

    let block_builder = if cfg.is_module_explicitly_targeted("block-builder") {
        Some(targets_blockbuilder::init_builder(
            cfg,
            wc.overrides.clone(),
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let block_builder_scheduler = if cfg.is_module_explicitly_targeted("block-builder-scheduler") {
        Some(targets_blockbuilder::init_scheduler(
            cfg,
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let alertmanager = if cfg.is_module_explicitly_targeted("alertmanager") {
        Some(targets_alertmanager::init(
            cfg,
            wc.overrides.clone(),
            Arc::clone(&logger),
            registry,
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            wc.grpc_port,
        )?)
    } else {
        None
    };

    let store_gateway = if cfg.is_store_gateway_enabled() {
        Some(targets_storegateway::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let compactor = if cfg.is_compactor_enabled() {
        Some(targets_compactor::init_compactor(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let compactor_scheduler = if cfg.is_module_explicitly_targeted("compactor-scheduler") {
        Some(targets_compactor::init_compactor_scheduler(
            cfg,
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let query_scheduler = if cfg.is_query_scheduler_enabled() {
        Some(targets_scheduler::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.grpc_port as i64,
            Arc::clone(&logger),
            registry,
        )?)
    } else {
        None
    };

    let engine_registries = targets_querier::EngineRegistries::new();
    let query_frontend = if cfg.is_query_frontend_enabled() {
        Some(targets_frontend::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            Arc::clone(&logger),
            registry,
            wc.ingester_ring.clone(),
            wc.ingester_partition_ring.clone(),
            wc.ingester_partition_ring_watchers.clone(),
            &engine_registries.query_frontend,
        )?)
    } else {
        None
    };

    let mut internal_ruler_querier = None;
    if targets_ruler::ruler_needs_store_queryable(cfg) && !cfg.is_querier_enabled() {
        internal_ruler_querier = Some(targets_querier::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            distributor
                .as_ref()
                .map(|d| Arc::clone(&d.distributor)),
            store_gateway.as_ref().map(|sg| Arc::clone(&sg.gateway.ring)),
            Arc::clone(&logger),
            registry,
            wc.grpc_port,
            false,
            None,
            &engine_registries,
        )?.0);
    }

    let querier = if cfg.is_querier_enabled() {
        let q = targets_querier::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            distributor
                .as_ref()
                .map(|d| Arc::clone(&d.distributor)),
            store_gateway.as_ref().map(|sg| Arc::clone(&sg.gateway.ring)),
            Arc::clone(&logger),
            registry,
            wc.grpc_port,
            true,
            query_frontend
                .as_ref()
                .map(|frontend| Arc::clone(&frontend.rings.querier_ring)),
            &engine_registries,
        )?;
        Some(q)
    } else {
        None
    };

    let ruler = if cfg.is_ruler_enabled() {
        let ruler_plane = match (&querier, &internal_ruler_querier) {
            (Some((_, shared)), _) => Some(targets_querier::ruler_query_plane(
                cfg,
                &wc.overrides,
                distributor.as_ref().map(|d| &d.distributor),
                shared,
                &engine_registries,
            )?),
            (None, Some(q)) => Some(targets_querier::QueryPlane {
                queryable: Arc::clone(&q.ruler_queryable),
                classic_engine: Arc::clone(&q.classic_engine),
                streaming_engine: Arc::clone(&q.streaming_engine),
            }),
            (None, None) => None,
        };
        let queryable = ruler_plane.as_ref().map(|q| Arc::clone(&q.queryable));
        let classic = ruler_plane.as_ref().map(|q| Arc::clone(&q.classic_engine));
        let streaming = ruler_plane.as_ref().map(|q| Arc::clone(&q.streaming_engine));
        let mut r = targets_ruler::init(
            cfg,
            wc.overrides.clone(),
            wc.memberlist.clone(),
            wc.runtime_config.clone(),
            distributor
                .as_ref()
                .map(|d| Arc::clone(&d.distributor)),
            queryable,
            classic,
            streaming,
            Arc::clone(&logger),
            registry,
            wc.grpc_port,
        )
        .await?;
        if let Some(ref mut r) = r {
            if let Some(q) = internal_ruler_querier.as_ref() {
                if let Some(store) = q
                    .extra_services
                    .iter()
                    .find(|(name, _)| name == "store-queryable")
                {
                    r.extra_services.push(store.clone());
                }
            }
        }
        r
    } else {
        None
    };
    let querier = querier.map(|(q, _)| q);
    engine_registries.register(registry)?;

    Ok(WaveTargets {
        vault,
        overrides_exporter,
        continuous_test,
        distributor,
        usage_tracker,
        block_builder,
        block_builder_scheduler,
        alertmanager,
        store_gateway,
        compactor,
        compactor_scheduler,
        query_scheduler,
        query_frontend,
        querier,
        ruler,
        usage_tracker_partition_editor,
        continuous_test_done: None,
    })
}

/// Registers every module service so /ready and /services list them (Go ServiceMap).
pub(crate) fn register_modules(targets: &WaveTargets, modules: &Arc<ModuleStates>) {
    fn add(modules: &Arc<ModuleStates>, name: &str, svc: Arc<dyn Service>) {
        modules.add(name, Arc::new(move || svc.state()));
    }
    if let Some(v) = &targets.vault {
        add(modules, "vault", v.service.clone());
    }
    if let Some(m) = &targets.overrides_exporter {
        add(modules, "overrides-exporter", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.continuous_test {
        add(modules, "continuous-test", m.service.clone());
    }
    if let Some(m) = &targets.usage_tracker {
        add(modules, "usage-tracker-instance-ring", m.instance_ring_service.clone());
        add(modules, "usage-tracker-partition-ring", m.partition_ring_service.clone());
        if let Some(service) = &m.service {
            add(modules, "usage-tracker", Arc::clone(service));
        }
    }
    if let Some(m) = &targets.distributor {
        if let Some(ca) = m
            .cost_attribution_service
            .as_ref()
            .filter(|_| m.register_cost_attribution_module)
        {
            add(modules, "cost-attribution-service", ca.clone());
        }
        add(modules, "distributor-service", m.service.clone());
    }
    if let Some(m) = &targets.block_builder {
        add(modules, "block-builder", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.block_builder_scheduler {
        add(modules, "block-builder-scheduler", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.alertmanager {
        add(modules, "alertmanager", m.service.clone());
    }
    if let Some(m) = &targets.store_gateway {
        add(modules, "store-gateway", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.compactor {
        add(modules, "compactor", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.compactor_scheduler {
        add(modules, "compactor-scheduler", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.query_scheduler {
        add(modules, "query-scheduler", Arc::clone(&m.service));
    }
    if let Some(m) = &targets.query_frontend {
        add(modules, "query-frontend", Arc::clone(&m.service));
        for (name, service) in &m.rings.services {
            add(modules, name, Arc::clone(service));
        }
    }
    if let Some(m) = &targets.querier {
        targets_querier::register_modules(m, modules);
    }
    if let Some(m) = &targets.ruler {
        targets_ruler::register_modules(m, modules);
    }
}

/// Starts extra targets in dependency order.
pub(crate) async fn start(
    targets: &mut WaveTargets,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    if let Some(v) = &targets.vault {
        start_service(logger, "vault", &(v.service.clone() as Arc<dyn Service>)).await?;
        module_failure_listener(
            &(v.service.clone() as Arc<dyn Service>),
            "vault".to_string(),
            module_failed_tx.clone(),
        );
    }
    if let Some(m) = &targets.overrides_exporter {
        start_service(logger, "overrides-exporter", &m.service).await?;
        module_failure_listener(
            &m.service,
            "overrides-exporter".to_string(),
            module_failed_tx.clone(),
        );
    }
    if let Some(m) = &targets.usage_tracker {
        targets_usage_tracker::start(m, logger, modules, module_failed_tx.clone()).await?;
        if let Some(tracker) = &m.tracker {
            let tracker = Arc::clone(tracker);
            modules.add_ready_check(Arc::new(move || tracker.check_ready()));
        }
    }
    if let Some(m) = &targets.distributor {
        targets_distributor::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.block_builder_scheduler {
        targets_blockbuilder::start_scheduler(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.block_builder {
        targets_blockbuilder::start_builder(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.alertmanager {
        targets_alertmanager::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.store_gateway {
        targets_storegateway::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.compactor {
        targets_compactor::start_compactor(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.compactor_scheduler {
        targets_compactor::start_scheduler(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.query_scheduler {
        targets_scheduler::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    // The querier's lifecycler must register in the querier ring before the
    // query-frontend waits for the ring to be populated.
    if let Some(m) = &targets.querier {
        targets_querier::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.query_frontend {
        targets_frontend::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.ruler {
        targets_ruler::start(m, logger, modules, module_failed_tx.clone()).await?;
    }
    if let Some(m) = &targets.continuous_test {
        let start =
            targets_continuous_test::start(m, logger, modules, module_failed_tx.clone()).await?;
        let svc = Arc::clone(&m.service);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let handle = start.handle;
        tokio::spawn(async move {
            let _ = svc.await_terminated().await;
            let clean = svc
                .failure_case()
                .map(|e| e.to_string() == mimir_continuoustest::manager::ERR_STOP_PROCESS)
                .unwrap_or(true);
            let _ = tx.send(clean);
            handle.stop();
        });
        targets.continuous_test_done = Some(rx);
    }
    Ok(())
}

pub(crate) async fn stop(targets: &WaveTargets, logger: &dyn Logger) {
    if let Some(m) = &targets.continuous_test {
        let svc: Arc<dyn Service> = m.service.clone();
        stop_service(logger, "continuous-test", &svc).await;
    }
    if let Some(m) = &targets.ruler {
        targets_ruler::stop(m, logger).await;
    }
    if let Some(m) = &targets.querier {
        targets_querier::stop(m, logger).await;
    }
    if let Some(m) = &targets.query_frontend {
        targets_frontend::stop(m, logger).await;
    }
    if let Some(m) = &targets.query_scheduler {
        targets_scheduler::stop(m, logger).await;
    }
    if let Some(m) = &targets.compactor_scheduler {
        targets_compactor::stop_scheduler(m, logger).await;
    }
    if let Some(m) = &targets.compactor {
        targets_compactor::stop_compactor(m, logger).await;
    }
    if let Some(m) = &targets.store_gateway {
        targets_storegateway::stop(m, logger).await;
    }
    if let Some(m) = &targets.alertmanager {
        targets_alertmanager::stop(m, logger).await;
    }
    if let Some(m) = &targets.block_builder {
        stop_service(logger, "block-builder", &m.service).await;
    }
    if let Some(m) = &targets.block_builder_scheduler {
        stop_service(logger, "block-builder-scheduler", &m.service).await;
    }
    if let Some(m) = &targets.distributor {
        targets_distributor::stop(m, logger).await;
    }
    if let Some(m) = &targets.usage_tracker {
        if let Some(service) = &m.service {
            stop_service(logger, "usage-tracker", service).await;
        }
        stop_service(
            logger,
            "usage-tracker-partition-ring",
            &(m.partition_ring_service.clone() as Arc<dyn Service>),
        )
        .await;
        stop_service(
            logger,
            "usage-tracker-instance-ring",
            &(m.instance_ring_service.clone() as Arc<dyn Service>),
        )
        .await;
    }
    if let Some(m) = &targets.overrides_exporter {
        stop_service(logger, "overrides-exporter", &m.service).await;
    }
    if let Some(v) = &targets.vault {
        stop_service(logger, "vault", &(v.service.clone() as Arc<dyn Service>)).await;
    }
}

pub(crate) fn router(targets: &WaveTargets, ingester_http_serves_ring: bool) -> Router {
    let mut router = Router::new();
    if let Some(m) = &targets.overrides_exporter {
        router = router.merge(targets_overrides::router(m));
    }
    if let Some(m) = &targets.usage_tracker {
        if let Some(editor) = &targets.usage_tracker_partition_editor {
            router = router.merge(targets_usage_tracker::router(m, Arc::clone(editor)));
        }
    }
    if let Some(m) = targets.distributor.as_ref().filter(|m| m.can_join_ring) {
        router = router.merge(targets_distributor::router(m));
    }
    if let Some(m) = &targets.alertmanager {
        router = router.merge(targets_alertmanager::router(m));
    }
    if let Some(m) = &targets.store_gateway {
        router = router.merge(targets_storegateway::router(m));
    }
    if let Some(m) = &targets.compactor {
        router = router.merge(targets_compactor::router(m));
    }
    if let Some(m) = &targets.query_scheduler {
        router = router.merge(targets_scheduler::router(m));
    }
    if let Some(m) = &targets.query_frontend {
        router = router.merge(targets_frontend::router(m, ingester_http_serves_ring));
    }
    if let Some(m) = &targets.querier {
        router = router.merge(targets_querier::router(m));
    }
    if let Some(m) = &targets.ruler {
        router = router.merge(targets_ruler::router(m, ruler_serves_buildinfo(targets)));
    }
    router
}

/// `<prometheus prefix>/api/v1/status/buildinfo` is registered by `RegisterQueryAPI` (the
/// query-frontend, or a standalone querier) and by `RegisterRulerAPI`, always with the same
/// `BuildInfoHandler`; gorilla/mux serves the first registration. Give it a single owner.
fn ruler_serves_buildinfo(targets: &WaveTargets) -> bool {
    targets.query_frontend.is_none()
        && !targets.querier.as_ref().is_some_and(|q| q.register_query_api)
}

/// Index page link groups added by the `Register*` calls of the modules that run
/// (pkg/api/api.go `indexPage.AddLinks`), in Go module registration order.
pub(crate) fn index_links(
    targets: &WaveTargets,
) -> Vec<(u8, &'static str, Vec<crate::http::IndexPageLink>)> {
    use crate::http::{IndexPageLink, DEFAULT_WEIGHT};
    let link = |desc: &str, path: &str| IndexPageLink {
        desc: desc.to_string(),
        path: path.to_string(),
        dangerous: false,
    };
    let mut out = Vec::new();
    if let Some(m) = &targets.alertmanager {
        out.push((DEFAULT_WEIGHT, "Alertmanager", targets_alertmanager::index_links(m)));
    }
    if let Some(m) = targets.distributor.as_ref().filter(|m| m.can_join_ring) {
        out.push((DEFAULT_WEIGHT, "Distributor", targets_distributor::index_links(m)));
    }
    if let Some(m) = &targets.overrides_exporter {
        out.push((DEFAULT_WEIGHT, "Overrides-exporter", targets_overrides::index_links(m)));
    }
    if let Some(m) = &targets.usage_tracker {
        out.push((DEFAULT_WEIGHT, "Usage-tracker", targets_usage_tracker::index_links(m)));
    }
    if let Some(m) = &targets.store_gateway {
        out.push((DEFAULT_WEIGHT, "Store-gateway", targets_storegateway::index_links(m)));
    }
    if let Some(m) = &targets.compactor {
        out.push((DEFAULT_WEIGHT, "Compactor", targets_compactor::index_links(m)));
    }
    if let Some(m) = &targets.query_scheduler {
        out.push((DEFAULT_WEIGHT, "Query-scheduler", targets_scheduler::index_links(m)));
    }
    if targets.ruler.is_some() {
        out.push((
            DEFAULT_WEIGHT,
            "Ruler",
            vec![link("Ring status", "/ruler/ring"), link("Ruler tenants", "/ruler/tenants")],
        ));
    }
    // mimir.go: the querier ring page is registered from the QuerierRing (query-frontend) or the
    // QuerierLifecycler (querier).
    let querier_ring = targets.query_frontend.is_some()
        || targets
            .querier
            .as_ref()
            .is_some_and(|q| q.ring.is_some() && q.register_querier_ring);
    if querier_ring {
        out.push((DEFAULT_WEIGHT, "Querier", vec![link("Ring status", "/querier/ring")]));
    }
    out
}

pub(crate) struct AlertmanagerServiceAdapter(AlertmanagerGrpc);

#[async_trait::async_trait]
impl mimir_alertmanager::alertmanagerpb::alertmanager_server::Alertmanager
    for AlertmanagerServiceAdapter
{
    async fn handle_request(
        &self,
        request: tonic::Request<mimir_alertmanager::alertmanagerpb::HttpRequest>,
    ) -> Result<
        tonic::Response<mimir_alertmanager::alertmanagerpb::HttpResponse>,
        tonic::Status,
    > {
        self.0.handle_request_grpc(request).await.map(tonic::Response::new)
    }
    async fn update_state(
        &self,
        request: tonic::Request<mimir_alertmanager::clusterpb::Part>,
    ) -> Result<
        tonic::Response<mimir_alertmanager::alertmanagerpb::UpdateStateResponse>,
        tonic::Status,
    > {
        self.0.update_state_grpc(request).map(tonic::Response::new)
    }
    async fn read_state(
        &self,
        request: tonic::Request<mimir_alertmanager::alertmanagerpb::ReadStateRequest>,
    ) -> Result<
        tonic::Response<mimir_alertmanager::alertmanagerpb::ReadStateResponse>,
        tonic::Status,
    > {
        self.0.read_state_grpc(request).map(tonic::Response::new)
    }
}

pub(crate) fn add_grpc_services(
    targets: &WaveTargets,
    routes: tonic::service::Routes,
) -> Result<tonic::service::Routes> {
    let mut routes = routes;
    // DistributorServer and UsageTrackerServer configure tonic::server::Grpc with
    // max_{decoding,encoding}_message_size(usize::MAX) internally; the gRPC server layer
    // enforces -server.grpc-max-{recv,send}-msg-size-bytes via GrpcCompressionEchoService.
    if let Some(m) = &targets.distributor {
        if let Some(svc) = targets_distributor::grpc_service(m) {
            routes = routes.add_service(
                mimir_distributor::distributorpb::DistributorServer::new(svc),
            );
        }
    }
    if let Some(svc) = targets.usage_tracker.as_ref().and_then(targets_usage_tracker::grpc_service) {
        routes = routes.add_service(
            mimir_usagetracker::usagetrackerpb::usage_tracker_server::UsageTrackerServer::new(svc),
        );
    }
    if let Some(m) = &targets.block_builder_scheduler {
        routes = routes.add_service(
            targets_blockbuilder::grpc_scheduler_proto(m)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
        );
    }
    if let Some(m) = &targets.alertmanager {
        let svc = targets_alertmanager::grpc_service(m);
        routes = routes.add_service(
            mimir_alertmanager::alertmanagerpb::alertmanager_server::AlertmanagerServer::new(
                AlertmanagerServiceAdapter(svc),
            )
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX),
        );
    }
    if let Some(m) = &targets.store_gateway {
        routes = targets_storegateway::add_grpc_services(m, routes);
    }
    if let Some(m) = &targets.compactor_scheduler {
        routes = routes.add_service(
            targets_compactor::grpc_scheduler(m)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
        );
    }
    if let Some(m) = &targets.query_scheduler {
        routes = targets_scheduler::add_grpc_services(m, routes);
    }
    if let Some(m) = &targets.query_frontend {
        routes = targets_frontend::add_grpc_services(m, routes);
    }
    if let Some(m) = &targets.ruler {
        routes = targets_ruler::add_grpc_services(m, routes);
    }
    Ok(routes)
}

#[allow(dead_code)]
fn _type_check_extra_helpers(
    cfg: &MimirConfig,
    path: &[&str],
) -> (
    bool,
    std::time::Duration,
    i64,
    String,
    Arc<ManagedBasicService>,
) {
    (
        extra_bool(cfg, path, "flag", false),
        extra_duration(cfg, path, "flag", std::time::Duration::ZERO),
        extra_i64(cfg, path, "flag", 0),
        extra_str(cfg, path, "flag", ""),
        timer_service("name", std::time::Duration::ZERO, || {}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(targets: &[&str], usage_tracker_enabled: bool) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.target.0 = targets.iter().map(|t| t.to_string()).collect();
        if usage_tracker_enabled {
            cfg.extra_sections.insert(
                "usage_tracker".to_string(),
                serde_yaml::from_str("enabled: true").unwrap(),
            );
        }
        cfg
    }

    // cmdapp P1-6: -usage-tracker.enabled on a distributor builds only the two ring clients;
    // the tracker itself runs only on the usage-tracker target.
    #[test]
    fn usage_tracker_runs_only_when_targeted() {
        assert_eq!(usage_tracker_wiring(&with(&["distributor"], false)), (false, false));
        assert_eq!(usage_tracker_wiring(&with(&["distributor"], true)), (true, false));
        assert_eq!(usage_tracker_wiring(&with(&["querier"], true)), (true, false));
        assert_eq!(usage_tracker_wiring(&with(&["store-gateway"], true)), (false, false));
        assert_eq!(usage_tracker_wiring(&with(&["usage-tracker"], true)), (true, true));
        assert_eq!(usage_tracker_wiring(&with(&["all"], true)), (true, false));
    }

    // P0-4: distributors validate the usage-tracker config as a client only; the Kafka topics of
    // the usage-tracker itself are not required there.
    #[test]
    fn distributor_usage_tracker_config_passes_client_validation() {
        let c = with(&["distributor"], true);
        let ut = targets_usage_tracker::build_config_checked(&c).unwrap();
        ut.validate_for_client().expect("client validation");
    }

    fn parse_cfg(args: &[&str], yaml: &str) -> MimirConfig {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        let mut all: Vec<String> = Vec::new();
        if !yaml.is_empty() {
            std::fs::write(&path, yaml).unwrap();
            all.push(format!("-config.file={}", path.display()));
        }
        all.extend(args.iter().map(|a| a.to_string()));
        let outcome = crate::cli::parse_cli_for_run("mimir", &all);
        outcome
            .config
            .unwrap_or_else(|| panic!("parse failed: {}", outcome.stderr))
    }

    #[test]
    fn needs_memberlist_is_lazy_for_non_memberlist_kvstores() {
        // Pure consul/etcd/inmemory setups must NOT require memberlist.
        let dist_consul = parse_cfg(
            &["-target=distributor"],
            "ingester:
  ring:
    kvstore:
      store: consul
distributor:
  ring:
    kvstore:
      store: etcd
      etcd:
        endpoints: [127.0.0.1:2379]
",
        );
        assert!(!needs_memberlist(&dist_consul));

        let am_consul = parse_cfg(
            &["-target=alertmanager"],
            "alertmanager:
  sharding_ring:
    kvstore:
      store: consul
",
        );
        assert!(!needs_memberlist(&am_consul));

        let sched_dns = parse_cfg(&["-target=query-scheduler"], "");
        assert!(!needs_memberlist(&sched_dns));

        let sched_ring_etcd = parse_cfg(
            &["-target=query-scheduler"],
            "query_scheduler:
  service_discovery_mode: ring
  ring:
    kvstore:
      store: etcd
      etcd:
        endpoints: [127.0.0.1:2379]
",
        );
        assert!(!needs_memberlist(&sched_ring_etcd));

        let oe_no_ring = parse_cfg(&["-target=overrides-exporter"], "");
        assert!(!needs_memberlist(&oe_no_ring));

        let oe_ring_consul = parse_cfg(
            &["-target=overrides-exporter"],
            "overrides_exporter:
  ring:
    enabled: true
    kvstore:
      store: consul
",
        );
        assert!(!needs_memberlist(&oe_ring_consul));

        let sg_inmemory = parse_cfg(
            &["-target=store-gateway"],
            "store_gateway:
  sharding_ring:
    kvstore:
      store: inmemory
",
        );
        assert!(!needs_memberlist(&sg_inmemory));

        let comp_inmemory = parse_cfg(
            &["-target=compactor"],
            "compactor:
  sharding_ring:
    kvstore:
      store: inmemory
",
        );
        assert!(!needs_memberlist(&comp_inmemory));

        let fe_etcd = parse_cfg(
            &["-target=query-frontend"],
            "ingester:
  ring:
    kvstore:
      store: etcd
      etcd:
        endpoints: [127.0.0.1:2379]
querier:
  ring:
    kvstore:
      store: etcd
      etcd:
        endpoints: [127.0.0.1:2379]
",
        );
        assert!(!needs_memberlist(&fe_etcd));

        // Direct memberlist or multi with memberlist MUST return true.
        let am_ml = parse_cfg(
            &["-target=alertmanager"],
            "alertmanager:
  sharding_ring:
    kvstore:
      store: memberlist
",
        );
        assert!(needs_memberlist(&am_ml));

        let am_multi_ml = parse_cfg(
            &["-target=alertmanager"],
            "alertmanager:
  sharding_ring:
    kvstore:
      store: multi
      multi:
        primary: consul
        secondary: memberlist
",
        );
        assert!(needs_memberlist(&am_multi_ml));

        let sched_ring_ml = parse_cfg(
            &["-target=query-scheduler"],
            "query_scheduler:
  service_discovery_mode: ring
  ring:
    kvstore:
      store: memberlist
",
        );
        assert!(needs_memberlist(&sched_ring_ml));

        let oe_ring_ml = parse_cfg(
            &["-target=overrides-exporter"],
            "overrides_exporter:
  ring:
    enabled: true
    kvstore:
      store: memberlist
",
        );
        assert!(needs_memberlist(&oe_ring_ml));
    }

    #[tokio::test]
    async fn distributor_and_usage_tracker_grpc_accept_messages_over_4mib() {
        use prost::Message as _;
        use tower::ServiceExt as _;

        struct LargeDist;
        #[async_trait::async_trait]
        impl mimir_distributor::distributorpb::Distributor for LargeDist {
            async fn push(
                &self,
                request: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
            ) -> std::result::Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status>
            {
                assert!(!request.get_ref().timeseries.is_empty());
                Ok(tonic::Response::new(mimir_proto::cortexpb::WriteResponse {}))
            }
        }

        struct LargeUt;
        #[async_trait::async_trait]
        impl mimir_usagetracker::usagetrackerpb::usage_tracker_server::UsageTracker for LargeUt {
            async fn track_series_batch(
                &self,
                request: tonic::Request<mimir_usagetracker::usagetrackerpb::TrackSeriesBatchRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_usagetracker::usagetrackerpb::TrackSeriesBatchResponse>,
                tonic::Status,
            > {
                assert!(!request.get_ref().partitions.is_empty());
                Ok(tonic::Response::new(
                    mimir_usagetracker::usagetrackerpb::TrackSeriesBatchResponse {
                        rejections: Vec::new(),
                    },
                ))
            }
            async fn get_users_close_to_limit(
                &self,
                _: tonic::Request<mimir_usagetracker::usagetrackerpb::GetUsersCloseToLimitRequest>,
            ) -> std::result::Result<
                tonic::Response<mimir_usagetracker::usagetrackerpb::GetUsersCloseToLimitResponse>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(
                    mimir_usagetracker::usagetrackerpb::GetUsersCloseToLimitResponse::default(),
                ))
            }
        }

        fn grpc_frame(payload: &[u8]) -> bytes::Bytes {
            let mut out = Vec::with_capacity(5 + payload.len());
            out.push(0);
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(payload);
            bytes::Bytes::from(out)
        }

        let routes = tonic::service::Routes::new(
            mimir_distributor::distributorpb::DistributorServer::new(LargeDist),
        )
        .add_service(
            mimir_usagetracker::usagetrackerpb::usage_tracker_server::UsageTrackerServer::new(
                LargeUt,
            ),
        )
        .prepare();

        // > 4 MiB WriteRequest (~5 MiB payload).
        let big_write = mimir_proto::cortexpb::WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![mimir_proto::cortexpb::LabelPair {
                    name: bytes::Bytes::from_static(b"__name__"),
                    value: bytes::Bytes::from(vec![b'm'; 5 << 20]),
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        assert!(big_write.len() > (4 << 20));

        // > 4 MiB TrackSeriesBatchRequest (~5 MiB payload).
        let big_ut = mimir_usagetracker::usagetrackerpb::TrackSeriesBatchRequest {
            partitions: vec![mimir_usagetracker::usagetrackerpb::TrackSeriesBatchPartition {
                partition: 0,
                users: vec![mimir_usagetracker::usagetrackerpb::TrackSeriesBatchUser {
                    user_id: "u".repeat(5 << 20),
                    series_hashes: Vec::new(),
                }],
            }],
        }
        .encode_to_vec();
        assert!(big_ut.len() > (4 << 20));

        let send = |svc: crate::grpc::GrpcCompressionEchoService<tonic::service::Routes>,
                    path: &'static str,
                    payload: &[u8]| {
            let body = tonic::body::boxed(http_body_util::Full::new(grpc_frame(payload)));
            let req = http::Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/grpc")
                .body(body)
                .unwrap();
            async move {
                let resp = svc.oneshot(req).await.unwrap();
                let header_status = resp
                    .headers()
                    .get("grpc-status")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                if let Some(code) = header_status {
                    return code;
                }
                let collected = http_body_util::BodyExt::collect(resp.into_body())
                    .await
                    .unwrap();
                collected
                    .trailers()
                    .and_then(|t| t.get("grpc-status"))
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("0")
                    .to_string()
            }
        };

        let large_limit = crate::grpc::GrpcCompressionEchoService::new_with_limits(
            routes.clone(),
            16 << 20,
            16 << 20,
        );
        assert_eq!(
            send(large_limit.clone(), "/distributor.Distributor/Push", &big_write).await,
            "0"
        );
        assert_eq!(
            send(
                large_limit,
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch",
                &big_ut
            )
            .await,
            "0"
        );

        let small_limit = crate::grpc::GrpcCompressionEchoService::new_with_limits(
            routes,
            4 << 20,
            4 << 20,
        );
        assert_eq!(
            send(small_limit.clone(), "/distributor.Distributor/Push", &big_write).await,
            "8"
        );
        assert_eq!(
            send(
                small_limit,
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch",
                &big_ut
            )
            .await,
            "8"
        );
    }
}
