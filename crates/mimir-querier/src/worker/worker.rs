//! Querier worker service and scheduler service-discovery integration.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/worker.go.

use std::collections::HashMap;
use std::sync::Arc;

use mimir_common::logging::Logger;
use mimir_common::services::{
    start_manager_and_await_healthy, stop_manager_and_await_stopped, FailureWatcher,
    ManagedBasicService, Service, ServiceContext, ServiceError, ServiceManager, State,
};
use mimir_proto::grpcclient::Config as GrpcClientConfig;
use mimir_scheduler::schedulerdiscovery::{Instance, Notifications};
use parking_lot::Mutex;
use prometheus::CounterVec;

use super::config::Config;
use super::context::{log_error, log_info, log_warn, WorkerContext};
use super::processor::{
    Connection, Processor, ProcessorManager, ProtobufRequestHandler, RequestHandler,
};
use super::scheduler_processor::SchedulerProcessor;

pub const MIN_CONCURRENCY_PER_QUEUE: usize = 4;

type ServiceFactory = dyn Fn(Arc<WorkerState>) -> Result<Box<dyn Service>, String> + Send + Sync;
pub type ConnectFn = Arc<dyn Fn(&str) -> Result<Connection, String> + Send + Sync>;

pub struct WorkerState {
    pub max_concurrent_requests: usize,
    pub grpc_client_config: GrpcClientConfig,
    pub log: Arc<dyn Logger>,
    pub processor: Arc<dyn Processor>,
    pub managers: Mutex<HashMap<String, Arc<ProcessorManager>>>,
    pub instances: Mutex<HashMap<String, Instance>>,
    pub worker_ctx: WorkerContext,
    pub service_ctx: Mutex<Option<ServiceContext>>,
    pub connect: ConnectFn,
    pub subservices: Mutex<Option<Arc<ServiceManager>>>,
    pub failure_watcher: Arc<FailureWatcher>,
}

pub struct QuerierWorker {
    pub state: Arc<WorkerState>,
    service: Arc<ManagedBasicService>,
}

impl Service for QuerierWorker {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(
        &self,
        parent_ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async()
    }

    fn await_terminated(&self) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(
        &self,
        ctx: ServiceContext,
    ) -> mimir_common::services::BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(
        &self,
        listener: Arc<dyn mimir_common::services::Listener>,
    ) -> mimir_common::services::ListenerHandle {
        self.service.add_listener(listener)
    }
}

pub fn new_querier_worker_with_processor(
    grpc_cfg: GrpcClientConfig,
    max_concurrent_requests: usize,
    log: Arc<dyn Logger>,
    processor: Arc<dyn Processor>,
    new_service_discovery: Option<Arc<ServiceFactory>>,
    extra_services: Vec<Arc<dyn Service>>,
    _invalid_cluster_validation: Option<CounterVec>,
) -> Result<Arc<QuerierWorker>, String> {
    let grpc_client_config = grpc_cfg;
    let connect_cfg = grpc_client_config.clone();
    let state = Arc::new(WorkerState {
        max_concurrent_requests,
        grpc_client_config,
        log,
        processor,
        managers: Mutex::new(HashMap::new()),
        instances: Mutex::new(HashMap::new()),
        worker_ctx: WorkerContext::background(),
        service_ctx: Mutex::new(None),
        connect: Arc::new(move |address| {
            let channel = crate::grpc_client::channel(address, &connect_cfg)?;
            Ok(Connection::new(
                mimir_common::grpc_compression::GrpcCompressionChannel::new(
                    channel,
                    &connect_cfg.grpc_compression,
                    connect_cfg.max_recv_msg_size,
                    connect_cfg.max_send_msg_size,
                ),
            ))
        }),
        subservices: Mutex::new(None),
        failure_watcher: Arc::new(FailureWatcher::new()),
    });
    let mut services = extra_services;
    if let Some(factory) = new_service_discovery {
        services.push(Arc::from(factory(state.clone())?));
    }
    if !services.is_empty() {
        let manager = ServiceManager::new(services).map_err(|e| e.to_string())?;
        *state.subservices.lock() = Some(manager);
    }
    let start_state = state.clone();
    let start = Box::new(move |ctx: ServiceContext| {
        let state = start_state.clone();
        Box::pin(async move {
            *state.service_ctx.lock() = Some(ctx.clone());
            let manager = { state.subservices.lock().clone() };
            if let Some(manager) = manager {
                state.failure_watcher.watch_manager(&manager);
                start_manager_and_await_healthy(ctx.clone(), &manager).await?;
            }
            Ok(())
        }) as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
    });

    let running_state = state.clone();
    let running = Box::new(move |ctx: ServiceContext| {
        let state = running_state.clone();
        Box::pin(async move {
            tokio::select! {
                _ = ctx.canceled() => Ok(()),
                failure = state.failure_watcher.recv() => {
                    let message = failure.map(|f| f.to_string()).unwrap_or_else(|| "querier worker subservice failed".to_string());
                    Err(ServiceError::failure(format!("querier worker subservice failed: {message}")))
                }
            }
        }) as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
    });
    let stopping_state = state.clone();
    let stopping = Box::new(move |_err: Option<ServiceError>| {
        let state = stopping_state.clone();
        Box::pin(async move {
            let managers: Vec<_> = {
                let mut managers = state.managers.lock();
                state.instances.lock().clear();
                managers.drain().map(|(_, manager)| manager).collect()
            };
            state.worker_ctx.cancel_with("querier shutting down");
            for manager in managers {
                manager.stop("querier shutting down").await;
            }
            let subservices = { state.subservices.lock().clone() };
            if let Some(manager) = subservices {
                stop_manager_and_await_stopped(ServiceContext::background(), &manager).await?;
            }
            Ok(())
        }) as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
    });
    let service = ManagedBasicService::new(Some(start), Some(running), Some(stopping));
    Ok(Arc::new(QuerierWorker { state, service }))
}

pub fn new_querier_worker(
    mut cfg: Config,
    http_handler: Arc<dyn RequestHandler>,
    protobuf_handler: Arc<dyn ProtobufRequestHandler>,
    log: Arc<dyn Logger>,
    registry: Option<&prometheus::Registry>,
    memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
) -> Result<Arc<QuerierWorker>, String> {
    if cfg.querier_id.is_empty() {
        cfg.querier_id = hostname()
            .ok_or_else(|| "failed to get hostname for configuring querier ID".to_string())?;
    }
    if !cfg.is_scheduler_configured() {
        return Err("no query-scheduler address".to_string());
    }
    log_info(
        &log,
        &[
            (
                "msg",
                "Starting querier worker connected to query-scheduler",
            ),
            ("scheduler", &cfg.scheduler_address),
        ],
    );
    let processor: Arc<dyn Processor> = Arc::new(SchedulerProcessor::new(
        &cfg,
        http_handler,
        protobuf_handler,
        log.clone(),
        registry,
    ));
    let discovery_cfg = cfg.query_scheduler_discovery.clone();
    let address = cfg.scheduler_address.clone();
    let lookup_period = cfg.dns_lookup_period;
    let discovery_registry = registry.cloned();
    let factory: Arc<ServiceFactory> = Arc::new(move |state: Arc<WorkerState>| {
        let notifications = Arc::new(WorkerNotifications {
            state: Arc::downgrade(&state),
        });
        let service = mimir_scheduler::schedulerdiscovery::new_with_memberlist_and_registry(
            discovery_cfg.clone(),
            memberlist_kv.clone(),
            address.clone(),
            lookup_period,
            "querier".to_string(),
            notifications,
            discovery_registry.as_ref(),
        )?;
        Ok(Box::new(service) as Box<dyn Service>)
    });
    new_querier_worker_with_processor(
        cfg.query_scheduler_grpc_client_config.clone(),
        cfg.max_concurrent_requests,
        log,
        processor,
        Some(factory),
        Vec::new(),
        None,
    )
}

fn hostname() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .and_then(|out| {
                    String::from_utf8(out.stdout)
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
        })
}

struct WorkerNotifications {
    state: std::sync::Weak<WorkerState>,
}

pub fn reset_concurrency(state: &WorkerState, managers: &HashMap<String, Arc<ProcessorManager>>) {
    let desired = get_desired_concurrency(state);
    for (address, manager) in managers {
        let concurrency = desired.get(address).copied().unwrap_or_else(|| {
            log_error(
                &state.log,
                &[
                    (
                        "msg",
                        "a querier worker is connected to an unknown remote endpoint",
                    ),
                    ("addr", address),
                ],
            );
            MIN_CONCURRENCY_PER_QUEUE
        });
        manager.concurrency(concurrency, "resetting worker concurrency");
    }
}

pub fn get_desired_concurrency(state: &WorkerState) -> HashMap<String, usize> {
    let instances = state.instances.lock();
    let num_in_use = instances
        .values()
        .filter(|instance| instance.in_use)
        .count();
    let mut desired = HashMap::with_capacity(instances.len());
    if num_in_use == 0 {
        for address in instances.keys() {
            desired.insert(address.clone(), MIN_CONCURRENCY_PER_QUEUE);
        }
        return desired;
    }
    let max_concurrent = state
        .max_concurrent_requests
        .max(MIN_CONCURRENCY_PER_QUEUE * num_in_use);
    if max_concurrent > state.max_concurrent_requests {
        log_warn(&state.log, &[("msg", "max concurrency does not meet the minimum required per request queue instance, increasing to minimum")]);
    }
    let mut in_use_index = 0;
    for (address, instance) in instances.iter() {
        if !instance.in_use {
            desired.insert(address.clone(), MIN_CONCURRENCY_PER_QUEUE);
            continue;
        }
        let mut concurrency = max_concurrent / num_in_use;
        if in_use_index < max_concurrent % num_in_use {
            log_warn(&state.log, &[("msg", "max concurrency is not evenly divisible across request queue instances, adding an extra connection"), ("addr", address)]);
            concurrency += 1;
        }
        desired.insert(address.clone(), concurrency);
        in_use_index += 1;
    }
    desired
}

pub fn instance_added(state: &Arc<WorkerState>, instance: Instance) {
    if state.worker_ctx.is_canceled() {
        return;
    }
    let mut managers = state.managers.lock();
    if state.worker_ctx.is_canceled() {
        return;
    }
    if managers.contains_key(&instance.address) {
        return;
    }
    log_info(
        &state.log,
        &[
            ("msg", "adding connection"),
            ("addr", &instance.address),
            ("in-use", if instance.in_use { "true" } else { "false" }),
        ],
    );
    let conn = match (state.connect)(&instance.address) {
        Ok(conn) => conn,
        Err(err) => {
            log_error(
                &state.log,
                &[
                    ("msg", "error connecting"),
                    ("addr", &instance.address),
                    ("err", &err),
                ],
            );
            return;
        }
    };
    managers.insert(
        instance.address.clone(),
        ProcessorManager::new(
            state.worker_ctx.child(),
            state.processor.clone(),
            conn,
            instance.address.clone(),
        ),
    );
    state
        .instances
        .lock()
        .insert(instance.address.clone(), instance);
    reset_concurrency(state, &managers);
}

pub fn instance_removed(state: &Arc<WorkerState>, instance: Instance) {
    log_info(
        &state.log,
        &[
            ("msg", "removing connection"),
            ("addr", &instance.address),
            ("in-use", if instance.in_use { "true" } else { "false" }),
        ],
    );
    let manager = {
        let mut managers = state.managers.lock();
        let manager = managers.remove(&instance.address);
        state.instances.lock().remove(&instance.address);
        reset_concurrency(state, &managers);
        manager
    };
    if let Some(manager) = manager {
        tokio::spawn(async move {
            manager.stop("instance removed").await;
        });
    }
}

pub fn instance_changed(state: &Arc<WorkerState>, instance: Instance) {
    if state.worker_ctx.is_canceled() {
        return;
    }
    let managers = state.managers.lock();
    if !managers.contains_key(&instance.address) {
        log_error(
            &state.log,
            &[
                (
                    "msg",
                    "received a notification about an unknown backend instance",
                ),
                ("addr", &instance.address),
                ("in-use", if instance.in_use { "true" } else { "false" }),
            ],
        );
        return;
    }
    log_info(
        &state.log,
        &[
            ("msg", "updating connection"),
            ("addr", &instance.address),
            ("in-use", if instance.in_use { "true" } else { "false" }),
        ],
    );
    state
        .instances
        .lock()
        .insert(instance.address.clone(), instance);
    reset_concurrency(state, &managers);
}

impl Notifications for WorkerNotifications {
    fn instance_added(&self, instance: Instance) {
        if let Some(state) = self.state.upgrade() {
            instance_added(&state, instance);
        }
    }
    fn instance_removed(&self, instance: Instance) {
        if let Some(state) = self.state.upgrade() {
            instance_removed(&state, instance);
        }
    }
    fn instance_changed(&self, instance: Instance) {
        if let Some(state) = self.state.upgrade() {
            instance_changed(&state, instance);
        }
    }
}
