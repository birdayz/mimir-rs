//! Block-builder scheduler service.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/scheduler.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Utc};

use mimir_common::logging::Logger;
use mimir_common::services::{
    basic_service, BoxFuture, Listener, ListenerHandle, Service, ServiceContext, ServiceError,
    State,
};
use mimir_storage::ingest::{KafkaClient, KafkaReaderClient};
use parking_lot::Mutex;
use prometheus::Registry;
use tracing::{debug, error, info, warn};

use crate::config::BlockBuilderSchedulerConfig;
use crate::scheduler::jobs::{
    is_already_exists, is_bad_epoch, is_creation_disallowed, is_no_job_available, is_not_assigned,
    is_not_found, job_id_for_spec, JobCreationPolicy, JobError, JobQueue, JobSnapshot,
    LimitPerPartitionJobCreationPolicy, NoOpJobCreationPolicy,
};
use crate::scheduler::metrics::{new_scheduler_metrics, SchedulerMetrics};
use crate::scheduler::observation_ordering::{order_observations_for_import, Observation};
use crate::scheduler::offset_scanner::{
    new_offset_scanner, OffsetFinder, OffsetScanner, OffsetStore, PartitionOffsets,
};
use crate::scheduler::partition_state::{PartitionState, SpecBeyond, OFFSET_EMPTY};
use crate::schedulerpb::{
    AssignJobRequest, AssignJobResponse, BlockBuilderSchedulerServer, JobKey, JobSpec,
    UpdateJobRequest, UpdateJobResponse,
};

pub const ERR_PARTITION_NOT_INITIALIZED: &str = "partition not initialized";
pub const ERR_OBSERVATION_TRANSITIONING: &str = "observation mode transition in progress";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservationState {
    Observing,
    Transitioning,
    Complete,
}

/// Restores the queue and partition states and resets the observation state if the transition is
/// abandoned by an error or a dropped future.
struct TransitionGuard<'a> {
    scheduler: &'a BlockBuilderScheduler,
    saved_states: HashMap<i32, PartitionState>,
    saved_jobs: Option<Arc<JobQueue<JobSpec>>>,
    armed: bool,
}

impl Drop for TransitionGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut states = self.scheduler.partition_states.lock();
            *states = std::mem::take(&mut self.saved_states);
            *self.scheduler.jobs.lock() = self.saved_jobs.take();
            *self.scheduler.observation_state.lock() = ObservationState::Observing;
            drop(states);
            self.scheduler.observation_notify.notify_waiters();
        }
    }
}

/// Alias matching the contract name; the scheduler config is the scheduler's Config.
pub type Config = BlockBuilderSchedulerConfig;

#[derive(Clone)]
pub struct SchedulerAdminClient {
    pub client: Arc<KafkaClient>,
}

pub struct BlockBuilderScheduler {
    /// Mutable in tests, like the upstream scheduler's cfg field.
    pub cfg: std::sync::RwLock<BlockBuilderSchedulerConfig>,
    pub metrics: SchedulerMetrics,
    pub admin_clients: Mutex<Vec<Arc<KafkaClient>>>,
    pub jobs: Mutex<Option<Arc<JobQueue<JobSpec>>>>,
    pub observations: Mutex<HashMap<String, Observation>>,
    pub observation_state: Mutex<ObservationState>,
    pub observation_notify: tokio::sync::Notify,
    pub partition_states: Mutex<HashMap<i32, PartitionState>>,
    pub service: Arc<dyn Service>,
    pub on_schedule_updated: Mutex<Box<dyn Fn() + Send + Sync>>,
}

impl BlockBuilderScheduler {
    fn read_cfg(&self) -> std::sync::RwLockReadGuard<'_, BlockBuilderSchedulerConfig> {
        self.cfg
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn new(
        cfg: BlockBuilderSchedulerConfig,
        logger: Arc<dyn Logger>,
        reg: Option<&Registry>,
    ) -> Result<Arc<Self>, String> {
        let _ = logger;
        let metrics = new_scheduler_metrics(reg, cfg.compartments.enabled, cfg.num_clusters());
        let scheduler = Arc::new_cyclic(|weak: &std::sync::Weak<BlockBuilderScheduler>| {
            let weak = weak.clone();
            let start = {
                let weak = weak.clone();
                move |_ctx: mimir_common::services::ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler dropped"))?;
                        this.starting().await.map_err(ServiceError::failure)
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let run = {
                let weak = weak.clone();
                move |ctx: mimir_common::services::ServiceContext| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        let this = weak
                            .upgrade()
                            .ok_or_else(|| ServiceError::failure("scheduler dropped"))?;
                        this.running(ctx).await
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let stop = {
                let weak = weak.clone();
                move |_failure: Option<ServiceError>| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(this) = weak.upgrade() {
                            this.stopping().await;
                        }
                        Ok(())
                    })
                        as mimir_common::services::BoxFuture<'static, Result<(), ServiceError>>
                }
            };
            let service: Arc<dyn Service> = basic_service(
                Some(Box::new(start)),
                Some(Box::new(run)),
                Some(Box::new(stop)),
            )
            .with_name("block-builder-scheduler");
            BlockBuilderScheduler {
                cfg: std::sync::RwLock::new(cfg),
                metrics,
                admin_clients: Mutex::new(Vec::new()),
                jobs: Mutex::new(None),
                observations: Mutex::new(HashMap::new()),
                observation_state: Mutex::new(ObservationState::Observing),
                observation_notify: tokio::sync::Notify::new(),
                partition_states: Mutex::new(HashMap::new()),
                service,
                on_schedule_updated: Mutex::new(Box::new(|| {})),
            }
        });
        Ok(scheduler)
    }

    pub fn service(&self) -> Arc<dyn Service> {
        self.service.clone()
    }

    async fn starting(&self) -> Result<(), String> {
        // Tests may inject admin clients directly (matching Go tests that replace
        // sched.adminClients); do not clobber them.
        if !self.admin_clients.lock().is_empty() {
            return Ok(());
        }
        let mut clients = Vec::new();
        if !self.read_cfg().compartments.enabled {
            let client = KafkaReaderClient::new(&self.read_cfg().kafka, None)
                .map_err(|e| format!("creating kafka reader: {e}"))?;
            clients.push(reader_into_kafka_client(client)?);
        } else {
            for cluster_id in 0..self.read_cfg().num_clusters() {
                let kcfg = mimir_storage::ingest::write_compartment_config(
                    &self.read_cfg().kafka,
                    cluster_id,
                );
                let client = KafkaReaderClient::new(&kcfg, None).map_err(|e| {
                    format!("creating kafka reader for write compartment {cluster_id}: {e}")
                })?;
                clients.push(reader_into_kafka_client(client)?);
            }
        }
        *self.admin_clients.lock() = clients;
        Ok(())
    }

    async fn stopping(&self) {
        if let Err(err) = self.flush_offsets_to_kafka().await {
            error!(%err, "failed to flush offsets at shutdown");
        }
        let clients = self.admin_clients.lock().clone();
        for ac in clients {
            ac.close().await;
        }
    }

    async fn running(
        &self,
        ctx: mimir_common::services::ServiceContext,
    ) -> Result<(), ServiceError> {
        info!("entering observation mode");
        let (observe_time, scheduling_interval, enqueue_interval) = {
            let cfg = self.read_cfg();
            (
                cfg.startup_observe_time,
                cfg.scheduling_interval,
                cfg.enqueue_interval,
            )
        };
        let observe_complete = tokio::time::sleep(duration_from_go(observe_time));
        tokio::pin!(observe_complete);

        let load = self.load_initial_committed_offsets(&ctx);
        tokio::pin!(load);
        tokio::select! {
            res = &mut load => {
                if let Err(err) = res {
                    if ctx.is_canceled() {
                        return Ok(());
                    }
                    return Err(ServiceError::failure(err));
                }
            }
            _ = ctx.canceled() => return Ok(()),
        }

        tokio::select! {
            _ = &mut observe_complete => {}
            _ = ctx.canceled() => return Ok(()),
        }

        let complete = self.complete_observation_mode(&ctx);
        tokio::pin!(complete);
        tokio::select! {
            res = &mut complete => {
                if let Err(err) = res {
                    if ctx.is_canceled() {
                        return Ok(());
                    }
                    return Err(ServiceError::failure(err));
                }
            }
            _ = ctx.canceled() => return Ok(()),
        }
        let this = self;
        let _ = this;
        info!("entering normal operation");

        self.metrics
            .outstanding_jobs
            .set(self.jobs.lock().as_ref().map(|j| j.count()).unwrap_or(0) as f64);
        self.metrics
            .assigned_jobs
            .set(self.jobs.lock().as_ref().map(|j| j.assigned()).unwrap_or(0) as f64);

        let mut update_tick = tokio::time::interval(duration_from_go(scheduling_interval));
        update_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        update_tick.tick().await;
        let mut enqueue_tick = tokio::time::interval(duration_from_go(enqueue_interval));
        enqueue_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        enqueue_tick.tick().await;
        loop {
            tokio::select! {
                _ = enqueue_tick.tick() => {
                    self.enqueue_pending_jobs();
                }
                _ = update_tick.tick() => {
                    if let Some(jobs) = self.jobs.lock().as_ref() {
                        jobs.clear_expired_leases();
                    }
                    if let Err(err) = self.flush_offsets_to_kafka().await {
                        error!(%err, "failed to flush offsets to Kafka");
                    }
                    let updated = tokio::select! {
                        res = self.update_schedule(&ctx) => res,
                        _ = ctx.canceled() => return Ok(()),
                    };
                    if let Err(err) = updated {
                        if err.contains(ERR_PARTITION_NOT_INITIALIZED) {
                            warn!(%err, "uninitialized partition found: will restart to reconcile scheduler internal states");
                            return Err(ServiceError::failure(err));
                        }
                        return Err(ServiceError::failure(err));
                    }
                    (self.on_schedule_updated.lock())();
                }
                _ = ctx.canceled() => return Ok(()),
            }
        }
    }

    pub fn admin_clients_snapshot(&self) -> Vec<Arc<KafkaClient>> {
        self.admin_clients.lock().clone()
    }

    pub fn admin_client(&self, cluster_id: usize) -> Option<Arc<KafkaClient>> {
        self.admin_clients.lock().get(cluster_id).cloned()
    }

    pub async fn load_initial_committed_offsets(
        &self,
        ctx: &mimir_common::services::ServiceContext,
    ) -> Result<(), String> {
        let (consumer_group, topic) = {
            let cfg = self.read_cfg();
            (cfg.consumer_group.clone(), cfg.kafka.topic.clone())
        };
        let admin_clients = self.admin_clients.lock().clone();
        for (cluster_id, client) in admin_clients.iter().enumerate() {
            let logger = self.compartment_logger(cluster_id);
            let committed = match fetch_committed_offsets(client, &consumer_group, &topic).await {
                Ok(c) => c,
                Err(err) => {
                    if ctx.is_canceled() {
                        return Err(err);
                    }
                    error!(compartment = %logger, %err, "failed to load initial committed offsets");
                    self.metrics.fetch_offsets_failed.inc();
                    return Err(self
                        .compartment_error(cluster_id, format!("fetch committed offsets: {err}")));
                }
            };
            info!(compartment = %logger, offsets = %offsets_str(&committed), "loaded initial committed offsets");
            let mut states = self.partition_states.lock();
            for (partition, at) in &committed {
                let ps = self.get_partition_state_locked(
                    &mut states,
                    &self.read_cfg().kafka.topic,
                    *partition,
                );
                ps.init_commit(cluster_id, *at);
                self.metrics.per_cluster_metrics[cluster_id]
                    .committed_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*at as f64);
            }
        }
        Ok(())
    }

    pub async fn complete_observation_mode(
        &self,
        ctx: &mimir_common::services::ServiceContext,
    ) -> Result<(), String> {
        let mut guard = {
            // partition_states is held so no update_job is mid-write into observations when
            // the state flips; later update_job calls see Transitioning and never write.
            let states = self.partition_states.lock();
            let mut state = self.observation_state.lock();
            match *state {
                ObservationState::Complete => return Ok(()),
                ObservationState::Transitioning => {
                    return Err(ERR_OBSERVATION_TRANSITIONING.into());
                }
                ObservationState::Observing => *state = ObservationState::Transitioning,
            }
            TransitionGuard {
                scheduler: self,
                saved_states: states.clone(),
                saved_jobs: self.jobs.lock().clone(),
                armed: true,
            }
        };
        let policy: Arc<dyn JobCreationPolicy<JobSpec>> =
            if self.read_cfg().max_jobs_per_partition > 0 {
                Arc::new(LimitPerPartitionJobCreationPolicy {
                    partition_limit: self.read_cfg().max_jobs_per_partition as usize,
                })
            } else {
                Arc::new(NoOpJobCreationPolicy)
            };
        let jobs = Arc::new(JobQueue::new(
            duration_from_go(self.read_cfg().job_lease_expiry),
            policy,
            self.read_cfg().job_failures_allowed,
            self.metrics.clone(),
        ));
        *self.jobs.lock() = Some(jobs);
        self.finalize_observations();

        let fallback_time = Utc::now()
            - chrono::Duration::from_std(duration_from_go(self.read_cfg().lookback_on_no_commit))
                .unwrap_or_else(|_| chrono::Duration::zero());
        let offsets_by_partition = self
            .init_consumption_offsets(ctx, fallback_time)
            .await
            .map_err(|err| format!("init consumption offsets: {err}"))?;
        let admin_clients = self.admin_clients.lock().clone();
        let stores: Vec<Arc<dyn OffsetStore>> = admin_clients
            .iter()
            .map(|c| Arc::new(OffsetFinder::new(c.clone())) as Arc<dyn OffsetStore>)
            .collect();
        let scanner = new_offset_scanner(
            stores,
            self.read_cfg().kafka.topic.clone(),
            chrono::DateTime::<chrono::Utc>::from(SystemTime::now()),
            duration_from_go(self.read_cfg().job_size),
            duration_from_go(self.read_cfg().max_scan_age),
            self.metrics.probe_record_time_delta.clone(),
        );
        self.populate_initial_jobs(ctx, &offsets_by_partition, &scanner)
            .await;
        {
            let _states = self.partition_states.lock();
            *self.observations.lock() = HashMap::new();
            *self.observation_state.lock() = ObservationState::Complete;
        }
        guard.armed = false;
        self.observation_notify.notify_waiters();
        Ok(())
    }

    /// Worker that moves pending jobs into the active queue on the configured interval.
    pub async fn enqueue_pending_jobs_worker(&self, ctx: &ServiceContext) {
        let mut ticker = tokio::time::interval(duration_from_go(self.read_cfg().enqueue_interval));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => self.enqueue_pending_jobs(),
                _ = ctx.canceled() => return,
            }
        }
    }

    pub async fn update_schedule(
        &self,
        ctx: &mimir_common::services::ServiceContext,
    ) -> Result<(), String> {
        let start = std::time::Instant::now();
        let now = DateTime::<Utc>::from(SystemTime::now());
        let (topic, job_size) = {
            let cfg = self.read_cfg();
            (cfg.kafka.topic.clone(), cfg.job_size)
        };
        let mut touched = std::collections::HashSet::new();
        let mut failed_clusters = Vec::new();
        let admin_clients = self.admin_clients.lock().clone();
        for (cluster_id, ac) in admin_clients.iter().enumerate() {
            match list_end_offsets(ac, &topic).await {
                Ok(end_offsets) => {
                    if let Err(err) =
                        self.record_end_offsets(cluster_id, &end_offsets, &mut touched)
                    {
                        self.metrics
                            .update_schedule_duration
                            .observe(start.elapsed().as_secs_f64());
                        return Err(self.compartment_error(cluster_id, err));
                    }
                }
                Err(err) => {
                    if ctx.is_canceled() {
                        self.metrics
                            .update_schedule_duration
                            .observe(start.elapsed().as_secs_f64());
                        return Ok(());
                    }
                    warn!(compartment = %self.compartment_logger(cluster_id), %err, "failed to list end offsets");
                    self.metrics.per_cluster_metrics[cluster_id]
                        .end_offset_probe_failed
                        .inc();
                    failed_clusters.push(cluster_id);
                    continue;
                }
            }
        }
        if !failed_clusters.is_empty() && failed_clusters.len() < admin_clients.len() {
            warn!(failed_write_compartments = ?failed_clusters, "advancing schedule despite failed end offset probes");
        }

        let mut states = self.partition_states.lock();
        for partition in touched {
            let ps = self.get_partition_state_locked(&mut states, &topic, partition);
            match ps.update_time(now, duration_from_go(job_size)) {
                Ok(Some(job)) => ps.add_pending_job(job),
                Ok(None) => {}
                Err(err) => warn!(%err, "failed to update partition time"),
            }
        }
        drop(states);
        if let Some(jobs) = self.jobs.lock().as_ref() {
            self.metrics.outstanding_jobs.set(jobs.count() as f64);
            self.metrics.assigned_jobs.set(jobs.assigned() as f64);
        }
        self.metrics
            .update_schedule_duration
            .observe(start.elapsed().as_secs_f64());
        Ok(())
    }

    pub fn record_end_offsets(
        &self,
        cluster_id: usize,
        end_offsets: &HashMap<i32, i64>,
        touched: &mut std::collections::HashSet<i32>,
    ) -> Result<(), String> {
        for (partition, offset) in end_offsets {
            if *offset != 0 {
                self.metrics.per_cluster_metrics[cluster_id]
                    .end_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*offset as f64);
            }
            let mut states = self.partition_states.lock();
            let ps = self.get_partition_state_locked(
                &mut states,
                &self.read_cfg().kafka.topic,
                *partition,
            );
            if ps.start_offset_empty(cluster_id) && *offset != 0 {
                return Err(format!(
                    "partition {partition} never observed start offset but has end offset {offset}: {ERR_PARTITION_NOT_INITIALIZED}"
                ));
            }
            ps.update_end_offset(cluster_id, *offset);
            touched.insert(*partition);
        }
        Ok(())
    }

    pub fn enqueue_pending_jobs(&self) {
        let mut states = self.partition_states.lock();
        let mut pending_counts = HashMap::new();
        let jobs_guard = self.jobs.lock();
        let Some(jobs) = jobs_guard.as_ref() else {
            return;
        };
        for (partition, ps) in states.iter_mut() {
            pending_counts.insert(*partition, ps.pending_jobs.len());
            loop {
                if ps.pending_jobs.is_empty() {
                    break;
                }
                let spec = ps.pending_jobs[0].clone();
                match ps.committed_beyond_spec(&spec) {
                    SpecBeyond::All => {
                        info!(
                            partition,
                            job = %spec.ranges_string(),
                            offsets = %ps.offsets_summary(true, false),
                            "ignoring pending job as it's behind the committed offset (expected at startup)"
                        );
                        ps.pending_jobs.remove(0);
                        continue;
                    }
                    SpecBeyond::Some => {
                        panic!(
                            "pending job for partition {partition} is partially behind the committed offset: job={} offsets={}",
                            spec.ranges_string(),
                            ps.offsets_summary(true, false)
                        );
                    }
                    SpecBeyond::None => {}
                }

                let job_id = job_id_for_spec(self.read_cfg().compartments.enabled, &spec);
                if let Err(err) = jobs.add(&job_id, spec.clone()) {
                    if !is_creation_disallowed(&err) && !is_already_exists(&err) {
                        warn!(partition, job_id = %job_id, %err, "failed to enqueue job");
                    }
                    break;
                }
                ps.pending_jobs.remove(0);
                ps.add_planned_job(&job_id, spec);
            }
        }
        drop(jobs_guard);
        drop(states);
        for (partition, count) in pending_counts {
            self.metrics
                .pending_jobs
                .with_label_values(&[&partition.to_string()])
                .set(count as f64);
        }
    }

    pub async fn populate_initial_jobs(
        &self,
        ctx: &mimir_common::services::ServiceContext,
        offsets_by_partition: &HashMap<i32, Vec<Option<PartitionOffsets>>>,
        scanner: &OffsetScanner,
    ) {
        let (topic, job_size) = {
            let cfg = self.read_cfg();
            (cfg.kafka.topic.clone(), cfg.job_size)
        };
        for (partition, cluster_offsets) in offsets_by_partition {
            match scanner
                .probe_initial_partition_offsets(ctx, cluster_offsets)
                .await
            {
                Ok(per_cluster) => {
                    let mut states = self.partition_states.lock();
                    let ps = self.get_partition_state_locked(&mut states, &topic, *partition);
                    let per_cluster_times: Vec<Vec<crate::scheduler::partition_state::OffsetTime>> =
                        per_cluster
                            .iter()
                            .map(|cluster| {
                                cluster
                                    .iter()
                                    .map(|ot| crate::scheduler::partition_state::OffsetTime {
                                        offset: ot.offset,
                                        time: ot.time,
                                    })
                                    .collect()
                            })
                            .collect();
                    ps.replay_offsets_at_startup(&per_cluster_times, duration_from_go(job_size));
                }
                Err(err) => {
                    warn!(partition, %err, "failed to probe initial offsets");
                }
            }
            if ctx.is_canceled() {
                return;
            }
        }
    }

    pub fn get_partition_state_locked<'a>(
        &'a self,
        states: &'a mut HashMap<i32, PartitionState>,
        topic: &str,
        partition: i32,
    ) -> &'a mut PartitionState {
        states.entry(partition).or_insert_with(|| {
            PartitionState::new(
                topic,
                partition,
                self.read_cfg().num_clusters(),
                self.read_cfg().compartments.enabled,
                Arc::new(self.metrics.clone()),
            )
        })
    }

    pub async fn init_consumption_offsets(
        &self,
        ctx: &mimir_common::services::ServiceContext,
        fallback_time: DateTime<Utc>,
    ) -> Result<HashMap<i32, Vec<Option<PartitionOffsets>>>, String> {
        let mut offsets_by_partition: HashMap<i32, Vec<Option<PartitionOffsets>>> = HashMap::new();
        let topic = self.read_cfg().kafka.topic.clone();
        let admin_clients = self.admin_clients.lock().clone();
        for (cluster_id, client) in admin_clients.iter().enumerate() {
            let consume_offs = self
                .init_single_cluster_consumption_offsets(
                    ctx,
                    cluster_id,
                    client,
                    &topic,
                    fallback_time,
                )
                .await
                .map_err(|err| self.compartment_error(cluster_id, err))?;
            for po in consume_offs {
                let by_cluster = offsets_by_partition
                    .entry(po.partition)
                    .or_insert_with(|| vec![None; admin_clients.len()]);
                if by_cluster[cluster_id].is_some() {
                    panic!(
                        "invariant violation: consumption offsets for partition {} already set for cluster {cluster_id}",
                        po.partition
                    );
                }
                by_cluster[cluster_id] = Some(po);
            }
        }
        Ok(offsets_by_partition)
    }

    pub async fn init_single_cluster_consumption_offsets(
        &self,
        ctx: &mimir_common::services::ServiceContext,
        cluster_id: usize,
        client: &Arc<KafkaClient>,
        topic: &str,
        fallback_time: DateTime<Utc>,
    ) -> Result<Vec<PartitionOffsets>, String> {
        let start_offsets = list_start_offsets(client, topic)
            .await
            .map_err(|e| format!("list start offsets: {e}"))?;
        let end_offsets = list_end_offsets(client, topic)
            .await
            .map_err(|e| format!("list end offsets: {e}"))?;
        let fallback_offsets = list_offsets_after_millis(client, topic, fallback_time)
            .await
            .map_err(|e| format!("list fallback offsets: {e}"))?;

        let mut offs = Vec::new();
        for (partition, start_offset) in &start_offsets {
            let mut states = self.partition_states.lock();
            let ps = self.get_partition_state_locked(&mut states, topic, *partition);
            let resume_offset = if !ps.planned_empty(cluster_id) {
                let planned = ps.planned_offset(cluster_id);
                self.metrics.per_cluster_metrics[cluster_id]
                    .planned_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(planned as f64);
                planned
            } else {
                let Some(fallback) = fallback_offsets.get(partition) else {
                    return Err(format!(
                        "partition {partition} not found in fallback offsets for topic {topic}"
                    ));
                };
                debug!(
                    compartment = %self.compartment_logger(cluster_id),
                    partition,
                    start_offset = *start_offset,
                    fallback_offset = fallback,
                    "no planned offset; falling back to max of startOffset and fallbackOffset"
                );
                (*start_offset).max(*fallback)
            };
            let Some(end) = end_offsets.get(partition) else {
                return Err(format!(
                    "partition {partition} not found in end offsets for topic {topic}"
                ));
            };
            debug!(
                compartment = %self.compartment_logger(cluster_id),
                partition,
                start = *start_offset,
                end = *end,
                consume_offset = resume_offset,
                "initSingleClusterConsumptionOffsets"
            );
            if *end != 0 {
                self.metrics.per_cluster_metrics[cluster_id]
                    .start_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*start_offset as f64);
                self.metrics.per_cluster_metrics[cluster_id]
                    .end_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*end as f64);
            }
            offs.push(PartitionOffsets {
                partition: *partition,
                start: *start_offset,
                resume: resume_offset,
                end: *end,
            });
        }
        let _ = ctx;
        Ok(offs)
    }

    pub fn snapshot_offsets(&self, cluster_id: usize) -> (HashMap<i32, i64>, HashMap<i32, i64>) {
        let mut committed = HashMap::new();
        let mut planned = HashMap::new();
        let states = self.partition_states.lock();
        for ps in states.values() {
            if !ps.committed_empty(cluster_id) {
                committed.insert(ps.partition, ps.committed_offset(cluster_id));
            }
            if !ps.planned_empty(cluster_id) {
                planned.insert(ps.partition, ps.planned_offset(cluster_id));
            }
        }
        (committed, planned)
    }

    pub async fn flush_offsets_to_kafka(&self) -> Result<(), String> {
        let mut errs = Vec::new();
        let (consumer_group, topic) = {
            let cfg = self.read_cfg();
            (cfg.consumer_group.clone(), cfg.kafka.topic.clone())
        };
        let admin_clients = self.admin_clients.lock().clone();
        for (cluster_id, client) in admin_clients.iter().enumerate() {
            let (committed, planned) = self.snapshot_offsets(cluster_id);
            for (partition, at) in &committed {
                self.metrics.per_cluster_metrics[cluster_id]
                    .committed_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*at as f64);
            }
            for (partition, at) in &planned {
                self.metrics.per_cluster_metrics[cluster_id]
                    .planned_offset
                    .with_label_values(&[&partition.to_string()])
                    .set(*at as f64);
            }

            let mut commit_err = None;
            for (partition, at) in &committed {
                if let Err(err) = client
                    .commit_offset(&consumer_group, &topic, *partition, *at)
                    .await
                {
                    commit_err = Some(err);
                    break;
                }
            }
            if let Some(err) = commit_err {
                errs.push(self.compartment_error(cluster_id, format!("commit offsets: {err}")));
                self.metrics.per_cluster_metrics[cluster_id]
                    .flush_failed
                    .inc();
                continue;
            }
            debug!(compartment = %self.compartment_logger(cluster_id), offsets = %offsets_str_map(&committed), "flushed offsets to Kafka");
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs.join("; "))
        }
    }

    pub fn assign_job(&self, worker_id: &str) -> Result<(JobKey, JobSpec), JobError> {
        let states = self.partition_states.lock();
        let mut states = states;
        if *self.observation_state.lock() != ObservationState::Complete {
            return Err(JobError::Message("observation period not complete".into()));
        }
        let jobs_guard = self.jobs.lock();
        let Some(jobs) = jobs_guard.as_ref() else {
            return Err(JobError::NoJobAvailable);
        };
        loop {
            let (k, spec) = jobs.assign(worker_id)?;
            let ps = self.get_partition_state_locked(&mut states, &spec.topic, spec.partition);
            match ps.committed_beyond_spec(&spec) {
                SpecBeyond::All => {
                    info!(
                        job_id = %k.id,
                        epoch = k.epoch,
                        partition = spec.partition,
                        job = %spec.ranges_string(),
                        offsets = %ps.offsets_summary(true, false),
                        "removing job as it's behind the committed offset (expected at startup)"
                    );
                    jobs.remove_job(&k);
                    continue;
                }
                SpecBeyond::Some => {
                    panic!(
                        "assigned job for partition {} is partially behind the committed offset: job={} offsets={}",
                        spec.partition,
                        spec.ranges_string(),
                        ps.offsets_summary(true, false)
                    );
                }
                SpecBeyond::None => {}
            }
            return Ok((k, spec));
        }
    }

    pub fn update_job(
        &self,
        key: JobKey,
        worker_id: &str,
        complete: bool,
        spec: JobSpec,
    ) -> Result<(), String> {
        let logger_job = spec.ranges_string();
        let mut states = self.partition_states.lock();
        let state = *self.observation_state.lock();
        if state == ObservationState::Transitioning {
            return Err(ERR_OBSERVATION_TRANSITIONING.into());
        }
        if state == ObservationState::Observing {
            let mut observations = self.observations.lock();
            self.update_observation_locked(
                &mut observations,
                key.clone(),
                worker_id,
                complete,
                spec,
            )?;
            info!(
                job_id = %key.id,
                epoch = key.epoch,
                worker = worker_id,
                job = %logger_job,
                "recovered job"
            );
            return Ok(());
        }

        let ps = self.get_partition_state_locked(&mut states, &spec.topic, spec.partition);
        let jobs_guard = self.jobs.lock();
        let Some(jobs) = jobs_guard.as_ref() else {
            return Err("job queue not initialized".into());
        };
        if complete {
            match jobs.complete_job(&key, worker_id) {
                Err(JobError::NotFound) => return Ok(()),
                Err(err) => return Err(format!("complete job: {err}")),
                Ok(()) => {}
            }
            ps.complete_job(&key.id)
                .map_err(|e| format!("complete scheduler job: {e}"))?;
            info!(job_id = %key.id, epoch = key.epoch, worker = worker_id, job = %logger_job, "completed job");
        } else {
            match ps.committed_beyond_spec(&spec) {
                SpecBeyond::All => {
                    debug!(job_id = %key.id, epoch = key.epoch, worker = worker_id, job = %logger_job, "ignored historical job");
                    return Ok(());
                }
                SpecBeyond::Some => {
                    panic!(
                        "in-progress job update for partition {} is partially behind the committed offset: job={} offsets={}",
                        spec.partition,
                        spec.ranges_string(),
                        ps.offsets_summary(true, false)
                    );
                }
                SpecBeyond::None => {}
            }
            jobs.renew_lease(&key, worker_id)
                .map_err(|e| format!("renew lease: {e}"))?;
            info!(job_id = %key.id, epoch = key.epoch, worker = worker_id, job = %logger_job, "renewed lease");
        }
        Ok(())
    }

    /// Like [`Self::update_job`], but waits out an in-progress observation transition, like
    /// upstream's update blocking on the scheduler mutex.
    pub async fn update_job_wait(
        &self,
        key: JobKey,
        worker_id: &str,
        complete: bool,
        spec: JobSpec,
    ) -> Result<(), String> {
        loop {
            let notified = self.observation_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.update_job(key.clone(), worker_id, complete, spec.clone()) {
                Err(err) if err == ERR_OBSERVATION_TRANSITIONING => notified.await,
                other => return other,
            }
        }
    }

    fn update_observation_locked(
        &self,
        observations: &mut HashMap<String, Observation>,
        key: JobKey,
        worker_id: &str,
        complete: bool,
        spec: JobSpec,
    ) -> Result<(), String> {
        if let Some(rj) = observations.get_mut(&key.id) {
            if key.epoch < rj.key.epoch {
                warn!(
                    job_id = %key.id,
                    epoch = key.epoch,
                    existing_epoch = rj.key.epoch,
                    existing_worker = %rj.worker_id,
                    "bad epoch"
                );
                return Err("bad epoch".into());
            }
            rj.key = key;
            rj.spec = spec;
            rj.worker_id = worker_id.to_string();
            rj.complete = complete;
        } else {
            observations.insert(
                key.id.clone(),
                Observation {
                    key,
                    spec,
                    worker_id: worker_id.to_string(),
                    complete,
                },
            );
        }
        Ok(())
    }

    pub fn finalize_observations(&self) {
        let observations: Vec<Observation> = self
            .observations
            .lock()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut partition_observations: HashMap<i32, Vec<Observation>> = HashMap::new();
        for obs in &observations {
            partition_observations
                .entry(obs.spec.partition)
                .or_default()
                .push(obs.clone());
        }
        let mut max_epoch = 0i64;
        let mut skipped_jobs = 0i64;
        let mut states = self.partition_states.lock();

        for (partition, obs_list) in &partition_observations {
            let ps = self.get_partition_state_locked(
                &mut states,
                &self.read_cfg().kafka.topic,
                *partition,
            );
            let mut contiguous = true;
            if obs_list.is_empty() {
                continue;
            }
            for obs in obs_list {
                max_epoch = max_epoch.max(obs.key.epoch);
            }
            let ordered = match order_observations_for_import(obs_list, ps.offsets.len()) {
                Ok(ordered) => ordered,
                Err(err) => {
                    error!(
                        partition,
                        observations = obs_list.len(),
                        %err,
                        "startup: skipping partition recovery"
                    );
                    skipped_jobs += obs_list.len() as i64;
                    continue;
                }
            };
            for obs_index in ordered {
                let obs = &obs_list[obs_index];
                if !contiguous {
                    warn!(
                        partition,
                        job_id = %obs.key.id,
                        epoch = obs.key.epoch,
                        job = %obs.spec.ranges_string(),
                        "startup: skipping job import due to offset gap"
                    );
                    skipped_jobs += 1;
                    continue;
                }
                match ps.planned_beyond_spec(&obs.spec) {
                    SpecBeyond::All => {
                        warn!(
                            partition,
                            job_id = %obs.key.id,
                            epoch = obs.key.epoch,
                            job = %obs.spec.ranges_string(),
                            "startup: skipping job before commit"
                        );
                        continue;
                    }
                    SpecBeyond::Some => {
                        contiguous = false;
                        warn!(
                            partition,
                            job_id = %obs.key.id,
                            epoch = obs.key.epoch,
                            job = %obs.spec.ranges_string(),
                            offsets = %ps.offsets_summary(false, true),
                            "startup: skipping job partially behind planned offsets, truncating recovery"
                        );
                        skipped_jobs += 1;
                        continue;
                    }
                    SpecBeyond::None => {}
                }
                if !ps.planned_valid_next_spec(&obs.spec) {
                    contiguous = false;
                    warn!(
                        partition,
                        job_id = %obs.key.id,
                        job = %obs.spec.ranges_string(),
                        offsets = %ps.offsets_summary(false, true),
                        "startup: skipping job due to detected offset gap"
                    );
                    skipped_jobs += 1;
                    continue;
                }
                if obs.complete {
                    ps.add_planned_job(&obs.key.id, obs.spec.clone());
                    if let Err(err) = ps.complete_job(&obs.key.id) {
                        panic!(
                            "unable to complete previously planned job {}, {err}",
                            obs.key.id
                        );
                    }
                } else {
                    let jobs_guard = self.jobs.lock();
                    let Some(jobs) = jobs_guard.as_ref() else {
                        continue;
                    };
                    if let Err(err) =
                        jobs.import_job(obs.key.clone(), &obs.worker_id, obs.spec.clone())
                    {
                        warn!(
                            partition,
                            job_id = %obs.key.id,
                            epoch = obs.key.epoch,
                            worker = %obs.worker_id,
                            %err,
                            "failed to import job"
                        );
                        contiguous = false;
                        skipped_jobs += 1;
                        continue;
                    }
                    drop(jobs_guard);
                    ps.add_planned_job(&obs.key.id, obs.spec.clone());
                }
            }
        }
        self.metrics
            .startup_jobs_skipped
            .inc_by(skipped_jobs as f64);
        if let Some(jobs) = self.jobs.lock().as_ref() {
            jobs.set_epoch(max_epoch + 1);
        }
    }

    pub fn compartment_logger(&self, cluster_id: usize) -> String {
        if self.read_cfg().compartments.enabled {
            format!("write_compartment={cluster_id}")
        } else {
            String::new()
        }
    }

    pub fn compartment_error(&self, cluster_id: usize, err: String) -> String {
        if self.read_cfg().compartments.enabled {
            format!("write compartment {cluster_id}: {err}")
        } else {
            err
        }
    }
}

impl BlockBuilderScheduler {
    pub fn observation_complete_locked(&self) -> bool {
        *self.observation_state.lock() == ObservationState::Complete
    }

    pub fn get_partition_state(&self, topic: &str, partition: i32) -> PartitionState {
        let mut states = self.partition_states.lock();
        self.get_partition_state_locked(&mut states, topic, partition)
            .clone()
    }

    pub fn with_partition_state<R>(
        &self,
        topic: &str,
        partition: i32,
        f: impl FnOnce(&mut PartitionState) -> R,
    ) -> R {
        let mut states = self.partition_states.lock();
        let ps = self.get_partition_state_locked(&mut states, topic, partition);
        f(ps)
    }

    pub fn reset_jobs_for_test(&self, lease_expiry: Duration, job_failures_allowed: i64) {
        let policy: Arc<dyn JobCreationPolicy<JobSpec>> = Arc::new(NoOpJobCreationPolicy);
        *self.jobs.lock() = Some(Arc::new(JobQueue::new(
            lease_expiry,
            policy,
            job_failures_allowed,
            self.metrics.clone(),
        )));
    }

    pub fn jobs_queue(&self) -> Option<Arc<JobQueue<JobSpec>>> {
        self.jobs.lock().clone()
    }
}

#[async_trait::async_trait]
impl Service for BlockBuilderScheduler {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(&self, parent_ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        self.service.add_listener(listener)
    }
}

#[async_trait::async_trait]
impl BlockBuilderSchedulerServer for BlockBuilderScheduler {
    async fn assign_job(
        &self,
        request: tonic::Request<AssignJobRequest>,
    ) -> Result<tonic::Response<AssignJobResponse>, tonic::Status> {
        let req = request.into_inner();
        match self.assign_job(&req.worker_id) {
            Ok((key, spec)) => Ok(tonic::Response::new(AssignJobResponse {
                key: Some(JobKey {
                    id: key.id,
                    epoch: key.epoch,
                }),
                spec: Some(spec),
            })),
            Err(JobError::Message(msg)) if msg == "observation period not complete" => {
                Err(tonic::Status::failed_precondition(msg))
            }
            Err(JobError::NoJobAvailable) => Err(tonic::Status::not_found("no job available")),
            Err(err) => Err(tonic::Status::internal(err.to_string())),
        }
    }

    async fn update_job(
        &self,
        request: tonic::Request<UpdateJobRequest>,
    ) -> Result<tonic::Response<UpdateJobResponse>, tonic::Status> {
        let req = request.into_inner();
        if let Some(spec) = &req.spec {
            if let Err(err) = spec.validate(
                self.read_cfg().compartments.enabled,
                self.read_cfg().num_clusters(),
            ) {
                return Err(tonic::Status::invalid_argument(err));
            }
        }
        let key = req.key.unwrap_or_default();
        let spec = req.spec.unwrap_or_default();
        self.update_job_wait(key, &req.worker_id, req.complete, spec)
            .await
            .map_err(tonic::Status::internal)?;
        Ok(tonic::Response::new(UpdateJobResponse {}))
    }
}

pub fn limit_per_partition_job_creation_policy(
    partition_limit: i64,
) -> Arc<dyn JobCreationPolicy<JobSpec>> {
    if partition_limit > 0 {
        Arc::new(LimitPerPartitionJobCreationPolicy {
            partition_limit: partition_limit as usize,
        })
    } else {
        Arc::new(NoOpJobCreationPolicy)
    }
}

fn reader_into_kafka_client(client: KafkaReaderClient) -> Result<Arc<KafkaClient>, String> {
    let inner = client.inner().clone();
    drop(client);
    Arc::try_unwrap(inner)
        .map(|client| Arc::new(client.into_inner()))
        .map_err(|_| "failed to take ownership of Kafka reader client".to_string())
}

pub fn duration_from_go(d: mimir_config::GoDuration) -> Duration {
    Duration::from_nanos(d.as_nanos().max(0) as u64)
}

pub fn offsets_str(offsets: &HashMap<i32, i64>) -> String {
    let mut parts: Vec<String> = offsets
        .iter()
        .filter(|(_, at)| **at != 0)
        .map(|(p, at)| format!("ingest/{p}={at}"))
        .collect();
    parts.sort();
    if parts.is_empty() {
        "<none>".to_string()
    } else {
        parts.join(", ")
    }
}

pub fn offsets_str_map(offsets: &HashMap<i32, i64>) -> String {
    offsets_str(offsets)
}

pub async fn list_start_offsets(
    client: &Arc<KafkaClient>,
    topic: &str,
) -> Result<HashMap<i32, i64>, String> {
    let partitions = client
        .list_topic_partition_ids(topic)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = HashMap::new();
    for p in partitions {
        let offset = client
            .fetch_partition_start_offset(topic, p)
            .await
            .map_err(|e| e.to_string())?;
        out.insert(p, offset);
    }
    Ok(out)
}

pub async fn list_end_offsets(
    client: &Arc<KafkaClient>,
    topic: &str,
) -> Result<HashMap<i32, i64>, String> {
    let partitions = client
        .list_topic_partition_ids(topic)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = HashMap::new();
    for p in partitions {
        let offset = client
            .fetch_partition_last_produced_offset(topic, p)
            .await
            .map_err(|e| e.to_string())?;
        // Kgo's ListEndOffsets returns the next offset (last produced + 1).
        out.insert(p, offset + 1);
    }
    Ok(out)
}

pub async fn list_offsets_after_millis(
    client: &Arc<KafkaClient>,
    topic: &str,
    t: DateTime<Utc>,
) -> Result<HashMap<i32, i64>, String> {
    let ms = t.timestamp_millis();
    let partitions = client
        .list_topic_partition_ids(topic)
        .await
        .map_err(|e| e.to_string())?;
    let mut out = HashMap::new();
    for p in partitions {
        let listed = client
            .list_offset_with_timestamp(topic, p, ms)
            .await
            .map_err(|e| e.to_string())?;
        let offset = if listed.offset == -1 {
            client
                .list_offset_with_timestamp(topic, p, -1)
                .await
                .map_err(|e| e.to_string())?
                .offset
        } else {
            listed.offset
        };
        out.insert(p, offset);
    }
    Ok(out)
}

pub async fn fetch_committed_offsets(
    client: &Arc<KafkaClient>,
    consumer_group: &str,
    topic: &str,
) -> Result<HashMap<i32, i64>, String> {
    let mut last_err = String::new();
    for attempt in 0..20 {
        let partitions = match client.list_topic_partition_ids(topic).await {
            Ok(p) => p,
            Err(err) => {
                last_err = format!("fetch offsets: {err}");
                tokio::time::sleep(Duration::from_millis(100 * (attempt + 1).min(5))).await;
                continue;
            }
        };
        let mut committed = HashMap::new();
        let mut failed = false;
        for partition in partitions {
            match client
                .fetch_committed_offset(consumer_group, topic, partition)
                .await
            {
                Ok(Some(at)) => {
                    committed.insert(partition, at);
                }
                Ok(None) => {}
                Err(err) => {
                    last_err = format!("fetch offsets: {err}");
                    failed = true;
                    break;
                }
            }
        }
        if !failed {
            // A missing consumer group (no commits yet) is a successful empty result.
            return Ok(committed);
        }
        tokio::time::sleep(Duration::from_millis(100 * (attempt + 1).min(5))).await;
        if attempt == 19 {
            break;
        }
    }
    Err(last_err)
}

pub fn new_scheduler(
    cfg: BlockBuilderSchedulerConfig,
    logger: Arc<dyn Logger>,
    reg: Option<&Registry>,
) -> Result<Arc<BlockBuilderScheduler>, String> {
    BlockBuilderScheduler::new(cfg, logger, reg)
}

pub fn test_job_snapshot(queue: &JobQueue<JobSpec>, id: &str) -> Option<JobSnapshot<JobSpec>> {
    queue.job(id)
}

pub fn observation_count(scheduler: &BlockBuilderScheduler) -> usize {
    scheduler.observations.lock().len()
}

pub fn offset_empty() -> i64 {
    OFFSET_EMPTY
}

pub fn job_error_is(err: &JobError, target: &JobError) -> bool {
    matches!(
        (err, target),
        (JobError::NoJobAvailable, JobError::NoJobAvailable)
            | (JobError::NotFound, JobError::NotFound)
            | (JobError::NotAssigned, JobError::NotAssigned)
            | (JobError::BadEpoch, JobError::BadEpoch)
            | (JobError::AlreadyExists, JobError::AlreadyExists)
            | (
                JobError::CreationDisallowed(_),
                JobError::CreationDisallowed(_)
            )
    )
}

#[allow(dead_code)]
fn _unused(_: &dyn Fn() -> Option<JobSnapshot<JobSpec>>) -> (bool, bool, bool, bool, bool, bool) {
    (
        is_no_job_available(&JobError::NoJobAvailable),
        is_not_found(&JobError::NotFound),
        is_not_assigned(&JobError::NotAssigned),
        is_bad_epoch(&JobError::BadEpoch),
        is_already_exists(&JobError::AlreadyExists),
        is_creation_disallowed(&JobError::CreationDisallowed(String::new())),
    )
}
