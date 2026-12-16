//! Usage tracker service: instance ring, partition ring, reconciliation and RPCs.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicI64;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Response, StatusCode};
use mimir_common::services::{
    basic_service, start_and_await_running, ManagedBasicService, Service, ServiceContext,
    ServiceError, State,
};
use mimir_proto::ringpb::InstanceState;
use mimir_ring::kv::{AsRegisterer, KvClient, Registerer};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::partition_ring::{
    MultiPartitionInstanceRing, PartitionInstanceLifecycler, PartitionInstanceLifecyclerConfig,
    PartitionRing, PartitionRingEditor, PartitionRingWatcher,
};
use mimir_ring::ring::replication_strategy::{DefaultReplicationStrategy, Operation};
use mimir_ring::ring::{Ring, RingSettings};
use parking_lot::{Mutex, RwLock};
use prometheus::{Counter, Gauge, Opts, Registry};
use regex::Regex;
use tracing::{info, warn};

use crate::config::Config;
use crate::partition_handler::{PartitionBroker, PartitionHandler};
use crate::tenantshard::Factory;
use crate::tracker_instance_ring::{InstanceRingConfig, INSTANCE_RING_KEY, INSTANCE_RING_NAME};
use crate::tracker_partition_ring::{PartitionRingConfig, PARTITION_RING_KEY, PARTITION_RING_NAME};
use crate::tracker_store::Limiter;
use crate::usagetrackerpb::{
    GetUsersCloseToLimitRequest, GetUsersCloseToLimitResponse, TrackSeriesBatchRequest,
    TrackSeriesBatchResponse,
};

pub const SNAPSHOT_CLEANUP_IDLE_TIMEOUT_FACTOR: i64 = 10;

pub type SharedUsageTracker = Arc<UsageTracker>;

/// Builds the Kafka broker of one partition handler. Called once per owned partition: every
/// handler owns its Kafka reader clients, like Go's `newPartitionHandler`, so their metrics and
/// lifetime follow the partition.
pub type BrokerFactory =
    Arc<dyn Fn(i32) -> Result<Arc<dyn PartitionBroker>, String> + Send + Sync>;

pub struct UsageTracker {
    pub cfg: Config,
    pub instance_id: i32,
    pub instance_id_string: String,
    pub instance_lifecycler: Arc<BasicLifecycler>,
    pub instance_ring: Arc<Ring>,
    pub partition_ring: Arc<MultiPartitionInstanceRing>,
    pub partition_kv_client: Arc<dyn KvClient>,
    pub instance_kv_client: Arc<dyn KvClient>,
    pub partition_watcher: Arc<PartitionRingWatcher>,
    pub partitions: RwLock<BTreeMap<i32, Arc<PartitionHandler>>>,
    pub lost_partitions: Mutex<HashMap<i32, SystemTime>>,
    pub new_shard: Factory,
    pub snapshots_bucket: Arc<mimir_storage::bucket::BucketClient>,
    pub broker_factory: BrokerFactory,
    pub overrides: Arc<mimir_config::Overrides>,
    pub registerer: Option<Arc<Registry>>,
    pub snapshots_cleanups_total: Option<Counter>,
    pub snapshots_cleanups_failed: Option<Counter>,
    pub snapshots_cleanups_failed_files: Option<Counter>,
    pub snapshots_cleanups_deleted_files: Option<Counter>,
    pub snapshots_remaining_in_the_bucket: Option<Gauge>,
    service: std::sync::OnceLock<Arc<ManagedBasicService>>,
}

pub fn parse_instance_id(instance_id: &str) -> Result<i32, String> {
    let re = Regex::new(r"-([0-9]+)$").expect("valid regex");
    let caps = re.captures(instance_id).ok_or_else(|| {
        format!("instance ID {instance_id} doesn't match regular expression \"-([0-9]+)$\"")
    })?;
    let seq = caps
        .get(1)
        .ok_or_else(|| format!("no sequence number in instance ID {instance_id}"))?
        .as_str()
        .parse::<i32>()
        .map_err(|_| format!("no sequence number in instance ID {instance_id}"))?;
    Ok(seq)
}

pub fn instance_partitions(instance: i32, instances: i32, partitions: i32) -> (i32, i32) {
    if instance >= instances {
        // Upstream panics here; callers guarantee instance < instances.
        return (0, -1);
    }
    let start = instance_partitions_start(instance, partitions);
    let mut end = partitions;
    for i in 0..instances {
        let s = instance_partitions_start(i, partitions);
        if s > start && s < end {
            end = s;
        }
    }
    (start, end)
}

pub fn instance_partitions_start(instance: i32, partitions: i32) -> i32 {
    if instance == 0 {
        return 0;
    }
    let previous_power_of_2 = 1i32 << log2(instance);
    let step = partitions / previous_power_of_2;
    let shift = step / 2;
    shift + (instance - previous_power_of_2) * step
}

pub fn log2(mut n: i32) -> i32 {
    let mut log = 0;
    while n > 1 {
        n >>= 1;
        log += 1;
    }
    log
}

pub fn snapshot_filename(ts: SystemTime, instance_id: &str, partition_id: i32) -> String {
    let millis = ts
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    format!("snapshot-{millis}-p{partition_id}-{instance_id}.bin")
}

pub fn snapshot_regexp() -> Regex {
    Regex::new(r"^snapshot-(\d+)-p(\d+)-([a-zA-Z0-9_-]+)\.bin$").expect("valid regex")
}

impl UsageTracker {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: Config,
        instance_ring: Arc<Ring>,
        partition_ring: Arc<MultiPartitionInstanceRing>,
        partition_kv_client: Arc<dyn KvClient>,
        instance_kv_client: Arc<dyn KvClient>,
        partition_watcher: Arc<PartitionRingWatcher>,
        snapshots_bucket: Arc<mimir_storage::bucket::BucketClient>,
        broker_factory: BrokerFactory,
        overrides: Arc<mimir_config::Overrides>,
        registerer: Option<Arc<Registry>>,
    ) -> Result<Arc<Self>, String> {
        let instance_id_string = cfg.instance_ring.instance_id.clone();
        let instance_id = parse_instance_id(&instance_id_string)?;
        if instance_id >= cfg.partitions as i32 {
            return Err("instance ID is greater than the number of partitions".to_string());
        }
        let new_shard = Factory::new(cfg.tenantshard_impl_version as i32, cfg.num_shards as i32)?;
        let instance_lifecycler = new_instance_ring_lifecycler(
            &cfg.instance_ring,
            cfg.instance_ring.listen_port as u16,
            Arc::clone(&instance_kv_client),
            registerer.as_deref(),
        )?;
        let should_cleanup = instance_id == 0;
        let make_counter = |name: &str, help: &str| {
            if should_cleanup {
                Counter::with_opts(Opts::new(name, help)).ok()
            } else {
                None
            }
        };
        let make_gauge = |name: &str, help: &str| {
            if should_cleanup {
                Gauge::with_opts(Opts::new(name, help)).ok()
            } else {
                None
            }
        };
        let snapshots_cleanups_total = make_counter(
            "cortex_usage_tracker_snapshot_cleanups_total",
            "Total number of performed snapshots cleanups.",
        );
        let snapshots_cleanups_failed = make_counter(
            "cortex_usage_tracker_snapshot_cleanups_failed_total",
            "Total number of snapshots cleanups that failed.",
        );
        let snapshots_cleanups_failed_files = make_counter(
            "cortex_usage_tracker_snapshot_cleanups_failed_files_total",
            "Total number of files that failed to be deleted during snapshots cleanup.",
        );
        let snapshots_cleanups_deleted_files = make_counter(
            "cortex_usage_tracker_snapshot_cleanups_deleted_files_total",
            "Total number of snapshots deleted during snapshots cleanup.",
        );
        let snapshots_remaining_in_the_bucket = make_gauge(
            "cortex_usage_tracker_snapshots_remaining_in_the_bucket",
            "Number of snapshots remaining in the bucket.",
        );
        if let Some(g) = &snapshots_remaining_in_the_bucket {
            g.set(-1.0);
        }
        if let Some(reg) = &registerer {
            for c in [
                &snapshots_cleanups_total,
                &snapshots_cleanups_failed,
                &snapshots_cleanups_failed_files,
                &snapshots_cleanups_deleted_files,
            ]
            .into_iter()
            .flatten()
            {
                let _ = reg.register(Box::new(c.clone()));
            }
            if let Some(g) = &snapshots_remaining_in_the_bucket {
                let _ = reg.register(Box::new(g.clone()));
            }
        }
        let tracker = Arc::new(UsageTracker {
            cfg,
            instance_id,
            instance_id_string,
            instance_lifecycler,
            instance_ring,
            partition_ring,
            partition_kv_client,
            instance_kv_client,
            partition_watcher,
            partitions: RwLock::new(BTreeMap::new()),
            lost_partitions: Mutex::new(HashMap::new()),
            new_shard,
            snapshots_bucket,
            broker_factory,
            overrides,
            registerer,
            snapshots_cleanups_total,
            snapshots_cleanups_failed,
            snapshots_cleanups_failed_files,
            snapshots_cleanups_deleted_files,
            snapshots_remaining_in_the_bucket,
            service: std::sync::OnceLock::new(),
        });
        let weak = Arc::downgrade(&tracker);
        let service = basic_service(
            Some(Box::new({
                let weak = weak.clone();
                move |_ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(t) = weak.upgrade() {
                            t.start().await?;
                        }
                        Ok(())
                    })
                }
            })),
            Some(Box::new({
                let weak = weak.clone();
                move |ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(t) = weak.upgrade() {
                            t.run(ctx).await?;
                        }
                        Ok(())
                    })
                }
            })),
            Some(Box::new(move |_err| {
                let weak = weak.clone();
                Box::pin(async move {
                    if let Some(t) = weak.upgrade() {
                        t.stop().await?;
                    }
                    Ok(())
                })
            })),
        );
        let _ = tracker.service.set(service);
        Ok(tracker)
    }

    async fn start(&self) -> Result<(), ServiceError> {
        self.create_kafka_topics().await?;
        let svc = self.instance_lifecycler.clone().into_service();
        start_and_await_running(ServiceContext::background(), svc.as_ref())
            .await
            .map_err(|e| {
                ServiceError::failure(format!("unable to start instance lifecycler: {e}"))
            })?;
        self.register_instance_in_ring().await?;
        Ok(())
    }

    /// Go creates both topics in NewUsageTracker when the writer's `auto-create-topic-enabled` is set.
    pub async fn create_kafka_topics(&self) -> Result<(), ServiceError> {
        let events = &self.cfg.events_storage_writer;
        if events.auto_create_topic_enabled {
            mimir_storage::ingest::create_topics(events, &[events.topic.as_str()])
                .await
                .map_err(|e| {
                    ServiceError::failure(format!(
                        "failed to create Kafka topic for usage-tracker events: {e}"
                    ))
                })?;
        }
        let snapshots = &self.cfg.snapshots_metadata_writer;
        if snapshots.auto_create_topic_enabled {
            mimir_storage::ingest::create_topics(snapshots, &[snapshots.topic.as_str()])
                .await
                .map_err(|e| {
                    ServiceError::failure(format!(
                        "failed to create Kafka topic for usage-tracker snapshots metadata: {e}"
                    ))
                })?;
        }
        Ok(())
    }

    async fn register_instance_in_ring(&self) -> Result<(), ServiceError> {
        self.instance_lifecycler
            .change_state(InstanceState::Joining)
            .await
            .map_err(|e| ServiceError::failure(format!("failed to register instance: {e}")))
    }

    async fn run(self: &Arc<Self>, ctx: ServiceContext) -> Result<(), ServiceError> {
        let mut reconcile = tokio::time::interval(self.cfg.partition_reconcile_interval);
        reconcile.tick().await;
        loop {
            tokio::select! {
                _ = ctx.canceled() => return Ok(()),
                _ = reconcile.tick() => {
                    if let Err(e) = self.reconcile_partitions().await {
                        if ctx.is_canceled() { return Ok(()); }
                        return Err(ServiceError::failure(e));
                    }
                }
            }
        }
    }

    async fn stop(&self) -> Result<(), ServiceError> {
        let partitions: Vec<_> = self.partitions.read().values().cloned().collect();
        for p in &partitions {
            p.stop_and_await_terminated().await;
        }
        let lifecycler = self.instance_lifecycler.clone().into_service();
        lifecycler.stop_async();
        let _ = lifecycler.await_terminated().await;
        Ok(())
    }

    pub fn state(&self) -> State {
        self.service.get().map(|s| s.state()).unwrap_or(State::New)
    }

    pub fn service(&self) -> &Arc<ManagedBasicService> {
        self.service
            .get()
            .unwrap_or_else(|| unreachable!("service initialized"))
    }

    pub fn running_partition(&self, partition: i32) -> Result<Arc<PartitionHandler>, String> {
        let p = self
            .partitions
            .read()
            .get(&partition)
            .cloned()
            .ok_or_else(|| format!("partition handler {partition} not found"))?;
        if p.state() != State::Running {
            return Err(format!(
                "partition handler {} is not running (state: {})",
                partition,
                p.state()
            ));
        }
        Ok(p)
    }

    pub async fn start_and_await_running(&self) -> Result<(), String> {
        start_and_await_running(ServiceContext::background(), self.service().as_ref())
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn stop_and_await_terminated(&self) {
        self.service().stop_async();
        let _ = self.service().await_terminated().await;
    }

    pub fn check_ready(&self) -> Result<(), String> {
        if self.instance_lifecycler.get_state() != InstanceState::Active {
            return Err(format!(
                "instance is not active, current state: {}",
                state_name(self.instance_lifecycler.get_state())
            ));
        }
        Ok(())
    }

    pub async fn track_series_batch(
        &self,
        req: TrackSeriesBatchRequest,
    ) -> Result<TrackSeriesBatchResponse, String> {
        for partition in &req.partitions {
            for user in &partition.users {
                crate::usagetrackerpb::validate_tenant_id(&user.user_id)
                    .map_err(|_| format!("invalid tenant ID {:?}", user.user_id))?;
            }
        }
        let mut response = TrackSeriesBatchResponse::default();
        let now = SystemTime::now();
        for rp in &req.partitions {
            let p = self.running_partition(rp.partition)?;
            let mut user_rejections = Vec::new();
            let mut users = rp.users.clone();
            users.sort_by(|a, b| a.user_id.cmp(&b.user_id));
            let mut i = 0;
            while i < users.len() {
                let user_id = users[i].user_id.clone();
                let mut j = i + 1;
                let mut hashes = users[i].series_hashes.clone();
                while j < users.len() && users[j].user_id == user_id {
                    hashes.extend_from_slice(&users[j].series_hashes);
                    j += 1;
                }
                let mut series = hashes;
                let rejected = p
                    .store()
                    .track_series(&user_id, &mut series, now)
                    .map_err(|e| {
                        format!(
                            "unable to track series for partition {}, user {}: {e}",
                            rp.partition, user_id
                        )
                    })?;
                if !rejected.is_empty() {
                    user_rejections.push(crate::usagetrackerpb::TrackSeriesBatchRejectionUser {
                        user_id,
                        rejected_series_hashes: rejected,
                    });
                }
                i = j;
            }
            if !user_rejections.is_empty() {
                response
                    .rejections
                    .push(crate::usagetrackerpb::TrackSeriesBatchRejection {
                        partition: rp.partition,
                        users: user_rejections,
                    });
            }
        }
        Ok(response)
    }

    pub fn get_users_close_to_limit(
        &self,
        req: GetUsersCloseToLimitRequest,
    ) -> Result<GetUsersCloseToLimitResponse, String> {
        let p = self.running_partition(req.partition)?;
        let mut ids = p.store().get_sorted_users_close_to_limit();
        ids.sort();
        Ok(GetUsersCloseToLimitResponse {
            sorted_user_ids: ids,
            partition: req.partition,
        })
    }

    pub fn instance_partitions(&self) -> (i32, i32, i32) {
        let mut total_instances = self.instances_serving_partitions();
        let (read_only, _) = self.instance_lifecycler.get_read_only_state();
        if read_only {
            return (0, -1, total_instances);
        }
        if self.instance_id >= total_instances {
            total_instances = self.instance_id + 1;
        }
        let (start, end) = instance_partitions(
            self.instance_id,
            total_instances,
            self.cfg.partitions as i32,
        );
        (start, end, total_instances)
    }

    pub fn instances_serving_partitions(&self) -> i32 {
        self.instance_ring
            .writable_instances_with_tokens_in_zone_count(
                &self.cfg.instance_ring.instance_availability_zone,
            ) as i32
    }

    pub fn local_series_limit(&self, user_id: &str) -> u64 {
        let limit = self.local_series_limit_override(user_id).max(0);
        let partitions = self.cfg.partitions.max(1) as f64;
        (limit as f64 / partitions) as u64
    }

    fn local_series_limit_override(&self, user_id: &str) -> i64 {
        self.overrides.max_active_or_global_series_per_user(user_id)
    }

    pub async fn reconcile_partitions(self: &Arc<Self>) -> Result<(), String> {
        let (start, end, total_instances) = self.instance_partitions();
        self.remove_stale_partition_ownership_async(start, end)
            .await?;
        let mut to_stop = Vec::new();
        let mut to_mark_lost = Vec::new();
        let mut added = 0i32;
        let mut skipped = 0i32;
        let mut deleted = 0usize;
        {
            let mut lost = self.lost_partitions.lock();
            lost.retain(|&p, _| p >= end);
            let snapshot: Vec<(i32, Arc<PartitionHandler>)> = self
                .partitions
                .read()
                .iter()
                .map(|(k, v)| (*k, Arc::clone(v)))
                .collect();
            for (pid, p) in snapshot {
                if pid < end {
                    continue;
                }
                if let Some(lost_at) = lost.get(&pid) {
                    if lost_at.elapsed().unwrap_or_default()
                        < self.cfg.lost_partitions_shutdown_grace_period
                    {
                        continue;
                    }
                    self.partitions.write().remove(&pid);
                    lost.remove(&pid);
                    to_stop.push(p);
                    deleted += 1;
                    continue;
                }
                let set = self
                    .partition_ring
                    .get_replication_set_for_partition_and_operation(
                        pid,
                        crate::trackerop::TRACK_SERIES_OP,
                    )
                    .map_err(|e| e.to_string())?;
                if set
                    .instances
                    .iter()
                    .any(|i| i.id == self.cfg.instance_ring.instance_id)
                {
                    continue;
                }
                lost.insert(pid, SystemTime::now());
                to_mark_lost.push(pid);
            }
        }
        for p in to_stop {
            p.stop_and_await_terminated().await;
        }
        for pid in start..end {
            if self.partitions.read().contains_key(&pid) {
                continue;
            }
            if added >= self.cfg.max_partitions_to_create_per_reconcile as i32 {
                skipped += 1;
                continue;
            }
            let broker = (self.broker_factory)(pid)
                .map_err(|e| format!("unable to create Kafka clients for partition {pid}: {e}"))?;
            let handler = PartitionHandler::new(
                pid,
                Arc::new(self.cfg.clone()),
                broker,
                Arc::clone(&self.snapshots_bucket),
                self.clone(),
                self.new_shard.clone(),
                self.instance_id_string.clone(),
                self.registerer.clone(),
            );
            let lifecycler = new_partition_lifecycler(
                &self.cfg.partition_ring,
                pid,
                &format!("{}/{pid}", self.cfg.instance_ring.instance_id),
                Arc::clone(&self.partition_kv_client),
                Some(handler.metrics_registry()),
            )?;
            handler.set_lifecycler(lifecycler);
            handler
                .start_and_await_running()
                .await
                .map_err(|e| format!("unable to run partition handler {pid}: {e}"))?;
            self.partitions.write().insert(pid, handler);
            added += 1;
        }
        if skipped == 0 && self.instance_lifecycler.get_state() == InstanceState::Joining {
            self.instance_lifecycler
                .change_state(InstanceState::Active)
                .await
                .map_err(|e| e.to_string())?;
        }
        info!(
            start,
            end,
            instance = self.instance_id,
            total_instances,
            partitions = self.cfg.partitions,
            added,
            skipped,
            marked_as_lost = to_mark_lost.len(),
            deleted,
            "end of partition reconciliation"
        );
        Ok(())
    }

    pub async fn reconcile_partitions_with(
        self: &Arc<Self>,
        make: impl Fn(i32) -> Arc<PartitionHandler>,
    ) -> Result<(), String> {
        let (start, end, total_instances) = self.instance_partitions();
        self.remove_stale_partition_ownership_async(start, end)
            .await?;
        let mut to_stop = Vec::new();
        let mut to_mark_lost = Vec::new();
        let mut added = 0i32;
        let mut skipped = 0i32;
        let mut deleted = 0usize;
        {
            let mut lost = self.lost_partitions.lock();
            lost.retain(|&p, _| p >= end);
            let snapshot: Vec<(i32, Arc<PartitionHandler>)> = self
                .partitions
                .read()
                .iter()
                .map(|(k, v)| (*k, Arc::clone(v)))
                .collect();
            for (pid, p) in snapshot {
                if pid < end {
                    continue;
                }
                if let Some(lost_at) = lost.get(&pid) {
                    if lost_at.elapsed().unwrap_or_default()
                        < self.cfg.lost_partitions_shutdown_grace_period
                    {
                        continue;
                    }
                    self.partitions.write().remove(&pid);
                    lost.remove(&pid);
                    to_stop.push(p);
                    deleted += 1;
                    continue;
                }
                let set = self
                    .partition_ring
                    .get_replication_set_for_partition_and_operation(
                        pid,
                        crate::trackerop::TRACK_SERIES_OP,
                    )
                    .map_err(|e| e.to_string())?;
                if set
                    .instances
                    .iter()
                    .any(|i| i.id == self.cfg.instance_ring.instance_id)
                {
                    continue;
                }
                lost.insert(pid, SystemTime::now());
                to_mark_lost.push(pid);
            }
        }
        for p in to_stop {
            p.stop_and_await_terminated().await;
        }
        for pid in start..end {
            if self.partitions.read().contains_key(&pid) {
                continue;
            }
            if added >= self.cfg.max_partitions_to_create_per_reconcile as i32 {
                skipped += 1;
                continue;
            }
            let p = make(pid);
            p.start_and_await_running()
                .await
                .map_err(|e| format!("unable to run partition handler {pid}: {e}"))?;
            self.partitions.write().insert(pid, p);
            added += 1;
        }
        if skipped == 0 && self.instance_lifecycler.get_state() == InstanceState::Joining {
            self.instance_lifecycler
                .change_state(InstanceState::Active)
                .await
                .map_err(|e| e.to_string())?;
        }
        info!(
            start,
            end,
            instance = self.instance_id,
            total_instances,
            partitions = self.cfg.partitions,
            added,
            skipped,
            marked_as_lost = to_mark_lost.len(),
            deleted,
            "end of partition reconciliation"
        );
        Ok(())
    }

    pub async fn remove_stale_partition_ownership_async(
        &self,
        start: i32,
        end: i32,
    ) -> Result<(), String> {
        let ring = self.partition_ring.partition_ring();
        let editor =
            PartitionRingEditor::new(PARTITION_RING_KEY, Arc::clone(&self.partition_kv_client));
        for p in 0..self.cfg.partitions as i32 {
            if p >= start && p < end {
                continue;
            }
            if self.partitions.read().contains_key(&p) {
                continue;
            }
            let owners = ring.multi_partition_owner_ids(p);
            if !owners.contains(&self.cfg.instance_ring.instance_id) {
                continue;
            }
            warn!(
                partition = p,
                instance_id = self.cfg.instance_ring.instance_id,
                "removing stale partition ownership"
            );
            editor
                .remove_multi_partition_owner(&self.cfg.instance_ring.instance_id, p)
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub fn set_all_partitions_to_remove_owner_on_shutdown(&self, remove: bool) {
        for p in self.partitions.read().values() {
            p.set_remove_owner_on_shutdown(remove);
        }
    }

    pub fn should_perform_cleanups(&self) -> bool {
        self.instance_id == 0
    }

    pub async fn cleanup_snapshots(&self) -> Result<(), String> {
        if let Some(c) = &self.snapshots_cleanups_total {
            c.inc();
        }
        let watermark =
            SystemTime::now() - self.cfg.idle_timeout * SNAPSHOT_CLEANUP_IDLE_TIMEOUT_FACTOR as u32;
        let mut remaining = 0u64;
        let names = self
            .snapshots_bucket
            .list_all("")
            .await
            .map_err(|e| e.to_string())?;
        let re = snapshot_regexp();
        for name in names {
            let Some(caps) = re.captures(&name) else {
                if let Some(c) = &self.snapshots_cleanups_failed_files {
                    c.inc();
                }
                remaining += 1;
                continue;
            };
            let ts = caps
                .get(1)
                .and_then(|m| m.as_str().parse::<i64>().ok())
                .ok_or_else(|| format!("parsing timestamp from snapshot file name {name}"))?;
            let snapshot_time = UNIX_EPOCH + Duration::from_millis(ts.max(0) as u64);
            if snapshot_time > watermark {
                remaining += 1;
                continue;
            }
            if let Err(e) = self.snapshots_bucket.delete(&name).await {
                if let Some(c) = &self.snapshots_cleanups_failed_files {
                    c.inc();
                }
                return Err(format!("deleting old snapshot file {name}: {e}"));
            }
            if let Some(c) = &self.snapshots_cleanups_deleted_files {
                c.inc();
            }
        }
        if let Some(g) = &self.snapshots_remaining_in_the_bucket {
            g.set(remaining as f64);
        }
        Ok(())
    }

    pub async fn prepare_instance_ring_downscale(
        &self,
        method: &str,
    ) -> Result<serde_json::Value, String> {
        if self.state() != State::Running {
            return Err("not running".to_string());
        }
        match method {
            "POST" => {
                self.instance_lifecycler
                    .change_read_only_state(true)
                    .await
                    .map_err(|e| e.to_string())?;
                self.instance_lifecycler
                    .set_keep_instance_in_the_ring_on_shutdown(false);
                self.set_all_partitions_to_remove_owner_on_shutdown(true);
            }
            "DELETE" => {
                self.instance_lifecycler
                    .change_read_only_state(false)
                    .await
                    .map_err(|e| e.to_string())?;
                self.instance_lifecycler
                    .set_keep_instance_in_the_ring_on_shutdown(true);
                self.set_all_partitions_to_remove_owner_on_shutdown(false);
            }
            _ => {}
        }
        let (ro, ts) = self.instance_lifecycler.get_read_only_state();
        let timestamp = if ro {
            ts.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        } else {
            0
        };
        Ok(serde_json::json!({"timestamp": timestamp}))
    }

    pub async fn partitions_handler(&self) -> Response<Body> {
        if self.state() != State::Running {
            return crate::debug_http::html_response(
                "Usage-tracker is not running yet.".to_string(),
            );
        }
        let mut partitions: Vec<i32> = self.partitions.read().keys().copied().collect();
        partitions.sort_unstable();
        crate::debug_http::html_response(crate::debug_http::render_partitions_page(
            &crate::debug_http::PartitionsPageContents {
                now: SystemTime::now(),
                static_root: "../static/".to_string(),
                instance_id: self.cfg.instance_ring.instance_id.clone(),
                partitions,
            },
        ))
    }

    pub async fn partition_handler(&self, partition: i32, tenant: &str) -> Response<Body> {
        if self.state() != State::Running {
            return crate::debug_http::html_response(
                "Usage-tracker is not running yet.".to_string(),
            );
        }
        let Some(ph) = self.partitions.read().get(&partition).cloned() else {
            return crate::debug_http::error_response(
                StatusCode::NOT_FOUND,
                format!("partition {partition} is not owned by this usage-tracker instance"),
            );
        };
        let mut shards = ph.store().shard_stats();
        if !tenant.is_empty() {
            shards.retain(|s| s.tenant == tenant);
        }
        crate::debug_http::html_response(crate::debug_http::render_partition_page(
            &crate::debug_http::PartitionPageContents {
                now: SystemTime::now(),
                static_root: "../../static/".to_string(),
                instance_id: self.cfg.instance_ring.instance_id.clone(),
                partition,
                tenant: tenant.to_string(),
                shards,
            },
        ))
    }
}

fn state_name(state: InstanceState) -> &'static str {
    match state {
        InstanceState::Active => "ACTIVE",
        InstanceState::Leaving => "LEAVING",
        InstanceState::Pending => "PENDING",
        InstanceState::Joining => "JOINING",
        InstanceState::Left => "LEFT",
    }
}

impl Limiter for UsageTracker {
    fn local_series_limit(&self, user_id: &str) -> u64 {
        UsageTracker::local_series_limit(self, user_id)
    }

    fn zones_count(&self) -> u64 {
        (self.instance_ring.zones_count() as u64).max(1)
    }
}

pub fn new_instance_ring_client(
    cfg: &InstanceRingConfig,
    kv: Arc<dyn KvClient>,
) -> Result<Arc<Ring>, String> {
    new_instance_ring_client_with_registry(cfg, kv, None)
}

/// Go `NewInstanceRingClient`: the ring registers its metrics through `cortex_`-prefixed `reg`.
pub fn new_instance_ring_client_with_registry(
    cfg: &InstanceRingConfig,
    kv: Arc<dyn KvClient>,
    reg: Option<&Registry>,
) -> Result<Arc<Ring>, String> {
    let cortex_reg = reg.map(cortex_registerer);
    let settings = RingSettings {
        heartbeat_timeout: cfg.heartbeat_timeout,
        replication_factor: 1,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: true,
    };
    Ring::with_store_and_strategy(
        settings,
        INSTANCE_RING_NAME,
        INSTANCE_RING_KEY,
        kv,
        Arc::new(DefaultReplicationStrategy),
        cortex_reg.as_ref().map(|r| r as &dyn AsRegisterer),
    )
    .map_err(|e| e.to_string())
}

fn cortex_registerer(reg: &Registry) -> Registerer {
    Registerer::new(reg).wrap_with_prefix("cortex_")
}

pub fn new_instance_ring_lifecycler(
    cfg: &InstanceRingConfig,
    listen_port: u16,
    kv: Arc<dyn KvClient>,
    reg: Option<&Registry>,
) -> Result<Arc<BasicLifecycler>, String> {
    let cortex_reg = reg.map(cortex_registerer);
    let params = cfg.to_basic_lifecycler_config(listen_port)?;
    let config = BasicLifecyclerConfig {
        id: params.id,
        addr: params.addr,
        zone: params.zone,
        heartbeat_period: params.heartbeat_period,
        heartbeat_timeout: params.heartbeat_timeout,
        tokens_observe_period: params.tokens_observe_period,
        num_tokens: params.num_tokens,
        keep_instance_in_the_ring_on_shutdown: params.keep_instance_in_the_ring_on_shutdown,
        token_generator: None,
        versions: HashMap::new(),
    };
    let mut delegate: Arc<dyn BasicLifecyclerDelegate> =
        Arc::new(InstanceRegisterDelegate::new(InstanceState::Joining, 1));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    if cfg.auto_forget_unhealthy_periods > 0 {
        delegate = Arc::new(AutoForgetDelegate::new(
            cfg.heartbeat_timeout * cfg.auto_forget_unhealthy_periods as u32,
            delegate,
        ));
    }
    Ok(BasicLifecycler::new(
        config,
        INSTANCE_RING_NAME,
        INSTANCE_RING_KEY,
        kv,
        delegate,
        cortex_reg.as_ref().map(|r| r as &dyn AsRegisterer),
    ))
}

pub fn new_partition_ring_watcher(
    kv: Arc<dyn KvClient>,
    opts: mimir_ring::partition_ring::PartitionRingOptions,
) -> Arc<PartitionRingWatcher> {
    new_partition_ring_watcher_with_registry(kv, opts, None)
}

/// Go `NewPartitionRingWatcher`: metrics are registered through `cortex_`-prefixed `reg`.
pub fn new_partition_ring_watcher_with_registry(
    kv: Arc<dyn KvClient>,
    opts: mimir_ring::partition_ring::PartitionRingOptions,
    reg: Option<&Registry>,
) -> Arc<PartitionRingWatcher> {
    let cortex_reg = reg.map(cortex_registerer);
    PartitionRingWatcher::new(
        PARTITION_RING_NAME,
        PARTITION_RING_KEY,
        kv,
        opts,
        cortex_reg.as_ref().map(|r| r as &dyn AsRegisterer),
    )
}

pub fn new_partition_lifecycler(
    cfg: &PartitionRingConfig,
    partition_id: i32,
    instance_id: &str,
    kv: Arc<dyn KvClient>,
    reg: Option<&Registry>,
) -> Result<Arc<PartitionInstanceLifecycler>, String> {
    let params = cfg.to_lifecycler_config(partition_id, instance_id);
    // The partition label is added when the handler exports its registry (Go registers the
    // lifecycler into the handler's `reg`, wrapped with the partition label as a whole).
    let partition_reg = reg.map(cortex_registerer);
    PartitionInstanceLifecycler::new(
        PartitionInstanceLifecyclerConfig {
            partition_id: params.partition_id,
            create_partitions_with_derived_tokens: false,
            max_derived_token_partitions: 0,
            instance_id: params.instance_id,
            multi_partition_ownership: false,
            wait_owners_count_on_pending: params.wait_owners_count_on_pending,
            wait_owners_duration_on_pending: params.wait_owners_duration_on_pending,
            delete_inactive_partition_after: params.delete_inactive_partition_after,
            polling_interval: params.polling_interval,
        },
        PARTITION_RING_NAME,
        PARTITION_RING_KEY,
        kv,
        partition_reg.as_ref().map(|r| r as &dyn AsRegisterer),
    )
    .map_err(|e| e.to_string())
}

#[allow(dead_code)]
fn _assert_types(_o: Operation, _p: PartitionRing, _a: AtomicI64) {}
