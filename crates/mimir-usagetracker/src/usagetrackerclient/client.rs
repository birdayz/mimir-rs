//! Usage tracker client: synchronous and asynchronous series tracking.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient/client.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use std::time::{Duration, Instant};

use mimir_common::services::{
    basic_service, start_and_await_running, BoxFuture, Service, ServiceContext, ServiceError, State,
};
use mimir_config::GRPCClientConfig;
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::partition_ring::{
    ActivePartitionBatchRing, InstanceRingReader, MultiPartitionInstanceRing,
};
use mimir_ring::ring::replication_strategy::ReplicationSet;
use parking_lot::{Mutex, RwLock};
use prometheus::{
    Counter, CounterVec, Gauge, Histogram, HistogramOpts, HistogramVec, Opts, Registry,
};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tracing::{debug, error, info, warn};

use crate::trackerop::TRACK_SERIES_OP;
use crate::usagetrackerpb::{
    GetUsersCloseToLimitRequest, TrackSeriesBatchRejection, TrackSeriesBatchRequest,
    TrackSeriesBatchUser,
};

use super::grpc_client_pool::{
    new_usage_tracker_client_pool, request_duration_histogram, GrpcClientPool,
    UsageTrackerClientFactory, UsageTrackerRpcClient,
};

pub const DEFAULT_REQUESTS_HEDGING_DELAY: Duration = Duration::from_millis(100);
pub const DEFAULT_REUSABLE_WORKERS: usize = 500;
pub const DEFAULT_USERS_CLOSE_TO_LIMIT_POLL_INTERVAL: Duration = Duration::from_secs(1);
pub const DEFAULT_USERS_CLOSE_TO_LIMIT_CACHE_STARTUP_RETRIES: i64 = 3;
pub const DEFAULT_BATCH_DELAY: Duration = Duration::from_millis(750);
pub const DEFAULT_MAX_BATCH_SERIES: usize = 1_000_000;
pub const DEFAULT_TRACK_SERIES_BATCH_TIMEOUT: Duration = Duration::from_secs(2);
pub const DEFAULT_SYNC_BATCH_DELAY: Duration = Duration::from_millis(50);
pub const DEFAULT_GRPC_MAX_MSG_SIZE: usize = 100 * 1024 * 1024;
const POOL_CHECK_INTERVAL: Duration = Duration::from_secs(10);

pub const SYNC_FLUSH_REASON_SIZE: &str = "size";
pub const SYNC_FLUSH_REASON_LINGER: &str = "linger";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClientConfig {
    #[serde(flatten)]
    pub grpc: GRPCClientConfig,
    #[serde(with = "duration_serde")]
    pub health_check_grace_period: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            grpc: GRPCClientConfig::default(),
            health_check_grace_period: Duration::ZERO,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub ignore_rejected_series: bool,
    pub ignore_errors: bool,
    pub grpc: ClientConfig,
    pub prefer_availability_zone: String,
    #[serde(with = "duration_serde")]
    pub requests_hedging_delay: Duration,
    pub reusable_workers: usize,
    pub tls_enabled: bool,
    #[serde(with = "duration_serde")]
    pub users_close_to_limit_poll_interval: Duration,
    pub users_close_to_limit_cache_startup_retries: i64,
    pub min_series_limit_for_async_tracking: i64,
    #[serde(with = "duration_serde")]
    pub batch_delay: Duration,
    pub max_batch_series: usize,
    #[serde(with = "duration_serde")]
    pub track_series_batch_timeout: Duration,
    #[serde(with = "duration_serde")]
    pub sync_batch_delay: Duration,
    pub sync_batch_independent_partition_timeouts: bool,
    #[serde(skip)]
    pub client_factory: Option<Arc<dyn UsageTrackerClientFactory>>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            ignore_rejected_series: false,
            ignore_errors: false,
            grpc: ClientConfig::default(),
            prefer_availability_zone: String::new(),
            requests_hedging_delay: DEFAULT_REQUESTS_HEDGING_DELAY,
            reusable_workers: DEFAULT_REUSABLE_WORKERS,
            tls_enabled: false,
            users_close_to_limit_poll_interval: DEFAULT_USERS_CLOSE_TO_LIMIT_POLL_INTERVAL,
            users_close_to_limit_cache_startup_retries:
                DEFAULT_USERS_CLOSE_TO_LIMIT_CACHE_STARTUP_RETRIES,
            min_series_limit_for_async_tracking: 0,
            batch_delay: DEFAULT_BATCH_DELAY,
            max_batch_series: DEFAULT_MAX_BATCH_SERIES,
            track_series_batch_timeout: DEFAULT_TRACK_SERIES_BATCH_TIMEOUT,
            sync_batch_delay: DEFAULT_SYNC_BATCH_DELAY,
            sync_batch_independent_partition_timeouts: false,
            client_factory: None,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        for (flag, value) in [
            ("batch-delay", self.batch_delay),
            ("sync-batch-delay", self.sync_batch_delay),
            (
                "users-close-to-limit-poll-interval",
                self.users_close_to_limit_poll_interval,
            ),
        ] {
            if value.is_zero() {
                return Err(format!(
                    "-distributor.usage-tracker-client.{flag} must be greater than 0"
                ));
            }
        }
        if self.client_factory.is_none() {
            super::grpc_client_pool::grpc_client_settings(&self.grpc.grpc)
                .map_err(|e| format!("invalid distributor.usage-tracker-client gRPC config: {e}"))?;
        }
        Ok(())
    }
}

pub mod duration_serde {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&mimir_config::format_go_duration(d.as_nanos() as i64))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let v = serde_yaml::Value::deserialize(d)?;
        match v {
            serde_yaml::Value::Number(n) => Ok(Duration::from_nanos(n.as_u64().unwrap_or(0))),
            serde_yaml::Value::String(s) => {
                let ns = mimir_config::parse_go_duration(&s).map_err(serde::de::Error::custom)?;
                Ok(Duration::from_nanos(ns.max(0) as u64))
            }
            _ => Err(serde::de::Error::custom("invalid duration")),
        }
    }
}

pub trait LimitsProvider: Send + Sync {
    fn max_active_or_global_series_per_user(&self, user_id: &str) -> i64;
}

impl LimitsProvider for mimir_config::Overrides {
    fn max_active_or_global_series_per_user(&self, user_id: &str) -> i64 {
        mimir_config::Overrides::max_active_or_global_series_per_user(self, user_id)
    }
}

pub trait UsageTrackerRejectionObserver: Send + Sync {
    fn observe_async_usage_tracker_rejection(&self, user_id: &str);
}

impl UsageTrackerRejectionObserver for () {
    fn observe_async_usage_tracker_rejection(&self, _user_id: &str) {}
}

#[derive(Debug, Clone)]
pub struct UserSeries {
    pub user_id: String,
    pub series: Vec<u64>,
}

type SyncResult = Result<Vec<u64>, String>;

/// Executes a flush for one partition. Implemented by the client so batchers
/// don't need a back-reference to the whole client.
#[async_trait::async_trait]
pub trait PartitionFlusher: Send + Sync {
    async fn flush(
        &self,
        partition_id: i32,
        users: Vec<TrackSeriesBatchUser>,
    ) -> Result<Vec<TrackSeriesBatchRejection>, String>;

    fn observe_rejections(&self, rejections: &[TrackSeriesBatchRejection]);
}

pub struct UsageTrackerClient {
    cfg: Config,
    partition_ring: Arc<MultiPartitionInstanceRing>,
    instance_ring: Arc<dyn InstanceRingReader>,
    limits: Arc<dyn LimitsProvider>,
    users_close_to_limits_mtx: RwLock<UsersCloseToLimit>,

    batcher: Arc<Batcher>,
    sync_batcher: Arc<SyncBatcher>,

    track_series_duration: HistogramVec,
    users_close_to_limit_count: Gauge,
    users_close_to_limit_last_update_seconds: Gauge,
    users_close_to_limit_update_failures: Counter,
    batch_tracking_flushed_on_size_threshold: Counter,
    pub(crate) sync_batch_flushes: CounterVec,

    flusher: Arc<ClientFlusher>,
    service: OnceLock<Arc<dyn Service>>,
}

struct UsersCloseToLimit {
    users: Vec<String>,
    loaded: bool,
}

struct ClientFlusher {
    partition_ring: Arc<MultiPartitionInstanceRing>,
    pool: Arc<GrpcClientPool>,
    cfg: Config,
    rejection_observer: Arc<dyn UsageTrackerRejectionObserver>,
    sync_batch_flushes: CounterVec,
    sync_batch_series_per_flush: Histogram,
}

#[async_trait::async_trait]
impl PartitionFlusher for ClientFlusher {
    async fn flush(
        &self,
        partition_id: i32,
        users: Vec<TrackSeriesBatchUser>,
    ) -> Result<Vec<TrackSeriesBatchRejection>, String> {
        let set = self
            .partition_ring
            .get_replication_set_for_partition_and_operation(partition_id, TRACK_SERIES_OP)
            .map_err(|e| e.to_string())?;
        let req = TrackSeriesBatchRequest {
            partitions: vec![crate::usagetrackerpb::TrackSeriesBatchPartition {
                partition: partition_id,
                users,
            }],
        };
        let timeout = self.cfg.track_series_batch_timeout;
        let response = self
            .do_until_quorum(partition_id, &set, move |client, _instance| {
                let req = req.clone();
                async move { client.track_series_batch(req, timeout).await }
            })
            .await?;
        Ok(response.rejections)
    }

    fn observe_rejections(&self, rejections: &[TrackSeriesBatchRejection]) {
        for rejection in rejections {
            for user in &rejection.users {
                self.rejection_observer
                    .observe_async_usage_tracker_rejection(&user.user_id);
            }
        }
    }
}

impl ClientFlusher {
    /// Sends the request to one instance per zone (preferred zone first), with
    /// hedging, and returns the first successful response.
    async fn do_until_quorum<T, F, Fut>(
        &self,
        _partition_id: i32,
        set: &ReplicationSet,
        f: F,
    ) -> Result<T, String>
    where
        T: Send + 'static,
        F: Fn(Arc<dyn UsageTrackerRpcClient>, InstanceDesc) -> Fut + Send + Sync + Clone + 'static,
        Fut: std::future::Future<Output = Result<T, String>> + Send,
    {
        let mut instances = set.instances.clone();
        self.sort_zones_instances(&mut instances);
        if instances.is_empty() {
            return Err("no healthy usage-tracker instance for partition".to_string());
        }
        let hedge = self.cfg.requests_hedging_delay;
        let mut pending = FuturesUnordered::new();
        let mut next = 0usize;
        let mut last_err = "no responses".to_string();
        loop {
            while next < instances.len() {
                let instance = instances[next].clone();
                next += 1;
                let client = self.pool.get_client_for_instance(&instance).map_err(|_| {
                    format!("usage-tracker instance {} ({})", instance.id, instance.addr)
                })?;
                let f = f.clone();
                pending.push(tokio::spawn(async move { f(client, instance).await }));
                if next == 1 {
                    break;
                }
            }
            if pending.is_empty() {
                return Err(last_err);
            }
            let timer = tokio::time::sleep(hedge);
            tokio::pin!(timer);
            tokio::select! {
                biased;
                Some(res) = pending.next() => {
                    match res {
                        Ok(Ok(v)) => return Ok(v),
                        Ok(Err(e)) => {
                            last_err = e;
                            continue;
                        }
                        Err(e) => {
                            last_err = e.to_string();
                            continue;
                        }
                    }
                }
                _ = &mut timer => {
                    if next >= instances.len() {
                        while let Some(res) = pending.next().await {
                            match res {
                                Ok(Ok(v)) => return Ok(v),
                                Ok(Err(e)) => last_err = e,
                                Err(e) => last_err = e.to_string(),
                            }
                        }
                        return Err(last_err);
                    }
                }
            }
        }
    }

    fn sort_zones_instances(&self, instances: &mut [InstanceDesc]) {
        let mut zones: Vec<String> = Vec::new();
        for i in instances.iter() {
            if !zones.contains(&i.zone) {
                zones.push(i.zone.clone());
            }
        }
        if zones.len() > 2 || (self.cfg.prefer_availability_zone.is_empty() && zones.len() > 1) {
            use rand::seq::SliceRandom;
            zones.shuffle(&mut rand::thread_rng());
        }
        if !self.cfg.prefer_availability_zone.is_empty() {
            if let Some(idx) = zones
                .iter()
                .position(|z| z == &self.cfg.prefer_availability_zone)
            {
                zones.swap(0, idx);
            }
        }
        instances.sort_by_key(|i| {
            zones
                .iter()
                .position(|z| z == &i.zone)
                .unwrap_or(usize::MAX)
        });
    }
}

impl UsageTrackerClient {
    pub fn new(
        client_name: &str,
        cfg: Config,
        partition_ring: Arc<MultiPartitionInstanceRing>,
        instance_ring: Arc<dyn InstanceRingReader>,
        limits: Arc<dyn LimitsProvider>,
        registry: Option<&Registry>,
        rejection_observer: Arc<dyn UsageTrackerRejectionObserver>,
    ) -> Arc<Self> {
        let factory = cfg.client_factory.clone().unwrap_or_else(|| {
            match super::grpc_client_pool::ChannelClientFactory::new(&cfg.grpc.grpc) {
                Ok(factory) => Arc::new(factory) as Arc<dyn UsageTrackerClientFactory>,
                Err(err) => {
                    error!(err = %err, "invalid usage-tracker client gRPC config");
                    Arc::new(super::grpc_client_pool::FailingClientFactory(err))
                }
            }
        });
        let pool = Arc::new(new_usage_tracker_client_pool(
            factory,
            client_name,
            registry,
        ));
        if let Some(reg) = registry {
            let _ = request_duration_histogram(client_name, Some(reg));
        }
        let metrics = ClientMetrics::new(registry);
        let flusher = Arc::new(ClientFlusher {
            partition_ring: Arc::clone(&partition_ring),
            pool: Arc::clone(&pool),
            cfg: cfg.clone(),
            rejection_observer,
            sync_batch_flushes: metrics.sync_batch_flushes.clone(),
            sync_batch_series_per_flush: metrics.sync_batch_series_per_flush.clone(),
        });
        let client = Arc::new(UsageTrackerClient {
            cfg: cfg.clone(),
            partition_ring,
            instance_ring,
            limits,
            users_close_to_limits_mtx: RwLock::new(UsersCloseToLimit {
                users: Vec::new(),
                loaded: false,
            }),
            batcher: Arc::new(Batcher::new(cfg.max_batch_series, cfg.batch_delay)),
            sync_batcher: Arc::new(SyncBatcher::new(
                cfg.max_batch_series,
                cfg.sync_batch_delay,
                cfg.sync_batch_independent_partition_timeouts,
            )),
            track_series_duration: metrics.track_series_duration,
            users_close_to_limit_count: metrics.users_close_to_limit_count,
            users_close_to_limit_last_update_seconds: metrics
                .users_close_to_limit_last_update_seconds,
            users_close_to_limit_update_failures: metrics.users_close_to_limit_update_failures,
            batch_tracking_flushed_on_size_threshold: metrics
                .batch_tracking_flushed_on_size_threshold,
            sync_batch_flushes: metrics.sync_batch_flushes,
            flusher,
            service: OnceLock::new(),
        });
        let weak = Arc::downgrade(&client);
        let service = basic_service(
            Some(Box::new({
                let weak = weak.clone();
                move |_ctx| {
                    let weak = weak.clone();
                    Box::pin(async move {
                        if let Some(c) = weak.upgrade() {
                            c.starting().await?;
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
                        if let Some(c) = weak.upgrade() {
                            c.running(ctx).await?;
                        }
                        Ok(())
                    })
                }
            })),
            Some(Box::new(move |_err| {
                let weak = weak.clone();
                Box::pin(async move {
                    if let Some(c) = weak.upgrade() {
                        c.stopping().await?;
                    }
                    Ok(())
                })
            })),
        );
        let _ = client.service.set(service);
        client.sync_batcher.set_flusher(client.as_flusher());
        client
    }

    pub fn service(&self) -> &Arc<dyn Service> {
        self.service
            .get()
            .unwrap_or_else(|| unreachable!("service initialized in new"))
    }

    async fn starting(&self) -> Result<(), ServiceError> {
        self.cfg.validate().map_err(ServiceError::failure)?;
        let mut max_retries = self.cfg.users_close_to_limit_cache_startup_retries;
        if max_retries <= 0 {
            max_retries = 1;
        }
        for attempt in 0..max_retries {
            if attempt > 0 {
                warn!(
                    attempt = attempt + 1,
                    max_retries, "retrying users close to limit cache population at startup"
                );
            }
            self.update_users_close_to_limit_cache().await;
            let guard = self.users_close_to_limits_mtx.read();
            if guard.loaded {
                info!(
                    user_count = guard.users.len(),
                    attempt = attempt + 1,
                    "successfully populated users close to limit cache at startup"
                );
                return Ok(());
            }
        }
        warn!(
            max_retries,
            "failed to populate users close to limit cache at startup after all retries, starting with empty cache"
        );
        Ok(())
    }

    async fn running(&self, ctx: ServiceContext) -> Result<(), ServiceError> {
        let client = self.as_flusher();
        let batch_stop = Arc::clone(&self.batcher.stopping);
        let batcher = Arc::clone(&self.batcher);
        let batch_client = client.clone();
        let batch_handle = tokio::spawn(async move {
            batch_flusher(batcher, batch_stop, batch_client).await;
        });
        let sync_handle = if self.cfg.sync_batch_independent_partition_timeouts {
            None
        } else {
            let sync_batcher = Arc::clone(&self.sync_batcher);
            let sync_stop = Arc::clone(&self.sync_batcher.stopping);
            let sync_client = client.clone();
            Some(tokio::spawn(async move {
                sync_flusher(sync_batcher, sync_stop, sync_client).await;
            }))
        };
        let mut ticker = tokio::time::interval(self.cfg.users_close_to_limit_poll_interval);
        ticker.tick().await;
        let mut pool_check = tokio::time::interval(POOL_CHECK_INTERVAL);
        pool_check.tick().await;
        loop {
            tokio::select! {
                _ = ctx.canceled() => break,
                _ = ticker.tick() => {
                    self.update_users_close_to_limit_cache().await;
                }
                _ = pool_check.tick() => self.remove_stale_clients(),
            }
        }
        self.batcher.stop();
        self.sync_batcher.stop();
        let _ = batch_handle.await;
        if let Some(h) = sync_handle {
            let _ = h.await;
        }
        Ok(())
    }

    async fn stopping(&self) -> Result<(), ServiceError> {
        self.sync_batcher.stop();
        self.batcher.stop_and_flush(self.as_flusher()).await;
        Ok(())
    }

    /// Drops pooled clients whose instance left the ring or moved to another address.
    pub fn remove_stale_clients(&self) {
        self.flusher
            .pool
            .remove_stale_clients(self.instance_ring.as_ref());
    }

    pub fn pool_len(&self) -> usize {
        self.flusher.pool.len()
    }

    fn as_flusher(&self) -> Arc<ClientFlusher> {
        Arc::clone(&self.flusher)
    }

    pub fn state(&self) -> State {
        self.service().state()
    }

    pub async fn start_and_await_running(self: &Arc<Self>) -> Result<(), String> {
        start_and_await_running(ServiceContext::background(), self.service().as_ref())
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn stop_and_await_terminated(self: &Arc<Self>) {
        self.service().stop_async();
        let _ = self.service().await_terminated().await;
    }

    pub fn can_track_async(&self, user_id: &str) -> bool {
        if self.cfg.min_series_limit_for_async_tracking > 0 {
            let limit = self.limits.max_active_or_global_series_per_user(user_id);
            if limit > 0 && limit < self.cfg.min_series_limit_for_async_tracking {
                return false;
            }
        }
        let guard = self.users_close_to_limits_mtx.read();
        if !guard.loaded {
            return false;
        }
        guard.users.binary_search(&user_id.to_string()).is_err()
    }

    pub fn users_close_to_limit_loaded(&self) -> bool {
        self.users_close_to_limits_mtx.read().loaded
    }

    pub async fn track_series(&self, user_id: &str, series: &[u64]) -> Result<Vec<u64>, String> {
        if series.is_empty() {
            return Ok(Vec::new());
        }
        let start = Instant::now();
        let mut result = self.track_series_inner(user_id, series).await;
        if result.is_err() && self.cfg.ignore_errors {
            result = Ok(Vec::new());
        }
        let status = if result.is_ok() { "OK" } else { "error" };
        self.track_series_duration
            .with_label_values(&[status])
            .observe(start.elapsed().as_secs_f64());
        result
    }

    async fn track_series_inner(&self, user_id: &str, series: &[u64]) -> Result<Vec<u64>, String> {
        let batch_ring = ActivePartitionBatchRing::new(self.partition_ring.partition_ring());
        let keys: Vec<u32> = series.iter().map(|h| *h as u32).collect();
        let partitions = batch_ring
            .get_keys_by_partition(None, &keys)
            .map_err(|e| e.to_string())?;
        let mut rejected = Vec::new();
        for p in partitions {
            let partition_series: Vec<u64> = p.indexes.iter().map(|&i| series[i]).collect();
            let rx = self.sync_batcher.track_series(
                p.partition_id,
                user_id.to_string(),
                partition_series,
            );
            match rx.await {
                Ok(Ok(mut r)) => rejected.append(&mut r),
                Ok(Err(e)) => return Err(e),
                Err(_) => return Err("usage-tracker client is stopping".to_string()),
            }
        }
        if self.cfg.ignore_rejected_series {
            return Ok(Vec::new());
        }
        Ok(rejected)
    }

    pub async fn track_series_multi(&self, users: &[UserSeries]) -> Result<Vec<Vec<u64>>, String> {
        if users.is_empty() {
            return Ok(Vec::new());
        }
        let start = Instant::now();
        let result = self.track_series_multi_inner(users).await;
        let status = if result.is_ok() { "OK" } else { "error" };
        self.track_series_duration
            .with_label_values(&[status])
            .observe(start.elapsed().as_secs_f64());
        result
    }

    async fn track_series_multi_inner(
        &self,
        users: &[UserSeries],
    ) -> Result<Vec<Vec<u64>>, String> {
        let mut rejected = vec![Vec::new(); users.len()];
        let mut pending = Vec::new();
        let batch_ring = ActivePartitionBatchRing::new(self.partition_ring.partition_ring());
        for (i, user) in users.iter().enumerate() {
            if user.series.is_empty() {
                continue;
            }
            let keys: Vec<u32> = user.series.iter().map(|h| *h as u32).collect();
            let partitions = match batch_ring.get_keys_by_partition(None, &keys) {
                Ok(partitions) => partitions,
                Err(_) if self.cfg.ignore_errors => continue,
                Err(e) => return Err(e.to_string()),
            };
            let mut waits = Vec::new();
            for p in partitions {
                let partition_series: Vec<u64> =
                    p.indexes.iter().map(|&idx| user.series[idx]).collect();
                waits.push(self.sync_batcher.track_series(
                    p.partition_id,
                    user.user_id.clone(),
                    partition_series,
                ));
            }
            pending.push((i, waits));
        }
        for (i, waits) in pending {
            let mut user_rejected = Vec::new();
            let mut failed = false;
            for w in waits {
                let outcome = match w.await {
                    Ok(outcome) => outcome,
                    Err(_) => Err("usage-tracker client is stopping".to_string()),
                };
                match outcome {
                    Ok(mut r) => user_rejected.append(&mut r),
                    Err(_) if self.cfg.ignore_errors => {
                        failed = true;
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            if !failed && !self.cfg.ignore_rejected_series {
                rejected[i] = user_rejected;
            }
        }
        Ok(rejected)
    }

    pub async fn track_series_async_batch(
        &self,
        user_id: &str,
        series: &[u64],
    ) -> Result<(), String> {
        if series.is_empty() {
            return Ok(());
        }
        let batch_ring = ActivePartitionBatchRing::new(self.partition_ring.partition_ring());
        let keys: Vec<u32> = series.iter().map(|h| *h as u32).collect();
        let partitions = batch_ring
            .get_keys_by_partition(None, &keys)
            .map_err(|e| e.to_string())?;
        for p in partitions {
            let partition_series: Vec<u64> = p.indexes.iter().map(|&i| series[i]).collect();
            let needs_flush =
                self.batcher
                    .track_series(p.partition_id, user_id.to_string(), partition_series);
            if needs_flush {
                self.batch_tracking_flushed_on_size_threshold.inc();
                self.batcher.spawn_flush(p.partition_id, self.as_flusher());
            }
        }
        Ok(())
    }

    pub async fn track_series_per_partition_batch(
        &self,
        partition_id: i32,
        users: Vec<TrackSeriesBatchUser>,
    ) -> Result<Vec<TrackSeriesBatchRejection>, String> {
        self.as_flusher().flush(partition_id, users).await
    }

    pub(crate) async fn update_users_close_to_limit_cache(&self) -> bool {
        let active = self.partition_ring.partition_ring().active_partition_ids();
        if active.is_empty() {
            self.users_close_to_limit_update_failures.inc();
            error!("no partitions available in ring for users close to limit poll");
            return false;
        }
        let partition_id = active[rand::random::<usize>() % active.len()];
        let set = match self
            .partition_ring
            .get_replication_set_for_partition_and_operation(partition_id, TRACK_SERIES_OP)
        {
            Ok(s) => s,
            Err(e) => {
                self.users_close_to_limit_update_failures.inc();
                error!(partition = partition_id, err = %e, "failed to get replication set for partition");
                return false;
            }
        };
        let flusher = self.as_flusher();
        let timeout = flusher.cfg.track_series_batch_timeout;
        let result = flusher
            .do_until_quorum(partition_id, &set, move |client, _instance| {
                let req = GetUsersCloseToLimitRequest {
                    partition: partition_id,
                };
                async move { client.get_users_close_to_limit(req, timeout).await }
            })
            .await;
        match result {
            Ok(resp) => {
                let mut guard = self.users_close_to_limits_mtx.write();
                let first = !guard.loaded;
                guard.users = resp.sorted_user_ids.clone();
                guard.loaded = true;
                drop(guard);
                self.users_close_to_limit_count
                    .set(resp.sorted_user_ids.len() as f64);
                self.users_close_to_limit_last_update_seconds
                    .set(unix_secs() as f64);
                debug!(
                    partition = resp.partition,
                    user_count = resp.sorted_user_ids.len(),
                    first,
                    "updated users close to limit cache"
                );
                true
            }
            Err(e) => {
                self.users_close_to_limit_update_failures.inc();
                error!(err = %e, "failed to get users close to limit from usage-tracker");
                false
            }
        }
    }

    pub async fn select_random_partition(&self) -> Option<(i32, ReplicationSet)> {
        let active = self.partition_ring.partition_ring().active_partition_ids();
        if active.is_empty() {
            return None;
        }
        let partition_id = active[rand::random::<usize>() % active.len()];
        self.partition_ring
            .get_replication_set_for_partition_and_operation(partition_id, TRACK_SERIES_OP)
            .ok()
            .map(|set| (partition_id, set))
    }

    pub fn pending_sync_count(&self, partition: i32) -> usize {
        self.sync_batcher.pending_count(partition)
    }

    pub async fn test_flush_sync(&self) {
        self.sync_batcher.flush_all(self.as_flusher()).await;
    }

    pub async fn test_flush_async(&self) {
        self.batcher.flush_all(self.as_flusher()).await;
    }

    pub fn batcher_len(&self) -> usize {
        self.batcher.len()
    }

    pub fn batcher_is_set(&self, partition: usize) -> bool {
        self.batcher
            .mtx
            .read()
            .get(partition)
            .is_some_and(|b| b.is_some())
    }

    pub fn grow_batchers(&self, partition: i32) {
        self.batcher.grow(partition);
    }

    pub fn batcher_ptr(&self) -> *const () {
        self.batcher.mtx.read().as_ptr() as *const ()
    }

    pub fn sync_flushes(&self) -> &CounterVec {
        &self.sync_batch_flushes
    }

    /// Test helper: install the flusher into every sync partition batcher so
    /// signal_flush can actually send.
    pub fn install_sync_flushers(&self) {
        for b in self.sync_batcher.mtx.read().iter().flatten() {
            let _ = b.flusher.set(self.as_flusher());
        }
    }
}

fn unix_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

struct ClientMetrics {
    track_series_duration: HistogramVec,
    users_close_to_limit_count: Gauge,
    users_close_to_limit_last_update_seconds: Gauge,
    users_close_to_limit_update_failures: Counter,
    batch_tracking_flushed_on_size_threshold: Counter,
    sync_batch_flushes: CounterVec,
    sync_batch_series_per_flush: Histogram,
}

impl ClientMetrics {
    fn new(registry: Option<&Registry>) -> Self {
        let track_series_duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_usage_tracker_client_track_series_duration_seconds",
                "Time taken to track all series in remote write request, eventually sharding the tracking among multiple usage-tracker instances.",
            )
            .buckets(prometheus::DEFAULT_BUCKETS.to_vec()),
            &["status_code"],
        )
        .unwrap_or_else(|_| {
            HistogramVec::new(HistogramOpts::new("invalid", "invalid"), &["status_code"])
                .expect("fallback histogram")
        });
        let users_close_to_limit_count = Gauge::with_opts(Opts::new(
            "cortex_usage_tracker_client_users_close_to_limit_count",
            "Number of users that are close to their series limit.",
        ))
        .unwrap_or_else(|_| Gauge::with_opts(Opts::new("invalid_g", "invalid")).expect("fallback"));
        let users_close_to_limit_last_update_seconds = Gauge::with_opts(Opts::new(
            "cortex_usage_tracker_client_users_close_to_limit_last_update_timestamp_seconds",
            "Unix timestamp of the last update to the users close to limit cache.",
        ))
        .unwrap_or_else(|_| {
            Gauge::with_opts(Opts::new("invalid_g2", "invalid")).expect("fallback")
        });
        let users_close_to_limit_update_failures = Counter::with_opts(Opts::new(
            "cortex_usage_tracker_client_users_close_to_limit_update_failures_total",
            "Total number of failed attempts to update the users close to limit cache.",
        ))
        .unwrap_or_else(|_| {
            Counter::with_opts(Opts::new("invalid_c", "invalid")).expect("fallback")
        });
        let batch_tracking_flushed_on_size_threshold = Counter::with_opts(Opts::new(
            "cortex_usage_tracker_client_batch_tracking_flushed_on_size_threshold_total",
            "Total number of times the batch tracking client flushed a batch due to exceeding the size threshold.",
        ))
        .unwrap_or_else(|_| {
            Counter::with_opts(Opts::new("invalid_c2", "invalid")).expect("fallback")
        });
        let sync_batch_flushes = CounterVec::new(
            Opts::new(
                "cortex_usage_tracker_client_sync_batch_flushes_total",
                "Total number of synchronous tracking batch flushes, by the trigger that caused the flush.",
            ),
            &["reason"],
        )
        .unwrap_or_else(|_| {
            CounterVec::new(Opts::new("invalid_cv", "invalid"), &["reason"]).expect("fallback")
        });
        sync_batch_flushes.with_label_values(&[SYNC_FLUSH_REASON_SIZE]);
        sync_batch_flushes.with_label_values(&[SYNC_FLUSH_REASON_LINGER]);
        let sync_batch_series_per_flush = Histogram::with_opts(HistogramOpts::new(
            "cortex_usage_tracker_client_sync_batch_series_per_flush",
            "Number of series sent in a single synchronous tracking batch flush.",
        ))
        .unwrap_or_else(|_| {
            Histogram::with_opts(HistogramOpts::new("invalid_h", "invalid")).expect("fallback")
        });
        if let Some(reg) = registry {
            let _ = reg.register(Box::new(track_series_duration.clone()));
            let _ = reg.register(Box::new(users_close_to_limit_count.clone()));
            let _ = reg.register(Box::new(users_close_to_limit_last_update_seconds.clone()));
            let _ = reg.register(Box::new(users_close_to_limit_update_failures.clone()));
            let _ = reg.register(Box::new(batch_tracking_flushed_on_size_threshold.clone()));
            let _ = reg.register(Box::new(sync_batch_flushes.clone()));
            let _ = reg.register(Box::new(sync_batch_series_per_flush.clone()));
        }
        Self {
            track_series_duration,
            users_close_to_limit_count,
            users_close_to_limit_last_update_seconds,
            users_close_to_limit_update_failures,
            batch_tracking_flushed_on_size_threshold,
            sync_batch_flushes,
            sync_batch_series_per_flush,
        }
    }
}

struct Batcher {
    max_series_per_batch: usize,
    delay: Duration,
    mtx: RwLock<Vec<Option<Arc<PartitionBatcher>>>>,
    stopping: Arc<AtomicBool>,
    inflight: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Batcher {
    fn new(max_series_per_batch: usize, delay: Duration) -> Self {
        Self {
            max_series_per_batch,
            delay,
            mtx: RwLock::new(vec![None; 64]),
            stopping: Arc::new(AtomicBool::new(false)),
            inflight: Mutex::new(Vec::new()),
        }
    }

    fn spawn_flush(self: &Arc<Self>, partition: i32, flusher: Arc<ClientFlusher>) {
        let batcher = Arc::clone(self);
        let handle = tokio::spawn(async move {
            batcher.flush_partition(partition, flusher).await;
        });
        let mut inflight = self.inflight.lock();
        inflight.retain(|h| !h.is_finished());
        inflight.push(handle);
    }

    async fn join_inflight(&self) {
        loop {
            let handles = std::mem::take(&mut *self.inflight.lock());
            if handles.is_empty() {
                return;
            }
            for handle in handles {
                let _ = handle.await;
            }
        }
    }

    fn track_series(&self, partition: i32, user_id: String, series: Vec<u64>) -> bool {
        if self.stopping.load(Ordering::Acquire) {
            return false;
        }
        let mut guard = self.mtx.write();
        let required = partition.max(0) as usize + 1;
        if guard.len() < required {
            guard.resize(required.next_power_of_two(), None);
        }
        let slot = &mut guard[partition as usize];
        if slot.is_none() {
            *slot = Some(Arc::new(PartitionBatcher::new(
                partition,
                self.max_series_per_batch,
                Arc::clone(&self.stopping),
            )));
        }
        let batcher = Arc::clone(slot.as_ref().expect("just initialized"));
        drop(guard);
        batcher.track_series(user_id, series)
    }

    fn grow(&self, partition: i32) {
        let required = partition.max(0) as usize + 1;
        let mut guard = self.mtx.write();
        if guard.len() < required {
            guard.resize(required.next_power_of_two(), None);
        }
    }

    fn len(&self) -> usize {
        self.mtx.read().len()
    }

    async fn flush_partition(&self, partition: i32, flusher: Arc<ClientFlusher>) {
        let batcher = self
            .mtx
            .read()
            .get(partition as usize)
            .and_then(|b| b.as_ref())
            .cloned();
        if let Some(b) = batcher {
            b.flush(flusher).await;
        }
    }

    async fn flush_all(&self, flusher: Arc<ClientFlusher>) {
        let batchers: Vec<_> = self.mtx.read().iter().flatten().cloned().collect();
        for b in batchers {
            b.flush(Arc::clone(&flusher)).await;
        }
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    async fn stop_and_flush(&self, flusher: Arc<ClientFlusher>) {
        self.stop();
        let batchers: Vec<_> = self.mtx.read().iter().flatten().cloned().collect();
        futures::future::join_all(batchers.iter().map(|b| b.flush(Arc::clone(&flusher)))).await;
        self.join_inflight().await;
    }
}

struct PartitionBatcher {
    partition: i32,
    mtx: Mutex<PartitionBatcherState>,
    max_series_per_batch: usize,
    stopping: Arc<AtomicBool>,
}

struct PartitionBatcherState {
    users: Vec<TrackSeriesBatchUser>,
    series_count: usize,
}

impl PartitionBatcher {
    fn new(partition: i32, max_series_per_batch: usize, stopping: Arc<AtomicBool>) -> Self {
        Self {
            partition,
            mtx: Mutex::new(PartitionBatcherState {
                users: Vec::new(),
                series_count: 0,
            }),
            max_series_per_batch,
            stopping,
        }
    }

    fn track_series(&self, user_id: String, series: Vec<u64>) -> bool {
        let mut st = self.mtx.lock();
        if self.stopping.load(Ordering::Acquire) {
            return false;
        }
        let len = series.len();
        st.users.push(TrackSeriesBatchUser {
            user_id,
            series_hashes: series,
        });
        st.series_count += len;
        self.max_series_per_batch > 0 && st.series_count >= self.max_series_per_batch
    }

    async fn flush(&self, flusher: Arc<ClientFlusher>) {
        let users = {
            let mut st = self.mtx.lock();
            if st.users.is_empty() {
                return;
            }
            st.series_count = 0;
            std::mem::take(&mut st.users)
        };
        match flusher.flush(self.partition_id(), users).await {
            Ok(rejections) => flusher.observe_rejections(&rejections),
            Err(e) => error!(err = %e, "failed to track series in partition batch"),
        }
    }

    fn partition_id(&self) -> i32 {
        self.partition
    }
}

struct SyncBatcher {
    max_series_per_batch: usize,
    delay: Duration,
    independent: bool,
    mtx: RwLock<Vec<Option<Arc<SyncPartitionBatcher>>>>,
    stopping: Arc<AtomicBool>,
    flusher: Arc<OnceLock<Arc<ClientFlusher>>>,
}

impl SyncBatcher {
    fn new(max_series_per_batch: usize, delay: Duration, independent: bool) -> Self {
        Self {
            max_series_per_batch,
            delay,
            independent,
            mtx: RwLock::new(vec![None; 64]),
            stopping: Arc::new(AtomicBool::new(false)),
            flusher: Arc::new(OnceLock::new()),
        }
    }

    fn set_flusher(&self, flusher: Arc<ClientFlusher>) {
        let _ = self.flusher.set(flusher);
        for b in self.mtx.read().iter().flatten() {
            let _ = b.flusher.set(
                self.flusher
                    .get()
                    .cloned()
                    .unwrap_or_else(|| unreachable!()),
            );
        }
    }

    fn track_series(
        &self,
        partition: i32,
        user_id: String,
        series: Vec<u64>,
    ) -> oneshot::Receiver<SyncResult> {
        let mut guard = self.mtx.write();
        let required = partition.max(0) as usize + 1;
        if guard.len() < required {
            guard.resize(required.next_power_of_two(), None);
        }
        let slot = &mut guard[partition as usize];
        if slot.is_none() {
            *slot = Some(Arc::new(SyncPartitionBatcher::new(
                partition,
                self.max_series_per_batch,
                self.delay,
                self.independent,
                Arc::clone(&self.stopping),
            )));
        }
        let batcher = Arc::clone(slot.as_ref().expect("just initialized"));
        if let Some(f) = self.flusher.get() {
            let _ = batcher.flusher.set(Arc::clone(f));
        }
        let was_empty = batcher.is_empty();
        let rx = batcher.track_series(user_id, series);
        let needs_flush = batcher.take_size_pending();
        drop(guard);
        if needs_flush {
            let b = Arc::clone(&batcher);
            tokio::spawn(async move {
                b.signal_flush(SYNC_FLUSH_REASON_SIZE).await;
            });
        } else if was_empty && self.independent {
            let b = Arc::clone(&batcher);
            let delay = self.delay;
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                b.signal_flush(SYNC_FLUSH_REASON_LINGER).await;
            });
        }
        rx
    }

    fn pending_count(&self, partition: i32) -> usize {
        self.mtx
            .read()
            .get(partition as usize)
            .and_then(|b| b.as_ref())
            .map(|b| b.pending_count())
            .unwrap_or(0)
    }

    async fn flush_all(&self, flusher: Arc<ClientFlusher>) {
        let batchers: Vec<_> = self.mtx.read().iter().flatten().cloned().collect();
        for b in batchers {
            b.flush_batch(Arc::clone(&flusher), SYNC_FLUSH_REASON_LINGER)
                .await;
        }
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        for b in self.mtx.read().iter().flatten() {
            b.drain();
        }
    }
}

struct SyncPartitionBatcher {
    partition: i32,
    mtx: Mutex<SyncPartitionState>,
    max_series_per_batch: usize,
    stopping: Arc<AtomicBool>,
    flusher: OnceLock<Arc<ClientFlusher>>,
    flush_lock: tokio::sync::Mutex<()>,
}

struct SyncPartitionState {
    requests: Vec<SyncRequest>,
    series_count: usize,
    stopped: bool,
    size_threshold_pending: bool,
}

struct SyncRequest {
    user_id: String,
    series: Vec<u64>,
    result: Option<oneshot::Sender<SyncResult>>,
}

impl SyncPartitionBatcher {
    fn new(
        partition: i32,
        max_series_per_batch: usize,
        _delay: Duration,
        _independent: bool,
        stopping: Arc<AtomicBool>,
    ) -> Self {
        Self {
            partition,
            mtx: Mutex::new(SyncPartitionState {
                requests: Vec::new(),
                series_count: 0,
                stopped: false,
                size_threshold_pending: false,
            }),
            max_series_per_batch,
            stopping,
            flusher: OnceLock::new(),
            flush_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn is_empty(&self) -> bool {
        self.mtx.lock().requests.is_empty()
    }

    fn track_series(&self, user_id: String, series: Vec<u64>) -> oneshot::Receiver<SyncResult> {
        let (tx, rx) = oneshot::channel();
        let mut st = self.mtx.lock();
        if st.stopped || self.stopping.load(Ordering::Acquire) {
            let _ = tx.send(Err("usage-tracker client is stopping".to_string()));
            return rx;
        }
        st.series_count += series.len();
        st.requests.push(SyncRequest {
            user_id,
            series,
            result: Some(tx),
        });
        if self.max_series_per_batch > 0 && st.series_count >= self.max_series_per_batch {
            st.size_threshold_pending = true;
        }
        rx
    }

    fn take_size_pending(&self) -> bool {
        std::mem::take(&mut self.mtx.lock().size_threshold_pending)
    }

    fn pending_count(&self) -> usize {
        self.mtx.lock().requests.len()
    }

    fn take_batch(&self, mark_stopped: bool) -> (Vec<SyncRequest>, String) {
        let mut st = self.mtx.lock();
        if mark_stopped {
            st.stopped = true;
        }
        let reason = if st.size_threshold_pending {
            SYNC_FLUSH_REASON_SIZE
        } else {
            SYNC_FLUSH_REASON_LINGER
        };
        st.size_threshold_pending = false;
        st.series_count = 0;
        (std::mem::take(&mut st.requests), reason.to_string())
    }

    fn drain(&self) {
        let _ = self.take_batch(true);
    }

    async fn signal_flush(self: &Arc<Self>, reason: &'static str) {
        let Some(flusher) = self.flusher.get().cloned() else {
            return;
        };
        self.flush_batch(flusher, reason).await;
    }

    async fn flush_batch(&self, flusher: Arc<ClientFlusher>, reason: &str) {
        let _guard = self.flush_lock.lock().await;
        let (requests, mut actual_reason) = self.take_batch(false);
        if requests.is_empty() {
            return;
        }
        if reason == SYNC_FLUSH_REASON_SIZE {
            actual_reason = SYNC_FLUSH_REASON_SIZE.to_string();
        }
        flusher
            .sync_batch_flushes
            .with_label_values(&[actual_reason.as_str()])
            .inc();
        let mut users = Vec::with_capacity(requests.len());
        let mut series_count = 0;
        for r in &requests {
            series_count += r.series.len();
            users.push(TrackSeriesBatchUser {
                user_id: r.user_id.clone(),
                series_hashes: r.series.clone(),
            });
        }
        flusher
            .sync_batch_series_per_flush
            .observe(series_count as f64);
        let result = flusher.flush(self.partition, users).await;
        deliver_results(requests, result);
    }
}

fn deliver_results(
    requests: Vec<SyncRequest>,
    result: Result<Vec<TrackSeriesBatchRejection>, String>,
) {
    let mut rejected_by_user: HashMap<String, Vec<u64>> = HashMap::new();
    match result {
        Ok(rejections) => {
            for rejection in rejections {
                for user in rejection.users {
                    rejected_by_user
                        .entry(user.user_id)
                        .or_default()
                        .extend(user.rejected_series_hashes);
                }
            }
        }
        Err(e) => {
            for mut req in requests {
                if let Some(tx) = req.result.take() {
                    let _ = tx.send(Err(e.clone()));
                }
            }
            return;
        }
    }
    for mut req in requests {
        let rejected = match rejected_by_user.get(&req.user_id) {
            Some(set) => req
                .series
                .iter()
                .filter(|h| set.contains(h))
                .copied()
                .collect(),
            None => Vec::new(),
        };
        if let Some(tx) = req.result.take() {
            let _ = tx.send(Ok(rejected));
        }
    }
}

async fn batch_flusher(batcher: Arc<Batcher>, stop: Arc<AtomicBool>, flusher: Arc<ClientFlusher>) {
    let mut interval = tokio::time::interval(batcher.delay);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = interval.tick() => batcher.flush_all(Arc::clone(&flusher)).await,
            _ = wait_atomic_bool(stop.clone()) => return,
        }
    }
}

async fn sync_flusher(
    batcher: Arc<SyncBatcher>,
    stop: Arc<AtomicBool>,
    flusher: Arc<ClientFlusher>,
) {
    let mut interval = tokio::time::interval(batcher.delay);
    interval.tick().await;
    loop {
        tokio::select! {
            _ = interval.tick() => batcher.flush_all(Arc::clone(&flusher)).await,
            _ = wait_atomic_bool(stop.clone()) => return,
        }
    }
}

async fn wait_atomic_bool(flag: Arc<AtomicBool>) {
    while !flag.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[allow(dead_code)]
fn _unused_box_future() -> Option<BoxFuture<'static, ()>> {
    None
}
