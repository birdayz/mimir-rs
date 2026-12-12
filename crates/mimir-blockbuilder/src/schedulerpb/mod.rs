//! Block-builder scheduler gRPC messages, service, and client.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/scheduler.proto
//! - github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/custom.go
//! - github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/client.go

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tracing::{info, warn};

/// Job identity (scheduler.proto JobKey).
#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub struct JobKey {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(int64, tag = "2")]
    pub epoch: i64,
}

/// Single-cluster offset range (scheduler.proto OffsetRange).
#[derive(Clone, Copy, PartialEq, Eq, Hash, prost::Message)]
pub struct OffsetRange {
    /// start_offset is inclusive.
    #[prost(int64, tag = "1")]
    pub start_offset: i64,
    /// end_offset is exclusive.
    #[prost(int64, tag = "2")]
    pub end_offset: i64,
}

/// Job payload (scheduler.proto JobSpec).
#[derive(Clone, PartialEq, prost::Message)]
pub struct JobSpec {
    #[prost(string, tag = "1")]
    pub topic: String,
    #[prost(int32, tag = "2")]
    pub partition: i32,
    /// Non-compartment mode: the single [start_offset, end_offset) range to consume.
    #[prost(int64, tag = "3")]
    pub start_offset: i64,
    #[prost(int64, tag = "4")]
    pub end_offset: i64,
    /// Compartment mode: one [start_offset, end_offset) range per cluster, keyed by cluster ID.
    #[prost(map = "int32, message", tag = "5")]
    pub offset_ranges: HashMap<i32, OffsetRange>,
}

#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct AssignJobRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AssignJobResponse {
    #[prost(message, optional, tag = "1")]
    pub key: Option<JobKey>,
    #[prost(message, optional, tag = "2")]
    pub spec: Option<JobSpec>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateJobRequest {
    #[prost(message, optional, tag = "1")]
    pub key: Option<JobKey>,
    #[prost(string, tag = "2")]
    pub worker_id: String,
    #[prost(message, optional, tag = "3")]
    pub spec: Option<JobSpec>,
    #[prost(bool, tag = "4")]
    pub complete: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct UpdateJobResponse {}

impl JobSpec {
    /// Ranges returns the offset ranges to consume keyed by cluster ID. In non-compartment mode,
    /// cluster ID is set to zero.
    pub fn ranges(&self) -> BTreeMap<i32, OffsetRange> {
        if !self.offset_ranges.is_empty() {
            return self.offset_ranges.iter().map(|(k, v)| (*k, *v)).collect();
        }
        BTreeMap::from([(
            0,
            OffsetRange {
                start_offset: self.start_offset,
                end_offset: self.end_offset,
            },
        )])
    }

    /// RangesString returns a compact, log-friendly rendering of the offset ranges.
    pub fn ranges_string(&self) -> String {
        if self.offset_ranges.is_empty() {
            return format!("[{},{})", self.start_offset, self.end_offset);
        }
        let mut clusters: Vec<i32> = self.offset_ranges.keys().copied().collect();
        clusters.sort_unstable();
        let mut out = String::new();
        for (i, cluster_id) in clusters.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            let r = self.offset_ranges[cluster_id];
            out.push_str(&format!(
                "{}:[{},{})",
                cluster_id, r.start_offset, r.end_offset
            ));
        }
        out
    }

    pub fn validate(
        &self,
        compartments_enabled: bool,
        num_compartments: usize,
    ) -> Result<(), String> {
        if compartments_enabled {
            if self.end_offset != 0 || self.start_offset != 0 {
                return Err(
                    "start/end_offsets should not be set when compartments is enabled".into(),
                );
            }
            if self.offset_ranges.is_empty() {
                return Err(
                    "offset_ranges should not be empty when compartments is enabled".into(),
                );
            }
            for id in self.offset_ranges.keys() {
                if *id < 0 || (*id as usize) >= num_compartments {
                    return Err(format!(
                        "invalid compartment id, expecting id between [0,{}) got: {}",
                        num_compartments, id
                    ));
                }
            }
        } else if !self.offset_ranges.is_empty() {
            return Err("offset_ranges should not be set when compartments is disabled".into());
        }
        Ok(())
    }
}

pub const SERVICE_NAME: &str = "schedulerpb.BlockBuilderScheduler";

/// Port of `schedulerpb.BlockBuilderSchedulerClient` (tonic-generated equivalent).
#[derive(Clone)]
pub struct BlockBuilderSchedulerClient<T> {
    inner: T,
}

#[async_trait::async_trait]
pub trait SchedulerServiceClient: Send + Sync + 'static {
    async fn assign_job(
        &self,
        request: AssignJobRequest,
    ) -> Result<AssignJobResponse, tonic::Status>;
    async fn update_job(
        &self,
        request: UpdateJobRequest,
    ) -> Result<UpdateJobResponse, tonic::Status>;
}

impl BlockBuilderSchedulerClient<tonic::transport::Channel> {
    pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
    where
        D: TryInto<tonic::transport::Endpoint>,
        D::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
        Ok(Self { inner: conn })
    }
}

impl<T> BlockBuilderSchedulerClient<T>
where
    T: tonic::client::GrpcService<tonic::body::BoxBody> + Clone + Send + Sync + 'static,
    T::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    T::ResponseBody: tonic::codegen::Body<Data = bytes::Bytes> + Send + 'static,
    <T::ResponseBody as tonic::codegen::Body>::Error:
        Into<Box<dyn std::error::Error + Send + Sync>> + Send,
{
    pub fn new(inner: T) -> Self {
        Self { inner }
    }

    #[allow(clippy::result_large_err)]
    pub async fn assign_job(
        &mut self,
        request: AssignJobRequest,
    ) -> Result<AssignJobResponse, tonic::Status> {
        let mut grpc = tonic::client::Grpc::new(self.inner.clone());
        grpc.ready()
            .await
            .map_err(|e| tonic::Status::unknown(format!("Service was not ready: {}", e.into())))?;
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(
            "/schedulerpb.BlockBuilderScheduler/AssignJob",
        );
        let mut req = tonic::Request::new(request);
        req.extensions_mut()
            .insert(tonic::GrpcMethod::new(SERVICE_NAME, "AssignJob"));
        grpc.unary(req, path, tonic::codec::ProstCodec::default())
            .await
            .map(|response| response.into_inner())
    }

    #[allow(clippy::result_large_err)]
    pub async fn update_job(
        &mut self,
        request: UpdateJobRequest,
    ) -> Result<UpdateJobResponse, tonic::Status> {
        let mut grpc = tonic::client::Grpc::new(self.inner.clone());
        grpc.ready()
            .await
            .map_err(|e| tonic::Status::unknown(format!("Service was not ready: {}", e.into())))?;
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(
            "/schedulerpb.BlockBuilderScheduler/UpdateJob",
        );
        let mut req = tonic::Request::new(request);
        req.extensions_mut()
            .insert(tonic::GrpcMethod::new(SERVICE_NAME, "UpdateJob"));
        grpc.unary(req, path, tonic::codec::ProstCodec::default())
            .await
            .map(|response| response.into_inner())
    }
}

/// Tonic-style server trait for schedulerpb.BlockBuilderScheduler.
#[async_trait::async_trait]
pub trait BlockBuilderSchedulerServer: Send + Sync + 'static {
    async fn assign_job(
        &self,
        request: tonic::Request<AssignJobRequest>,
    ) -> Result<tonic::Response<AssignJobResponse>, tonic::Status>;
    async fn update_job(
        &self,
        request: tonic::Request<UpdateJobRequest>,
    ) -> Result<tonic::Response<UpdateJobResponse>, tonic::Status>;
}

#[derive(Debug)]
pub struct BlockBuilderSchedulerGrpcServer<T> {
    inner: Arc<T>,
}

impl<T> BlockBuilderSchedulerGrpcServer<T> {
    pub fn new(inner: T) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }

    pub fn from_arc(inner: Arc<T>) -> Self {
        Self { inner }
    }
}

impl<T> tonic::server::NamedService for BlockBuilderSchedulerGrpcServer<T> {
    const NAME: &'static str = SERVICE_NAME;
}

impl<T, B> tonic::codegen::Service<tonic::codegen::http::Request<B>>
    for BlockBuilderSchedulerGrpcServer<T>
where
    T: BlockBuilderSchedulerServer,
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send,
{
    type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: tonic::codegen::http::Request<B>) -> Self::Future {
        let inner = self.inner.clone();
        match req.uri().path() {
            "/schedulerpb.BlockBuilderScheduler/AssignJob" => Box::pin(async move {
                let method = AssignJobSvc(inner);
                let codec = tonic::codec::ProstCodec::default();
                let mut grpc = tonic::server::Grpc::new(codec);
                let res = grpc.unary(method, req).await;
                Ok(res)
            }),
            "/schedulerpb.BlockBuilderScheduler/UpdateJob" => Box::pin(async move {
                let method = UpdateJobSvc(inner);
                let codec = tonic::codec::ProstCodec::default();
                let mut grpc = tonic::server::Grpc::new(codec);
                let res = grpc.unary(method, req).await;
                Ok(res)
            }),
            _ => Box::pin(async move { Ok(grpc_method_not_found_response()) }),
        }
    }
}

fn grpc_method_not_found_response() -> tonic::codegen::http::Response<tonic::body::BoxBody> {
    let mut response = tonic::codegen::http::Response::new(tonic::body::empty_body());
    let headers = response.headers_mut();
    headers.insert(
        tonic::codegen::http::header::CONTENT_TYPE,
        tonic::codegen::http::HeaderValue::from_static("application/grpc"),
    );
    headers.insert(
        tonic::Status::GRPC_STATUS,
        tonic::codegen::http::HeaderValue::from_static("12"),
    );
    response
}

struct AssignJobSvc<T: BlockBuilderSchedulerServer>(Arc<T>);

impl<T: BlockBuilderSchedulerServer> tonic::server::UnaryService<AssignJobRequest>
    for AssignJobSvc<T>
{
    type Response = AssignJobResponse;
    type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<AssignJobRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.assign_job(request).await })
    }
}

struct UpdateJobSvc<T: BlockBuilderSchedulerServer>(Arc<T>);

impl<T: BlockBuilderSchedulerServer> tonic::server::UnaryService<UpdateJobRequest>
    for UpdateJobSvc<T>
{
    type Response = UpdateJobResponse;
    type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<UpdateJobRequest>) -> Self::Future {
        let inner = Arc::clone(&self.0);
        Box::pin(async move { inner.update_job(request).await })
    }
}

/// Port of `schedulerpb.SchedulerClient`.
#[async_trait::async_trait]
pub trait SchedulerClient: Send + Sync {
    async fn run(&self, ctx: tokio::sync::watch::Receiver<bool>);
    async fn close(&self);
    async fn get_job(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String>;
    async fn complete_job(&self, key: JobKey) -> Result<(), String>;
    async fn fail_job(&self, key: JobKey) -> Result<(), String>;
}

#[derive(Clone)]
struct JobEntry {
    spec: JobSpec,
    complete: bool,
    forget_time: Option<Instant>,
}

pub struct SchedulerClientImpl<C: SchedulerServiceClient> {
    worker_id: String,
    update_interval: Duration,
    max_update_age: Duration,
    scheduler: Arc<C>,
    jobs: Arc<Mutex<HashMap<JobKey, JobEntry>>>,
    run_done: Arc<tokio::sync::Notify>,
    run_done_flag: Arc<std::sync::atomic::AtomicBool>,
}

impl<C: SchedulerServiceClient> SchedulerClientImpl<C> {
    #[doc(hidden)]
    pub fn jobs_snapshot_map(&self) -> HashMap<JobKey, (JobSpec, bool, Option<Instant>)> {
        self.jobs
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), (v.spec.clone(), v.complete, v.forget_time)))
            .collect()
    }

    #[doc(hidden)]
    pub fn set_forget_time_for_test(&self, key: &JobKey, time: Instant) -> bool {
        if let Some(job) = self.jobs.lock().get_mut(key) {
            job.forget_time = Some(time);
            return true;
        }
        false
    }

    pub fn new(
        worker_id: String,
        scheduler: C,
        update_interval: Duration,
        max_update_age: Duration,
    ) -> Result<Self, String> {
        if worker_id.is_empty() {
            return Err("workerID cannot be empty".into());
        }
        if update_interval.is_zero() {
            return Err("updateInterval must be positive".into());
        }
        if max_update_age.is_zero() {
            return Err("maxUpdateAge must be positive".into());
        }
        if max_update_age < update_interval * 2 {
            return Err("maxUpdateAge must be at least twice the updateInterval".into());
        }
        Ok(Self {
            worker_id,
            update_interval,
            max_update_age,
            scheduler: Arc::new(scheduler),
            jobs: Arc::new(Mutex::new(HashMap::new())),
            run_done: Arc::new(tokio::sync::Notify::new()),
            run_done_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    pub fn update_interval(&self) -> Duration {
        self.update_interval
    }

    pub fn max_update_age(&self) -> Duration {
        self.max_update_age
    }

    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    /// Snapshot of jobs, matching Go's snapshot().
    pub async fn snapshot(&self) -> HashMap<JobKey, (JobSpec, bool, Option<Instant>)> {
        self.jobs
            .lock()
            .iter()
            .map(|(k, v)| (k.clone(), (v.spec.clone(), v.complete, v.forget_time)))
            .collect()
    }

    /// Port of sendUpdates.
    pub async fn send_updates(&self, ctx: &tokio::sync::watch::Receiver<bool>) {
        let snapshot = self.snapshot().await;
        let scheduler = self.scheduler.clone();
        for (key, (spec, complete, _)) in snapshot {
            if *ctx.borrow() {
                return;
            }
            let req = UpdateJobRequest {
                key: Some(key.clone()),
                worker_id: self.worker_id.clone(),
                spec: Some(spec),
                complete,
            };
            if let Err(err) = scheduler.update_job(req).await {
                tracing::error!(job_id = %key.id, epoch = key.epoch, %err, "failed to update job");
            }
        }
    }

    /// Port of forgetOldJobs.
    pub async fn forget_old_jobs(&self) {
        let now = Instant::now();
        let mut jobs = self.jobs.lock();
        jobs.retain(|key, j| {
            let forget = j.forget_time.is_some_and(|t| now > t);
            if forget {
                info!(job_id = %key.id, epoch = key.epoch, "forgetting old job");
            }
            !forget
        });
    }
}

#[async_trait::async_trait]
impl<C: SchedulerServiceClient> SchedulerClient for SchedulerClientImpl<C> {
    async fn run(&self, mut ctx: tokio::sync::watch::Receiver<bool>) {
        let mut ticker = tokio::time::interval(self.update_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.send_updates(&ctx).await;
                    self.forget_old_jobs().await;
                }
                changed = ctx.changed() => {
                    if changed.is_err() || *ctx.borrow() { break; }
                }
            }
        }
        self.run_done_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.run_done.notify_waiters();
    }

    async fn close(&self) {
        if !self.run_done_flag.load(std::sync::atomic::Ordering::SeqCst) {
            self.run_done.notified().await;
        }
        let (_tx, rx) = tokio::sync::watch::channel(false);
        self.send_updates(&rx).await;
    }

    async fn get_job(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String> {
        let mut backoff = Duration::from_millis(100);
        let mut last_err = String::new();
        while !*ctx.borrow() {
            let scheduler = self.scheduler.clone();
            let response = tokio::select! {
                res = scheduler.assign_job(AssignJobRequest { worker_id: self.worker_id.clone() }) => res,
                _ = wait_for_cancel(ctx) => return Err(last_err),
            };
            match response {
                Err(err) => {
                    last_err = err.to_string();
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = wait_for_cancel(ctx) => return Err(last_err),
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
                Ok(response) => {
                    let key = response
                        .key
                        .ok_or_else(|| "assign response missing key".to_string())?;
                    let spec = response
                        .spec
                        .ok_or_else(|| "assign response missing spec".to_string())?;
                    info!(job_id = %key.id, epoch = key.epoch, spec = %spec.ranges_string(), "assigned job");
                    let mut jobs = self.jobs.lock();
                    if jobs.contains_key(&key) {
                        warn!(job_id = %key.id, epoch = key.epoch, "job already assigned");
                    }
                    jobs.insert(
                        key.clone(),
                        JobEntry {
                            spec: spec.clone(),
                            complete: false,
                            forget_time: None,
                        },
                    );
                    return Ok((key, spec));
                }
            }
        }
        Err(last_err)
    }

    async fn complete_job(&self, job_key: JobKey) -> Result<(), String> {
        info!(job_id = %job_key.id, epoch = job_key.epoch, "marking job as completed");
        let mut jobs = self.jobs.lock();
        let j = jobs
            .get_mut(&job_key)
            .ok_or_else(|| format!("job {} ({}) not found", job_key.id, job_key.epoch))?;
        if j.complete {
            return Ok(());
        }
        j.complete = true;
        j.forget_time = Some(Instant::now() + self.max_update_age);
        Ok(())
    }

    async fn fail_job(&self, job_key: JobKey) -> Result<(), String> {
        info!(job_id = %job_key.id, epoch = job_key.epoch, "marking job as failed");
        let mut jobs = self.jobs.lock();
        let j = jobs
            .get(&job_key)
            .ok_or_else(|| format!("job {} ({}) not found", job_key.id, job_key.epoch))?;
        if j.complete {
            return Ok(());
        }
        jobs.remove(&job_key);
        Ok(())
    }
}

async fn wait_for_cancel(ctx: &tokio::sync::watch::Receiver<bool>) {
    let mut ctx = ctx.clone();
    while !*ctx.borrow() {
        if ctx.changed().await.is_err() {
            return;
        }
    }
}

pub fn assert_scheduler_server<T: BlockBuilderSchedulerServer>() {}
