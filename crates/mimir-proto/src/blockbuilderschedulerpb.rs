//! Ported from github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/scheduler.proto, custom.go and client.go

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct JobKey {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(int64, tag = "2")]
    pub epoch: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct JobSpec {
    #[prost(string, tag = "1")]
    pub topic: String,
    #[prost(int32, tag = "2")]
    pub partition: i32,
    #[prost(int64, tag = "3")]
    pub start_offset: i64,
    #[prost(int64, tag = "4")]
    pub end_offset: i64,
    #[prost(map = "int32, message", tag = "5")]
    pub offset_ranges: std::collections::HashMap<i32, crate::blockbuilderschedulerpb::OffsetRange>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct OffsetRange {
    #[prost(int64, tag = "1")]
    pub start_offset: i64,
    #[prost(int64, tag = "2")]
    pub end_offset: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AssignJobRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AssignJobResponse {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::blockbuilderschedulerpb::JobKey>,
    #[prost(message, optional, tag = "2")]
    pub spec: Option<crate::blockbuilderschedulerpb::JobSpec>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateJobRequest {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::blockbuilderschedulerpb::JobKey>,
    #[prost(string, tag = "2")]
    pub worker_id: String,
    #[prost(message, optional, tag = "3")]
    pub spec: Option<crate::blockbuilderschedulerpb::JobSpec>,
    #[prost(bool, tag = "4")]
    pub complete: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateJobResponse {}

impl JobSpec {
    /// Ported from `JobSpec.Ranges` in `blockbuilder/schedulerpb/custom.go`.
    pub fn ranges(&self) -> std::collections::HashMap<i32, OffsetRange> {
        if !self.offset_ranges.is_empty() {
            return self.offset_ranges.clone();
        }
        std::collections::HashMap::from([(
            0,
            OffsetRange {
                start_offset: self.start_offset,
                end_offset: self.end_offset,
            },
        )])
    }

    /// Ported from `JobSpec.RangesString`.
    pub fn ranges_string(&self) -> String {
        if self.offset_ranges.is_empty() {
            return format!("[{},{})", self.start_offset, self.end_offset);
        }
        let mut clusters: Vec<i32> = self.offset_ranges.keys().copied().collect();
        clusters.sort_unstable();
        let mut out = String::new();
        for (i, cluster_id) in clusters.into_iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            let range = &self.offset_ranges[&cluster_id];
            out.push_str(&format!(
                "{}:[{},{})",
                cluster_id, range.start_offset, range.end_offset
            ));
        }
        out
    }

    /// Ported from `JobSpec.Validate`.
    pub fn validate(
        &self,
        compartments_enabled: bool,
        num_compartments: usize,
    ) -> Result<(), String> {
        if compartments_enabled {
            if self.end_offset != 0 || self.start_offset != 0 {
                return Err(
                    "start/end_offsets should not be set when compartments is enabled".to_string(),
                );
            }
            if self.offset_ranges.is_empty() {
                return Err(
                    "offset_ranges should not be empty when compartments is enabled".to_string(),
                );
            }
            for id in self.offset_ranges.keys() {
                if *id < 0 || (*id as usize) >= num_compartments {
                    return Err(format!(
                        "invalid compartment id, expecting id between [0,{num_compartments}) got: {id}"
                    ));
                }
            }
        } else if !self.offset_ranges.is_empty() {
            return Err(
                "offset_ranges should not be set when compartments is disabled".to_string(),
            );
        }
        Ok(())
    }
}

/// Ported from `SchedulerClient` in `blockbuilder/schedulerpb/client.go`.
pub trait SchedulerClient {
    fn get_job(&mut self) -> Result<(JobKey, JobSpec), String>;
    fn complete_job(&mut self, key: &JobKey) -> Result<(), String>;
    fn fail_job(&mut self, key: &JobKey) -> Result<(), String>;
    fn send_updates(&mut self);
    fn forget_old_jobs(&mut self);
}

/// Abstraction over the generated `BlockBuilderScheduler` gRPC service.
pub trait SchedulerService {
    fn assign_job(&mut self, request: &AssignJobRequest) -> Result<AssignJobResponse, String>;
    fn update_job(&mut self, request: &UpdateJobRequest) -> Result<(), String>;
    fn updates(&self) -> &[UpdateJobRequest] {
        &[]
    }
}

#[derive(Clone, Debug)]
struct TrackedJob {
    spec: JobSpec,
    complete: bool,
    forget_time_ms: Option<i64>,
}

/// Ported from `schedulerClient` in `blockbuilder/schedulerpb/client.go`.
pub struct BlockBuilderSchedulerClientImpl<S: SchedulerService> {
    worker_id: String,
    update_interval_ms: u64,
    max_update_age_ms: u64,
    scheduler: S,
    jobs: std::collections::HashMap<(String, i64), TrackedJob>,
}

impl<S: SchedulerService> BlockBuilderSchedulerClientImpl<S> {
    pub fn new(
        worker_id: impl Into<String>,
        scheduler: S,
        update_interval: std::time::Duration,
        max_update_age: std::time::Duration,
    ) -> Result<Self, String> {
        let worker_id = worker_id.into();
        if worker_id.is_empty() {
            return Err("workerID cannot be empty".to_string());
        }
        if update_interval.is_zero() {
            return Err("updateInterval must be positive".to_string());
        }
        if max_update_age.is_zero() {
            return Err("maxUpdateAge must be positive".to_string());
        }
        if max_update_age < update_interval * 2 {
            return Err("maxUpdateAge must be at least twice the updateInterval".to_string());
        }
        Ok(Self {
            worker_id,
            update_interval_ms: update_interval.as_millis() as u64,
            max_update_age_ms: max_update_age.as_millis() as u64,
            scheduler,
            jobs: std::collections::HashMap::new(),
        })
    }

    pub fn update_interval_ms(&self) -> u64 {
        self.update_interval_ms
    }

    pub fn job_count(&self) -> usize {
        self.jobs.len()
    }

    pub fn updates(&self) -> &[UpdateJobRequest] {
        self.scheduler.updates()
    }

    fn now_ms() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    }

    pub fn complete_job_with_forget_time(
        &mut self,
        key: &JobKey,
        forget_time_ms: i64,
    ) -> Result<(), String> {
        self.complete_job(key)?;
        if let Some(job) = self.jobs.get_mut(&(key.id.clone(), key.epoch)) {
            job.forget_time_ms = Some(forget_time_ms);
        }
        Ok(())
    }
}

impl<S: SchedulerService> SchedulerClient for BlockBuilderSchedulerClientImpl<S> {
    fn get_job(&mut self) -> Result<(JobKey, JobSpec), String> {
        let response = self.scheduler.assign_job(&AssignJobRequest {
            worker_id: self.worker_id.clone(),
        })?;
        let key = response.key.unwrap_or(JobKey {
            id: String::new(),
            epoch: 0,
        });
        let spec = response.spec.unwrap_or(JobSpec {
            topic: String::new(),
            partition: 0,
            start_offset: 0,
            end_offset: 0,
            offset_ranges: std::collections::HashMap::new(),
        });
        self.jobs.insert(
            (key.id.clone(), key.epoch),
            TrackedJob {
                spec: spec.clone(),
                complete: false,
                forget_time_ms: None,
            },
        );
        Ok((key, spec))
    }

    fn complete_job(&mut self, key: &JobKey) -> Result<(), String> {
        let Some(job) = self.jobs.get_mut(&(key.id.clone(), key.epoch)) else {
            return Err(format!("job {} ({}) not found", key.id, key.epoch));
        };
        if job.complete {
            return Ok(());
        }
        job.complete = true;
        job.forget_time_ms = Some(Self::now_ms() + self.max_update_age_ms as i64);
        Ok(())
    }

    fn fail_job(&mut self, key: &JobKey) -> Result<(), String> {
        let Some(job) = self.jobs.get(&(key.id.clone(), key.epoch)) else {
            return Err(format!("job {} ({}) not found", key.id, key.epoch));
        };
        if job.complete {
            return Ok(());
        }
        self.jobs.remove(&(key.id.clone(), key.epoch));
        Ok(())
    }

    fn send_updates(&mut self) {
        let snapshot: Vec<((String, i64), JobSpec, bool)> = self
            .jobs
            .iter()
            .map(|(key, job)| (key.clone(), job.spec.clone(), job.complete))
            .collect();
        for ((id, epoch), spec, complete) in snapshot {
            let request = UpdateJobRequest {
                key: Some(JobKey { id, epoch }),
                worker_id: self.worker_id.clone(),
                spec: Some(spec),
                complete,
            };
            let _ = self.scheduler.update_job(&request);
        }
    }

    fn forget_old_jobs(&mut self) {
        let now = Self::now_ms();
        self.jobs.retain(|_, job| match job.forget_time_ms {
            Some(forget_time) => now <= forget_time,
            None => true,
        });
    }
}

/// Generated-equivalent Tonic gRPC client for schedulerpb.BlockBuilderScheduler.
pub mod block_builder_scheduler_client {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::let_unit_value,
        clippy::result_large_err
    )]
    use tonic::codegen::http::Uri;
    use tonic::codegen::*;

    #[derive(Debug, Clone)]
    pub struct BlockBuilderSchedulerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl BlockBuilderSchedulerClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> BlockBuilderSchedulerClient<T>
    where
        T: tonic::client::GrpcService<tonic::body::BoxBody>,
        T::Error: Into<StdError>,
        T::ResponseBody: Body<Data = Bytes> + std::marker::Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + std::marker::Send,
    {
        pub fn new(inner: T) -> Self {
            let inner = tonic::client::Grpc::new(inner);
            Self { inner }
        }

        pub fn with_origin(inner: T, origin: Uri) -> Self {
            let inner = tonic::client::Grpc::with_origin(inner, origin);
            Self { inner }
        }

        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.send_compressed(encoding);
            self
        }

        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.accept_compressed(encoding);
            self
        }

        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_decoding_message_size(limit);
            self
        }

        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_encoding_message_size(limit);
            self
        }

        pub async fn assign_job(
            &mut self,
            request: impl tonic::IntoRequest<crate::blockbuilderschedulerpb::AssignJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::blockbuilderschedulerpb::AssignJobResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/schedulerpb.BlockBuilderScheduler/AssignJob",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "schedulerpb.BlockBuilderScheduler",
                "AssignJob",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn update_job(
            &mut self,
            request: impl tonic::IntoRequest<crate::blockbuilderschedulerpb::UpdateJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::blockbuilderschedulerpb::UpdateJobResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/schedulerpb.BlockBuilderScheduler/UpdateJob",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "schedulerpb.BlockBuilderScheduler",
                "UpdateJob",
            ));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for schedulerpb.BlockBuilderScheduler.
pub mod block_builder_scheduler_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait BlockBuilderScheduler: std::marker::Send + std::marker::Sync + 'static {
        async fn assign_job(
            &self,
            request: tonic::Request<crate::blockbuilderschedulerpb::AssignJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::blockbuilderschedulerpb::AssignJobResponse>,
            tonic::Status,
        >;
        async fn update_job(
            &self,
            request: tonic::Request<crate::blockbuilderschedulerpb::UpdateJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::blockbuilderschedulerpb::UpdateJobResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct BlockBuilderSchedulerServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> BlockBuilderSchedulerServer<T> {
        pub fn new(inner: T) -> Self {
            Self::from_arc(Arc::new(inner))
        }

        pub fn from_arc(inner: Arc<T>) -> Self {
            Self {
                inner,
                accept_compression_encodings: Default::default(),
                send_compression_encodings: Default::default(),
                max_decoding_message_size: None,
                max_encoding_message_size: None,
            }
        }

        pub fn with_interceptor<F>(inner: T, interceptor: F) -> InterceptedService<Self, F>
        where
            F: tonic::service::Interceptor,
        {
            InterceptedService::new(Self::new(inner), interceptor)
        }

        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.accept_compression_encodings.enable(encoding);
            self
        }

        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.send_compression_encodings.enable(encoding);
            self
        }

        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.max_decoding_message_size = Some(limit);
            self
        }

        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.max_encoding_message_size = Some(limit);
            self
        }
    }

    impl<T, B> tonic::codegen::Service<http::Request<B>> for BlockBuilderSchedulerServer<T>
    where
        T: BlockBuilderScheduler,
        B: Body + std::marker::Send + 'static,
        B::Error: Into<StdError> + std::marker::Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            match req.uri().path() {
                "/schedulerpb.BlockBuilderScheduler/AssignJob" => {
                    struct BlockBuilderSchedulerSvc<T: BlockBuilderScheduler>(pub Arc<T>);
                    impl<T: BlockBuilderScheduler>
                        tonic::server::UnaryService<
                            crate::blockbuilderschedulerpb::AssignJobRequest,
                        > for BlockBuilderSchedulerSvc<T>
                    {
                        type Response = crate::blockbuilderschedulerpb::AssignJobResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::blockbuilderschedulerpb::AssignJobRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as BlockBuilderScheduler>::assign_job(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = Arc::clone(&self.inner);
                    let fut = async move {
                        let method = BlockBuilderSchedulerSvc(inner);
                        let codec = tonic::codec::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/schedulerpb.BlockBuilderScheduler/UpdateJob" => {
                    struct BlockBuilderSchedulerSvc<T: BlockBuilderScheduler>(pub Arc<T>);
                    impl<T: BlockBuilderScheduler>
                        tonic::server::UnaryService<
                            crate::blockbuilderschedulerpb::UpdateJobRequest,
                        > for BlockBuilderSchedulerSvc<T>
                    {
                        type Response = crate::blockbuilderschedulerpb::UpdateJobResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::blockbuilderschedulerpb::UpdateJobRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as BlockBuilderScheduler>::update_job(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = Arc::clone(&self.inner);
                    let fut = async move {
                        let method = BlockBuilderSchedulerSvc(inner);
                        let codec = tonic::codec::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                _ => Box::pin(async move {
                    let mut response = http::Response::new(empty_body());
                    let headers = response.headers_mut();
                    headers.insert(
                        tonic::Status::GRPC_STATUS,
                        (tonic::Code::Unimplemented as i32).into(),
                    );
                    headers.insert(
                        http::header::CONTENT_TYPE,
                        tonic::metadata::GRPC_CONTENT_TYPE,
                    );
                    Ok(response)
                }),
            }
        }
    }

    impl<T> Clone for BlockBuilderSchedulerServer<T> {
        fn clone(&self) -> Self {
            let inner = Arc::clone(&self.inner);
            Self {
                inner,
                accept_compression_encodings: self.accept_compression_encodings,
                send_compression_encodings: self.send_compression_encodings,
                max_decoding_message_size: self.max_decoding_message_size,
                max_encoding_message_size: self.max_encoding_message_size,
            }
        }
    }

    impl<T> tonic::server::NamedService for BlockBuilderSchedulerServer<T> {
        const NAME: &'static str = "schedulerpb.BlockBuilderScheduler";
    }
}
