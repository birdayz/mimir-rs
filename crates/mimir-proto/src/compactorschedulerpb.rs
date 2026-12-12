//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb/compactorscheduler.proto

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum JobType {
    JOB_TYPE_UNKNOWN = 0,
    JOB_TYPE_COMPACTION = 1,
    JOB_TYPE_PLANNING = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum UpdateType {
    UPDATE_TYPE_UNKNOWN = 0,
    UPDATE_TYPE_IN_PROGRESS = 1,
    UPDATE_TYPE_COMPLETE = 2,
    UPDATE_TYPE_REASSIGN = 3,
    UPDATE_TYPE_ABANDON = 4,
    UPDATE_TYPE_INTERRUPTED_REASSIGN = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum StoredJobStatus {
    STORED_JOB_STATUS_UNKNOWN = 0,
    STORED_JOB_STATUS_AVAILABLE = 1,
    STORED_JOB_STATUS_LEASED = 2,
    STORED_JOB_STATUS_COMPLETE = 3,
}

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
    pub tenant: String,
    #[prost(message, optional, tag = "2")]
    pub job: Option<crate::compactorschedulerpb::CompactionJob>,
    #[prost(enumeration = "crate::compactorschedulerpb::JobType", tag = "3")]
    pub job_type: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct CompactionJob {
    #[prost(bytes, repeated, tag = "1")]
    pub block_ids: Vec<Vec<u8>>,
    #[prost(bool, tag = "2")]
    pub split: bool,
    #[prost(uint64, tag = "3")]
    pub total_blocks_bytes: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LaneRequest {
    #[prost(enumeration = "crate::compactorschedulerpb::JobType", tag = "1")]
    pub job_type: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LeaseJobRequest {
    #[prost(string, tag = "1")]
    pub worker_id: String,
    #[prost(message, repeated, tag = "2")]
    pub lane_requests: Vec<crate::compactorschedulerpb::LaneRequest>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct LeaseJobResponse {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::compactorschedulerpb::JobKey>,
    #[prost(message, optional, tag = "2")]
    pub spec: Option<crate::compactorschedulerpb::JobSpec>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PlannedCompactionJob {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(message, optional, tag = "2")]
    pub job: Option<crate::compactorschedulerpb::CompactionJob>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PlannedJobsRequest {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::compactorschedulerpb::JobKey>,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(message, repeated, tag = "3")]
    pub jobs: Vec<crate::compactorschedulerpb::PlannedCompactionJob>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PlannedJobsResponse {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdatePlanJobRequest {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::compactorschedulerpb::JobKey>,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(enumeration = "crate::compactorschedulerpb::UpdateType", tag = "3")]
    pub update: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateCompactionJobRequest {
    #[prost(message, optional, tag = "1")]
    pub key: Option<crate::compactorschedulerpb::JobKey>,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(enumeration = "crate::compactorschedulerpb::UpdateType", tag = "3")]
    pub update: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateJobResponse {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StoredJobInfo {
    #[prost(int64, tag = "1")]
    pub creation_time: i64,
    #[prost(
        enumeration = "crate::compactorschedulerpb::StoredJobStatus",
        tag = "2"
    )]
    pub status: i32,
    #[prost(int64, tag = "3")]
    pub status_time: i64,
    #[prost(int32, tag = "4")]
    pub num_leases: i32,
    #[prost(int64, tag = "5")]
    pub epoch: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct StoredCompactionJob {
    #[prost(message, optional, tag = "1")]
    pub info: Option<crate::compactorschedulerpb::StoredJobInfo>,
    #[prost(message, optional, tag = "2")]
    pub job: Option<crate::compactorschedulerpb::CompactionJob>,
    #[prost(uint32, tag = "3")]
    pub order: u32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PersistenceMetadata {
    #[prost(uint32, tag = "1")]
    pub shard_count: u32,
    #[prost(int64, tag = "2")]
    pub creation_time: i64,
}

/// Generated-equivalent Tonic gRPC client for compactorschedulerpb.CompactorScheduler.
pub mod compactor_scheduler_client {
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
    pub struct CompactorSchedulerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl CompactorSchedulerClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> CompactorSchedulerClient<T>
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

        pub async fn lease_job(
            &mut self,
            request: impl tonic::IntoRequest<crate::compactorschedulerpb::LeaseJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::LeaseJobResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/compactorschedulerpb.CompactorScheduler/LeaseJob",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "compactorschedulerpb.CompactorScheduler",
                "LeaseJob",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn planned_jobs(
            &mut self,
            request: impl tonic::IntoRequest<crate::compactorschedulerpb::PlannedJobsRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::PlannedJobsResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/compactorschedulerpb.CompactorScheduler/PlannedJobs",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "compactorschedulerpb.CompactorScheduler",
                "PlannedJobs",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn update_plan_job(
            &mut self,
            request: impl tonic::IntoRequest<crate::compactorschedulerpb::UpdatePlanJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::UpdateJobResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/compactorschedulerpb.CompactorScheduler/UpdatePlanJob",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "compactorschedulerpb.CompactorScheduler",
                "UpdatePlanJob",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn update_compaction_job(
            &mut self,
            request: impl tonic::IntoRequest<crate::compactorschedulerpb::UpdateCompactionJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::UpdateJobResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/compactorschedulerpb.CompactorScheduler/UpdateCompactionJob",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "compactorschedulerpb.CompactorScheduler",
                "UpdateCompactionJob",
            ));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for compactorschedulerpb.CompactorScheduler.
pub mod compactor_scheduler_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait CompactorScheduler: std::marker::Send + std::marker::Sync + 'static {
        async fn lease_job(
            &self,
            request: tonic::Request<crate::compactorschedulerpb::LeaseJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::LeaseJobResponse>,
            tonic::Status,
        >;
        async fn planned_jobs(
            &self,
            request: tonic::Request<crate::compactorschedulerpb::PlannedJobsRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::PlannedJobsResponse>,
            tonic::Status,
        >;
        async fn update_plan_job(
            &self,
            request: tonic::Request<crate::compactorschedulerpb::UpdatePlanJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::UpdateJobResponse>,
            tonic::Status,
        >;
        async fn update_compaction_job(
            &self,
            request: tonic::Request<crate::compactorschedulerpb::UpdateCompactionJobRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::compactorschedulerpb::UpdateJobResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct CompactorSchedulerServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> CompactorSchedulerServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for CompactorSchedulerServer<T>
    where
        T: CompactorScheduler,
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
                "/compactorschedulerpb.CompactorScheduler/LeaseJob" => {
                    struct CompactorSchedulerSvc<T: CompactorScheduler>(pub Arc<T>);
                    impl<T: CompactorScheduler>
                        tonic::server::UnaryService<crate::compactorschedulerpb::LeaseJobRequest>
                        for CompactorSchedulerSvc<T>
                    {
                        type Response = crate::compactorschedulerpb::LeaseJobResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::compactorschedulerpb::LeaseJobRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CompactorScheduler>::lease_job(&inner, request).await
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
                        let method = CompactorSchedulerSvc(inner);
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
                "/compactorschedulerpb.CompactorScheduler/PlannedJobs" => {
                    struct CompactorSchedulerSvc<T: CompactorScheduler>(pub Arc<T>);
                    impl<T: CompactorScheduler>
                        tonic::server::UnaryService<crate::compactorschedulerpb::PlannedJobsRequest>
                        for CompactorSchedulerSvc<T>
                    {
                        type Response = crate::compactorschedulerpb::PlannedJobsResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::compactorschedulerpb::PlannedJobsRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CompactorScheduler>::planned_jobs(&inner, request).await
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
                        let method = CompactorSchedulerSvc(inner);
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
                "/compactorschedulerpb.CompactorScheduler/UpdatePlanJob" => {
                    struct CompactorSchedulerSvc<T: CompactorScheduler>(pub Arc<T>);
                    impl<T: CompactorScheduler>
                        tonic::server::UnaryService<
                            crate::compactorschedulerpb::UpdatePlanJobRequest,
                        > for CompactorSchedulerSvc<T>
                    {
                        type Response = crate::compactorschedulerpb::UpdateJobResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::compactorschedulerpb::UpdatePlanJobRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CompactorScheduler>::update_plan_job(&inner, request).await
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
                        let method = CompactorSchedulerSvc(inner);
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
                "/compactorschedulerpb.CompactorScheduler/UpdateCompactionJob" => {
                    struct CompactorSchedulerSvc<T: CompactorScheduler>(pub Arc<T>);
                    impl<T: CompactorScheduler>
                        tonic::server::UnaryService<
                            crate::compactorschedulerpb::UpdateCompactionJobRequest,
                        > for CompactorSchedulerSvc<T>
                    {
                        type Response = crate::compactorschedulerpb::UpdateJobResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::compactorschedulerpb::UpdateCompactionJobRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as CompactorScheduler>::update_compaction_job(&inner, request)
                                    .await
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
                        let method = CompactorSchedulerSvc(inner);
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

    impl<T> Clone for CompactorSchedulerServer<T> {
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

    impl<T> tonic::server::NamedService for CompactorSchedulerServer<T> {
        const NAME: &'static str = "compactorschedulerpb.CompactorScheduler";
    }
}
