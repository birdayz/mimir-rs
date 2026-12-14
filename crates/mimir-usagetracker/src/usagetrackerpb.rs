//! gRPC wire types for the usage tracker.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerpb/usagetracker.proto

#![allow(clippy::result_large_err)]

use mimir_common::compartments::parse_tenant_id_with_metadata;
use mimir_common::tenant::TenantError;
use tonic::codegen::http;

pub const SERVICE_NAME: &str = "usagetrackerpb.UsageTracker";

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchUser {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(uint64, repeated, packed = "true", tag = "2")]
    pub series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchPartition {
    #[prost(int32, tag = "1")]
    pub partition: i32,
    #[prost(message, repeated, tag = "2")]
    pub users: Vec<TrackSeriesBatchUser>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchRequest {
    #[prost(message, repeated, tag = "1")]
    pub partitions: Vec<TrackSeriesBatchPartition>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchRejectionUser {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(uint64, repeated, packed = "true", tag = "2")]
    pub rejected_series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchRejection {
    #[prost(int32, tag = "1")]
    pub partition: i32,
    #[prost(message, repeated, tag = "2")]
    pub users: Vec<TrackSeriesBatchRejectionUser>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct TrackSeriesBatchResponse {
    #[prost(message, repeated, tag = "1")]
    pub rejections: Vec<TrackSeriesBatchRejection>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SeriesCreatedEvent {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
    #[prost(uint64, repeated, packed = "true", tag = "3")]
    pub series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SnapshotRecord {
    #[prost(int64, tag = "1")]
    pub timestamp: i64,
    #[prost(string, repeated, tag = "2")]
    pub filenames: Vec<String>,
    #[prost(int64, tag = "3")]
    pub last_event_offset_published_before_snapshot: i64,
    #[prost(int64, tag = "4")]
    pub last_snapshot_event_offset: i64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SnapshotEvent {
    #[prost(int64, tag = "1")]
    pub timestamp: i64,
    #[prost(string, tag = "2")]
    pub filename: String,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SnapshotFile {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub data: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct GetUsersCloseToLimitRequest {
    #[prost(int32, tag = "1")]
    pub partition: i32,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct GetUsersCloseToLimitResponse {
    #[prost(string, repeated, tag = "1")]
    pub sorted_user_ids: Vec<String>,
    #[prost(int32, tag = "2")]
    pub partition: i32,
}

pub fn validate_tenant_id(user_id: &str) -> Result<(), TenantError> {
    parse_tenant_id_with_metadata(user_id).map(|_| ())
}

pub mod usage_tracker_client {
    use super::*;

    #[derive(Debug, Clone)]
    pub struct UsageTrackerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl<T> UsageTrackerClient<T>
    where
        T: tonic::client::GrpcService<tonic::body::BoxBody>,
        T::Error: Into<tonic::codegen::StdError>,
        T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
    {
        pub fn new(channel: T) -> Self {
            let inner = tonic::client::Grpc::new(channel);
            Self { inner }
        }

        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_decoding_message_size(limit);
            self
        }

        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_encoding_message_size(limit);
            self
        }

        pub async fn track_series_batch(
            &mut self,
            request: impl tonic::IntoRequest<TrackSeriesBatchRequest>,
        ) -> Result<tonic::Response<TrackSeriesBatchResponse>, tonic::Status> {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    let e: tonic::codegen::StdError = e.into();
                    tonic::Status::unknown(format!("service was not ready: {}", e))
                })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch",
            );
            let req = request.into_request();
            self.inner.unary(req, path, codec).await
        }

        pub async fn get_users_close_to_limit(
            &mut self,
            request: impl tonic::IntoRequest<GetUsersCloseToLimitRequest>,
        ) -> Result<tonic::Response<GetUsersCloseToLimitResponse>, tonic::Status> {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    let e: tonic::codegen::StdError = e.into();
                    tonic::Status::unknown(format!("service was not ready: {}", e))
                })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/usagetrackerpb.UsageTracker/GetUsersCloseToLimit",
            );
            let req = request.into_request();
            self.inner.unary(req, path, codec).await
        }
    }
}

pub mod usage_tracker_server {
    use super::*;
    use std::sync::Arc;
    use tonic::server::NamedService;

    #[async_trait::async_trait]
    pub trait UsageTracker: Send + Sync + 'static {
        async fn track_series_batch(
            &self,
            request: tonic::Request<TrackSeriesBatchRequest>,
        ) -> Result<tonic::Response<TrackSeriesBatchResponse>, tonic::Status>;
        async fn get_users_close_to_limit(
            &self,
            request: tonic::Request<GetUsersCloseToLimitRequest>,
        ) -> Result<tonic::Response<GetUsersCloseToLimitResponse>, tonic::Status>;
    }

    pub struct UsageTrackerServer<T: UsageTracker> {
        inner: Arc<T>,
    }

    impl<T: UsageTracker> UsageTrackerServer<T> {
        pub fn new(inner: T) -> Self {
            Self {
                inner: Arc::new(inner),
            }
        }

        pub fn from_arc(inner: Arc<T>) -> Self {
            Self { inner }
        }
    }

    impl<T: UsageTracker> Clone for UsageTrackerServer<T> {
        fn clone(&self) -> Self {
            Self {
                inner: Arc::clone(&self.inner),
            }
        }
    }

    impl<T: UsageTracker> NamedService for UsageTrackerServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }

    impl<T, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for UsageTrackerServer<T>
    where
        T: UsageTracker,
        B: tonic::codegen::Body + Send + 'static,
        B::Error: Into<tonic::codegen::StdError> + Send + 'static,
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
            let inner = Arc::clone(&self.inner);
            match req.uri().path() {
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch" => Box::pin(async move {
                    let method = TrackSeriesBatchSvc(inner);
                    let codec = tonic::codec::ProstCodec::default();
                    let mut grpc = tonic::server::Grpc::new(codec)
                        .max_decoding_message_size(usize::MAX)
                        .max_encoding_message_size(usize::MAX);
                    let res = grpc.unary(method, req).await;
                    Ok(res)
                }),
                "/usagetrackerpb.UsageTracker/GetUsersCloseToLimit" => Box::pin(async move {
                    let method = GetUsersCloseToLimitSvc(inner);
                    let codec = tonic::codec::ProstCodec::default();
                    let mut grpc = tonic::server::Grpc::new(codec)
                        .max_decoding_message_size(usize::MAX)
                        .max_encoding_message_size(usize::MAX);
                    let res = grpc.unary(method, req).await;
                    Ok(res)
                }),
                _ => Box::pin(async move {
                    let mut response =
                        tonic::codegen::http::Response::new(tonic::body::empty_body());
                    let headers = response.headers_mut();
                    headers.insert(
                        tonic::codegen::http::header::CONTENT_TYPE,
                        tonic::codegen::http::HeaderValue::from_static("application/grpc"),
                    );
                    headers.insert(
                        "grpc-status",
                        tonic::codegen::http::HeaderValue::from_static("12"),
                    );
                    Ok(response)
                }),
            }
        }
    }

    struct TrackSeriesBatchSvc<T: UsageTracker>(Arc<T>);
    impl<T: UsageTracker> tonic::server::UnaryService<TrackSeriesBatchRequest>
        for TrackSeriesBatchSvc<T>
    {
        type Response = TrackSeriesBatchResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
        fn call(&mut self, request: tonic::Request<TrackSeriesBatchRequest>) -> Self::Future {
            let inner = Arc::clone(&self.0);
            Box::pin(async move { inner.track_series_batch(request).await })
        }
    }

    struct GetUsersCloseToLimitSvc<T: UsageTracker>(Arc<T>);
    impl<T: UsageTracker> tonic::server::UnaryService<GetUsersCloseToLimitRequest>
        for GetUsersCloseToLimitSvc<T>
    {
        type Response = GetUsersCloseToLimitResponse;
        type Future = tonic::codegen::BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
        fn call(&mut self, request: tonic::Request<GetUsersCloseToLimitRequest>) -> Self::Future {
            let inner = Arc::clone(&self.0);
            Box::pin(async move { inner.get_users_close_to_limit(request).await })
        }
    }
}
