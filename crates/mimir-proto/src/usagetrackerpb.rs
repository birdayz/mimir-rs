//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerpb/usagetracker.proto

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
pub struct TrackSeriesBatchUser {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(uint64, repeated, tag = "2")]
    pub series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TrackSeriesBatchPartition {
    #[prost(int32, tag = "1")]
    pub partition: i32,
    #[prost(message, repeated, tag = "2")]
    pub users: Vec<crate::usagetrackerpb::TrackSeriesBatchUser>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TrackSeriesBatchRequest {
    #[prost(message, repeated, tag = "1")]
    pub partitions: Vec<crate::usagetrackerpb::TrackSeriesBatchPartition>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TrackSeriesBatchRejectionUser {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(uint64, repeated, tag = "2")]
    pub rejected_series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TrackSeriesBatchRejection {
    #[prost(int32, tag = "1")]
    pub partition: i32,
    #[prost(message, repeated, tag = "2")]
    pub users: Vec<crate::usagetrackerpb::TrackSeriesBatchRejectionUser>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct TrackSeriesBatchResponse {
    #[prost(message, repeated, tag = "1")]
    pub rejections: Vec<crate::usagetrackerpb::TrackSeriesBatchRejection>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SeriesCreatedEvent {
    #[prost(string, tag = "1")]
    pub user_id: String,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
    #[prost(uint64, repeated, tag = "3")]
    pub series_hashes: Vec<u64>,
}

#[derive(Clone, PartialEq, prost::Message)]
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

#[derive(Clone, PartialEq, prost::Message)]
pub struct SnapshotEvent {
    #[prost(int64, tag = "1")]
    pub timestamp: i64,
    #[prost(string, tag = "2")]
    pub filename: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SnapshotFile {
    #[prost(bytes, repeated, tag = "1")]
    pub data: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetUsersCloseToLimitRequest {
    #[prost(int32, tag = "1")]
    pub partition: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetUsersCloseToLimitResponse {
    #[prost(string, repeated, tag = "1")]
    pub sorted_user_ids: Vec<String>,
    #[prost(int32, tag = "2")]
    pub partition: i32,
}

/// Generated-equivalent Tonic gRPC client for usagetrackerpb.UsageTracker.
pub mod usage_tracker_client {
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
    pub struct UsageTrackerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl UsageTrackerClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> UsageTrackerClient<T>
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

        pub async fn track_series_batch(
            &mut self,
            request: impl tonic::IntoRequest<crate::usagetrackerpb::TrackSeriesBatchRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::usagetrackerpb::TrackSeriesBatchResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "usagetrackerpb.UsageTracker",
                "TrackSeriesBatch",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn get_users_close_to_limit(
            &mut self,
            request: impl tonic::IntoRequest<crate::usagetrackerpb::GetUsersCloseToLimitRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::usagetrackerpb::GetUsersCloseToLimitResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/usagetrackerpb.UsageTracker/GetUsersCloseToLimit",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "usagetrackerpb.UsageTracker",
                "GetUsersCloseToLimit",
            ));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for usagetrackerpb.UsageTracker.
pub mod usage_tracker_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait UsageTracker: std::marker::Send + std::marker::Sync + 'static {
        async fn track_series_batch(
            &self,
            request: tonic::Request<crate::usagetrackerpb::TrackSeriesBatchRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::usagetrackerpb::TrackSeriesBatchResponse>,
            tonic::Status,
        >;
        async fn get_users_close_to_limit(
            &self,
            request: tonic::Request<crate::usagetrackerpb::GetUsersCloseToLimitRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::usagetrackerpb::GetUsersCloseToLimitResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct UsageTrackerServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> UsageTrackerServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for UsageTrackerServer<T>
    where
        T: UsageTracker,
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
                "/usagetrackerpb.UsageTracker/TrackSeriesBatch" => {
                    struct UsageTrackerSvc<T: UsageTracker>(pub Arc<T>);
                    impl<T: UsageTracker>
                        tonic::server::UnaryService<crate::usagetrackerpb::TrackSeriesBatchRequest>
                        for UsageTrackerSvc<T>
                    {
                        type Response = crate::usagetrackerpb::TrackSeriesBatchResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::usagetrackerpb::TrackSeriesBatchRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as UsageTracker>::track_series_batch(&inner, request).await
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
                        let method = UsageTrackerSvc(inner);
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
                "/usagetrackerpb.UsageTracker/GetUsersCloseToLimit" => {
                    struct UsageTrackerSvc<T: UsageTracker>(pub Arc<T>);
                    impl<T: UsageTracker>
                        tonic::server::UnaryService<
                            crate::usagetrackerpb::GetUsersCloseToLimitRequest,
                        > for UsageTrackerSvc<T>
                    {
                        type Response = crate::usagetrackerpb::GetUsersCloseToLimitResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::usagetrackerpb::GetUsersCloseToLimitRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as UsageTracker>::get_users_close_to_limit(&inner, request).await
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
                        let method = UsageTrackerSvc(inner);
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

    impl<T> Clone for UsageTrackerServer<T> {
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

    impl<T> tonic::server::NamedService for UsageTrackerServer<T> {
        const NAME: &'static str = "usagetrackerpb.UsageTracker";
    }
}
