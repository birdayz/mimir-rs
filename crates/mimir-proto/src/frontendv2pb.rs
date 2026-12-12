//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb/frontend.proto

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
pub struct QueryResultRequest {
    #[prost(uint64, tag = "1")]
    pub query_id: u64,
    #[prost(message, optional, tag = "2")]
    pub http_response: Option<crate::httpgrpcpb::HttpResponse>,
    #[prost(message, optional, tag = "3")]
    pub stats: Option<crate::statspb::SafeStats>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResultStreamRequest {
    #[prost(uint64, tag = "1")]
    pub query_id: u64,
    #[prost(oneof = "query_result_stream_request::Data", tags = "2, 3, 4, 5")]
    pub data: Option<query_result_stream_request::Data>,
}
pub mod query_result_stream_request {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Data {
        #[prost(message, tag = "2")]
        Metadata(crate::frontendv2pb::QueryResultMetadata),
        #[prost(message, tag = "3")]
        Body(crate::frontendv2pb::QueryResultBody),
        #[prost(message, tag = "4")]
        Error(crate::querierpb::Error),
        #[prost(message, tag = "5")]
        EvaluateQueryResponse(crate::querierpb::EvaluateQueryResponse),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResultMetadata {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(message, repeated, tag = "2")]
    pub headers: Vec<crate::httpgrpcpb::Header>,
    #[prost(message, optional, tag = "3")]
    pub stats: Option<crate::statspb::SafeStats>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResultBody {
    #[prost(bytes, tag = "1")]
    pub chunk: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QueryResultResponse {}

/// Generated-equivalent Tonic gRPC client for frontendv2pb.FrontendForQuerier.
pub mod frontend_for_querier_client {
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
    pub struct FrontendForQuerierClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl FrontendForQuerierClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> FrontendForQuerierClient<T>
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

        pub async fn query_result(
            &mut self,
            request: impl tonic::IntoRequest<crate::frontendv2pb::QueryResultRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::frontendv2pb::QueryResultResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/frontendv2pb.FrontendForQuerier/QueryResult",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "frontendv2pb.FrontendForQuerier",
                "QueryResult",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn query_result_stream(
            &mut self,
            request: impl tonic::IntoStreamingRequest<
                Message = crate::frontendv2pb::QueryResultStreamRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<crate::frontendv2pb::QueryResultResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/frontendv2pb.FrontendForQuerier/QueryResultStream",
            );
            let mut req = request.into_streaming_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "frontendv2pb.FrontendForQuerier",
                "QueryResultStream",
            ));
            self.inner.client_streaming(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for frontendv2pb.FrontendForQuerier.
pub mod frontend_for_querier_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait FrontendForQuerier: std::marker::Send + std::marker::Sync + 'static {
        async fn query_result(
            &self,
            request: tonic::Request<crate::frontendv2pb::QueryResultRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::frontendv2pb::QueryResultResponse>,
            tonic::Status,
        >;
        async fn query_result_stream(
            &self,
            request: tonic::Request<
                tonic::Streaming<crate::frontendv2pb::QueryResultStreamRequest>,
            >,
        ) -> std::result::Result<
            tonic::Response<crate::frontendv2pb::QueryResultResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct FrontendForQuerierServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> FrontendForQuerierServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for FrontendForQuerierServer<T>
    where
        T: FrontendForQuerier,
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
                "/frontendv2pb.FrontendForQuerier/QueryResult" => {
                    struct FrontendForQuerierSvc<T: FrontendForQuerier>(pub Arc<T>);
                    impl<T: FrontendForQuerier>
                        tonic::server::UnaryService<crate::frontendv2pb::QueryResultRequest>
                        for FrontendForQuerierSvc<T>
                    {
                        type Response = crate::frontendv2pb::QueryResultResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::frontendv2pb::QueryResultRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as FrontendForQuerier>::query_result(&inner, request).await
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
                        let method = FrontendForQuerierSvc(inner);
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
                "/frontendv2pb.FrontendForQuerier/QueryResultStream" => {
                    struct FrontendForQuerierSvc<T: FrontendForQuerier>(pub Arc<T>);
                    impl<T: FrontendForQuerier>
                        tonic::server::ClientStreamingService<
                            crate::frontendv2pb::QueryResultStreamRequest,
                        > for FrontendForQuerierSvc<T>
                    {
                        type Response = crate::frontendv2pb::QueryResultResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                tonic::Streaming<crate::frontendv2pb::QueryResultStreamRequest>,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as FrontendForQuerier>::query_result_stream(&inner, request)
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
                        let method = FrontendForQuerierSvc(inner);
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
                        let res = grpc.client_streaming(method, req).await;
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

    impl<T> Clone for FrontendForQuerierServer<T> {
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

    impl<T> tonic::server::NamedService for FrontendForQuerierServer<T> {
        const NAME: &'static str = "frontendv2pb.FrontendForQuerier";
    }
}
