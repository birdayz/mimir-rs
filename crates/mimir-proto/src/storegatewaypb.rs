//! Ported from github.com/grafana/mimir/pkg/storegateway/storegatewaypb/gateway.proto

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

/// Generated-equivalent Tonic gRPC client for gatewaypb.StoreGateway.
pub mod store_gateway_client {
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
    pub struct StoreGatewayClient<T> {
        inner: tonic::client::Grpc<crate::scheduler_transport::CheckedTransport<T>>,
    }

    impl StoreGatewayClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> StoreGatewayClient<T>
    where
        T: tonic::client::GrpcService<tonic::body::BoxBody>,
        T::Error: Into<StdError>,
        T::ResponseBody: Body<Data = Bytes> + std::marker::Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + std::marker::Send,
    {
        pub fn new(inner: T) -> Self {
            let inner = tonic::client::Grpc::new(crate::scheduler_transport::CheckedTransport(inner));
            Self { inner }
        }

        pub fn with_origin(inner: T, origin: Uri) -> Self {
            let inner = tonic::client::Grpc::with_origin(crate::scheduler_transport::CheckedTransport(inner), origin);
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

        pub async fn series(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::SeriesRequest>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::storepb::SeriesResponse>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/Series");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("gatewaypb.StoreGateway", "Series"));
            self.inner.server_streaming(req, path, codec).await
        }

        pub async fn series_raw(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::SeriesRequest>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::storepb_dec::RawSeriesResponse>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = crate::storepb_dec::RawSeriesCodec::new();
            let path = http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/Series");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("gatewaypb.StoreGateway", "Series"));
            self.inner.server_streaming(req, path, codec).await
        }

        pub async fn label_names(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::LabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<crate::storepb::LabelNamesResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/LabelNames");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("gatewaypb.StoreGateway", "LabelNames"));
            self.inner.unary(req, path, codec).await
        }

        pub async fn label_values(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::LabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<crate::storepb::LabelValuesResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/LabelValues");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("gatewaypb.StoreGateway", "LabelValues"));
            self.inner.unary(req, path, codec).await
        }

        pub async fn search_label_names(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::SearchLabelNamesRequest>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::storepb::SearchResultBatch>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path =
                http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/SearchLabelNames");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "gatewaypb.StoreGateway",
                "SearchLabelNames",
            ));
            self.inner.server_streaming(req, path, codec).await
        }

        pub async fn search_label_values(
            &mut self,
            request: impl tonic::IntoRequest<crate::storepb::SearchLabelValuesRequest>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::storepb::SearchResultBatch>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {e}"))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path =
                http::uri::PathAndQuery::from_static("/gatewaypb.StoreGateway/SearchLabelValues");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "gatewaypb.StoreGateway",
                "SearchLabelValues",
            ));
            self.inner.server_streaming(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for gatewaypb.StoreGateway.
pub mod store_gateway_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait StoreGateway: std::marker::Send + std::marker::Sync + 'static {
        type SeriesStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<crate::storepb::SeriesResponse, tonic::Status>,
            > + std::marker::Send
            + 'static;
        async fn series(
            &self,
            request: tonic::Request<crate::storepb::SeriesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SeriesStream>, tonic::Status>;
        async fn label_names(
            &self,
            request: tonic::Request<crate::storepb::LabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<crate::storepb::LabelNamesResponse>, tonic::Status>;
        async fn label_values(
            &self,
            request: tonic::Request<crate::storepb::LabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<crate::storepb::LabelValuesResponse>, tonic::Status>;
        type SearchLabelNamesStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<crate::storepb::SearchResultBatch, tonic::Status>,
            > + std::marker::Send
            + 'static;
        async fn search_label_names(
            &self,
            request: tonic::Request<crate::storepb::SearchLabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status>;
        type SearchLabelValuesStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<crate::storepb::SearchResultBatch, tonic::Status>,
            > + std::marker::Send
            + 'static;
        async fn search_label_values(
            &self,
            request: tonic::Request<crate::storepb::SearchLabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status>;
    }

    #[derive(Debug)]
    pub struct StoreGatewayServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> StoreGatewayServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for StoreGatewayServer<T>
    where
        T: StoreGateway,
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
                "/gatewaypb.StoreGateway/Series" => {
                    struct StoreGatewaySvc<T: StoreGateway>(pub Arc<T>);
                    impl<T: StoreGateway>
                        tonic::server::ServerStreamingService<crate::storepb::SeriesRequest>
                        for StoreGatewaySvc<T>
                    {
                        type Response = crate::storepb::SeriesResponse;
                        type ResponseStream = T::SeriesStream;
                        type Future =
                            BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::storepb::SeriesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut =
                                async move { <T as StoreGateway>::series(&inner, request).await };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = Arc::clone(&self.inner);
                    let fut = async move {
                        let method = StoreGatewaySvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/gatewaypb.StoreGateway/LabelNames" => {
                    struct StoreGatewaySvc<T: StoreGateway>(pub Arc<T>);
                    impl<T: StoreGateway>
                        tonic::server::UnaryService<crate::storepb::LabelNamesRequest>
                        for StoreGatewaySvc<T>
                    {
                        type Response = crate::storepb::LabelNamesResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::storepb::LabelNamesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as StoreGateway>::label_names(&inner, request).await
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
                        let method = StoreGatewaySvc(inner);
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
                "/gatewaypb.StoreGateway/LabelValues" => {
                    struct StoreGatewaySvc<T: StoreGateway>(pub Arc<T>);
                    impl<T: StoreGateway>
                        tonic::server::UnaryService<crate::storepb::LabelValuesRequest>
                        for StoreGatewaySvc<T>
                    {
                        type Response = crate::storepb::LabelValuesResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::storepb::LabelValuesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as StoreGateway>::label_values(&inner, request).await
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
                        let method = StoreGatewaySvc(inner);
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
                "/gatewaypb.StoreGateway/SearchLabelNames" => {
                    struct StoreGatewaySvc<T: StoreGateway>(pub Arc<T>);
                    impl<T: StoreGateway>
                        tonic::server::ServerStreamingService<
                            crate::storepb::SearchLabelNamesRequest,
                        > for StoreGatewaySvc<T>
                    {
                        type Response = crate::storepb::SearchResultBatch;
                        type ResponseStream = T::SearchLabelNamesStream;
                        type Future =
                            BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::storepb::SearchLabelNamesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as StoreGateway>::search_label_names(&inner, request).await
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
                        let method = StoreGatewaySvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/gatewaypb.StoreGateway/SearchLabelValues" => {
                    struct StoreGatewaySvc<T: StoreGateway>(pub Arc<T>);
                    impl<T: StoreGateway>
                        tonic::server::ServerStreamingService<
                            crate::storepb::SearchLabelValuesRequest,
                        > for StoreGatewaySvc<T>
                    {
                        type Response = crate::storepb::SearchResultBatch;
                        type ResponseStream = T::SearchLabelValuesStream;
                        type Future =
                            BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::storepb::SearchLabelValuesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as StoreGateway>::search_label_values(&inner, request).await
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
                        let method = StoreGatewaySvc(inner);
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
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                _ => {
                    let status = crate::grpcutil::unknown_method::<Self>(req.uri().path());
                    Box::pin(async move { Ok(status.into_http()) })
                }
            }
        }
    }

    impl<T> Clone for StoreGatewayServer<T> {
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

    impl<T> tonic::server::NamedService for StoreGatewayServer<T> {
        const NAME: &'static str = "gatewaypb.StoreGateway";
    }
}

/// Small context-error surface mirroring Go's `context.Canceled` /
/// `context.DeadlineExceeded` for the custom StoreGateway wrapper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextError {
    Canceled,
    DeadlineExceeded,
}

impl std::fmt::Display for ContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ContextError::Canceled => f.write_str("context canceled"),
            ContextError::DeadlineExceeded => f.write_str("context deadline exceeded"),
        }
    }
}

impl std::error::Error for ContextError {}

/// Error returned by the custom StoreGateway client. Mirrors
/// `globalerror.ErrorWithStatus`: the original gRPC status is preserved while
/// `ctx_err` records the caller's context cancellation/deadline.
#[derive(Clone, Debug)]
pub struct CustomStoreGatewayError {
    status: tonic::Status,
    ctx_err: Option<ContextError>,
}

impl CustomStoreGatewayError {
    pub fn status(&self) -> &tonic::Status {
        &self.status
    }

    pub fn ctx_err(&self) -> Option<ContextError> {
        self.ctx_err
    }
}

impl std::fmt::Display for CustomStoreGatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.status.message())
    }
}

impl std::error::Error for CustomStoreGatewayError {}

/// Ported from `WrapGRPCErrorWithContextError` in `pkg/util/globalerror/grpc.go`.
///
/// Go returns `nil` when the gRPC status should be returned unchanged and a
/// `*globalerror.ErrorWithStatus` otherwise. This Rust equivalent returns
/// `Ok(status)` for the unchanged case and `Err(CustomStoreGatewayError)`
/// when a caller context error should be attached.
#[allow(clippy::result_large_err)]
pub fn wrap_grpc_error_with_context_error(
    ctx_err: Option<ContextError>,
    err: tonic::Status,
) -> Result<tonic::Status, CustomStoreGatewayError> {
    let Some(ctx_err) = ctx_err else {
        return Ok(err);
    };
    let wrapped_ctx = match err.code() {
        tonic::Code::Cancelled if err.message() != "grpc: the client connection is closing" => {
            ContextError::Canceled
        }
        tonic::Code::DeadlineExceeded => ContextError::DeadlineExceeded,
        _ => return Ok(err),
    };
    let _ = ctx_err;
    Err(CustomStoreGatewayError {
        status: err,
        ctx_err: Some(wrapped_ctx),
    })
}

fn wrap_store_gateway_status(err: tonic::Status) -> tonic::Status {
    match wrap_grpc_error_with_context_error(None, err) {
        Ok(status) | Err(CustomStoreGatewayError { status, .. }) => status,
    }
}

/// Ported from `customStoreGatewayClient` in `storegatewaypb/custom.go`.
///
/// Wraps every response error with `wrap_grpc_error_with_context_error` so
/// callers can distinguish context cancellation/deadline from server errors.
#[derive(Clone)]
pub struct CustomStoreGatewayClient {
    inner:
        crate::storegatewaypb::store_gateway_client::StoreGatewayClient<tonic::transport::Channel>,
}

#[allow(clippy::result_large_err)]
impl CustomStoreGatewayClient {
    pub fn new(channel: tonic::transport::Channel) -> Self {
        Self {
            inner: crate::storegatewaypb::store_gateway_client::StoreGatewayClient::new(channel),
        }
    }

    pub async fn series(
        &mut self,
        request: crate::storepb::SeriesRequest,
    ) -> Result<
        tonic::Response<tonic::codec::Streaming<crate::storepb::SeriesResponse>>,
        tonic::Status,
    > {
        self.inner
            .series(request)
            .await
            .map_err(wrap_store_gateway_status)
    }

    pub async fn label_names(
        &mut self,
        request: crate::storepb::LabelNamesRequest,
    ) -> Result<crate::storepb::LabelNamesResponse, tonic::Status> {
        self.inner
            .label_names(request)
            .await
            .map(|response| response.into_inner())
            .map_err(wrap_store_gateway_status)
    }

    pub async fn label_values(
        &mut self,
        request: crate::storepb::LabelValuesRequest,
    ) -> Result<crate::storepb::LabelValuesResponse, tonic::Status> {
        self.inner
            .label_values(request)
            .await
            .map(|response| response.into_inner())
            .map_err(wrap_store_gateway_status)
    }

    pub async fn search_label_names(
        &mut self,
        request: crate::storepb::SearchLabelNamesRequest,
    ) -> Result<
        tonic::Response<tonic::codec::Streaming<crate::storepb::SearchResultBatch>>,
        tonic::Status,
    > {
        self.inner
            .search_label_names(request)
            .await
            .map_err(wrap_store_gateway_status)
    }

    pub async fn search_label_values(
        &mut self,
        request: crate::storepb::SearchLabelValuesRequest,
    ) -> Result<
        tonic::Response<tonic::codec::Streaming<crate::storepb::SearchResultBatch>>,
        tonic::Status,
    > {
        self.inner
            .search_label_values(request)
            .await
            .map_err(wrap_store_gateway_status)
    }
}
