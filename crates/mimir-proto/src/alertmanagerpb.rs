//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb/alertmanager.proto and github.com/prometheus/alertmanager/cluster/clusterpb/cluster.proto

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
pub enum UpdateStateStatus {
    OK = 0,
    MERGE_ERROR = 2,
    USER_NOT_FOUND = 3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ReadStateStatus {
    READ_UNSPECIFIED = 0,
    READ_OK = 1,
    READ_ERROR = 2,
    READ_USER_NOT_FOUND = 3,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct UpdateStateResponse {
    #[prost(enumeration = "crate::alertmanagerpb::UpdateStateStatus", tag = "1")]
    pub status: i32,
    #[prost(string, tag = "2")]
    pub error: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ReadStateRequest {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ReadStateResponse {
    #[prost(enumeration = "crate::alertmanagerpb::ReadStateStatus", tag = "1")]
    pub status: i32,
    #[prost(string, tag = "2")]
    pub error: String,
    #[prost(message, optional, tag = "3")]
    pub state: Option<crate::alertmanagerpb::clusterpb::FullState>,
}

pub mod clusterpb {
    use super::*;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Part {
        #[prost(string, tag = "1")]
        pub key: String,
        #[prost(bytes, tag = "2")]
        pub data: Vec<u8>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FullState {
        #[prost(message, repeated, tag = "1")]
        pub parts: Vec<crate::alertmanagerpb::clusterpb::Part>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct MemberlistMessage {
        #[prost(string, tag = "1")]
        pub version: String,
        #[prost(
            enumeration = "crate::alertmanagerpb::clusterpb::memberlist_message::Kind",
            tag = "2"
        )]
        pub kind: i32,
        #[prost(string, tag = "3")]
        pub from_addr: String,
        #[prost(bytes, tag = "4")]
        pub msg: Vec<u8>,
    }
    pub mod memberlist_message {
        use super::*;
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
        #[repr(i32)]
        pub enum Kind {
            STREAM = 0,
            PACKET = 1,
        }
    }
}

/// Generated-equivalent Tonic gRPC client for alertmanagerpb.Alertmanager.
pub mod alertmanager_client {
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
    pub struct AlertmanagerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl AlertmanagerClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> AlertmanagerClient<T>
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

        pub async fn handle_request(
            &mut self,
            request: impl tonic::IntoRequest<crate::httpgrpcpb::HttpRequest>,
        ) -> std::result::Result<tonic::Response<crate::httpgrpcpb::HttpResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path =
                http::uri::PathAndQuery::from_static("/alertmanagerpb.Alertmanager/HandleRequest");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "alertmanagerpb.Alertmanager",
                "HandleRequest",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn update_state(
            &mut self,
            request: impl tonic::IntoRequest<crate::alertmanagerpb::clusterpb::Part>,
        ) -> std::result::Result<
            tonic::Response<crate::alertmanagerpb::UpdateStateResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path =
                http::uri::PathAndQuery::from_static("/alertmanagerpb.Alertmanager/UpdateState");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "alertmanagerpb.Alertmanager",
                "UpdateState",
            ));
            self.inner.unary(req, path, codec).await
        }

        pub async fn read_state(
            &mut self,
            request: impl tonic::IntoRequest<crate::alertmanagerpb::ReadStateRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::alertmanagerpb::ReadStateResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path =
                http::uri::PathAndQuery::from_static("/alertmanagerpb.Alertmanager/ReadState");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("alertmanagerpb.Alertmanager", "ReadState"));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for alertmanagerpb.Alertmanager.
pub mod alertmanager_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait Alertmanager: std::marker::Send + std::marker::Sync + 'static {
        async fn handle_request(
            &self,
            request: tonic::Request<crate::httpgrpcpb::HttpRequest>,
        ) -> std::result::Result<tonic::Response<crate::httpgrpcpb::HttpResponse>, tonic::Status>;
        async fn update_state(
            &self,
            request: tonic::Request<crate::alertmanagerpb::clusterpb::Part>,
        ) -> std::result::Result<
            tonic::Response<crate::alertmanagerpb::UpdateStateResponse>,
            tonic::Status,
        >;
        async fn read_state(
            &self,
            request: tonic::Request<crate::alertmanagerpb::ReadStateRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::alertmanagerpb::ReadStateResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct AlertmanagerServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> AlertmanagerServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for AlertmanagerServer<T>
    where
        T: Alertmanager,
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
                "/alertmanagerpb.Alertmanager/HandleRequest" => {
                    struct AlertmanagerSvc<T: Alertmanager>(pub Arc<T>);
                    impl<T: Alertmanager>
                        tonic::server::UnaryService<crate::httpgrpcpb::HttpRequest>
                        for AlertmanagerSvc<T>
                    {
                        type Response = crate::httpgrpcpb::HttpResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::httpgrpcpb::HttpRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as Alertmanager>::handle_request(&inner, request).await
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
                        let method = AlertmanagerSvc(inner);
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
                "/alertmanagerpb.Alertmanager/UpdateState" => {
                    struct AlertmanagerSvc<T: Alertmanager>(pub Arc<T>);
                    impl<T: Alertmanager>
                        tonic::server::UnaryService<crate::alertmanagerpb::clusterpb::Part>
                        for AlertmanagerSvc<T>
                    {
                        type Response = crate::alertmanagerpb::UpdateStateResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::alertmanagerpb::clusterpb::Part>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as Alertmanager>::update_state(&inner, request).await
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
                        let method = AlertmanagerSvc(inner);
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
                "/alertmanagerpb.Alertmanager/ReadState" => {
                    struct AlertmanagerSvc<T: Alertmanager>(pub Arc<T>);
                    impl<T: Alertmanager>
                        tonic::server::UnaryService<crate::alertmanagerpb::ReadStateRequest>
                        for AlertmanagerSvc<T>
                    {
                        type Response = crate::alertmanagerpb::ReadStateResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::alertmanagerpb::ReadStateRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as Alertmanager>::read_state(&inner, request).await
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
                        let method = AlertmanagerSvc(inner);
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

    impl<T> Clone for AlertmanagerServer<T> {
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

    impl<T> tonic::server::NamedService for AlertmanagerServer<T> {
        const NAME: &'static str = "alertmanagerpb.Alertmanager";
    }
}
