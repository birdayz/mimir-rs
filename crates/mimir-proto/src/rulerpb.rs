//! Ported from github.com/grafana/mimir/pkg/ruler/ruler.proto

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
pub struct RulesRequest {
    #[prost(enumeration = "crate::rulerpb::rules_request::RuleType", tag = "1")]
    pub filter: i32,
    #[prost(string, repeated, tag = "2")]
    pub rule_name: Vec<String>,
    #[prost(string, repeated, tag = "3")]
    pub rule_group: Vec<String>,
    #[prost(string, repeated, tag = "4")]
    pub file: Vec<String>,
    #[prost(bool, tag = "5")]
    pub exclude_alerts: bool,
    #[prost(int32, tag = "6")]
    pub max_groups: i32,
    #[prost(string, tag = "7")]
    pub next_token: String,
}
pub mod rules_request {
    use super::*;
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
    #[repr(i32)]
    pub enum RuleType {
        AnyRule = 0,
        AlertingRule = 1,
        RecordingRule = 2,
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RulesResponse {
    #[prost(message, repeated, tag = "1")]
    pub groups: Vec<crate::rulerpb::GroupStateDesc>,
    #[prost(string, repeated, tag = "2")]
    pub warnings: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SyncRulesRequest {
    #[prost(string, repeated, tag = "1")]
    pub user_ids: Vec<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SyncRulesResponse {}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupStateDesc {
    #[prost(message, optional, tag = "1")]
    pub group: Option<crate::rulespb::RuleGroupDesc>,
    #[prost(message, repeated, tag = "2")]
    pub active_rules: Vec<crate::rulerpb::RuleStateDesc>,
    #[prost(message, required, tag = "3")]
    pub evaluation_timestamp: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "4")]
    pub evaluation_duration: crate::well_known::GoDuration,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RuleStateDesc {
    #[prost(message, optional, tag = "1")]
    pub rule: Option<crate::rulespb::RuleDesc>,
    #[prost(string, tag = "2")]
    pub state: String,
    #[prost(string, tag = "3")]
    pub health: String,
    #[prost(string, tag = "4")]
    pub last_error: String,
    #[prost(message, repeated, tag = "5")]
    pub alerts: Vec<crate::rulerpb::AlertStateDesc>,
    #[prost(message, required, tag = "6")]
    pub evaluation_timestamp: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "7")]
    pub evaluation_duration: crate::well_known::GoDuration,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct AlertStateDesc {
    #[prost(string, tag = "1")]
    pub state: String,
    #[prost(message, repeated, tag = "2")]
    pub labels: Vec<crate::compat::LabelAdapter>,
    #[prost(message, repeated, tag = "3")]
    pub annotations: Vec<crate::compat::LabelAdapter>,
    #[prost(double, tag = "4")]
    pub value: f64,
    #[prost(message, required, tag = "5")]
    pub active_at: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "6")]
    pub fired_at: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "7")]
    pub resolved_at: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "8")]
    pub last_sent_at: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "9")]
    pub valid_until: crate::well_known::GoTimestamp,
    #[prost(message, required, tag = "10")]
    pub keep_firing_since: crate::well_known::GoTimestamp,
}

/// Generated-equivalent Tonic gRPC client for ruler.Ruler.
pub mod ruler_client {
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
    pub struct RulerClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl RulerClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> RulerClient<T>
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

        pub async fn rules(
            &mut self,
            request: impl tonic::IntoRequest<crate::rulerpb::RulesRequest>,
        ) -> std::result::Result<tonic::Response<crate::rulerpb::RulesResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/ruler.Ruler/Rules");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("ruler.Ruler", "Rules"));
            self.inner.unary(req, path, codec).await
        }

        pub async fn sync_rules(
            &mut self,
            request: impl tonic::IntoRequest<crate::rulerpb::SyncRulesRequest>,
        ) -> std::result::Result<tonic::Response<crate::rulerpb::SyncRulesResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/ruler.Ruler/SyncRules");
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("ruler.Ruler", "SyncRules"));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for ruler.Ruler.
pub mod ruler_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait Ruler: std::marker::Send + std::marker::Sync + 'static {
        async fn rules(
            &self,
            request: tonic::Request<crate::rulerpb::RulesRequest>,
        ) -> std::result::Result<tonic::Response<crate::rulerpb::RulesResponse>, tonic::Status>;
        async fn sync_rules(
            &self,
            request: tonic::Request<crate::rulerpb::SyncRulesRequest>,
        ) -> std::result::Result<tonic::Response<crate::rulerpb::SyncRulesResponse>, tonic::Status>;
    }

    #[derive(Debug)]
    pub struct RulerServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> RulerServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for RulerServer<T>
    where
        T: Ruler,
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
                "/ruler.Ruler/Rules" => {
                    struct RulerSvc<T: Ruler>(pub Arc<T>);
                    impl<T: Ruler> tonic::server::UnaryService<crate::rulerpb::RulesRequest> for RulerSvc<T> {
                        type Response = crate::rulerpb::RulesResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::rulerpb::RulesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move { <T as Ruler>::rules(&inner, request).await };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = Arc::clone(&self.inner);
                    let fut = async move {
                        let method = RulerSvc(inner);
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
                "/ruler.Ruler/SyncRules" => {
                    struct RulerSvc<T: Ruler>(pub Arc<T>);
                    impl<T: Ruler> tonic::server::UnaryService<crate::rulerpb::SyncRulesRequest> for RulerSvc<T> {
                        type Response = crate::rulerpb::SyncRulesResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<crate::rulerpb::SyncRulesRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut =
                                async move { <T as Ruler>::sync_rules(&inner, request).await };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = Arc::clone(&self.inner);
                    let fut = async move {
                        let method = RulerSvc(inner);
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

    impl<T> Clone for RulerServer<T> {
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

    impl<T> tonic::server::NamedService for RulerServer<T> {
        const NAME: &'static str = "ruler.Ruler";
    }
}
