//! Alertmanager gRPC service protobuf types.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb/alertmanager.proto,
//! github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb/alertmanager.pb.go,
//! github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb/alertmanager_grpc.pb.go,
//! and github.com/grafana/dskit/httpgrpc/httpgrpc.proto.

use prost::Message;

use crate::clusterpb::{FullState, Part};

/// httpgrpc.HTTPRequest. The body is an opaque byte sequence on the wire.
#[derive(Clone, PartialEq, Message)]
pub struct HttpRequest {
    #[prost(string, tag = "1")]
    pub method: String,
    #[prost(string, tag = "2")]
    pub url: String,
    #[prost(message, repeated, tag = "3")]
    pub headers: Vec<HttpHeader>,
    #[prost(bytes = "vec", tag = "4")]
    pub body: Vec<u8>,
}

/// httpgrpc.Header.
#[derive(Clone, PartialEq, Message)]
pub struct HttpHeader {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, repeated, tag = "2")]
    pub values: Vec<String>,
}

/// httpgrpc.HTTPResponse.
#[derive(Clone, PartialEq, Message)]
pub struct HttpResponse {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(message, repeated, tag = "2")]
    pub headers: Vec<HttpHeader>,
    #[prost(bytes = "vec", tag = "3")]
    pub body: Vec<u8>,
}

pub type HTTPRequest = HttpRequest;
pub type HTTPResponse = HttpResponse;
pub type Header = HttpHeader;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum UpdateStateStatus {
    Ok = 0,
    MergeError = 2,
    UserNotFound = 3,
}

#[derive(Clone, PartialEq, Message)]
pub struct UpdateStateResponse {
    #[prost(enumeration = "UpdateStateStatus", tag = "1")]
    pub status: i32,
    #[prost(string, tag = "2")]
    pub error: String,
}

impl UpdateStateResponse {
    pub fn status_enum(&self) -> Option<UpdateStateStatus> {
        UpdateStateStatus::try_from(self.status).ok()
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadStateRequest {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ReadStateStatus {
    ReadUnspecified = 0,
    ReadOk = 1,
    ReadError = 2,
    ReadUserNotFound = 3,
}

#[derive(Clone, PartialEq, Message)]
pub struct ReadStateResponse {
    #[prost(enumeration = "ReadStateStatus", tag = "1")]
    pub status: i32,
    #[prost(string, tag = "2")]
    pub error: String,
    #[prost(message, optional, tag = "3")]
    pub state: Option<FullState>,
}

impl ReadStateResponse {
    pub fn status_enum(&self) -> Option<ReadStateStatus> {
        ReadStateStatus::try_from(self.status).ok()
    }
}

/// Backwards-compatible name for the service trait used by early integration
/// code. The generated-equivalent alertmanager_server::Alertmanager trait is
/// the canonical server API.
pub trait AlertmanagerService: Send + Sync + 'static {
    fn handle_request(
        &self,
        request: HttpRequest,
    ) -> impl std::future::Future<Output = Result<HttpResponse, tonic::Status>> + Send;
    fn update_state(
        &self,
        request: Part,
    ) -> impl std::future::Future<Output = Result<UpdateStateResponse, tonic::Status>> + Send;
    fn read_state(
        &self,
        request: ReadStateRequest,
    ) -> impl std::future::Future<Output = Result<ReadStateResponse, tonic::Status>> + Send;
}

pub const SERVICE_NAME: &str = "alertmanagerpb.Alertmanager";
pub const HANDLE_REQUEST_PATH: &str = "/alertmanagerpb.Alertmanager/HandleRequest";
pub const UPDATE_STATE_PATH: &str = "/alertmanagerpb.Alertmanager/UpdateState";
pub const READ_STATE_PATH: &str = "/alertmanagerpb.Alertmanager/ReadState";

/// Generated-equivalent tonic client for alertmanagerpb.Alertmanager.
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
        T::ResponseBody: Body<Data = Bytes> + Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + Send,
    {
        pub fn new(inner: T) -> Self {
            let inner = tonic::client::Grpc::new(inner);
            Self { inner }
        }

        pub fn with_origin(inner: T, origin: Uri) -> Self {
            let inner = tonic::client::Grpc::with_origin(inner, origin);
            Self { inner }
        }

        pub fn with_interceptor<F>(
            inner: T,
            interceptor: F,
        ) -> AlertmanagerClient<InterceptedService<T, F>>
        where
            F: tonic::service::Interceptor,
            T::ResponseBody: Default,
            T: tonic::codegen::Service<
                http::Request<tonic::body::BoxBody>,
                Response = http::Response<
                    <T as tonic::client::GrpcService<tonic::body::BoxBody>>::ResponseBody,
                >,
            >,
            <T as tonic::codegen::Service<http::Request<tonic::body::BoxBody>>>::Error:
                Into<StdError> + Send + Sync,
        {
            AlertmanagerClient::new(InterceptedService::new(inner, interceptor))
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
            request: impl tonic::IntoRequest<super::HttpRequest>,
        ) -> std::result::Result<tonic::Response<super::HttpResponse>, tonic::Status> {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(super::HANDLE_REQUEST_PATH);
            let mut request = request.into_request();
            request
                .extensions_mut()
                .insert(GrpcMethod::new(super::SERVICE_NAME, "HandleRequest"));
            self.inner.unary(request, path, codec).await
        }

        pub async fn update_state(
            &mut self,
            request: impl tonic::IntoRequest<super::Part>,
        ) -> std::result::Result<tonic::Response<super::UpdateStateResponse>, tonic::Status>
        {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(super::UPDATE_STATE_PATH);
            let mut request = request.into_request();
            request
                .extensions_mut()
                .insert(GrpcMethod::new(super::SERVICE_NAME, "UpdateState"));
            self.inner.unary(request, path, codec).await
        }

        pub async fn read_state(
            &mut self,
            request: impl tonic::IntoRequest<super::ReadStateRequest>,
        ) -> std::result::Result<tonic::Response<super::ReadStateResponse>, tonic::Status> {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(super::READ_STATE_PATH);
            let mut request = request.into_request();
            request
                .extensions_mut()
                .insert(GrpcMethod::new(super::SERVICE_NAME, "ReadState"));
            self.inner.unary(request, path, codec).await
        }
    }
}

/// Generated-equivalent tonic server for alertmanagerpb.Alertmanager.
pub mod alertmanager_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::let_unit_value,
        clippy::result_large_err
    )]

    use std::sync::Arc;

    use tonic::codegen::*;

    #[async_trait]
    pub trait Alertmanager: Send + Sync + 'static {
        async fn handle_request(
            &self,
            request: tonic::Request<super::HttpRequest>,
        ) -> Result<tonic::Response<super::HttpResponse>, tonic::Status>;

        async fn update_state(
            &self,
            request: tonic::Request<super::Part>,
        ) -> Result<tonic::Response<super::UpdateStateResponse>, tonic::Status>;

        async fn read_state(
            &self,
            request: tonic::Request<super::ReadStateRequest>,
        ) -> Result<tonic::Response<super::ReadStateResponse>, tonic::Status>;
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

    macro_rules! dispatch_unary {
        ($self:expr, $req:expr, $svc_struct:ident, $req_ty:ty, $resp_ty:ty, $method:ident) => {{
            struct $svc_struct<T: Alertmanager>(pub Arc<T>);
            impl<T: Alertmanager> tonic::server::UnaryService<$req_ty> for $svc_struct<T> {
                type Response = $resp_ty;
                type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

                fn call(&mut self, request: tonic::Request<$req_ty>) -> Self::Future {
                    let inner = Arc::clone(&self.0);
                    let future = async move { <T as Alertmanager>::$method(&inner, request).await };
                    Box::pin(future)
                }
            }

            let accept_compression_encodings = $self.accept_compression_encodings;
            let send_compression_encodings = $self.send_compression_encodings;
            let max_decoding_message_size = $self.max_decoding_message_size;
            let max_encoding_message_size = $self.max_encoding_message_size;
            let inner = Arc::clone(&$self.inner);
            let future = async move {
                let method = $svc_struct(inner);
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
                let mut response = grpc.unary(method, $req).await;
                rewrite_httpgrpc_status_header(response.headers_mut());
                Ok(response)
            };
            Box::pin(future)
        }};
    }

    impl<T, B> tonic::codegen::Service<http::Request<B>> for AlertmanagerServer<T>
    where
        T: Alertmanager,
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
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

        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            match request.uri().path() {
                super::HANDLE_REQUEST_PATH => dispatch_unary!(
                    self,
                    request,
                    HandleRequestSvc,
                    super::HttpRequest,
                    super::HttpResponse,
                    handle_request
                ),
                super::UPDATE_STATE_PATH => dispatch_unary!(
                    self,
                    request,
                    UpdateStateSvc,
                    super::Part,
                    super::UpdateStateResponse,
                    update_state
                ),
                super::READ_STATE_PATH => dispatch_unary!(
                    self,
                    request,
                    ReadStateSvc,
                    super::ReadStateRequest,
                    super::ReadStateResponse,
                    read_state
                ),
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
            Self {
                inner: Arc::clone(&self.inner),
                accept_compression_encodings: self.accept_compression_encodings,
                send_compression_encodings: self.send_compression_encodings,
                max_decoding_message_size: self.max_decoding_message_size,
                max_encoding_message_size: self.max_encoding_message_size,
            }
        }
    }

    /// Rewrite HTTP/2 `grpc-status` to `httpgrpc.HTTPResponse.Code` when
    /// `grpc-status-details-bin` carries a dskit httpgrpc error (e.g. 400, 404,
    /// 406, 410, 422), matching Go `dskit/httpgrpc`.
    fn rewrite_httpgrpc_status_header(headers: &mut http::HeaderMap) {
        if !headers.contains_key("grpc-status-details-bin") {
            return;
        }
        if let Some(status) = tonic::Status::from_header_map(headers) {
            if let Some(http_resp) = mimir_proto::grpcutilpb::extract_http_response(&status) {
                if let Ok(val) = http::HeaderValue::from_str(&http_resp.code.to_string()) {
                    headers.insert(tonic::Status::GRPC_STATUS, val);
                }
            } else if let Ok(rpc_status) = mimir_proto::grpcutilpb::decode_status_details(&status)
            {
                if rpc_status.code > 16 {
                    if let Ok(val) = http::HeaderValue::from_str(&rpc_status.code.to_string()) {
                        headers.insert(tonic::Status::GRPC_STATUS, val);
                    }
                }
            }
        }
    }

    impl<T> tonic::server::NamedService for AlertmanagerServer<T> {
        const NAME: &'static str = super::SERVICE_NAME;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_messages_preserve_body_and_headers_on_wire() {
        let request = HttpRequest {
            method: "POST".to_string(),
            url: "/api/v1/alerts".to_string(),
            headers: vec![HttpHeader {
                key: "X-Scope-OrgID".to_string(),
                values: vec!["tenant-a".to_string(), "tenant-b".to_string()],
            }],
            body: vec![0, 1, 2, 0xff],
        };
        let decoded = HttpRequest::decode(request.encode_to_vec().as_slice()).unwrap();
        assert_eq!(request, decoded);

        let response = HttpResponse {
            code: 204,
            headers: vec![HttpHeader {
                key: "Content-Type".to_string(),
                values: vec!["application/octet-stream".to_string()],
            }],
            body: vec![0, 0xff, 4],
        };
        let decoded = HttpResponse::decode(response.encode_to_vec().as_slice()).unwrap();
        assert_eq!(response, decoded);
    }

    #[test]
    fn service_paths_match_upstream_grpc_method_names() {
        assert_eq!(
            HANDLE_REQUEST_PATH,
            "/alertmanagerpb.Alertmanager/HandleRequest"
        );
        assert_eq!(
            UPDATE_STATE_PATH,
            "/alertmanagerpb.Alertmanager/UpdateState"
        );
        assert_eq!(READ_STATE_PATH, "/alertmanagerpb.Alertmanager/ReadState");
    }
}
