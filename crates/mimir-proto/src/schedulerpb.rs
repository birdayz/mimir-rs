//! Ported from github.com/grafana/mimir/pkg/scheduler/schedulerpb/scheduler.proto and custom.go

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
pub enum FrontendToSchedulerType {
    INIT = 0,
    ENQUEUE = 1,
    CANCEL = 2,
    RESERVE = 3,
    COMPLETE_RESERVATION = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum SchedulerToFrontendStatus {
    OK = 0,
    TOO_MANY_REQUESTS_PER_TENANT = 1,
    ERROR = 2,
    SHUTTING_DOWN = 3,
    RESERVATION_NOT_FOUND = 4,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct QuerierToScheduler {
    #[prost(string, tag = "1")]
    pub querier_id: String,
}

#[derive(Clone, Default, PartialEq)]
pub struct SchedulerToQuerier {
    pub query_id: u64,
    pub frontend_address: String,
    pub user_id: String,
    pub stats_enabled: bool,
    pub queue_time_nanos: i64,
    pub root_query_id: String,
    pub payload: Option<scheduler_to_querier::Payload>,
}

impl std::fmt::Debug for SchedulerToQuerier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerToQuerier")
            .field("query_id", &self.query_id)
            .field("frontend_address", &self.frontend_address)
            .field("user_id", &self.user_id)
            .field("stats_enabled", &self.stats_enabled)
            .field("queue_time_nanos", &self.queue_time_nanos)
            .field("root_query_id", &self.root_query_id)
            .field("payload", &self.payload)
            .finish()
    }
}

impl prost::Message for SchedulerToQuerier {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        if self.query_id != 0 {
            prost::encoding::uint64::encode(1, &self.query_id, buf);
        }
        if !self.frontend_address.is_empty() {
            prost::encoding::string::encode(3, &self.frontend_address, buf);
        }
        if !self.user_id.is_empty() {
            prost::encoding::string::encode(4, &self.user_id, buf);
        }
        if self.stats_enabled {
            prost::encoding::bool::encode(5, &self.stats_enabled, buf);
        }
        if self.queue_time_nanos != 0 {
            prost::encoding::int64::encode(6, &self.queue_time_nanos, buf);
        }
        if let Some(payload) = &self.payload {
            match payload {
                scheduler_to_querier::Payload::HttpRequest(m) => {
                    prost::encoding::message::encode(2, m, buf)
                }
                scheduler_to_querier::Payload::ProtobufRequest(m) => {
                    prost::encoding::message::encode(7, m, buf)
                }
            }
        }
        if !self.root_query_id.is_empty() {
            prost::encoding::string::encode(8, &self.root_query_id, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        macro_rules! merge_payload {
            ($variant:path) => {{
                let mut owned = match self.payload.take() {
                    Some($variant(value)) => value,
                    _ => Default::default(),
                };
                prost::encoding::message::merge(wire_type, &mut owned, buf, ctx)?;
                self.payload = Some($variant(owned));
            }};
        }
        match tag {
            1 => prost::encoding::uint64::merge(wire_type, &mut self.query_id, buf, ctx)?,
            2 => merge_payload!(scheduler_to_querier::Payload::HttpRequest),
            3 => prost::encoding::string::merge(wire_type, &mut self.frontend_address, buf, ctx)?,
            4 => prost::encoding::string::merge(wire_type, &mut self.user_id, buf, ctx)?,
            5 => prost::encoding::bool::merge(wire_type, &mut self.stats_enabled, buf, ctx)?,
            6 => prost::encoding::int64::merge(wire_type, &mut self.queue_time_nanos, buf, ctx)?,
            7 => merge_payload!(scheduler_to_querier::Payload::ProtobufRequest),
            8 => prost::encoding::string::merge(wire_type, &mut self.root_query_id, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if self.query_id != 0 {
            len += prost::encoding::uint64::encoded_len(1, &self.query_id);
        }
        if !self.frontend_address.is_empty() {
            len += prost::encoding::string::encoded_len(3, &self.frontend_address);
        }
        if !self.user_id.is_empty() {
            len += prost::encoding::string::encoded_len(4, &self.user_id);
        }
        if self.stats_enabled {
            len += prost::encoding::bool::encoded_len(5, &self.stats_enabled);
        }
        if self.queue_time_nanos != 0 {
            len += prost::encoding::int64::encoded_len(6, &self.queue_time_nanos);
        }
        len += match &self.payload {
            Some(scheduler_to_querier::Payload::HttpRequest(m)) => {
                prost::encoding::message::encoded_len(2, m)
            }
            Some(scheduler_to_querier::Payload::ProtobufRequest(m)) => {
                prost::encoding::message::encoded_len(7, m)
            }
            None => 0,
        };
        if !self.root_query_id.is_empty() {
            len += prost::encoding::string::encoded_len(8, &self.root_query_id);
        }
        len
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}
pub mod scheduler_to_querier {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "2")]
        HttpRequest(crate::httpgrpcpb::HttpRequest),
        #[prost(message, tag = "7")]
        ProtobufRequest(crate::schedulerpb::ProtobufRequest),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtobufRequest {
    #[prost(message, optional, tag = "1")]
    pub payload: Option<prost_types::Any>,
    #[prost(message, repeated, tag = "2")]
    pub metadata: Vec<crate::schedulerpb::MetadataItem>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct MetadataItem {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, repeated, tag = "2")]
    pub value: Vec<String>,
}

#[derive(Clone, Default, PartialEq)]
pub struct FrontendToScheduler {
    pub r#type: i32,
    pub frontend_address: String,
    pub query_id: u64,
    pub user_id: String,
    pub stats_enabled: bool,
    pub additional_queue_dimensions: Vec<String>,
    pub root_query_id: String,
    pub reservation_id: String,
    pub slots: u64,
    pub payload: Option<frontend_to_scheduler::Payload>,
}

impl std::fmt::Debug for FrontendToScheduler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrontendToScheduler")
            .field("type", &self.r#type)
            .field("frontend_address", &self.frontend_address)
            .field("query_id", &self.query_id)
            .field("user_id", &self.user_id)
            .field("stats_enabled", &self.stats_enabled)
            .field(
                "additional_queue_dimensions",
                &self.additional_queue_dimensions,
            )
            .field("root_query_id", &self.root_query_id)
            .field("reservation_id", &self.reservation_id)
            .field("slots", &self.slots)
            .field("payload", &self.payload)
            .finish()
    }
}

impl prost::Message for FrontendToScheduler {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        if self.r#type != 0 {
            prost::encoding::int32::encode(1, &self.r#type, buf);
        }
        if !self.frontend_address.is_empty() {
            prost::encoding::string::encode(2, &self.frontend_address, buf);
        }
        if self.query_id != 0 {
            prost::encoding::uint64::encode(3, &self.query_id, buf);
        }
        if !self.user_id.is_empty() {
            prost::encoding::string::encode(4, &self.user_id, buf);
        }
        if self.stats_enabled {
            prost::encoding::bool::encode(6, &self.stats_enabled, buf);
        }
        for value in &self.additional_queue_dimensions {
            prost::encoding::string::encode(7, value, buf);
        }
        if let Some(payload) = &self.payload {
            match payload {
                frontend_to_scheduler::Payload::HttpRequest(m) => {
                    prost::encoding::message::encode(5, m, buf)
                }
                frontend_to_scheduler::Payload::ProtobufRequest(m) => {
                    prost::encoding::message::encode(8, m, buf)
                }
            }
        }
        if !self.root_query_id.is_empty() {
            prost::encoding::string::encode(9, &self.root_query_id, buf);
        }
        if !self.reservation_id.is_empty() {
            prost::encoding::string::encode(10, &self.reservation_id, buf);
        }
        if self.slots != 0 {
            prost::encoding::uint64::encode(11, &self.slots, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        macro_rules! merge_payload {
            ($variant:path) => {{
                let mut owned = match self.payload.take() {
                    Some($variant(value)) => value,
                    _ => Default::default(),
                };
                prost::encoding::message::merge(wire_type, &mut owned, buf, ctx)?;
                self.payload = Some($variant(owned));
            }};
        }
        match tag {
            1 => prost::encoding::int32::merge(wire_type, &mut self.r#type, buf, ctx)?,
            2 => prost::encoding::string::merge(wire_type, &mut self.frontend_address, buf, ctx)?,
            3 => prost::encoding::uint64::merge(wire_type, &mut self.query_id, buf, ctx)?,
            4 => prost::encoding::string::merge(wire_type, &mut self.user_id, buf, ctx)?,
            5 => merge_payload!(frontend_to_scheduler::Payload::HttpRequest),
            6 => prost::encoding::bool::merge(wire_type, &mut self.stats_enabled, buf, ctx)?,
            7 => {
                let mut value = String::new();
                prost::encoding::string::merge(wire_type, &mut value, buf, ctx)?;
                self.additional_queue_dimensions.push(value);
            }
            8 => merge_payload!(frontend_to_scheduler::Payload::ProtobufRequest),
            9 => prost::encoding::string::merge(wire_type, &mut self.root_query_id, buf, ctx)?,
            10 => prost::encoding::string::merge(wire_type, &mut self.reservation_id, buf, ctx)?,
            11 => prost::encoding::uint64::merge(wire_type, &mut self.slots, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if self.r#type != 0 {
            len += prost::encoding::int32::encoded_len(1, &self.r#type);
        }
        if !self.frontend_address.is_empty() {
            len += prost::encoding::string::encoded_len(2, &self.frontend_address);
        }
        if self.query_id != 0 {
            len += prost::encoding::uint64::encoded_len(3, &self.query_id);
        }
        if !self.user_id.is_empty() {
            len += prost::encoding::string::encoded_len(4, &self.user_id);
        }
        if self.stats_enabled {
            len += prost::encoding::bool::encoded_len(6, &self.stats_enabled);
        }
        for value in &self.additional_queue_dimensions {
            len += prost::encoding::string::encoded_len(7, value);
        }
        len += match &self.payload {
            Some(frontend_to_scheduler::Payload::HttpRequest(m)) => {
                prost::encoding::message::encoded_len(5, m)
            }
            Some(frontend_to_scheduler::Payload::ProtobufRequest(m)) => {
                prost::encoding::message::encoded_len(8, m)
            }
            None => 0,
        };
        if !self.root_query_id.is_empty() {
            len += prost::encoding::string::encoded_len(9, &self.root_query_id);
        }
        if !self.reservation_id.is_empty() {
            len += prost::encoding::string::encoded_len(10, &self.reservation_id);
        }
        if self.slots != 0 {
            len += prost::encoding::uint64::encoded_len(11, &self.slots);
        }
        len
    }

    fn clear(&mut self) {
        *self = Self::default();
    }
}
pub mod frontend_to_scheduler {
    use super::*;
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Payload {
        #[prost(message, tag = "5")]
        HttpRequest(crate::httpgrpcpb::HttpRequest),
        #[prost(message, tag = "8")]
        ProtobufRequest(crate::schedulerpb::ProtobufRequest),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct SchedulerToFrontend {
    #[prost(
        enumeration = "crate::schedulerpb::SchedulerToFrontendStatus",
        tag = "1"
    )]
    pub status: i32,
    #[prost(string, tag = "2")]
    pub error: String,
    #[prost(bool, tag = "3")]
    pub queue_reservation_supported: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NotifyQuerierShutdownRequest {
    #[prost(string, tag = "1")]
    pub querier_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct NotifyQuerierShutdownResponse {}

/// Sentinel error mirroring `ErrSchedulerIsNotRunning` in `schedulerpb/custom.go`.
pub const ERR_SCHEDULER_IS_NOT_RUNNING: &str = "scheduler is not running";

/// Ported from `MetadataSliceToMap` in `schedulerpb/custom.go`.
pub fn metadata_slice_to_map(
    items: &[MetadataItem],
) -> std::collections::HashMap<String, Vec<String>> {
    let mut metadata = std::collections::HashMap::with_capacity(items.len());
    for item in items {
        metadata.insert(item.key.clone(), item.value.clone());
    }
    metadata
}

/// Ported from `MapToMetadataSlice` in `schedulerpb/custom.go`.
pub fn map_to_metadata_slice(
    metadata: &std::collections::HashMap<String, Vec<String>>,
) -> Vec<MetadataItem> {
    metadata
        .iter()
        .map(|(key, value)| MetadataItem {
            key: key.clone(),
            value: value.clone(),
        })
        .collect()
}

/// Ported from `MetadataMapTracingCarrier` in `schedulerpb/custom.go`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetadataMapTracingCarrier(pub std::collections::HashMap<String, Vec<String>>);

impl MetadataMapTracingCarrier {
    pub fn get(&self, key: &str) -> &str {
        self.0
            .get(key)
            .and_then(|values| values.first())
            .map(String::as_str)
            .unwrap_or("")
    }

    pub fn set(&mut self, key: &str, value: &str) {
        self.0.insert(key.to_string(), vec![value.to_string()]);
    }

    pub fn keys(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }
}

impl From<std::collections::HashMap<String, Vec<String>>> for MetadataMapTracingCarrier {
    fn from(map: std::collections::HashMap<String, Vec<String>>) -> Self {
        Self(map)
    }
}

impl From<MetadataMapTracingCarrier> for std::collections::HashMap<String, Vec<String>> {
    fn from(carrier: MetadataMapTracingCarrier) -> Self {
        carrier.0
    }
}

/// Generated-equivalent Tonic gRPC client for schedulerpb.SchedulerForQuerier.
pub mod scheduler_for_querier_client {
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
    pub struct SchedulerForQuerierClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl SchedulerForQuerierClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> SchedulerForQuerierClient<T>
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

        pub async fn querier_loop(
            &mut self,
            request: impl tonic::IntoStreamingRequest<Message = crate::schedulerpb::QuerierToScheduler>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::schedulerpb::SchedulerToQuerier>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/schedulerpb.SchedulerForQuerier/QuerierLoop",
            );
            let mut req = request.into_streaming_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "schedulerpb.SchedulerForQuerier",
                "QuerierLoop",
            ));
            self.inner.streaming(req, path, codec).await
        }

        pub async fn notify_querier_shutdown(
            &mut self,
            request: impl tonic::IntoRequest<crate::schedulerpb::NotifyQuerierShutdownRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::schedulerpb::NotifyQuerierShutdownResponse>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/schedulerpb.SchedulerForQuerier/NotifyQuerierShutdown",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "schedulerpb.SchedulerForQuerier",
                "NotifyQuerierShutdown",
            ));
            self.inner.unary(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for schedulerpb.SchedulerForQuerier.
pub mod scheduler_for_querier_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait SchedulerForQuerier: std::marker::Send + std::marker::Sync + 'static {
        type QuerierLoopStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<crate::schedulerpb::SchedulerToQuerier, tonic::Status>,
            > + std::marker::Send
            + 'static;
        async fn querier_loop(
            &self,
            request: tonic::Request<tonic::Streaming<crate::schedulerpb::QuerierToScheduler>>,
        ) -> std::result::Result<tonic::Response<Self::QuerierLoopStream>, tonic::Status>;
        async fn notify_querier_shutdown(
            &self,
            request: tonic::Request<crate::schedulerpb::NotifyQuerierShutdownRequest>,
        ) -> std::result::Result<
            tonic::Response<crate::schedulerpb::NotifyQuerierShutdownResponse>,
            tonic::Status,
        >;
    }

    #[derive(Debug)]
    pub struct SchedulerForQuerierServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> SchedulerForQuerierServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for SchedulerForQuerierServer<T>
    where
        T: SchedulerForQuerier,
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
                "/schedulerpb.SchedulerForQuerier/QuerierLoop" => {
                    struct SchedulerForQuerierSvc<T: SchedulerForQuerier>(pub Arc<T>);
                    impl<T: SchedulerForQuerier>
                        tonic::server::StreamingService<crate::schedulerpb::QuerierToScheduler>
                        for SchedulerForQuerierSvc<T>
                    {
                        type Response = crate::schedulerpb::SchedulerToQuerier;
                        type ResponseStream = T::QuerierLoopStream;
                        type Future =
                            BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                tonic::Streaming<crate::schedulerpb::QuerierToScheduler>,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as SchedulerForQuerier>::querier_loop(&inner, request).await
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
                        let method = SchedulerForQuerierSvc(inner);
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
                        let res = grpc.streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/schedulerpb.SchedulerForQuerier/NotifyQuerierShutdown" => {
                    struct SchedulerForQuerierSvc<T: SchedulerForQuerier>(pub Arc<T>);
                    impl<T: SchedulerForQuerier>
                        tonic::server::UnaryService<
                            crate::schedulerpb::NotifyQuerierShutdownRequest,
                        > for SchedulerForQuerierSvc<T>
                    {
                        type Response = crate::schedulerpb::NotifyQuerierShutdownResponse;

                        type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                crate::schedulerpb::NotifyQuerierShutdownRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as SchedulerForQuerier>::notify_querier_shutdown(&inner, request)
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
                        let method = SchedulerForQuerierSvc(inner);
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

    impl<T> Clone for SchedulerForQuerierServer<T> {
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

    impl<T> tonic::server::NamedService for SchedulerForQuerierServer<T> {
        const NAME: &'static str = "schedulerpb.SchedulerForQuerier";
    }
}

/// Generated-equivalent Tonic gRPC client for schedulerpb.SchedulerForFrontend.
pub mod scheduler_for_frontend_client {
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
    pub struct SchedulerForFrontendClient<T> {
        inner: tonic::client::Grpc<T>,
    }

    impl SchedulerForFrontendClient<tonic::transport::Channel> {
        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }

    impl<T> SchedulerForFrontendClient<T>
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

        pub async fn frontend_loop(
            &mut self,
            request: impl tonic::IntoStreamingRequest<Message = crate::schedulerpb::FrontendToScheduler>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<crate::schedulerpb::SchedulerToFrontend>>,
            tonic::Status,
        > {
            self.inner.ready().await.map_err(|e| {
                tonic::Status::unknown(format!("Service was not ready: {}", e.into()))
            })?;
            let codec = tonic::codec::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/schedulerpb.SchedulerForFrontend/FrontendLoop",
            );
            let mut req = request.into_streaming_request();
            req.extensions_mut().insert(GrpcMethod::new(
                "schedulerpb.SchedulerForFrontend",
                "FrontendLoop",
            ));
            self.inner.streaming(req, path, codec).await
        }
    }
}

/// Generated-equivalent Tonic gRPC server for schedulerpb.SchedulerForFrontend.
pub mod scheduler_for_frontend_server {
    #![allow(unused_variables, dead_code, missing_docs, clippy::let_unit_value)]
    use tonic::codegen::*;

    #[async_trait]
    pub trait SchedulerForFrontend: std::marker::Send + std::marker::Sync + 'static {
        type FrontendLoopStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<crate::schedulerpb::SchedulerToFrontend, tonic::Status>,
            > + std::marker::Send
            + 'static;
        async fn frontend_loop(
            &self,
            request: tonic::Request<tonic::Streaming<crate::schedulerpb::FrontendToScheduler>>,
        ) -> std::result::Result<tonic::Response<Self::FrontendLoopStream>, tonic::Status>;
    }

    #[derive(Debug)]
    pub struct SchedulerForFrontendServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }

    impl<T> SchedulerForFrontendServer<T> {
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

    impl<T, B> tonic::codegen::Service<http::Request<B>> for SchedulerForFrontendServer<T>
    where
        T: SchedulerForFrontend,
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
                "/schedulerpb.SchedulerForFrontend/FrontendLoop" => {
                    struct SchedulerForFrontendSvc<T: SchedulerForFrontend>(pub Arc<T>);
                    impl<T: SchedulerForFrontend>
                        tonic::server::StreamingService<crate::schedulerpb::FrontendToScheduler>
                        for SchedulerForFrontendSvc<T>
                    {
                        type Response = crate::schedulerpb::SchedulerToFrontend;
                        type ResponseStream = T::FrontendLoopStream;
                        type Future =
                            BoxFuture<tonic::Response<Self::ResponseStream>, tonic::Status>;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                tonic::Streaming<crate::schedulerpb::FrontendToScheduler>,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as SchedulerForFrontend>::frontend_loop(&inner, request).await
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
                        let method = SchedulerForFrontendSvc(inner);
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
                        let res = grpc.streaming(method, req).await;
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

    impl<T> Clone for SchedulerForFrontendServer<T> {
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

    impl<T> tonic::server::NamedService for SchedulerForFrontendServer<T> {
        const NAME: &'static str = "schedulerpb.SchedulerForFrontend";
    }
}
