//! Store-gateway gRPC client factory and client pool used by the querier.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/store_gateway_client.go

#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{Buf, Bytes};
use http_body::Body as HttpBody;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt};
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{timer_service, ManagedBasicService};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_proto::storegatewaypb::store_gateway_client::StoreGatewayClient as RawStoreGatewayClient;
use tower::Service;

const DEFAULT_STORE_GATEWAY_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const STORE_GATEWAY_HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(10);
const STORE_GATEWAY_HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const STORE_GATEWAY_MAX_CONCURRENT_HEALTH_CHECKS: usize = 16;

#[derive(Clone, PartialEq, prost::Message)]
struct GrpcHealthCheckRequest {
    #[prost(string, tag = "1")]
    service: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GrpcHealthCheckResponse {
    #[prost(int32, tag = "1")]
    status: i32,
}

struct StoreGatewayClientSpan {
    service_name: String,
    span_ctx: mimir_common::tracing::TraceContext,
    parent_span_id: Option<[u8; 8]>,
    full_method: &'static str,
    server_addr: String,
    start_ns: u64,
}

impl StoreGatewayClientSpan {
    fn finish(self, code: i32) {
        let mut exported = mimir_common::tracing::ExportedSpan {
            service_name: self.service_name,
            trace_id: self.span_ctx.trace_id,
            span_id: self.span_ctx.span_id,
            parent_span_id: self.parent_span_id,
            name: self.full_method.trim_start_matches('/').to_string(),
            kind: 3, // OTLP SPAN_KIND_CLIENT
            start_time_unix_nano: self.start_ns,
            end_time_unix_nano: mimir_common::tracing::now_unix_nanos(),
            attributes: mimir_common::tracing::grpc_span_attributes(
                self.full_method,
                code,
                (!self.server_addr.is_empty()).then_some(self.server_addr.as_str()),
            ),
            status_error: code != 0,
        };
        if let Some(ref ts) = self.span_ctx.tracestate {
            exported.set_trace_state(ts.clone());
        }
        mimir_common::tracing::export_span(exported);
    }
}

fn inject_store_gateway_trace_with_runtime(
    metadata: &mut tonic::metadata::MetadataMap,
    full_method: &'static str,
    server_addr: &str,
    runtime: Option<&mimir_common::tracing::TracingRuntime>,
) -> Option<StoreGatewayClientSpan> {
    let rt = runtime.filter(|t| t.enabled)?;
    let parent = mimir_common::tracing::current_propagation_context().unwrap_or_default();
    let (span_ctx, parent_span_id) =
        mimir_common::tracing::start_client_span_context_with_runtime(rt, &parent);
    for (key, value) in span_ctx.inject_headers(&rt.propagators) {
        if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
            metadata.insert(key, val);
        }
    }
    (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| StoreGatewayClientSpan {
        service_name: rt.service_name.clone(),
        span_ctx,
        parent_span_id,
        full_method,
        server_addr: server_addr.to_string(),
        start_ns: mimir_common::tracing::now_unix_nanos(),
    })
}

#[derive(Clone)]
struct StoreGatewayGrpcClient {
    inner: RawStoreGatewayClient<GrpcCompressionChannel<ByteCountingService<Channel>>>,
    cluster_validation_label: String,
    invalid_cluster_validation: RequestInvalidClusterValidationLabels,
    server_addr: String,
    request_timeout: Duration,
}

impl StoreGatewayGrpcClient {
    fn new(
        inner: GrpcCompressionChannel<ByteCountingService<Channel>>,
        cluster_validation_label: String,
        invalid_cluster_validation: RequestInvalidClusterValidationLabels,
        server_addr: String,
    ) -> Self {
        Self {
            inner: RawStoreGatewayClient::new(inner)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            cluster_validation_label,
            invalid_cluster_validation,
            server_addr,
            request_timeout: DEFAULT_STORE_GATEWAY_REQUEST_TIMEOUT,
        }
    }

    fn prepare_request<T>(
        &self,
        message: T,
        metadata: tonic::metadata::MetadataMap,
        full_method: &'static str,
    ) -> (tonic::Request<T>, Option<StoreGatewayClientSpan>) {
        let mut request = tonic::Request::new(message);
        *request.metadata_mut() = metadata;
        if !self.request_timeout.is_zero() {
            request.set_timeout(self.request_timeout);
        }
        let span = inject_store_gateway_trace_with_runtime(
            request.metadata_mut(),
            full_method,
            &self.server_addr,
            mimir_common::tracing::global_tracing(),
        );
        (request, span)
    }

    fn handle_unary_error(&self, method: &str, status: Status) -> Status {
        if !self.cluster_validation_label.is_empty() && is_invalid_cluster_label(&status) {
            let msg = format!("request rejected by the server: {}", status.message());
            self.invalid_cluster_validation.report(&msg, method);
            return Status::internal(msg);
        }
        wrap_store_gateway_status(status)
    }

    async fn series(
        &mut self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            SERIES_OPERATION,
        );
        let res = self.inner.series(request).await.map_err(wrap_store_gateway_status);
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => status.code() as i32,
            };
            span.finish(code);
        }
        res
    }

    async fn label_names(
        &mut self,
        request: LabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_unary_metadata(context, &self.cluster_validation_label),
            "/gatewaypb.StoreGateway/LabelNames",
        );
        let res = self
            .inner
            .label_names(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| {
                self.handle_unary_error("/gatewaypb.StoreGateway/LabelNames", status)
            });
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => status.code() as i32,
            };
            span.finish(code);
        }
        res
    }

    async fn label_values(
        &mut self,
        request: LabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_unary_metadata(context, &self.cluster_validation_label),
            "/gatewaypb.StoreGateway/LabelValues",
        );
        let res = self
            .inner
            .label_values(request)
            .await
            .map(|response| response.into_inner())
            .map_err(|status| {
                self.handle_unary_error("/gatewaypb.StoreGateway/LabelValues", status)
            });
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => status.code() as i32,
            };
            span.finish(code);
        }
        res
    }

    async fn search_label_names(
        &mut self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            SEARCH_LABEL_NAMES_OPERATION,
        );
        let res = self
            .inner
            .search_label_names(request)
            .await
            .map_err(wrap_store_gateway_status);
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => status.code() as i32,
            };
            span.finish(code);
        }
        res
    }

    async fn search_label_values(
        &mut self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            SEARCH_LABEL_VALUES_OPERATION,
        );
        let res = self
            .inner
            .search_label_values(request)
            .await
            .map_err(wrap_store_gateway_status);
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => status.code() as i32,
            };
            span.finish(code);
        }
        res
    }
}

fn wrap_store_gateway_status(err: Status) -> Status {
    match mimir_proto::storegatewaypb::wrap_grpc_error_with_context_error(None, err) {
        Ok(status) => status,
        Err(err) => err.status().clone(),
    }
}
use mimir_proto::storepb::{
    LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
    SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
    SeriesResponse,
};
use mimir_ring::ring::replication_strategy::{Operation, REPORTING};
use mimir_ring::ring::{Ring, RingError};
use prometheus::{Counter, CounterVec, Gauge, HistogramOpts, Opts, Registry};
use tonic::transport::Channel;
use tonic::Status;

pub const CLIENT_REQUEST_DURATION_METRIC: &str =
    "cortex_storegateway_client_request_duration_seconds";
pub const CLIENT_TRANSFERRED_BYTES_METRIC: &str =
    "cortex_storegateway_client_transferred_bytes_total";
pub const CLIENTS_METRIC: &str = "cortex_storegateway_clients";
pub const INVALID_CLUSTER_VALIDATION_METRIC: &str =
    "cortex_client_invalid_cluster_validation_label_requests_total";
const SERIES_OPERATION: &str = "/gatewaypb.StoreGateway/Series";
const SEARCH_LABEL_NAMES_OPERATION: &str = "/gatewaypb.StoreGateway/SearchLabelNames";
const SEARCH_LABEL_VALUES_OPERATION: &str = "/gatewaypb.StoreGateway/SearchLabelValues";
pub const GRPC_CONTEXT_METADATA_TENANT_ID: &str = "__org_id__";
pub const GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT: &str = "__bktidx_updated_at__";
pub const METADATA_CLUSTER_VALIDATION_LABEL_KEY: &str = "x-cluster";

#[derive(Clone, Debug, Default)]
pub struct StoreGatewayRequestContext {
    pub tenant_id: Option<String>,
    pub bucket_index_updated_at: Option<i64>,
    /// Cancelled when the query is cancelled or its querier is closed.
    pub cancellation: Option<crate::block_streaming::StreamContext>,
}

impl PartialEq for StoreGatewayRequestContext {
    fn eq(&self, other: &Self) -> bool {
        self.tenant_id == other.tenant_id
            && self.bucket_index_updated_at == other.bucket_index_updated_at
    }
}

impl Eq for StoreGatewayRequestContext {}

/// Go `dskit/middleware/grpc_instrumentation.go` status_code label for a finished gRPC call.
fn status_code_label(err: Option<&Status>) -> String {
    match err {
        None => "2xx".to_string(),
        Some(status) if status.code() == tonic::Code::Cancelled => "cancel".to_string(),
        Some(status) if (100..600).contains(&(status.code() as i32)) => {
            format!("{}xx", status.code() as i32 / 100)
        }
        Some(_) => "error".to_string(),
    }
}

/// Records the duration of a streaming call exactly once, when the stream ends or is dropped.
/// A stream dropped before it finished is recorded as `cancel`.
pub struct StreamMetricsGuard {
    request_duration: prometheus::HistogramVec,
    operation: &'static str,
    started: Instant,
    recorded: std::sync::atomic::AtomicBool,
}

impl StreamMetricsGuard {
    pub fn new(
        request_duration: prometheus::HistogramVec,
        operation: &'static str,
        started: Instant,
    ) -> Self {
        Self {
            request_duration,
            operation,
            started,
            recorded: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn record_once(&self, status_code: &str) {
        if self
            .recorded
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.request_duration
            .with_label_values(&[self.operation, status_code])
            .observe(self.started.elapsed().as_secs_f64());
    }

    pub fn finish_ok(&self) {
        self.record_once("2xx");
    }

    pub fn finish_err(&self, status: &Status) {
        self.record_once(&status_code_label(Some(status)));
    }

    pub fn finish_canceled(&self) {
        self.record_once("cancel");
    }
}

impl Drop for StreamMetricsGuard {
    fn drop(&mut self) {
        self.record_once("cancel");
    }
}

pub const fn store_gateway_blocks_read_operation() -> Operation {
    Operation::new(&[InstanceState::Active], &[InstanceState::Joining])
}

#[derive(Clone, Debug)]
pub struct StoreGatewayClientConfig {
    pub grpc: mimir_proto::grpcclient::Config,
    pub health_check_grace_period: Duration,
}

impl Default for StoreGatewayClientConfig {
    fn default() -> Self {
        Self {
            grpc: mimir_proto::grpcclient::Config::default(),
            health_check_grace_period: Duration::ZERO,
        }
    }
}

#[derive(Clone)]
pub struct RequestInvalidClusterValidationLabels {
    pub counter: CounterVec,
    pub cluster_label: String,
    pub logger: Option<Arc<dyn Logger>>,
}

impl RequestInvalidClusterValidationLabels {
    pub fn report(&self, msg: &str, method: &str) {
        if let Some(logger) = &self.logger {
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", msg),
                    ("method", method),
                    ("cluster_validation_label", self.cluster_label.as_str()),
                ],
            );
        }
        self.counter.with_label_values(&[method]).inc();
    }
}

pub fn new_request_invalid_cluster_validation_labels_total_counter(
    registry: Option<&Registry>,
    client: &str,
    protocol: &str,
) -> CounterVec {
    let counter = CounterVec::new(
        Opts::new(
            INVALID_CLUSTER_VALIDATION_METRIC,
            "Number of requests with invalid cluster validation label.",
        )
        .const_label("client", client)
        .const_label("protocol", protocol),
        &["method"],
    );
    match counter {
        Ok(counter) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(counter.clone()));
            }
            counter
        }
        Err(err) => panic!("invalid metric {INVALID_CLUSTER_VALIDATION_METRIC}: {err}"),
    }
}

#[derive(Clone)]
pub struct StoreGatewayClientFactory {
    pub request_duration: prometheus::HistogramVec,
    pub invalid_cluster_validation: RequestInvalidClusterValidationLabels,
    pub transferred_bytes: CounterVec,
    pub client_cfg: mimir_proto::grpcclient::Config,
}

impl StoreGatewayClientFactory {
    pub fn from_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        let channel = crate::grpc_client::channel(&instance.addr, &self.client_cfg)?;
        let transferred_bytes = self
            .transferred_bytes
            .with_label_values(&[instance.zone.as_str()]);
        let store = StoreGatewayGrpcClient::new(
            GrpcCompressionChannel::new(
                ByteCountingService {
                    inner: channel.clone(),
                    transferred_bytes: transferred_bytes.clone(),
                },
                &self.client_cfg.grpc_compression,
                self.client_cfg.max_recv_msg_size,
                self.client_cfg.max_send_msg_size,
            ),
            self.client_cfg.cluster_validation_label.clone(),
            self.invalid_cluster_validation.clone(),
            instance.addr.clone(),
        );
        let client = StoreGatewayClient {
            inner: store,
            conn: channel,
            instance: instance.clone(),
            request_duration: self.request_duration.clone(),
            transferred_bytes,
        };
        Ok(Arc::new(client))
    }
}

pub fn new_store_gateway_client_factory(
    client_cfg: mimir_proto::grpcclient::Config,
    registry: Option<&Registry>,
    logger: Option<Arc<dyn Logger>>,
) -> StoreGatewayClientFactory {
    let request_duration = prometheus::HistogramVec::new(
        HistogramOpts::new(
            CLIENT_REQUEST_DURATION_METRIC,
            "Time spent executing requests to the store-gateway.",
        )
        .buckets(prometheus::exponential_buckets(0.008, 4.0, 7).unwrap_or_default())
        .const_label("client", "querier"),
        &["operation", "status_code"],
    );
    let request_duration = match request_duration {
        Ok(histogram) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(histogram.clone()));
            }
            histogram
        }
        Err(err) => panic!("invalid metric {CLIENT_REQUEST_DURATION_METRIC}: {err}"),
    };

    let transferred_bytes = CounterVec::new(
        Opts::new(
            CLIENT_TRANSFERRED_BYTES_METRIC,
            "Total bytes transferred to/from the store-gateway.",
        ),
        &["store_gateway_zone"],
    );
    let transferred_bytes = match transferred_bytes {
        Ok(counter) => {
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(counter.clone()));
            }
            counter
        }
        Err(err) => panic!("invalid metric {CLIENT_TRANSFERRED_BYTES_METRIC}: {err}"),
    };

    let invalid_cluster_validation = RequestInvalidClusterValidationLabels {
        counter: new_request_invalid_cluster_validation_labels_total_counter(
            registry,
            "store-gateway",
            "grpc",
        ),
        cluster_label: client_cfg.cluster_validation_label.clone(),
        logger,
    };

    StoreGatewayClientFactory {
        request_duration,
        invalid_cluster_validation,
        transferred_bytes,
        client_cfg,
    }
}

/// gRPC wire-byte accounting, ported from `grpcstats.NewDataTransferStatsHandler`.
///
/// Go's gRPC stats handler observes the wire length of every payload sent and
/// received by the client. We wrap the transport service so each HTTP/2 DATA
/// frame contributes its payload length to the same Prometheus counter.
#[derive(Clone)]
pub struct ByteCountingService<S> {
    inner: S,
    transferred_bytes: Counter,
}

impl<S, B> Service<http::Request<tonic::body::BoxBody>> for ByteCountingService<S>
where
    S: Service<http::Request<tonic::body::BoxBody>, Response = http::Response<B>>,
    S::Future: Future<Output = Result<http::Response<B>, S::Error>> + Send + 'static,
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send,
{
    type Response = http::Response<UnsyncBoxBody<Bytes, B::Error>>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let request_counter = self.transferred_bytes.clone();
        let request = request.map(|body| {
            body.map_frame(move |frame| {
                if let Some(data) = frame.data_ref() {
                    request_counter.inc_by(data.remaining() as f64);
                }
                frame
            })
            .boxed_unsync()
        });
        let response_counter = self.transferred_bytes.clone();
        let future = self.inner.call(request);
        Box::pin(async move {
            let response = future.await?;
            let (parts, body) = response.into_parts();
            let body = body
                .map_frame(move |frame| {
                    if let Some(data) = frame.data_ref() {
                        response_counter.inc_by(data.remaining() as f64);
                    }
                    frame
                })
                .boxed_unsync();
            Ok(http::Response::from_parts(parts, body))
        })
    }
}

#[derive(Clone)]
pub struct StoreGatewayClient {
    inner: StoreGatewayGrpcClient,
    pub conn: Channel,
    pub instance: InstanceDesc,
    pub request_duration: prometheus::HistogramVec,
    pub transferred_bytes: Counter,
}

fn outgoing_metadata(context: &StoreGatewayRequestContext) -> tonic::metadata::MetadataMap {
    let mut metadata = tonic::metadata::MetadataMap::new();
    if let Some(tenant_id) = context.tenant_id.as_deref().filter(|value| !value.is_empty()) {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(tenant_id) {
            metadata.insert(mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME, value.clone());
            metadata.insert(GRPC_CONTEXT_METADATA_TENANT_ID, value);
        }
    }
    if let Some(updated_at) = context.bucket_index_updated_at {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(updated_at.to_string()) {
            metadata.insert(GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT, value);
        }
    }
    metadata
}

fn outgoing_unary_metadata(
    context: &StoreGatewayRequestContext,
    cluster_validation_label: &str,
) -> tonic::metadata::MetadataMap {
    let mut metadata = outgoing_metadata(context);
    if !cluster_validation_label.is_empty() {
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(cluster_validation_label) {
            metadata.insert(METADATA_CLUSTER_VALIDATION_LABEL_KEY, value);
        }
    }
    metadata
}

fn is_invalid_cluster_label(status: &Status) -> bool {
    use mimir_proto::grpcutilpb::{
        decode_status_details, unpack_any, ErrorCause, ErrorDetails,
        GRPCUTIL_ERROR_DETAILS_TYPE_URL,
    };
    let Ok(decoded) = decode_status_details(status) else {
        return false;
    };
    let [detail] = decoded.details.as_slice() else {
        return false;
    };
    unpack_any::<ErrorDetails>(detail, GRPCUTIL_ERROR_DETAILS_TYPE_URL)
        .and_then(Result::ok)
        .is_some_and(|details| details.cause == ErrorCause::WrongClusterValidationLabel as i32)
}

impl StoreGatewayClient {
    fn stream_guard(&self, operation: &'static str, started: Instant) -> StreamMetricsGuard {
        StreamMetricsGuard::new(self.request_duration.clone(), operation, started)
    }

    pub async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard(SERIES_OPERATION, Instant::now());
        match inner.series(request, context).await {
            Ok(response) => Ok((response, Some(guard))),
            Err(status) => {
                guard.finish_err(&status);
                Err(status)
            }
        }
    }

    pub async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard(SEARCH_LABEL_NAMES_OPERATION, Instant::now());
        match inner.search_label_names(request, context).await {
            Ok(response) => Ok((response, Some(guard))),
            Err(status) => {
                guard.finish_err(&status);
                Err(status)
            }
        }
    }

    pub async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard(SEARCH_LABEL_VALUES_OPERATION, Instant::now());
        match inner.search_label_values(request, context).await {
            Ok(response) => Ok((response, Some(guard))),
            Err(status) => {
                guard.finish_err(&status);
                Err(status)
            }
        }
    }

    pub async fn series(
        &self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard("/gatewaypb.StoreGateway/Series", Instant::now());
        let result = inner.series(request, context).await;
        match &result {
            Ok(_) => guard.finish_ok(),
            Err(status) => guard.finish_err(status),
        }
        result
    }

    pub async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard("/gatewaypb.StoreGateway/LabelNames", Instant::now());
        let result = inner.label_names(request, context).await;
        match &result {
            Ok(_) => guard.finish_ok(),
            Err(status) => guard.finish_err(status),
        }
        result
    }

    pub async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard("/gatewaypb.StoreGateway/LabelValues", Instant::now());
        let result = inner.label_values(request, context).await;
        match &result {
            Ok(_) => guard.finish_ok(),
            Err(status) => guard.finish_err(status),
        }
        result
    }

    pub async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard("/gatewaypb.StoreGateway/SearchLabelNames", Instant::now());
        let result = inner.search_label_names(request, context).await;
        match &result {
            Ok(_) => guard.finish_ok(),
            Err(status) => guard.finish_err(status),
        }
        result
    }

    pub async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let mut inner = self.inner.clone();
        let guard = self.stream_guard("/gatewaypb.StoreGateway/SearchLabelValues", Instant::now());
        let result = inner.search_label_values(request, context).await;
        match &result {
            Ok(_) => guard.finish_ok(),
            Err(status) => guard.finish_err(status),
        }
        result
    }
}

impl std::fmt::Display for StoreGatewayClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.remote_address())
    }
}

#[async_trait]
pub trait BlocksStoreClient: Send + Sync {
    async fn series(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status>;
    async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status>;
    async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status>;
    async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status>;
    async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status>;
    /// Like `series`, additionally returning a guard that records the full-stream duration
    /// when the stream finishes or is dropped.
    async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.series(request, context)
            .await
            .map(|response| (response, None))
    }
    async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.search_label_names(request, context)
            .await
            .map(|response| (response, None))
    }
    async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        self.search_label_values(request, context)
            .await
            .map(|response| (response, None))
    }
    fn remote_address(&self) -> String;
    fn remote_zone(&self) -> String;
    /// Runs `/grpc.health.v1.Health/Check` with org `"0"`, matching Go `dskit/ring/client/pool.go:305-318`.
    async fn health_check(&self, _timeout: Duration) -> Result<(), String> {
        Ok(())
    }
}

#[async_trait]
impl BlocksStoreClient for StoreGatewayClient {
    async fn series_with_metrics(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::series_with_metrics(self, request, &context).await
    }

    async fn search_label_names_with_metrics(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::search_label_names_with_metrics(self, request, &context).await
    }

    async fn search_label_values_with_metrics(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<
        (
            tonic::Response<tonic::codec::Streaming<SearchResultBatch>>,
            Option<StreamMetricsGuard>,
        ),
        Status,
    > {
        StoreGatewayClient::search_label_values_with_metrics(self, request, &context).await
    }

    async fn series(
        &self,
        request: SeriesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        StoreGatewayClient::series(self, request, &context).await
    }

    async fn label_names(
        &self,
        request: LabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        StoreGatewayClient::label_names(self, request, &context).await
    }

    async fn label_values(
        &self,
        request: LabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, Status> {
        StoreGatewayClient::label_values(self, request, &context).await
    }

    async fn search_label_names(
        &self,
        request: SearchLabelNamesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        StoreGatewayClient::search_label_names(self, request, &context).await
    }

    async fn search_label_values(
        &self,
        request: SearchLabelValuesRequest,
        context: StoreGatewayRequestContext,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        StoreGatewayClient::search_label_values(self, request, &context).await
    }

    fn remote_address(&self) -> String {
        self.instance.addr.clone()
    }

    fn remote_zone(&self) -> String {
        self.instance.zone.clone()
    }

    async fn health_check(&self, timeout: Duration) -> Result<(), String> {
        let mut client = tonic::client::Grpc::new(self.conn.clone());
        client
            .ready()
            .await
            .map_err(|e| format!("health check client not ready: {e}"))?;
        let mut req = tonic::Request::new(GrpcHealthCheckRequest {
            service: String::new(),
        });
        if !timeout.is_zero() {
            req.set_timeout(timeout);
        }
        req.metadata_mut().insert(
            mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME,
            tonic::metadata::MetadataValue::from_static("0"),
        );
        let codec =
            tonic::codec::ProstCodec::<GrpcHealthCheckRequest, GrpcHealthCheckResponse>::default();
        let resp = client
            .unary(
                req,
                http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check"),
                codec,
            )
            .await
            .map_err(|e| e.to_string())?
            .into_inner();
        if resp.status != 1 {
            return Err(format!("failing healthcheck status: {}", resp.status));
        }
        Ok(())
    }
}

struct PooledStoreGatewayClient {
    client: Arc<dyn BlocksStoreClient>,
    first_failed_health_check: Option<Instant>,
}

pub struct StoreGatewayClientPool {
    inner: Arc<ManagedBasicService>,
    discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
    factory: StoreGatewayClientFactory,
    clients: Arc<parking_lot::Mutex<HashMap<String, PooledStoreGatewayClient>>>,
    clients_count: Gauge,
    health_check_grace_period: Duration,
    health_check_timeout: Duration,
}

impl StoreGatewayClientPool {
    pub fn new(
        discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
        factory: StoreGatewayClientFactory,
        registry: Option<&Registry>,
    ) -> Self {
        Self::new_with_health_config(
            discovery,
            factory,
            registry,
            STORE_GATEWAY_HEALTH_CHECK_INTERVAL,
            STORE_GATEWAY_HEALTH_CHECK_TIMEOUT,
            Duration::ZERO,
        )
    }

    pub fn new_with_health_config(
        discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
        factory: StoreGatewayClientFactory,
        registry: Option<&Registry>,
        check_interval: Duration,
        health_check_timeout: Duration,
        health_check_grace_period: Duration,
    ) -> Self {
        let clients_count = Gauge::with_opts(
            Opts::new(
                CLIENTS_METRIC,
                "The current number of store-gateway clients in the pool.",
            )
            .const_label("client", "querier"),
        );
        let clients_count = match clients_count {
            Ok(gauge) => {
                if let Some(registry) = registry {
                    let _ = registry.register(Box::new(gauge.clone()));
                }
                gauge
            }
            Err(err) => panic!("invalid metric {CLIENTS_METRIC}: {err}"),
        };
        let clients: Arc<parking_lot::Mutex<HashMap<String, PooledStoreGatewayClient>>> =
            Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let mut pool = Self {
            inner: ManagedBasicService::new(None, None, None),
            discovery,
            factory,
            clients: Arc::clone(&clients),
            clients_count: clients_count.clone(),
            health_check_grace_period,
            health_check_timeout,
        };
        let iter_clients = Arc::clone(&clients);
        let iter_discovery = Arc::clone(&pool.discovery);
        let iter_gauge = clients_count;
        let interval = check_interval.max(Duration::from_millis(50));
        pool.inner = timer_service(
            interval,
            None,
            move |_ctx| {
                let clients = Arc::clone(&iter_clients);
                let discovery = Arc::clone(&iter_discovery);
                let gauge = iter_gauge.clone();
                Box::pin(async move {
                    Self::run_cleanup_iteration(
                        &clients,
                        discovery.as_ref(),
                        &gauge,
                        health_check_timeout,
                        health_check_grace_period,
                    )
                    .await;
                    Ok(())
                })
            },
            None,
        );
        pool
    }

    async fn run_cleanup_iteration(
        clients: &Arc<parking_lot::Mutex<HashMap<String, PooledStoreGatewayClient>>>,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        gauge: &Gauge,
        health_check_timeout: Duration,
        health_check_grace_period: Duration,
    ) {
        if let Ok(addrs) = discovery() {
            let mut guard = clients.lock();
            guard.retain(|addr, _| addrs.contains(addr));
            gauge.set(guard.len() as f64);
        }
        let snapshot: Vec<(String, Arc<dyn BlocksStoreClient>)> = clients
            .lock()
            .iter()
            .map(|(addr, entry)| (addr.clone(), Arc::clone(&entry.client)))
            .collect();
        if snapshot.is_empty() {
            return;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(
            STORE_GATEWAY_MAX_CONCURRENT_HEALTH_CHECKS,
        ));
        let mut futs = futures::stream::FuturesUnordered::new();
        for (addr, client) in snapshot {
            let sem = Arc::clone(&sem);
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = client.health_check(health_check_timeout).await;
                (addr, res)
            });
        }
        use futures::StreamExt as _;
        while let Some((addr, res)) = futs.next().await {
            let mut guard = clients.lock();
            let Some(entry) = guard.get_mut(&addr) else {
                continue;
            };
            match res {
                Ok(()) => {
                    entry.first_failed_health_check = None;
                }
                Err(_) => {
                    let first_failed = *entry
                        .first_failed_health_check
                        .get_or_insert_with(Instant::now);
                    if first_failed.elapsed() >= health_check_grace_period {
                        guard.remove(&addr);
                        gauge.set(guard.len() as f64);
                    }
                }
            }
        }
    }

    pub async fn clean_once(&self) {
        Self::run_cleanup_iteration(
            &self.clients,
            self.discovery.as_ref(),
            &self.clients_count,
            self.health_check_timeout,
            self.health_check_grace_period,
        )
        .await;
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.inner)
    }

    pub fn get_client_for_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        if let Some(entry) = self.clients.lock().get(&instance.addr) {
            return Ok(Arc::clone(&entry.client));
        }
        let client = self.factory.from_instance(instance)?;
        let mut clients = self.clients.lock();
        if let Some(existing) = clients.get(&instance.addr) {
            return Ok(Arc::clone(&existing.client));
        }
        clients.insert(
            instance.addr.clone(),
            PooledStoreGatewayClient {
                client: Arc::clone(&client),
                first_failed_health_check: None,
            },
        );
        self.clients_count.set(clients.len() as f64);
        Ok(client)
    }

    pub fn get_client_for(&self, addr: &str) -> Result<Arc<dyn BlocksStoreClient>, String> {
        self.get_client_for_instance(&InstanceDesc {
            addr: addr.to_string(),
            ..Default::default()
        })
    }

    pub fn remove_client_for(&self, addr: &str) {
        let mut clients = self.clients.lock();
        clients.remove(addr);
        self.clients_count.set(clients.len() as f64);
    }

    pub fn len(&self) -> usize {
        self.clients.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub fn new_store_gateway_client_pool(
    discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
    client_config: StoreGatewayClientConfig,
    logger: Option<Arc<dyn Logger>>,
    registry: Option<&Registry>,
) -> StoreGatewayClientPool {
    let grace = client_config.health_check_grace_period;
    let factory = new_store_gateway_client_factory(client_config.grpc, registry, logger);
    StoreGatewayClientPool::new_with_health_config(
        discovery,
        factory,
        registry,
        STORE_GATEWAY_HEALTH_CHECK_INTERVAL,
        STORE_GATEWAY_HEALTH_CHECK_TIMEOUT,
        grace,
    )
}

pub fn new_ring_service_discovery(
    ring: Arc<Ring>,
) -> Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync> {
    Arc::new(move || {
        let set = ring.get_all_healthy(REPORTING).map_err(|err| {
            if matches!(err, RingError::EmptyRing) {
                return String::new();
            }
            err.to_string()
        });
        match set {
            Ok(set) => Ok(set
                .instances
                .iter()
                .map(|instance| instance.addr.clone())
                .collect()),
            Err(err) if err.is_empty() => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    })
}

#[cfg(test)]
mod outgoing_metadata_tests {
    use super::*;

    #[test]
    fn store_gateway_requests_carry_org_id_header_and_tenant_metadata() {
        let md = outgoing_metadata(&StoreGatewayRequestContext {
            tenant_id: Some("tenant-a".to_string()),
            bucket_index_updated_at: Some(1_700_000_000),
            cancellation: None,
        });
        assert_eq!(md.get("x-scope-orgid").and_then(|v| v.to_str().ok()), Some("tenant-a"));
        assert_eq!(md.get("__org_id__").and_then(|v| v.to_str().ok()), Some("tenant-a"));
        assert_eq!(
            md.get(GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT).and_then(|v| v.to_str().ok()),
            Some("1700000000")
        );

        let md = outgoing_metadata(&StoreGatewayRequestContext::default());
        assert!(md.get("x-scope-orgid").is_none());
        assert!(md.get("__org_id__").is_none());
    }

    #[tokio::test]
    async fn store_gateway_injects_trace_headers_and_default_grpc_timeout() {
        let rt = mimir_common::tracing::TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: mimir_common::tracing::PropagatorSet::default(),
            sampler: mimir_common::tracing::SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: None,
        };
        let parent = mimir_common::tracing::TraceContext {
            trace_id: [0x55; 16],
            span_id: [0x66; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=sg".to_string()),
            baggage: Some("region=east".to_string()),
        };

        let mut md = outgoing_metadata(&StoreGatewayRequestContext {
            tenant_id: Some("tenant-a".to_string()),
            bucket_index_updated_at: None,
            cancellation: None,
        });
        mimir_common::tracing::with_trace_context(parent.clone(), async {
            let _ = inject_store_gateway_trace_with_runtime(
                &mut md,
                SERIES_OPERATION,
                "127.0.0.1:9096",
                Some(&rt),
            );
        })
        .await;

        assert!(md
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with(&format!("00-{}-", parent.trace_id_hex()))));
        assert_eq!(
            md.get("tracestate").and_then(|v| v.to_str().ok()),
            Some("vendor=sg")
        );
        assert_eq!(
            md.get("baggage").and_then(|v| v.to_str().ok()),
            Some("region=east")
        );
        assert!(md
            .get("uber-trace-id")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.ends_with(":0:1")));
    }

    #[tokio::test]
    async fn store_gateway_pool_health_checks_and_respects_grace_period() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        struct MockHealthSg {
            addr: String,
            healthy: Arc<AtomicBool>,
            checks: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl BlocksStoreClient for MockHealthSg {
            async fn series(
                &self,
                _request: SeriesRequest,
                _context: StoreGatewayRequestContext,
            ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn label_names(
                &self,
                _request: LabelNamesRequest,
                _context: StoreGatewayRequestContext,
            ) -> Result<LabelNamesResponse, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn label_values(
                &self,
                _request: LabelValuesRequest,
                _context: StoreGatewayRequestContext,
            ) -> Result<LabelValuesResponse, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn search_label_names(
                &self,
                _request: SearchLabelNamesRequest,
                _context: StoreGatewayRequestContext,
            ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn search_label_values(
                &self,
                _request: SearchLabelValuesRequest,
                _context: StoreGatewayRequestContext,
            ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
                Err(Status::unimplemented("mock"))
            }
            fn remote_address(&self) -> String {
                self.addr.clone()
            }
            fn remote_zone(&self) -> String {
                "zone-a".to_string()
            }
            async fn health_check(&self, _timeout: Duration) -> Result<(), String> {
                self.checks.fetch_add(1, Ordering::AcqRel);
                if self.healthy.load(Ordering::Acquire) {
                    Ok(())
                } else {
                    Err("NOT_SERVING".to_string())
                }
            }
        }

        let healthy = Arc::new(AtomicBool::new(true));
        let checks = Arc::new(AtomicUsize::new(0));
        let addr = "127.0.0.1:29095".to_string();
        let addr_disc = addr.clone();
        let factory = new_store_gateway_client_factory(Default::default(), None, None);
        let pool = StoreGatewayClientPool::new_with_health_config(
            Arc::new(move || Ok(vec![addr_disc.clone()])),
            factory,
            None,
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::ZERO,
        );
        pool.clients.lock().insert(
            addr.clone(),
            PooledStoreGatewayClient {
                client: Arc::new(MockHealthSg {
                    addr: addr.clone(),
                    healthy: Arc::clone(&healthy),
                    checks: Arc::clone(&checks),
                }),
                first_failed_health_check: None,
            },
        );
        assert_eq!(pool.len(), 1);

        // Healthy check keeps client pooled.
        pool.clean_once().await;
        assert_eq!(checks.load(Ordering::Acquire), 1);
        assert_eq!(pool.len(), 1);

        // Failing check evicts client (grace = 0).
        healthy.store(false, Ordering::Release);
        pool.clean_once().await;
        assert_eq!(checks.load(Ordering::Acquire), 2);
        assert_eq!(pool.len(), 0);
    }
}
