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
use mimir_common::services::{timer_service, ManagedBasicService, Service as _, ServiceContext};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_proto::storegatewaypb::store_gateway_client::StoreGatewayClient as RawStoreGatewayClient;
use tower::Service;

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
    #[cfg(test)]
    runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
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
        #[cfg(test)]
        if let Some(rt) = self.runtime_override {
            mimir_common::tracing::export_span_with_runtime(&rt, exported);
            return;
        }
        mimir_common::tracing::export_span(exported);
    }
}

fn inject_store_gateway_trace_with_runtime(
    metadata: &mut tonic::metadata::MetadataMap,
    full_method: &'static str,
    server_addr: &str,
    runtime: Option<&mimir_common::tracing::TracingRuntime>,
    #[cfg(test)] runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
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
        #[cfg(test)]
        runtime_override,
    })
}

#[derive(Clone)]
struct StoreGatewayGrpcClient {
    inner: RawStoreGatewayClient<GrpcCompressionChannel<ByteCountingService<Channel>>>,
    cluster_validation_label: String,
    invalid_cluster_validation: RequestInvalidClusterValidationLabels,
    server_addr: String,
    request_timeout: Option<Duration>,
    #[cfg(test)]
    tracing_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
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
            request_timeout: None,
            #[cfg(test)]
            tracing_override: None,
        }
    }

    fn prepare_request<T>(
        &self,
        message: T,
        metadata: tonic::metadata::MetadataMap,
        context_deadline: Option<Instant>,
        full_method: &'static str,
    ) -> (tonic::Request<T>, Option<StoreGatewayClientSpan>) {
        let mut request = tonic::Request::new(message);
        *request.metadata_mut() = metadata;
        if let Some(deadline) = context_deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let budget = match self.request_timeout.filter(|d| !d.is_zero()) {
                Some(cap) => remaining.min(cap),
                None => remaining,
            };
            request.set_timeout(budget.max(Duration::from_millis(1)));
        } else if let Some(timeout) = self.request_timeout.filter(|d| !d.is_zero()) {
            request.set_timeout(timeout);
        }
        #[cfg(test)]
        let rt_ref = self
            .tracing_override
            .as_deref()
            .or_else(|| mimir_common::tracing::global_tracing());
        #[cfg(not(test))]
        let rt_ref = mimir_common::tracing::global_tracing();
        let span = inject_store_gateway_trace_with_runtime(
            request.metadata_mut(),
            full_method,
            &self.server_addr,
            rt_ref,
            #[cfg(test)]
            self.tracing_override.clone(),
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

    async fn series_with_guard(
        &mut self,
        request: SeriesRequest,
        context: &StoreGatewayRequestContext,
        guard: &StreamMetricsGuard,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            context.deadline(),
            SERIES_OPERATION,
        );
        guard.set_span(span);
        self.inner.series(request).await.map_err(wrap_store_gateway_status)
    }

    async fn label_names(
        &mut self,
        request: LabelNamesRequest,
        context: &StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_unary_metadata(context, &self.cluster_validation_label),
            context.deadline(),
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
            context.deadline(),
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

    async fn search_label_names_with_guard(
        &mut self,
        request: SearchLabelNamesRequest,
        context: &StoreGatewayRequestContext,
        guard: &StreamMetricsGuard,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            context.deadline(),
            SEARCH_LABEL_NAMES_OPERATION,
        );
        guard.set_span(span);
        self.inner
            .search_label_names(request)
            .await
            .map_err(wrap_store_gateway_status)
    }

    async fn search_label_values_with_guard(
        &mut self,
        request: SearchLabelValuesRequest,
        context: &StoreGatewayRequestContext,
        guard: &StreamMetricsGuard,
    ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
        let (request, span) = self.prepare_request(
            request,
            outgoing_metadata(context),
            context.deadline(),
            SEARCH_LABEL_VALUES_OPERATION,
        );
        guard.set_span(span);
        self.inner
            .search_label_values(request)
            .await
            .map_err(wrap_store_gateway_status)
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

impl StoreGatewayRequestContext {
    pub fn deadline(&self) -> Option<Instant> {
        self.cancellation.as_ref().and_then(|c| c.deadline())
    }

    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.cancellation = Some(match self.cancellation {
            Some(c) => c.with_deadline(deadline),
            None => crate::block_streaming::StreamContext::background().with_deadline(deadline),
        });
        self
    }

    pub fn with_timeout(self, timeout: Duration) -> Self {
        self.with_deadline(Instant::now() + timeout)
    }
}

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
    span: parking_lot::Mutex<Option<StoreGatewayClientSpan>>,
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
            span: parking_lot::Mutex::new(None),
        }
    }

    fn set_span(&self, span: Option<StoreGatewayClientSpan>) {
        *self.span.lock() = span;
    }

    fn record_once(&self, status_code: &str, grpc_code: i32) {
        if self
            .recorded
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        self.request_duration
            .with_label_values(&[self.operation, status_code])
            .observe(self.started.elapsed().as_secs_f64());
        if let Some(span) = self.span.lock().take() {
            span.finish(grpc_code);
        }
    }

    pub fn finish_ok(&self) {
        self.record_once("2xx", 0);
    }

    pub fn finish_err(&self, status: &Status) {
        self.record_once(&status_code_label(Some(status)), status.code() as i32);
    }

    pub fn finish_canceled(&self) {
        self.record_once("cancel", tonic::Code::Cancelled as i32);
    }
}

impl Drop for StreamMetricsGuard {
    fn drop(&mut self) {
        self.record_once("cancel", tonic::Code::Cancelled as i32);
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
    fn build_concrete(&self, instance: &InstanceDesc) -> Result<StoreGatewayClient, String> {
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
        Ok(StoreGatewayClient {
            inner: store,
            conn: channel,
            instance: instance.clone(),
            request_duration: self.request_duration.clone(),
            transferred_bytes,
        })
    }

    #[cfg(test)]
    fn build_concrete_for_test(&self, instance: &InstanceDesc) -> Result<StoreGatewayClient, String> {
        self.build_concrete(instance)
    }

    pub fn from_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        Ok(Arc::new(self.build_concrete(instance)?))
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
    // Match Go dskit/user/grpc.go:44-46: preserve Some("") for empty federated tenant segments;
    // omit headers only when tenant_id is None.
    if let Some(tenant_id) = context.tenant_id.as_deref() {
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
        match inner.series_with_guard(request, context, &guard).await {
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
        match inner.search_label_names_with_guard(request, context, &guard).await {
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
        match inner.search_label_values_with_guard(request, context, &guard).await {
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
        let result = inner.series_with_guard(request, context, &guard).await;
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
        let result = inner.search_label_names_with_guard(request, context, &guard).await;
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
        let result = inner.search_label_values_with_guard(request, context, &guard).await;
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
        Err("health_check is not implemented for this BlocksStoreClient".to_string())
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
        const METHOD: &str = "/grpc.health.v1.Health/Check";
        let mut req = tonic::Request::new(GrpcHealthCheckRequest {
            service: String::new(),
        });
        req.metadata_mut().insert(
            mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME,
            tonic::metadata::MetadataValue::from_static("0"),
        );
        if !self.inner.cluster_validation_label.is_empty() {
            if let Ok(v) = tonic::metadata::MetadataValue::try_from(
                self.inner.cluster_validation_label.as_str(),
            ) {
                req.metadata_mut()
                    .insert(METADATA_CLUSTER_VALIDATION_LABEL_KEY, v);
            }
        }
        #[cfg(test)]
        let rt_ref = self
            .inner
            .tracing_override
            .as_deref()
            .or_else(|| mimir_common::tracing::global_tracing());
        #[cfg(not(test))]
        let rt_ref = mimir_common::tracing::global_tracing();
        let span = inject_store_gateway_trace_with_runtime(
            req.metadata_mut(),
            METHOD,
            &self.inner.server_addr,
            rt_ref,
            #[cfg(test)]
            self.inner.tracing_override.clone(),
        );
        if timeout.is_zero() {
            if let Some(span) = span {
                span.finish(tonic::Code::DeadlineExceeded as i32);
            }
            return Err("health check timed out: context deadline exceeded".to_string());
        }
        let deadline = Instant::now() + timeout;
        let conn = self.conn.clone();
        let outcome = tokio::time::timeout(timeout, async move {
            let mut client = tonic::client::Grpc::new(conn);
            client
                .ready()
                .await
                .map_err(|e| Status::unavailable(format!("health check client not ready: {e}")))?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Status::deadline_exceeded("context deadline exceeded"));
            }
            req.set_timeout(remaining);
            let codec = tonic::codec::ProstCodec::<
                GrpcHealthCheckRequest,
                GrpcHealthCheckResponse,
            >::default();
            let resp = client
                .unary(req, http::uri::PathAndQuery::from_static(METHOD), codec)
                .await?
                .into_inner();
            Ok(resp)
        })
        .await;
        match outcome {
            Ok(Ok(resp)) => {
                if let Some(span) = span {
                    span.finish(0);
                }
                if resp.status != 1 {
                    return Err(format!("failing healthcheck status: {}", resp.status));
                }
                Ok(())
            }
            Ok(Err(status)) => {
                if let Some(span) = span {
                    span.finish(status.code() as i32);
                }
                Err(status.to_string())
            }
            Err(_) => {
                if let Some(span) = span {
                    span.finish(tonic::Code::DeadlineExceeded as i32);
                }
                Err("health check timed out: context deadline exceeded".to_string())
            }
        }
    }
}

struct PooledStoreGatewayClient {
    generation: u64,
    client: Arc<dyn BlocksStoreClient>,
    first_failed_health_check: Option<Instant>,
}

pub struct StoreGatewayClientPool {
    inner: Arc<ManagedBasicService>,
    started: Arc<std::sync::atomic::AtomicBool>,
    next_generation: std::sync::atomic::AtomicU64,
    discovery: Arc<dyn Fn() -> Result<Vec<String>, String> + Send + Sync>,
    factory: StoreGatewayClientFactory,
    clients: Arc<parking_lot::Mutex<HashMap<String, PooledStoreGatewayClient>>>,
    clients_count: Gauge,
    health_check_grace_period: Duration,
    health_check_timeout: Duration,
}

impl Drop for StoreGatewayClientPool {
    fn drop(&mut self) {
        self.inner.stop_async();
    }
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
            started: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            next_generation: std::sync::atomic::AtomicU64::new(1),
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
            move |ctx| {
                let clients = Arc::clone(&iter_clients);
                let discovery = Arc::clone(&iter_discovery);
                let gauge = iter_gauge.clone();
                Box::pin(async move {
                    tokio::select! {
                        biased;
                        _ = ctx.canceled() => Ok(()),
                        _ = Self::run_cleanup_iteration(
                            &clients,
                            discovery.as_ref(),
                            &gauge,
                            health_check_timeout,
                            health_check_grace_period,
                        ) => Ok(()),
                    }
                })
            },
            None,
        );
        pool.ensure_started();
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
        let snapshot: Vec<(String, u64, Arc<dyn BlocksStoreClient>)> = clients
            .lock()
            .iter()
            .map(|(addr, entry)| (addr.clone(), entry.generation, Arc::clone(&entry.client)))
            .collect();
        if snapshot.is_empty() {
            return;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(
            STORE_GATEWAY_MAX_CONCURRENT_HEALTH_CHECKS,
        ));
        let mut futs = futures::stream::FuturesUnordered::new();
        for (addr, generation, client) in snapshot {
            let sem = Arc::clone(&sem);
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = client.health_check(health_check_timeout).await;
                (addr, generation, res)
            });
        }
        use futures::StreamExt as _;
        while let Some((addr, generation, res)) = futs.next().await {
            let mut guard = clients.lock();
            let Some(entry) = guard.get_mut(&addr) else {
                continue;
            };
            // Never apply a stale probe result to a replacement client at the same address.
            if entry.generation != generation {
                continue;
            }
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

    fn ensure_started(&self) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            if !self
                .started
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                let inner = Arc::clone(&self.inner);
                handle.spawn(async move {
                    let _ = inner.start_async(ServiceContext::background()).await;
                });
            }
        }
    }

    pub fn stop(&self) {
        self.inner.stop_async();
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        Arc::clone(&self.inner)
    }

    pub fn get_client_for_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn BlocksStoreClient>, String> {
        self.ensure_started();
        if let Some(entry) = self.clients.lock().get(&instance.addr) {
            return Ok(Arc::clone(&entry.client));
        }
        let client = self.factory.from_instance(instance)?;
        let mut clients = self.clients.lock();
        if let Some(existing) = clients.get(&instance.addr) {
            return Ok(Arc::clone(&existing.client));
        }
        let generation = self
            .next_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        clients.insert(
            instance.addr.clone(),
            PooledStoreGatewayClient {
                generation,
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

    fn parse_grpc_timeout(raw: &str) -> Duration {
        let (num, unit) = raw.split_at(raw.len().saturating_sub(1));
        let v: u64 = num.parse().expect("valid grpc-timeout integer");
        match unit {
            "H" => Duration::from_secs(v * 3600),
            "M" => Duration::from_secs(v * 60),
            "S" => Duration::from_secs(v),
            "m" => Duration::from_millis(v),
            "u" => Duration::from_micros(v),
            "n" => Duration::from_nanos(v),
            other => panic!("unexpected grpc-timeout unit {other:?} in {raw:?}"),
        }
    }

    #[test]
    fn store_gateway_requests_carry_org_id_including_empty_federated_segment() {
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

        // Empty federated tenant segment Some("") MUST emit empty x-scope-orgid / __org_id__.
        let md_empty = outgoing_metadata(&StoreGatewayRequestContext {
            tenant_id: Some(String::new()),
            bucket_index_updated_at: None,
            cancellation: None,
        });
        assert_eq!(md_empty.get("x-scope-orgid").and_then(|v| v.to_str().ok()), Some(""));
        assert_eq!(md_empty.get("__org_id__").and_then(|v| v.to_str().ok()), Some(""));

        let md_none = outgoing_metadata(&StoreGatewayRequestContext::default());
        assert!(md_none.get("x-scope-orgid").is_none());
        assert!(md_none.get("__org_id__").is_none());
    }

    #[tokio::test]
    async fn store_gateway_rpc_propagates_remaining_deadline_trace_span_and_stream_trailer_error() {
        use mimir_common::tracing::{ExportedSpan, PropagatorSet, SamplerKind, SpanAttrValue, TracingRuntime};
        use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
        use tokio_stream::wrappers::ReceiverStream;

        struct CaptureStoreGateway {
            last_md: Arc<parking_lot::Mutex<HashMap<String, String>>>,
        }

        fn capture_md(md: &tonic::metadata::MetadataMap) -> HashMap<String, String> {
            let mut map = HashMap::new();
            for kv in md.iter() {
                if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
                    if let Ok(s) = v.to_str() {
                        map.insert(k.as_str().to_string(), s.to_string());
                    }
                }
            }
            map
        }

        #[async_trait]
        impl StoreGateway for CaptureStoreGateway {
            type SeriesStream = ReceiverStream<Result<SeriesResponse, Status>>;
            type SearchLabelNamesStream = ReceiverStream<Result<SearchResultBatch, Status>>;
            type SearchLabelValuesStream = ReceiverStream<Result<SearchResultBatch, Status>>;

            async fn series(
                &self,
                request: tonic::Request<SeriesRequest>,
            ) -> Result<tonic::Response<Self::SeriesStream>, Status> {
                *self.last_md.lock() = capture_md(request.metadata());
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                tokio::spawn(async move {
                    // Send one batch, then fail with INTERNAL trailers!
                    let _ = tx.send(Ok(SeriesResponse::default())).await;
                    let _ = tx.send(Err(Status::internal("mid-stream boom"))).await;
                });
                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }

            async fn label_names(
                &self,
                request: tonic::Request<LabelNamesRequest>,
            ) -> Result<tonic::Response<LabelNamesResponse>, Status> {
                *self.last_md.lock() = capture_md(request.metadata());
                Ok(tonic::Response::new(LabelNamesResponse::default()))
            }

            async fn label_values(
                &self,
                _request: tonic::Request<LabelValuesRequest>,
            ) -> Result<tonic::Response<LabelValuesResponse>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn search_label_names(
                &self,
                _request: tonic::Request<SearchLabelNamesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, Status> {
                Err(Status::unimplemented("unused"))
            }

            async fn search_label_values(
                &self,
                _request: tonic::Request<SearchLabelValuesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, Status> {
                Err(Status::unimplemented("unused"))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let last_md = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let svc = StoreGatewayServer::new(CaptureStoreGateway {
            last_md: Arc::clone(&last_md),
        });
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });

        let cfg = mimir_proto::grpcclient::Config {
            cluster_validation_label: "prod".to_string(),
            ..Default::default()
        };
        let factory = new_store_gateway_client_factory(cfg, None, None);
        let mut client = factory
            .build_concrete_for_test(&InstanceDesc {
                addr: addr.to_string(),
                zone: "zone-a".to_string(),
                ..Default::default()
            })
            .unwrap();
        client.inner.tracing_override = Some(Arc::clone(&rt));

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

        // 1. Unary LabelNames with 37s deadline + empty tenant Some(""):
        let ctx_37s = StoreGatewayRequestContext {
            tenant_id: Some(String::new()),
            bucket_index_updated_at: None,
            cancellation: None,
        }
        .with_timeout(Duration::from_secs(37));
        mimir_common::tracing::with_trace_context(parent.clone(), async {
            client
                .label_names(LabelNamesRequest::default(), &ctx_37s)
                .await
                .unwrap();
        })
        .await;

        let md1 = last_md.lock().clone();
        assert_eq!(md1.get("x-scope-orgid").map(String::as_str), Some(""));
        assert_eq!(md1.get("x-cluster").map(String::as_str), Some("prod"));
        let raw_to = md1.get("grpc-timeout").expect("explicit deadline must emit grpc-timeout");
        let parsed_to = parse_grpc_timeout(raw_to);
        assert!(
            parsed_to >= Duration::from_secs(30) && parsed_to <= Duration::from_secs(38),
            "expected ~37s remaining budget, got {raw_to:?} ({parsed_to:?})"
        );
        let wire_tp1 = mimir_common::tracing::parse_traceparent(md1.get("traceparent").unwrap()).unwrap();
        assert_eq!(wire_tp1.trace_id, parent.trace_id);
        assert_ne!(wire_tp1.span_id, parent.span_id);
        assert_eq!(md1.get("tracestate").map(String::as_str), Some("vendor=sg"));
        assert_eq!(md1.get("baggage").map(String::as_str), Some("region=east"));

        let s1 = spans.lock()[0].clone();
        assert_eq!(s1.span_id, wire_tp1.span_id, "wire span ID must match exported CLIENT span ID");
        assert_eq!(s1.parent_span_id, Some(parent.span_id));
        assert_eq!(s1.name, "gatewaypb.StoreGateway/LabelNames");
        assert_eq!(s1.trace_state(), Some("vendor=sg"));
        assert!(!s1.status_error);

        // 2. Streaming Series with NO deadline (unbounded -> no grpc-timeout) failing after 1st message:
        // Span MUST NOT finish when headers arrive, and MUST record INTERNAL (13) when trailer error arrives!
        let ctx_unbounded = StoreGatewayRequestContext {
            tenant_id: Some("tenant-a".to_string()),
            bucket_index_updated_at: None,
            cancellation: None,
        };
        let (resp, guard) = mimir_common::tracing::with_trace_context(parent.clone(), async {
            client
                .series_with_metrics(SeriesRequest::default(), &ctx_unbounded)
                .await
                .unwrap()
        })
        .await;
        let guard = guard.expect("StreamMetricsGuard");
        assert_eq!(
            spans.lock().len(),
            1,
            "streaming CLIENT span must NOT be exported when response headers arrive"
        );
        let md2 = last_md.lock().clone();
        assert!(
            !md2.contains_key("grpc-timeout"),
            "unbounded store-gateway call must NOT invent a fresh 120s grpc-timeout"
        );
        let wire_tp2 = mimir_common::tracing::parse_traceparent(md2.get("traceparent").unwrap()).unwrap();
        let mut stream = resp.into_inner();
        assert!(stream.message().await.unwrap().is_some(), "first batch arrives");
        assert_eq!(spans.lock().len(), 1, "span still open after first batch");
        let trailer_err = stream.message().await.unwrap_err();
        assert_eq!(trailer_err.code(), tonic::Code::Internal);
        guard.finish_err(&trailer_err);

        let recorded = spans.lock().clone();
        assert_eq!(recorded.len(), 2, "streaming span must export once stream finishes");
        let s2 = &recorded[1];
        assert_eq!(s2.span_id, wire_tp2.span_id);
        assert_eq!(s2.parent_span_id, Some(parent.span_id));
        assert_eq!(s2.name, "gatewaypb.StoreGateway/Series");
        assert!(s2.status_error);
        assert!(s2.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code" && a.value == SpanAttrValue::String("INTERNAL".to_string())
        }));

        srv.abort();
    }

    #[tokio::test]
    async fn store_gateway_pool_timer_probes_real_health_rpc_grace_period_and_stops() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use mimir_common::tracing::{ExportedSpan, PropagatorSet, SamplerKind, TracingRuntime};

        type CapturedHealthReq = Arc<parking_lot::Mutex<Option<(String, HashMap<String, String>)>>>;

        #[derive(Clone)]
        struct CaptureHealthSvc {
            serving: Arc<AtomicBool>,
            calls: Arc<AtomicUsize>,
            last_req: CapturedHealthReq,
        }

        impl Service<http::Request<tonic::body::BoxBody>> for CaptureHealthSvc {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, _cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
                let serving = Arc::clone(&self.serving);
                let calls = Arc::clone(&self.calls);
                let last_req = Arc::clone(&self.last_req);
                Box::pin(async move {
                    let mut md = HashMap::new();
                    for (k, v) in req.headers() {
                        if let Ok(s) = v.to_str() {
                            md.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    let decoded_svc = if body.len() >= 5 {
                        prost::Message::decode(&body[5..])
                            .map(|r: GrpcHealthCheckRequest| r.service)
                            .unwrap_or_default()
                    } else {
                        String::new()
                    };
                    *last_req.lock() = Some((decoded_svc, md));
                    calls.fetch_add(1, Ordering::AcqRel);
                    let status_val = if serving.load(Ordering::Acquire) { 1 } else { 2 };
                    let resp_msg = GrpcHealthCheckResponse { status: status_val };
                    let mut payload = Vec::new();
                    prost::Message::encode(&resp_msg, &mut payload).unwrap();
                    let mut framed = Vec::with_capacity(5 + payload.len());
                    framed.push(0);
                    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    framed.extend_from_slice(&payload);
                    let resp = http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "0")
                        .body(tonic::body::boxed(http_body_util::Full::new(Bytes::from(framed))))
                        .unwrap();
                    Ok(resp)
                })
            }
        }

        impl tonic::server::NamedService for CaptureHealthSvc {
            const NAME: &'static str = "grpc.health.v1.Health";
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let last_req = Arc::new(parking_lot::Mutex::new(None));
        let svc = CaptureHealthSvc {
            serving: Arc::clone(&serving),
            calls: Arc::clone(&calls),
            last_req: Arc::clone(&last_req),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::AlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });

        let grpc_cfg = mimir_proto::grpcclient::Config {
            cluster_validation_label: "prod".to_string(),
            ..Default::default()
        };
        let factory = new_store_gateway_client_factory(grpc_cfg, None, None);
        let addr_str = addr.to_string();
        let addr_disc = addr_str.clone();
        // Background timer starts automatically at 60ms interval with 180ms grace period!
        let pool = StoreGatewayClientPool::new_with_health_config(
            Arc::new(move || Ok(vec![addr_disc.clone()])),
            factory.clone(),
            None,
            Duration::from_millis(60),
            Duration::from_secs(2),
            Duration::from_millis(180),
        );

        let mut concrete = factory
            .build_concrete_for_test(&InstanceDesc {
                addr: addr_str.clone(),
                zone: "zone-a".to_string(),
                ..Default::default()
            })
            .unwrap();
        concrete.inner.tracing_override = Some(Arc::clone(&rt));
        // Zero timeout must expire locally immediately instead of skipping deadline.
        assert!(concrete.health_check(Duration::ZERO).await.is_err());

        let generation = pool.next_generation.fetch_add(1, Ordering::AcqRel);
        pool.clients.lock().insert(
            addr_str.clone(),
            PooledStoreGatewayClient {
                generation,
                client: Arc::new(concrete),
                first_failed_health_check: None,
            },
        );

        // Wait for automatic background timer tick (WITHOUT calling clean_once()!).
        let wait_deadline = Instant::now() + Duration::from_secs(3);
        while calls.load(Ordering::Acquire) == 0 {
            assert!(Instant::now() < wait_deadline, "pool timer never probed Health/Check");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let (service_name, md) = last_req.lock().clone().expect("captured Health/Check");
        assert_eq!(service_name, "");
        assert_eq!(md.get("x-scope-orgid").map(String::as_str), Some("0"));
        assert_eq!(md.get("x-cluster").map(String::as_str), Some("prod"));
        assert!(md.contains_key("grpc-timeout"));
        assert!(md.contains_key("traceparent"));
        assert!(spans.lock().iter().any(|s| s.name == "grpc.health.v1.Health/Check"));
        assert_eq!(pool.len(), 1);

        // Fail once, then recover BEFORE 180ms grace period -> must NOT evict and must reset timer!
        serving.store(false, Ordering::Release);
        let c0 = calls.load(Ordering::Acquire);
        while calls.load(Ordering::Acquire) == c0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pool.len(), 1, "first failure inside 180ms grace must not evict");
        serving.store(true, Ordering::Release);
        let c1 = calls.load(Ordering::Acquire);
        while calls.load(Ordering::Acquire) <= c1 + 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pool.len(), 1, "recovery must keep client pooled and clear grace clock");

        // Sustained failure past 180ms grace -> automatic timer evicts client!
        serving.store(false, Ordering::Release);
        let evict_deadline = Instant::now() + Duration::from_secs(3);
        while !pool.is_empty() {
            assert!(Instant::now() < evict_deadline, "sustained failure past grace must evict");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // Stopping pool stops further probes.
        pool.stop();
        tokio::time::sleep(Duration::from_millis(120)).await;
        let stopped_calls = calls.load(Ordering::Acquire);
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(calls.load(Ordering::Acquire), stopped_calls, "stopped pool must not continue probing");
        srv.abort();
    }

    #[tokio::test]
    async fn store_gateway_stale_probe_cannot_evict_replacement_client() {
        use std::sync::atomic::Ordering;

        struct BarrierSg {
            addr: String,
            started: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            fail: bool,
        }

        #[async_trait]
        impl BlocksStoreClient for BarrierSg {
            async fn series(
                &self,
                _r: SeriesRequest,
                _c: StoreGatewayRequestContext,
            ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn label_names(
                &self,
                _r: LabelNamesRequest,
                _c: StoreGatewayRequestContext,
            ) -> Result<LabelNamesResponse, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn label_values(
                &self,
                _r: LabelValuesRequest,
                _c: StoreGatewayRequestContext,
            ) -> Result<LabelValuesResponse, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn search_label_names(
                &self,
                _r: SearchLabelNamesRequest,
                _c: StoreGatewayRequestContext,
            ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, Status> {
                Err(Status::unimplemented("mock"))
            }
            async fn search_label_values(
                &self,
                _r: SearchLabelValuesRequest,
                _c: StoreGatewayRequestContext,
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
                self.started.notify_one();
                self.release.notified().await;
                if self.fail {
                    Err("NOT_SERVING".to_string())
                } else {
                    Ok(())
                }
            }
        }

        let addr = "127.0.0.1:29099".to_string();
        let addr_disc = addr.clone();
        let factory = new_store_gateway_client_factory(Default::default(), None, None);
        let pool = Arc::new(StoreGatewayClientPool::new_with_health_config(
            Arc::new(move || Ok(vec![addr_disc.clone()])),
            factory,
            None,
            Duration::from_secs(60),
            Duration::from_secs(2),
            Duration::ZERO,
        ));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let old_gen = pool.next_generation.fetch_add(1, Ordering::AcqRel);
        pool.clients.lock().insert(
            addr.clone(),
            PooledStoreGatewayClient {
                generation: old_gen,
                client: Arc::new(BarrierSg {
                    addr: addr.clone(),
                    started: Arc::clone(&started),
                    release: Arc::clone(&release),
                    fail: true,
                }),
                first_failed_health_check: None,
            },
        );

        let pool_c = Arc::clone(&pool);
        let clean_task = tokio::spawn(async move {
            pool_c.clean_once().await;
        });
        started.notified().await;

        // While old probe is in-flight, replace the client at the same address!
        let new_gen = pool.next_generation.fetch_add(1, Ordering::AcqRel);
        pool.clients.lock().insert(
            addr.clone(),
            PooledStoreGatewayClient {
                generation: new_gen,
                client: Arc::new(BarrierSg {
                    addr: addr.clone(),
                    started: Arc::new(tokio::sync::Notify::new()),
                    release: Arc::new(tokio::sync::Notify::new()),
                    fail: false,
                }),
                first_failed_health_check: None,
            },
        );

        // Release old probe's failure -> replacement must remain pooled with untouched grace state!
        release.notify_one();
        clean_task.await.unwrap();
        let guard = pool.clients.lock();
        let entry = guard.get(&addr).expect("replacement client must not be evicted by stale probe");
        assert_eq!(entry.generation, new_gen);
        assert!(entry.first_failed_health_check.is_none());
    }
}
