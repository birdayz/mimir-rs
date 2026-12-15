//! Query-result streaming to the query-frontend.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/scheduler_processor.go.

use std::error::Error as StdError;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_common::logging::Logger;
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::{
    QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
};
use parking_lot::Mutex;

use super::context::{log_error, log_warn, WorkerContext};
use super::processor::BoxError;

pub const MAX_NOTIFY_FRONTEND_RETRIES: usize = 5;
pub const FRONTEND_BACKOFF_MIN: Duration = Duration::from_millis(5);
pub const FRONTEND_BACKOFF_MAX: Duration = Duration::from_millis(100);
pub const FRONTEND_STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(30);

struct GrpcClientSpanInner {
    service_name: String,
    span_ctx: mimir_common::tracing::TraceContext,
    parent_span_id: Option<[u8; 8]>,
    full_method: &'static str,
    server_addr: String,
    start_ns: u64,
    #[cfg(test)]
    runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
}

struct GrpcClientSpan {
    inner: Option<GrpcClientSpanInner>,
    drop_ctx: Option<WorkerContext>,
}

impl GrpcClientSpan {
    fn export_inner(inner: GrpcClientSpanInner, code: i32) {
        let exported = mimir_common::tracing::ExportedSpan::from_context(
            inner.service_name,
            &inner.span_ctx,
            inner.parent_span_id,
            inner.full_method.trim_start_matches('/').to_string(),
            3, // OTLP SPAN_KIND_CLIENT
            inner.start_ns,
            mimir_common::tracing::now_unix_nanos(),
            mimir_common::tracing::grpc_span_attributes(
                inner.full_method,
                code,
                (!inner.server_addr.is_empty()).then_some(inner.server_addr.as_str()),
            ),
            code != 0,
        );
        #[cfg(test)]
        if let Some(rt) = inner.runtime_override {
            mimir_common::tracing::export_span_with_runtime(&rt, exported);
            return;
        }
        mimir_common::tracing::export_span(exported);
    }

    fn finish(mut self, code: i32) {
        if let Some(inner) = self.inner.take() {
            Self::export_inner(inner, code);
        }
    }
}

impl Drop for GrpcClientSpan {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            let code = if self
                .drop_ctx
                .as_ref()
                .is_some_and(WorkerContext::is_deadline_exceeded)
            {
                tonic::Code::DeadlineExceeded as i32
            } else {
                tonic::Code::Cancelled as i32
            };
            Self::export_inner(inner, code);
        }
    }
}

fn inject_grpc_client_trace(
    metadata: &mut tonic::metadata::MetadataMap,
    parent: Option<&mimir_common::tracing::TraceContext>,
    full_method: &'static str,
    server_addr: &str,
    drop_ctx: Option<WorkerContext>,
    #[cfg(test)] runtime_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
) -> Option<GrpcClientSpan> {
    #[cfg(test)]
    let rt_ref = runtime_override
        .as_deref()
        .or_else(|| mimir_common::tracing::global_tracing())
        .filter(|t| t.enabled)?;
    #[cfg(not(test))]
    let rt_ref = mimir_common::tracing::global_tracing().filter(|t| t.enabled)?;

    let parent_tc = parent.cloned().unwrap_or_default();
    let (span_ctx, parent_span_id) =
        mimir_common::tracing::start_client_span_context_with_runtime(rt_ref, &parent_tc);
    for (key, value) in span_ctx.inject_headers(&rt_ref.propagators) {
        if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
            metadata.insert(key, val);
        }
    }
    let service_name = rt_ref.service_name.clone();
    let should_record = rt_ref.exporter.is_some();
    (span_ctx.is_sampled() && should_record).then(|| GrpcClientSpan {
        inner: Some(GrpcClientSpanInner {
            service_name,
            span_ctx,
            parent_span_id,
            full_method,
            server_addr: server_addr.to_string(),
            start_ns: mimir_common::tracing::now_unix_nanos(),
            #[cfg(test)]
            runtime_override,
        }),
        drop_ctx,
    })
}

#[derive(Debug, Clone)]
pub struct StreamError(pub String);

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for StreamError {}

pub fn already_failed_error() -> BoxError {
    Box::new(StreamError(
        "the query-frontend stream has already failed".to_string(),
    ))
}

pub fn is_already_failed(err: &(dyn StdError + 'static)) -> bool {
    err.to_string() == "the query-frontend stream has already failed"
}

#[async_trait]
pub trait FrontendResultStream: Send + Sync {
    async fn send(&self, message: QueryResultStreamRequest) -> Result<(), BoxError>;
    async fn close_and_recv(&self) -> Result<QueryResultResponse, BoxError>;
}

#[async_trait]
pub trait FrontendClient: Send + Sync {
    async fn query_result(
        &self,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, BoxError>;
    async fn query_result_for_context(
        &self,
        _ctx: &WorkerContext,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, BoxError> {
        self.query_result(request).await
    }
    async fn query_result_stream(
        &self,
        ctx: &WorkerContext,
    ) -> Result<Arc<dyn FrontendResultStream>, BoxError>;
    fn close(&self);
}

#[async_trait]
pub trait FrontendClientPool: Send + Sync {
    async fn get_client_for(&self, address: &str) -> Result<Arc<dyn FrontendClient>, BoxError>;
}

#[async_trait]
pub trait QueryResultWriter: Send + Sync {
    async fn write(
        &self,
        ctx: &WorkerContext,
        message: QueryResultStreamRequest,
    ) -> Result<(), BoxError>;
    async fn close(&self, ctx: &WorkerContext);
}

pub struct GrpcStreamWriter {
    query_id: u64,
    frontend_address: String,
    client_pool: Arc<dyn FrontendClientPool>,
    logger: Arc<dyn Logger>,
    org_id: Option<String>,
    state: Mutex<WriterState>,
}

struct WriterState {
    client: Option<Arc<dyn FrontendClient>>,
    stream: Option<Arc<dyn FrontendResultStream>>,
    failed: bool,
}

async fn write_message_to_stream(
    stream: &dyn FrontendResultStream,
    msg: QueryResultStreamRequest,
) -> Result<(), BoxError> {
    stream.send(msg).await
}

impl GrpcStreamWriter {
    pub fn new(
        query_id: u64,
        frontend_address: String,
        client_pool: Arc<dyn FrontendClientPool>,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            query_id,
            frontend_address,
            client_pool,
            logger,
            org_id: None,
            state: Mutex::new(WriterState {
                client: None,
                stream: None,
                failed: false,
            }),
        }
    }

    /// Tenant of the request being answered: grpc-go writers inherit it from the request
    /// context (`user.InjectOrgID` in schedulerProcessor), and the frontend rejects streams
    /// without one.
    pub fn with_org_id(mut self, org_id: Option<&str>) -> Self {
        self.org_id = org_id.map(str::to_string);
        self
    }

    async fn try_to_start_stream_and_write_first_message(
        &self,
        ctx: &WorkerContext,
        msg: QueryResultStreamRequest,
    ) -> Result<(), BoxError> {
        let client = self
            .client_pool
            .get_client_for(&self.frontend_address)
            .await?;
        let stream = match (&self.org_id, ctx.org_id()) {
            (Some(org_id), None) => client.query_result_stream(&ctx.with_org_id(org_id)).await?,
            _ => client.query_result_stream(ctx).await?,
        };
        write_message_to_stream(stream.as_ref(), msg).await?;
        let mut state = self.state.lock();
        state.client = Some(client);
        state.stream = Some(stream);
        Ok(())
    }

    async fn write_impl(
        &self,
        ctx: &WorkerContext,
        mut msg: QueryResultStreamRequest,
    ) -> Result<(), BoxError> {
        let is_error = matches!(msg.data, Some(Data::Error(_)));
        if self.state.lock().failed && !is_error {
            return Err(already_failed_error());
        }
        msg.query_id = self.query_id;
        let stream = { self.state.lock().stream.clone() };
        if let Some(stream) = stream {
            if let Err(err) = write_message_to_stream(stream.as_ref(), msg).await {
                self.state.lock().failed = true;
                log_warn(
                    &self.logger,
                    &[
                        (
                            "msg",
                            "attempt to send subsequent message to query-frontend failed",
                        ),
                        ("err", &err.to_string()),
                    ],
                );
                return Err(err);
            }
            return Ok(());
        }
        let without_cancel = ctx.without_cancel();
        let mut last_err: Option<BoxError> = None;
        for _ in 0..MAX_NOTIFY_FRONTEND_RETRIES {
            match self
                .try_to_start_stream_and_write_first_message(&without_cancel, msg.clone())
                .await
            {
                Ok(()) => return Ok(()),
                Err(err) => {
                    log_warn(
                        &self.logger,
                        &[
                            (
                                "msg",
                                "attempt to send initial message to query-frontend failed",
                            ),
                            ("err", &err.to_string()),
                        ],
                    );
                    last_err = Some(err);
                    tokio::time::sleep(FRONTEND_BACKOFF_MIN).await;
                }
            }
        }
        self.state.lock().failed = true;
        log_error(
            &self.logger,
            &[(
                "msg",
                "abandoned attempt to send initial message to query-frontend",
            )],
        );
        Err(last_err.unwrap_or_else(already_failed_error))
    }

    async fn close_impl(&self, ctx: &WorkerContext) {
        let should_send_bug = {
            let state = self.state.lock();
            !state.failed && state.stream.is_none()
        };
        if should_send_bug {
            let msg = QueryResultStreamRequest {
                query_id: self.query_id,
                data: Some(Data::Error(mimir_proto::querierpb::Error {
                    r#type: mimir_proto::cortexpb::QueryErrorType::Internal as i32,
                    message:
                        "query execution completed without sending any messages (this is a bug)"
                            .to_string(),
                })),
            };
            if let Err(err) = self.write_impl(ctx, msg).await {
                log_warn(&self.logger, &[("msg", "could not send message to frontend to notify of request that completed without any messages"), ("err", &err.to_string())]);
                return;
            }
        }
        let stream = { self.state.lock().stream.clone() };
        if let Some(stream) = stream {
            if let Err(err) = stream.close_and_recv().await {
                log_warn(
                    &self.logger,
                    &[
                        ("msg", "error closing query-frontend stream"),
                        ("err", &err.to_string()),
                    ],
                );
            }
        }
    }
}

#[async_trait]
impl QueryResultWriter for GrpcStreamWriter {
    async fn write(
        &self,
        ctx: &WorkerContext,
        message: QueryResultStreamRequest,
    ) -> Result<(), BoxError> {
        self.write_impl(ctx, message).await
    }
    async fn close(&self, ctx: &WorkerContext) {
        self.close_impl(ctx).await;
    }
}

fn frontend_client(
    channel: GrpcCompressionChannel,
) -> mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient<
    GrpcCompressionChannel,
> {
    mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient::new(channel)
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX)
}

/// Go `dskit/middleware/grpc_instrumentation.go` (`UnaryClientInstrumentInterceptor` /
/// `StreamClientInstrumentInterceptor`, `maskHTTPStatus = true`, `reportGRPCStatus = false`).
fn grpc_client_status_label<T>(res: &Result<T, tonic::Status>) -> String {
    match res {
        Ok(_) => "2xx".to_string(),
        Err(status) => {
            if let Some(http_resp) = mimir_proto::grpcutilpb::extract_http_response(status) {
                if (100..600).contains(&http_resp.code) {
                    return format!("{}xx", http_resp.code / 100);
                }
            }
            if status.code() == tonic::Code::Cancelled
                && !status.message().contains("Timeout expired")
            {
                "cancel".to_string()
            } else {
                "error".to_string()
            }
        }
    }
}

struct StreamDurationGuard {
    histogram: Option<prometheus::HistogramVec>,
    operation: &'static str,
    start: Instant,
    observed: bool,
}

impl StreamDurationGuard {
    fn new(histogram: Option<prometheus::HistogramVec>, operation: &'static str) -> Self {
        Self {
            histogram,
            operation,
            start: Instant::now(),
            observed: false,
        }
    }

    fn finish<T>(mut self, res: &Result<T, tonic::Status>) {
        if let Some(hist) = &self.histogram {
            let status_code = grpc_client_status_label(res);
            hist.with_label_values(&[self.operation, &status_code])
                .observe(self.start.elapsed().as_secs_f64());
        }
        self.observed = true;
    }
}

impl Drop for StreamDurationGuard {
    fn drop(&mut self) {
        if !self.observed {
            if let Some(hist) = &self.histogram {
                hist.with_label_values(&[self.operation, "cancel"])
                    .observe(self.start.elapsed().as_secs_f64());
            }
            self.observed = true;
        }
    }
}

pub struct TonicFrontendClient {
    channel: GrpcCompressionChannel,
    cluster_validation_label: String,
    server_addr: String,
    stall_timeout: Duration,
    request_duration: Option<prometheus::HistogramVec>,
    #[cfg(test)]
    tracing_override: Option<Arc<mimir_common::tracing::TracingRuntime>>,
}

impl TonicFrontendClient {
    pub fn new(channel: GrpcCompressionChannel) -> Self {
        Self {
            channel,
            cluster_validation_label: String::new(),
            server_addr: String::new(),
            stall_timeout: FRONTEND_STREAM_STALL_TIMEOUT,
            request_duration: None,
            #[cfg(test)]
            tracing_override: None,
        }
    }

    pub fn with_cluster_validation_label(mut self, label: &str) -> Self {
        self.cluster_validation_label = label.to_string();
        self
    }

    pub fn with_server_addr(mut self, addr: &str) -> Self {
        self.server_addr = addr.to_string();
        self
    }

    /// Bounds how long a result stream waits for a frontend that has stopped reading; zero
    /// disables the bound.
    pub fn with_stall_timeout(mut self, stall_timeout: Duration) -> Self {
        self.stall_timeout = stall_timeout;
        self
    }

    pub fn with_request_duration(mut self, histogram: Option<prometheus::HistogramVec>) -> Self {
        self.request_duration = histogram;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_tracing_override(
        mut self,
        rt: Arc<mimir_common::tracing::TracingRuntime>,
    ) -> Self {
        self.tracing_override = Some(rt);
        self
    }
}

fn inject_cluster_label(metadata: &mut tonic::metadata::MetadataMap, label: &str) {
    if label.is_empty() {
        return;
    }
    if let Ok(value) = label.parse() {
        metadata.insert("x-cluster", value);
    }
}

impl TonicFrontendClient {
    fn request_for_context<T>(
        &self,
        ctx: &WorkerContext,
        message: T,
        full_method: &'static str,
    ) -> (tonic::Request<T>, Option<GrpcClientSpan>) {
        let mut request = tonic::Request::new(message);
        inject_cluster_label(request.metadata_mut(), &self.cluster_validation_label);
        if let Some(org_id) = ctx.org_id() {
            let _ = mimir_common::tenant::inject_org_id_into_grpc_metadata(
                request.metadata_mut(),
                org_id,
            );
        }
        if let Some(remaining) = ctx.remaining_timeout() {
            request.set_timeout(remaining.max(Duration::from_millis(1)));
        }
        let parent_trace = ctx
            .trace_context()
            .cloned()
            .or_else(mimir_common::tracing::current_propagation_context);
        let span = inject_grpc_client_trace(
            request.metadata_mut(),
            parent_trace.as_ref(),
            full_method,
            &self.server_addr,
            Some(ctx.clone()),
            #[cfg(test)]
            self.tracing_override.clone(),
        );
        (request, span)
    }
}

fn tonic_status_grpc_code(status: &tonic::Status) -> i32 {
    if status.code() == tonic::Code::Cancelled && status.message().contains("Timeout expired") {
        tonic::Code::DeadlineExceeded as i32
    } else {
        status.code() as i32
    }
}

#[async_trait]
impl FrontendClient for TonicFrontendClient {
    async fn query_result(
        &self,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, BoxError> {
        let mut client = frontend_client(self.channel.clone());
        let mut request = tonic::Request::new(request);
        inject_cluster_label(request.metadata_mut(), &self.cluster_validation_label);
        let parent_trace = mimir_common::tracing::current_propagation_context();
        let span = inject_grpc_client_trace(
            request.metadata_mut(),
            parent_trace.as_ref(),
            "/frontendv2pb.FrontendForQuerier/QueryResult",
            &self.server_addr,
            None,
            #[cfg(test)]
            self.tracing_override.clone(),
        );
        let start = Instant::now();
        let res = client.query_result(request).await;
        if let Some(hist) = &self.request_duration {
            let status_code = grpc_client_status_label(&res);
            hist.with_label_values(&["/frontendv2pb.FrontendForQuerier/QueryResult", &status_code])
                .observe(start.elapsed().as_secs_f64());
        }
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => tonic_status_grpc_code(status),
            };
            span.finish(code);
        }
        let response = res.map_err(|e| Box::new(e) as BoxError)?;
        Ok(response.into_inner())
    }

    async fn query_result_for_context(
        &self,
        ctx: &WorkerContext,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, BoxError> {
        let mut client = frontend_client(self.channel.clone());
        let (request, span) = self.request_for_context(
            ctx,
            request,
            "/frontendv2pb.FrontendForQuerier/QueryResult",
        );
        let start = Instant::now();
        let res = tokio::select! {
            result = client.query_result(request) => result,
            _ = ctx.canceled() => {
                if ctx.is_deadline_exceeded() {
                    Err(tonic::Status::deadline_exceeded("context deadline exceeded"))
                } else {
                    Err(tonic::Status::cancelled("context canceled"))
                }
            }
        };
        if let Some(hist) = &self.request_duration {
            let status_code = grpc_client_status_label(&res);
            hist.with_label_values(&["/frontendv2pb.FrontendForQuerier/QueryResult", &status_code])
                .observe(start.elapsed().as_secs_f64());
        }
        if let Some(span) = span {
            let code = match &res {
                Ok(_) => 0,
                Err(status) => tonic_status_grpc_code(status),
            };
            span.finish(code);
        }
        let response = res.map_err(|e| Box::new(e) as BoxError)?;
        Ok(response.into_inner())
    }

    async fn query_result_stream(
        &self,
        ctx: &WorkerContext,
    ) -> Result<Arc<dyn FrontendResultStream>, BoxError> {
        let (tx, rx) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(16);
        let mut client = frontend_client(self.channel.clone());
        let request_ctx = ctx.clone();
        let label = self.cluster_validation_label.clone();
        let server_addr = self.server_addr.clone();
        let request_duration = self.request_duration.clone();
        #[cfg(test)]
        let tracing_override = self.tracing_override.clone();
        // Capture task-local trace before tokio::spawn (task-locals do not cross spawn).
        let parent_trace = ctx
            .trace_context()
            .cloned()
            .or_else(mimir_common::tracing::current_propagation_context);
        let remaining_timeout = ctx.remaining_timeout();
        let handle = tokio::spawn(async move {
            let mut request =
                tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx));
            inject_cluster_label(request.metadata_mut(), &label);
            if let Some(org_id) = request_ctx.org_id() {
                let _ = mimir_common::tenant::inject_org_id_into_grpc_metadata(
                    request.metadata_mut(),
                    org_id,
                );
            }
            if let Some(remaining) = remaining_timeout {
                request.set_timeout(remaining.max(Duration::from_millis(1)));
            }
            let span = inject_grpc_client_trace(
                request.metadata_mut(),
                parent_trace.as_ref(),
                "/frontendv2pb.FrontendForQuerier/QueryResultStream",
                &server_addr,
                Some(request_ctx.clone()),
                #[cfg(test)]
                tracing_override,
            );
            let duration_guard = StreamDurationGuard::new(
                request_duration,
                "/frontendv2pb.FrontendForQuerier/QueryResultStream",
            );
            let outcome = tokio::select! {
                result = client.query_result_stream(request) => result,
                _ = request_ctx.canceled() => {
                    if request_ctx.is_deadline_exceeded() {
                        Err(tonic::Status::deadline_exceeded("context deadline exceeded"))
                    } else {
                        Err(tonic::Status::cancelled("context canceled"))
                    }
                }
            };
            duration_guard.finish(&outcome);
            if let Some(span) = span {
                let code = match &outcome {
                    Ok(_) => 0,
                    Err(status) => tonic_status_grpc_code(status),
                };
                span.finish(code);
            }
            outcome
                .map(|r| r.into_inner())
                .map_err(|e| Box::new(e) as BoxError)
        });
        Ok(Arc::new(TonicFrontendResultStream {
            sender: Mutex::new(Some(tx)),
            handle: Mutex::new(Some(handle)),
            stall_timeout: self.stall_timeout,
        }))
    }

    fn close(&self) {}
}

pub struct TonicFrontendResultStream {
    sender: Mutex<Option<tokio::sync::mpsc::Sender<QueryResultStreamRequest>>>,
    handle: Mutex<Option<tokio::task::JoinHandle<Result<QueryResultResponse, BoxError>>>>,
    stall_timeout: Duration,
}

impl TonicFrontendResultStream {
    fn abort(&self) {
        self.sender.lock().take();
        if let Some(handle) = self.handle.lock().take() {
            handle.abort();
        }
    }
}

impl Drop for TonicFrontendResultStream {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Aborts the spawned frontend RPC task when dropped, so a `close_and_recv` future dropped
/// mid-await cannot detach it.
struct AbortOnDrop(Option<tokio::task::JoinHandle<Result<QueryResultResponse, BoxError>>>);

impl AbortOnDrop {
    async fn join(&mut self) -> Result<QueryResultResponse, BoxError> {
        let Some(handle) = self.0.as_mut() else {
            return Ok(QueryResultResponse {});
        };
        let result = handle.await;
        self.0 = None;
        match result {
            Ok(result) => result,
            Err(err) => Err(Box::new(StreamError(err.to_string())) as BoxError),
        }
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

async fn bounded<T>(
    stall_timeout: Duration,
    future: impl std::future::Future<Output = T>,
) -> Option<T> {
    if stall_timeout.is_zero() {
        Some(future.await)
    } else {
        tokio::time::timeout(stall_timeout, future).await.ok()
    }
}

#[async_trait]
impl FrontendResultStream for TonicFrontendResultStream {
    async fn send(&self, message: QueryResultStreamRequest) -> Result<(), BoxError> {
        let sender = self.sender.lock().clone();
        let Some(sender) = sender else {
            return Err(Box::new(StreamError("stream closed".to_string())));
        };
        match bounded(self.stall_timeout, sender.send(message)).await {
            Some(result) => {
                result.map_err(|e| Box::new(StreamError(e.to_string())) as BoxError)
            }
            None => {
                self.abort();
                Err(Box::new(StreamError(
                    "timed out sending to query-frontend: stream stalled".to_string(),
                )))
            }
        }
    }

    async fn close_and_recv(&self) -> Result<QueryResultResponse, BoxError> {
        self.sender.lock().take();
        let handle = self.handle.lock().take();
        let Some(handle) = handle else {
            return Ok(QueryResultResponse {});
        };
        let mut handle = AbortOnDrop(Some(handle));
        match bounded(self.stall_timeout, handle.join()).await {
            Some(result) => result,
            None => {
                drop(handle);
                Err(Box::new(StreamError(
                    "timed out waiting for query-frontend to acknowledge the result stream"
                        .to_string(),
                )))
            }
        }
    }
}
pub struct RetryPolicy;
impl RetryPolicy {
    pub async fn wait_before_retry() {
        tokio::time::sleep(FRONTEND_BACKOFF_MIN).await;
    }
}

#[cfg(test)]
mod cluster_label_tests {
    use super::*;

    fn client(label: &str) -> TonicFrontendClient {
        let cfg = mimir_proto::grpcclient::Config::default();
        let channel = crate::grpc_client::channel("127.0.0.1:1", &cfg).unwrap();
        TonicFrontendClient::new(GrpcCompressionChannel::new(channel, "", 1 << 20, 1 << 20))
            .with_cluster_validation_label(label)
    }

    #[tokio::test]
    async fn request_for_context_carries_x_cluster_when_label_set() {
        let ctx = WorkerContext::background();
        let (request, _) = client("cluster-a").request_for_context(
            &ctx,
            (),
            "/frontendv2pb.FrontendForQuerier/QueryResult",
        );
        assert_eq!(request.metadata().get("x-cluster").unwrap(), "cluster-a");
        let (request, _) = client("").request_for_context(
            &ctx,
            (),
            "/frontendv2pb.FrontendForQuerier/QueryResult",
        );
        assert!(request.metadata().get("x-cluster").is_none());
    }

    #[test]
    fn inject_cluster_label_skips_empty_label() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        inject_cluster_label(&mut metadata, "");
        assert!(metadata.get("x-cluster").is_none());
        inject_cluster_label(&mut metadata, "cluster-b");
        assert_eq!(metadata.get("x-cluster").unwrap(), "cluster-b");
    }
}

#[cfg(test)]
mod abort_on_drop_tests {
    use super::*;

    struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    fn stalled_stream(
        stall_timeout: Duration,
    ) -> (TonicFrontendResultStream, tokio::sync::oneshot::Receiver<()>) {
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _signal = DropSignal(Some(dropped_tx));
            std::future::pending::<Result<QueryResultResponse, BoxError>>().await
        });
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        (
            TonicFrontendResultStream {
                sender: Mutex::new(Some(tx)),
                handle: Mutex::new(Some(handle)),
                stall_timeout,
            },
            dropped_rx,
        )
    }

    #[tokio::test]
    async fn dropping_pending_close_and_recv_aborts_the_frontend_rpc_task() {
        let (stream, dropped) = stalled_stream(Duration::ZERO);
        let stream = Arc::new(stream);
        let closing = {
            let stream = Arc::clone(&stream);
            tokio::spawn(async move { stream.close_and_recv().await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!closing.is_finished());
        closing.abort();
        let _ = closing.await;
        tokio::time::timeout(Duration::from_secs(2), dropped)
            .await
            .expect("the spawned frontend RPC task must be aborted when close_and_recv is dropped")
            .expect("drop signal");
    }

    #[tokio::test]
    async fn stalled_close_and_recv_times_out_and_aborts_the_task() {
        let (stream, dropped) = stalled_stream(Duration::from_millis(50));
        let err = stream.close_and_recv().await.expect_err("stall timeout");
        assert!(err.to_string().contains("timed out waiting"), "{err}");
        tokio::time::timeout(Duration::from_secs(2), dropped)
            .await
            .expect("task aborted")
            .expect("drop signal");
    }

    #[tokio::test]
    async fn frontend_unary_and_stream_detach_expired_deadline_and_propagate_trace_and_server_attrs() {
        use mimir_common::tracing::{ExportedSpan, PropagatorSet, SamplerKind, SpanAttrValue, TracingRuntime};
        use mimir_proto::frontendv2pb::frontend_for_querier_server::{
            FrontendForQuerier, FrontendForQuerierServer,
        };
        use std::collections::HashMap;

        struct CaptureFrontend {
            unary_md: Arc<Mutex<HashMap<String, String>>>,
            stream_md: Arc<Mutex<HashMap<String, String>>>,
            stream_opened: Arc<tokio::sync::Notify>,
            hold_stream: Arc<std::sync::atomic::AtomicBool>,
        }

        #[async_trait]
        impl FrontendForQuerier for CaptureFrontend {
            async fn query_result(
                &self,
                request: tonic::Request<QueryResultRequest>,
            ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
                let mut map = HashMap::new();
                for kv in request.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
                        if let Ok(s) = v.to_str() {
                            map.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                }
                *self.unary_md.lock() = map;
                Ok(tonic::Response::new(QueryResultResponse::default()))
            }

            async fn query_result_stream(
                &self,
                request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
            ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
                let mut map = HashMap::new();
                for kv in request.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
                        if let Ok(s) = v.to_str() {
                            map.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                }
                *self.stream_md.lock() = map;
                let hold = self.hold_stream.load(std::sync::atomic::Ordering::Acquire);
                if hold {
                    self.stream_opened.notify_one();
                }
                let mut stream = request.into_inner();
                while let Ok(Some(_)) = stream.message().await {}
                if hold {
                    std::future::pending::<()>().await;
                }
                Ok(tonic::Response::new(QueryResultResponse::default()))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let unary_md = Arc::new(Mutex::new(HashMap::new()));
        let stream_md = Arc::new(Mutex::new(HashMap::new()));
        let stream_opened = Arc::new(tokio::sync::Notify::new());
        let hold_stream = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let svc = FrontendForQuerierServer::new(CaptureFrontend {
            unary_md: Arc::clone(&unary_md),
            stream_md: Arc::clone(&stream_md),
            stream_opened: Arc::clone(&stream_opened),
            hold_stream: Arc::clone(&hold_stream),
        });
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let spans = Arc::new(Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        // Enable default propagators (tracecontext + baggage + jaeger) to verify ALL wire headers!
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });

        let grpc_cfg = mimir_proto::grpcclient::Config {
            cluster_validation_label: "prod".to_string(),
            ..Default::default()
        };
        let pool = Arc::new(
            super::super::scheduler_processor::RealFrontendPool::new(grpc_cfg)
                .with_tracing_override(Arc::clone(&rt)),
        );

        let parent = mimir_common::tracing::TraceContext {
            trace_id: [0x77; 16],
            span_id: [0x88; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=fe".to_string()),
            baggage: Some("region=west".to_string()),
        };

        // Parent has an ALREADY-EXPIRED deadline AND is canceled — pass it DIRECTLY (do NOT detach
        // in the test!) so production detachment in send_http_response_to_query_frontend and
        // QueryResultStreamWriter is actually exercised through RealFrontendPool!
        let expired_parent = WorkerContext::background()
            .with_org_id("tenant-a")
            .with_deadline(std::time::Instant::now() - Duration::from_secs(5))
            .with_trace_context(parent.clone());
        expired_parent.cancel("query finished");
        assert!(expired_parent.is_canceled());

        // 1. Unary QueryResult through production send_http_response_to_query_frontend + RealFrontendPool
        struct NopHttp;
        #[async_trait]
        impl super::super::processor::RequestHandler for NopHttp {
            async fn handle(
                &self,
                _ctx: &WorkerContext,
                _req: &mimir_proto::httpgrpcpb::HttpRequest,
            ) -> Result<mimir_proto::httpgrpcpb::HttpResponse, BoxError> {
                Ok(mimir_proto::httpgrpcpb::HttpResponse { code: 200, ..Default::default() })
            }
        }
        struct NopProto;
        #[async_trait]
        impl super::super::processor::ProtobufRequestHandler for NopProto {
            async fn handle_protobuf(
                &self,
                _ctx: &WorkerContext,
                _payload: Option<&mimir_proto::prost_types::Any>,
                _metadata: mimir_common::propagation::MapCarrier,
                _stream: Arc<dyn QueryResultWriter>,
            ) {}
        }
        let proc = super::super::scheduler_processor::SchedulerProcessor::new_with_frontend_pool_for_test(
            &super::super::config::Config::default(),
            Arc::new(NopHttp),
            Arc::new(NopProto),
            super::super::context::nop_logger(),
            pool.clone() as Arc<dyn FrontendClientPool>,
        );
        super::super::scheduler_processor::send_http_response_to_query_frontend(
            &proc,
            &expired_parent,
            &super::super::context::nop_logger(),
            1,
            &addr.to_string(),
            None,
            mimir_proto::httpgrpcpb::HttpResponse {
                code: 200,
                headers: Vec::new(),
                body: b"ok".to_vec().into(),
            },
            false,
        )
        .await;

        // 2. Streaming QueryResultStream through production GrpcStreamWriter + RealFrontendPool
        let writer = GrpcStreamWriter::new(
            2,
            addr.to_string(),
            pool.clone() as Arc<dyn FrontendClientPool>,
            super::super::context::nop_logger(),
        );
        writer
            .write_impl(
                &expired_parent,
                QueryResultStreamRequest { query_id: 2, data: None },
            )
            .await
            .expect("GrpcStreamWriter must detach expired parent and send");
        writer.close(&expired_parent).await;

        let recorded = spans.lock().clone();
        assert_eq!(recorded.len(), 2, "expected 2 exported CLIENT spans");

        for (label, md, span, expected_method) in [
            ("QueryResult", unary_md.lock().clone(), &recorded[0], "frontendv2pb.FrontendForQuerier/QueryResult"),
            ("QueryResultStream", stream_md.lock().clone(), &recorded[1], "frontendv2pb.FrontendForQuerier/QueryResultStream"),
        ] {
            assert!(
                !md.contains_key("grpc-timeout"),
                "{label}: detached context must NOT emit grpc-timeout (Go WithoutCancel), got {:?}",
                md.get("grpc-timeout")
            );
            assert_eq!(md.get("x-scope-orgid").map(String::as_str), Some("tenant-a"));
            assert_eq!(md.get("x-cluster").map(String::as_str), Some("prod"));
            assert_eq!(md.get("tracestate").map(String::as_str), Some("vendor=fe"));
            assert_eq!(md.get("baggage").map(String::as_str), Some("region=west"));
            let tp = md.get("traceparent").expect("wire traceparent");
            let parsed_wire = mimir_common::tracing::parse_traceparent(tp).expect("valid wire traceparent");
            assert_eq!(parsed_wire.trace_id, parent.trace_id);
            assert_ne!(parsed_wire.span_id, parent.span_id, "{label}: must mint child span");
            let utid = md.get("uber-trace-id").expect("wire uber-trace-id when Jaeger enabled");
            let parsed_jaeger = mimir_common::tracing::parse_uber_trace_id(utid).expect("valid uber-trace-id");
            assert_eq!(parsed_jaeger.trace_id, parent.trace_id);
            assert_eq!(parsed_jaeger.span_id, parsed_wire.span_id);
            assert!(parsed_jaeger.sampled);
            assert_eq!(span.trace_id, parent.trace_id);
            assert_eq!(span.span_id, parsed_wire.span_id, "{label}: wire span ID must match exported CLIENT span ID");
            assert_eq!(span.parent_span_id, Some(parent.span_id));
            assert_eq!(span.name, expected_method);
            assert_eq!(span.kind, 3);
            assert_eq!(span.trace_state(), Some("vendor=fe"));
            assert!(span.attributes.iter().any(|a| a.key == "server.address" && a.value == SpanAttrValue::String(addr.ip().to_string())));
            assert!(span.attributes.iter().any(|a| a.key == "server.port" && a.value == SpanAttrValue::Int(i64::from(addr.port()))));
        }

        // 3. F12 + F46 + F47: Stalled QueryResultStream aborted on drop AND on close timeout
        // MUST export exactly ONE CANCELLED span with the captured wire child span ID!
        hold_stream.store(true, std::sync::atomic::Ordering::Release);
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let stalled_client = TonicFrontendClient::new(GrpcCompressionChannel::new(channel, "", 1 << 20, 1 << 20))
            .with_cluster_validation_label("prod")
            .with_server_addr(&addr.to_string())
            .with_stall_timeout(Duration::from_millis(60))
            .with_tracing_override(Arc::clone(&rt));

        let live_ctx = WorkerContext::background()
            .with_org_id("tenant-a")
            .with_trace_context(parent.clone());

        // 3a. Open stream, wait for headers to reach fake frontend, then drop stream early.
        let s_drop = stalled_client.query_result_stream(&live_ctx).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), stream_opened.notified())
            .await
            .expect("stream headers must reach frontend");
        let drop_wire_tp = mimir_common::tracing::parse_traceparent(
            stream_md.lock().get("traceparent").expect("drop traceparent"),
        )
        .unwrap();
        drop(s_drop);
        let drop_wait = std::time::Instant::now() + Duration::from_secs(2);
        while spans.lock().len() < 3 && std::time::Instant::now() < drop_wait {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let s_aborted = spans.lock().get(2).cloned().expect("dropped stream must export CANCELLED span");
        assert_eq!(s_aborted.span_id, drop_wire_tp.span_id);
        assert!(s_aborted.status_error);
        assert!(s_aborted.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code" && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));

        // 3b. Open stream, send 1 message, stall close_and_recv past stall_timeout -> aborts & exports CANCELLED.
        let s_timeout = stalled_client.query_result_stream(&live_ctx).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), stream_opened.notified())
            .await
            .expect("second stream headers must reach frontend");
        let stall_wire_tp = mimir_common::tracing::parse_traceparent(
            stream_md.lock().get("traceparent").expect("stall traceparent"),
        )
        .unwrap();
        s_timeout
            .send(QueryResultStreamRequest { query_id: 3, data: None })
            .await
            .unwrap();
        let close_err = s_timeout.close_and_recv().await.expect_err("must time out on stalled ack");
        assert!(close_err.to_string().contains("timed out waiting"), "{close_err}");
        let stall_wait = std::time::Instant::now() + Duration::from_secs(2);
        while spans.lock().len() < 4 && std::time::Instant::now() < stall_wait {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let s_stalled = spans.lock().get(3).cloned().expect("stalled close_and_recv must export CANCELLED span");
        assert_eq!(s_stalled.span_id, stall_wire_tp.span_id);
        assert!(s_stalled.status_error);
        assert!(s_stalled.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code" && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));

        // 3c. WorkerContext deadline expiry while stream is open -> exports DEADLINE_EXCEEDED!
        let deadline_channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let deadline_client =
            TonicFrontendClient::new(GrpcCompressionChannel::new(deadline_channel, "", 1 << 20, 1 << 20))
                .with_cluster_validation_label("prod")
                .with_server_addr(&addr.to_string())
                .with_stall_timeout(Duration::from_secs(5))
                .with_tracing_override(Arc::clone(&rt));
        let exp_ctx = WorkerContext::background()
            .with_org_id("tenant-a")
            .with_timeout(Duration::from_millis(40))
            .with_trace_context(parent.clone());
        let s_exp = deadline_client.query_result_stream(&exp_ctx).await.unwrap();
        let _ = s_exp.close_and_recv().await;
        let exp_wait = std::time::Instant::now() + Duration::from_secs(2);
        while spans.lock().len() < 5 && std::time::Instant::now() < exp_wait {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let s_deadline = spans.lock().get(4).cloned().expect("expired ctx stream must export DEADLINE_EXCEEDED span");
        assert!(s_deadline.status_error);
        assert!(s_deadline.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code" && a.value == SpanAttrValue::String("DEADLINE_EXCEEDED".to_string())
        }));

        // Also confirm propagator exclusion when Jaeger is disabled.
        let spans_no_j = Arc::new(Mutex::new(Vec::<ExportedSpan>::new()));
        let cap_no_j = Arc::clone(&spans_no_j);
        let rt_no_j = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: PropagatorSet::from_spec("tracecontext,baggage"),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap_no_j.lock().push(s))),
        });
        let channel2 = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client_no_j = TonicFrontendClient::new(GrpcCompressionChannel::new(channel2, "", 1 << 20, 1 << 20))
            .with_server_addr(&addr.to_string())
            .with_tracing_override(rt_no_j);
        client_no_j
            .query_result_for_context(&live_ctx, QueryResultRequest { query_id: 9, ..Default::default() })
            .await
            .unwrap();
        assert!(
            !unary_md.lock().contains_key("uber-trace-id"),
            "jaeger propagator not selected, must not emit uber-trace-id"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn tonic_frontend_client_observes_request_duration_metric_for_unary_and_stream() {
        use mimir_proto::frontendv2pb::frontend_for_querier_server::{
            FrontendForQuerier, FrontendForQuerierServer,
        };
        use mimir_proto::frontendv2pb::{QueryResultRequest, QueryResultResponse};
        use tokio::net::TcpListener;
        use tokio_stream::wrappers::TcpListenerStream;

        struct ModeFrontend {
            mode: Arc<std::sync::atomic::AtomicU8>, // 0=ok, 1=error, 2=hang
        }

        #[tonic::async_trait]
        impl FrontendForQuerier for ModeFrontend {
            async fn query_result(
                &self,
                _req: tonic::Request<QueryResultRequest>,
            ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
                match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                    1 => Err(tonic::Status::internal("frontend boom")),
                    2 => {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Ok(tonic::Response::new(QueryResultResponse {}))
                    }
                    _ => Ok(tonic::Response::new(QueryResultResponse {})),
                }
            }

            async fn query_result_stream(
                &self,
                req: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
            ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
                match self.mode.load(std::sync::atomic::Ordering::SeqCst) {
                    1 => Err(tonic::Status::internal("stream boom")),
                    2 => {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Ok(tonic::Response::new(QueryResultResponse {}))
                    }
                    _ => {
                        let mut stream = req.into_inner();
                        while let Some(_msg) = stream.message().await? {}
                        Ok(tonic::Response::new(QueryResultResponse {}))
                    }
                }
            }
        }

        let mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let srv_mode = Arc::clone(&mode);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(FrontendForQuerierServer::new(ModeFrontend { mode: srv_mode }))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });

        let reg = prometheus::Registry::new();
        let buckets = prometheus::exponential_buckets(0.001, 4.0, 6).unwrap();
        let hist = prometheus::HistogramVec::new(
            prometheus::HistogramOpts {
                common_opts: prometheus::Opts::new(
                    "cortex_querier_query_frontend_request_duration_seconds",
                    "Time spend doing requests to frontend.",
                ),
                buckets,
            },
            &["operation", "status_code"],
        )
        .unwrap();
        reg.register(Box::new(hist.clone())).unwrap();

        let pool = super::super::scheduler_processor::RealFrontendPool::new(
            mimir_proto::grpcclient::Config::default(),
        )
        .with_request_duration(Some(hist));
        let client = pool.get_client_for(&addr.to_string()).await.unwrap();

        let ctx = WorkerContext::background().with_org_id("tenant-a");
        client
            .query_result_for_context(
                &ctx,
                QueryResultRequest {
                    query_id: 1,
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let stream = client.query_result_stream(&ctx).await.unwrap();
        stream
            .send(QueryResultStreamRequest {
                query_id: 2,
                data: None,
            })
            .await
            .unwrap();
        stream.close_and_recv().await.unwrap();

        let mut buf = Vec::new();
        prometheus::Encoder::encode(&prometheus::TextEncoder::new(), &reg.gather(), &mut buf)
            .unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains(
                r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResult",status_code="2xx"} 1"#
            ),
            "missing QueryResult observation:
{text}"
        );
        assert!(
            text.contains(
                r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResultStream",status_code="2xx"} 1"#
            ),
            "missing QueryResultStream 2xx observation:\n{text}"
        );

        // Error path: server returns Internal -> status_code="error" on both RPCs.
        mode.store(1, std::sync::atomic::Ordering::SeqCst);
        assert!(
            client
                .query_result_for_context(
                    &ctx,
                    QueryResultRequest {
                        query_id: 3,
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );
        let err_stream = client.query_result_stream(&ctx).await.unwrap();
        assert!(err_stream.close_and_recv().await.is_err());

        // Cancel path: cancel WorkerContext while RPCs are stalled -> status_code="cancel" on both RPCs.
        mode.store(2, std::sync::atomic::Ordering::SeqCst);
        let cancel_ctx_u = WorkerContext::background().with_org_id("tenant-a");
        let cancel_trigger_u = cancel_ctx_u.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            cancel_trigger_u.cancel("context canceled");
        });
        assert!(
            client
                .query_result_for_context(
                    &cancel_ctx_u,
                    QueryResultRequest {
                        query_id: 4,
                        ..Default::default()
                    },
                )
                .await
                .is_err()
        );

        let cancel_ctx_s = WorkerContext::background().with_org_id("tenant-a");
        let cancel_trigger_s = cancel_ctx_s.clone();
        let cancel_stream = client.query_result_stream(&cancel_ctx_s).await.unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            cancel_trigger_s.cancel("context canceled");
        });
        assert!(cancel_stream.close_and_recv().await.is_err());

        let mut buf2 = Vec::new();
        prometheus::Encoder::encode(&prometheus::TextEncoder::new(), &reg.gather(), &mut buf2)
            .unwrap();
        let text2 = String::from_utf8(buf2).unwrap();
        for expected in [
            r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResult",status_code="error"} 1"#,
            r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResultStream",status_code="error"} 1"#,
            r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResult",status_code="cancel"} 1"#,
            r#"cortex_querier_query_frontend_request_duration_seconds_count{operation="/frontendv2pb.FrontendForQuerier/QueryResultStream",status_code="cancel"} 1"#,
        ] {
            assert!(text2.contains(expected), "missing {expected} in:\n{text2}");
        }

        srv.abort();
    }
}
