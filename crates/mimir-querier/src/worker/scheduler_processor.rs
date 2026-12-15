//! Query-scheduler processor and HTTP response streaming.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/scheduler_processor.go.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use mimir_common::grpc_compression::GrpcCompressionChannel;

use async_trait::async_trait;
use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error;
use mimir_common::logging::Logger;
use mimir_common::propagation::MapCarrier;
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::{
    QueryResultMetadata, QueryResultRequest, QueryResultStreamRequest,
};
use mimir_proto::httpgrpcpb::{Header, HttpRequest, HttpResponse};
pub use mimir_proto::prost_types::Any;
use mimir_proto::schedulerpb::{
    metadata_slice_to_map, NotifyQuerierShutdownRequest, NotifyQuerierShutdownResponse,
    QuerierToScheduler, SchedulerToQuerier,
};
use mimir_proto::statspb;
use mimir_proto::well_known::GoDuration;
use parking_lot::Mutex;
use prost::Message;

use super::config::Config;
use super::context::{log_debug, log_error, log_warn, WorkerContext};
use super::processor::{BoxError, Connection, Processor, ProtobufRequestHandler, RequestHandler};
use super::stream_writer::{
    FrontendClient, FrontendClientPool, GrpcStreamWriter, QueryResultWriter, TonicFrontendClient,
    FRONTEND_BACKOFF_MIN, MAX_NOTIFY_FRONTEND_RETRIES,
};
use super::util::{is_err_cancel, is_scheduler_not_running_error};
use crate::stats::{SafeStats, SelectorCardinality};

pub const RESPONSE_STREAMING_ENABLED_HEADER: &str = "X-Mimir-Stream-Grpc-Response";
pub const RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES: usize = 1024 * 1024;
pub const ROOT_QUERY_ID_FIELD: &str = "root_query_id";
/// Matches Go `pkg/querier/worker/processor_manager.go:19` (`notifyShutdownTimeout = 5 * time.Second`).
pub const NOTIFY_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_QUERY_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

fn extract_request_trace_context(
    request: &SchedulerToQuerier,
    propagators: &mimir_common::tracing::PropagatorSet,
) -> mimir_common::tracing::TraceContext {
    match &request.payload {
        Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::HttpRequest(http_req)) => {
            mimir_common::httpgrpcutil::extract_from_httpgrpc_request(http_req, propagators)
        }
        Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(proto_req)) => {
            let iter = proto_req
                .metadata
                .iter()
                .filter_map(|m| m.value.first().map(|v| (m.key.as_str(), v.as_str())));
            mimir_common::tracing::extract_from_exact_headers(iter, propagators)
        }
        None => mimir_common::tracing::TraceContext::default(),
    }
}

fn request_span_description(request: &SchedulerToQuerier) -> String {
    match &request.payload {
        Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(proto_req)) => {
            if let Some(payload) = proto_req.payload.as_ref() {
                let type_url = payload.type_url.as_str();
                if let Some((_, name)) = type_url.rsplit_once('/') {
                    if !name.is_empty() {
                        return name.to_string();
                    }
                }
                type_url.to_string()
            } else {
                String::new()
            }
        }
        _ => "HTTP-over-gRPC".to_string(),
    }
}

pub fn response_size(response: &HttpResponse) -> usize {
    response.encoded_len()
}

pub fn remove_streaming_header(headers: &mut Vec<Header>) -> bool {
    let Some(index) = headers
        .iter()
        .position(|header| header.key == RESPONSE_STREAMING_ENABLED_HEADER)
    else {
        return false;
    };
    let header = headers.remove(index);
    header
        .values
        .first()
        .map(|value| value == "true")
        .unwrap_or(false)
}

pub fn stats_to_proto(stats: Option<Arc<SafeStats>>) -> Option<statspb::SafeStats> {
    let stats = stats?;
    let to_proto = |cardinality: SelectorCardinality| statspb::SelectorCardinality {
        matchers: cardinality
            .matchers
            .into_iter()
            .map(|matcher| statspb::LabelMatcher {
                r#type: matcher.matcher_type as i64,
                name: matcher.name,
                value: matcher.value,
            })
            .collect(),
        min_t: cardinality.min_t,
        max_t: cardinality.max_t,
        series_count: cardinality.series_count,
    };
    Some(statspb::SafeStats::from(statspb::Stats {
        wall_time: GoDuration(stats.load_wall_time().as_nanos() as i64),
        fetched_series_count: stats.load_fetched_series(),
        fetched_chunk_bytes: stats.load_fetched_chunk_bytes(),
        fetched_chunks_count: stats.load_fetched_chunks(),
        sharded_queries: stats.load_sharded_queries(),
        split_queries: stats.load_split_queries(),
        fetched_index_bytes: stats.load_fetched_index_bytes(),
        estimated_series_count: stats.load_estimated_series_count(),
        queue_time: GoDuration(stats.load_queue_time().as_nanos() as i64),
        encode_time: GoDuration(stats.load_encode_time().as_nanos() as i64),
        samples_processed: stats.load_samples_processed(),
        spun_off_subqueries: stats.load_spun_off_subqueries(),
        remote_execution_request_count: stats.load_remote_execution_request_count(),
        split_range_vectors: stats.load_split_range_vectors(),
        equivalent_samples_read: stats.load_equivalent_samples_read(),
        physical_samples_read: stats.load_physical_samples_read(),
        retries: stats.load_retries(),
        seen_selector_cardinalities: stats
            .load_seen_selector_cardinalities()
            .unwrap_or_default()
            .into_iter()
            .map(to_proto)
            .collect(),
        estimated_selector_cardinalities: stats
            .load_estimated_selector_cardinalities()
            .unwrap_or_default()
            .into_iter()
            .map(to_proto)
            .collect(),
    }))
}

pub type StreamResponseFn = dyn Fn(
        WorkerContext,
        WorkerContext,
        Arc<dyn FrontendClient>,
        u64,
        HttpResponse,
        Option<Arc<SafeStats>>,
        Arc<dyn Logger>,
    ) -> Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send>>
    + Send
    + Sync;

#[derive(Clone)]
pub struct QueryCompletion {
    done: Arc<AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}

impl QueryCompletion {
    pub fn new() -> Self {
        Self {
            done: Arc::new(AtomicBool::new(false)),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub fn complete(&self) {
        self.done.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub async fn wait(&self) {
        loop {
            if self.done.load(Ordering::Acquire) {
                return;
            }
            let notified = self.notify.notified();
            if self.done.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

impl Default for QueryCompletion {
    fn default() -> Self {
        Self::new()
    }
}

struct SchedulerStreamFailure {
    canceled: bool,
    text: String,
}

#[async_trait]
pub trait QuerierLoopClient: Send + Sync {
    async fn send(&self, message: QuerierToScheduler) -> Result<(), BoxError>;
    async fn recv(&self) -> Result<SchedulerToQuerier, BoxError>;
    fn context(&self) -> WorkerContext;
}

#[async_trait]
pub trait SchedulerClient: Send + Sync {
    async fn querier_loop(
        &self,
        ctx: &WorkerContext,
    ) -> Result<Arc<dyn QuerierLoopClient>, BoxError>;
    async fn notify_querier_shutdown(
        &self,
        ctx: &WorkerContext,
        request: NotifyQuerierShutdownRequest,
    ) -> Result<NotifyQuerierShutdownResponse, BoxError>;
}

pub type SchedulerClientFactory = dyn Fn(&Connection) -> Arc<dyn SchedulerClient> + Send + Sync;

pub struct SchedulerProcessor {
    pub log: Arc<dyn Logger>,
    pub http_handler: Arc<dyn RequestHandler>,
    pub protobuf_handler: Arc<dyn ProtobufRequestHandler>,
    pub stream_response: Arc<StreamResponseFn>,
    pub max_message_size: AtomicUsize,
    pub querier_id: String,
    pub grpc_config: mimir_proto::grpcclient::Config,
    pub frontend_pool: Arc<dyn FrontendClientPool>,
    pub scheduler_client_factory: Arc<SchedulerClientFactory>,
    pub frontend_client_request_duration: Option<prometheus::HistogramVec>,
    pub invalid_cluster_validation: Option<prometheus::CounterVec>,
}

impl SchedulerProcessor {
    pub fn new(
        cfg: &Config,
        http_handler: Arc<dyn RequestHandler>,
        protobuf_handler: Arc<dyn ProtobufRequestHandler>,
        log: Arc<dyn Logger>,
        registry: Option<&prometheus::Registry>,
    ) -> Arc<Self> {
        let buckets = prometheus::exponential_buckets(0.001, 4.0, 6).unwrap_or_default();
        let histogram = prometheus::HistogramVec::new(
            prometheus::HistogramOpts {
                common_opts: prometheus::Opts::new(
                    "cortex_querier_query_frontend_request_duration_seconds",
                    "Time spend doing requests to frontend.",
                ),
                buckets,
            },
            &["operation", "status_code"],
        )
        .ok();
        let invalid_cluster_validation = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_client_invalid_cluster_validation_label_requests_total",
                "Number of requests with invalid cluster validation label.",
            )
            .const_label("client", "query-scheduler-processor")
            .const_label("protocol", "grpc"),
            &["method"],
        )
        .ok();
        if let Some(registry) = registry {
            if let Some(metric) = &histogram {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &invalid_cluster_validation {
                let _ = registry.register(Box::new(metric.clone()));
            }
        }
        Arc::new(Self {
            log,
            http_handler,
            protobuf_handler,
            stream_response: Arc::new(default_stream_response),
            max_message_size: AtomicUsize::new(
                cfg.query_frontend_grpc_client_config
                    .config
                    .max_send_msg_size,
            ),
            querier_id: cfg.querier_id.clone(),
            grpc_config: cfg.query_frontend_grpc_client_config.config.clone(),
            frontend_pool: Arc::new(RealFrontendPool::new(
                cfg.query_frontend_grpc_client_config.config.clone(),
            )),
            scheduler_client_factory: Arc::new(|conn| Arc::new(TonicSchedulerClient::new(conn))),
            frontend_client_request_duration: histogram,
            invalid_cluster_validation,
        })
    }

    pub fn max_message_size(&self) -> usize {
        self.max_message_size.load(Ordering::Acquire)
    }

    pub fn set_max_message_size(&self, value: usize) {
        self.max_message_size.store(value, Ordering::Release);
    }

    pub async fn querier_loop(
        self: &Arc<Self>,
        exec_ctx: &WorkerContext,
        client: Arc<dyn QuerierLoopClient>,
        address: &str,
        inflight_query: &Arc<AtomicBool>,
    ) -> Result<(), BoxError> {
        let loop_ctx = exec_ctx.child();
        let mut query_complete = QueryCompletion::new();
        query_complete.complete();
        let scheduler_stream_error: Arc<Mutex<Option<SchedulerStreamFailure>>> =
            Arc::new(Mutex::new(None));
        let have_scheduler_stream_error = Arc::new(AtomicBool::new(false));
        let have_scheduler_stream_error_notify = Arc::new(tokio::sync::Notify::new());
        loop {
            let request = match client.recv().await {
                Ok(request) => request,
                Err(err) => {
                    let canceled = super::util::is_stream_canceled_error(err.as_ref());
                    *scheduler_stream_error.lock() = Some(SchedulerStreamFailure {
                        canceled,
                        text: format_grpc_error(err.as_ref()),
                    });
                    have_scheduler_stream_error.store(true, Ordering::Release);
                    have_scheduler_stream_error_notify.notify_waiters();
                    if canceled {
                        loop_ctx.cancel("query cancelled");
                    } else {
                        tokio::select! {
                            _ = query_complete.wait() => {}
                            _ = exec_ctx.canceled() => loop_ctx.cancel("query cancelled"),
                        }
                    }
                    return Err(err);
                }
            };

            inflight_query.store(true, Ordering::Release);
            query_complete = QueryCompletion::new();
            let completion = query_complete.clone();
            let worker = self.clone();
            let request_ctx = loop_ctx.child();
            let request_client = client.clone();
            let inflight = inflight_query.clone();
            let scheduler_stream_error = scheduler_stream_error.clone();
            let have_scheduler_stream_error = have_scheduler_stream_error.clone();
            let have_notify = have_scheduler_stream_error_notify.clone();
            let address = address.to_string();
            tokio::spawn(async move {
                handle_request(
                    worker,
                    request_ctx,
                    request_client,
                    request,
                    inflight,
                    completion,
                    scheduler_stream_error,
                    have_scheduler_stream_error,
                    have_notify,
                    address,
                )
                .await;
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_request(
    worker: Arc<SchedulerProcessor>,
    request_ctx: WorkerContext,
    client: Arc<dyn QuerierLoopClient>,
    request: SchedulerToQuerier,
    inflight: Arc<AtomicBool>,
    completion: QueryCompletion,
    scheduler_stream_error: Arc<Mutex<Option<SchedulerStreamFailure>>>,
    have_scheduler_stream_error: Arc<AtomicBool>,
    have_notify: Arc<tokio::sync::Notify>,
    address: String,
) {
    let _completion = CompletionGuard(completion);
    let _inflight = InflightGuard(inflight);
    let request_ctx = request_ctx.with_org_id(&request.user_id);
    let request_ctx = if request.root_query_id.is_empty() {
        request_ctx
    } else {
        request_ctx.with_root_query_id(&request.root_query_id)
    };
    let logger = if request.root_query_id.is_empty() {
        worker.log.clone()
    } else {
        super::context::logger_with_fields(
            &worker.log,
            &[(ROOT_QUERY_ID_FIELD, &request.root_query_id)],
        )
    };
    let stats = if request.stats_enabled {
        let stats = Arc::new(SafeStats::default());
        stats.add_queue_time(Duration::from_nanos(request.queue_time_nanos.max(0) as u64));
        Some(stats)
    } else {
        None
    };
    let request_ctx = match &stats {
        Some(stats) => request_ctx.with_stats(stats.clone()),
        None => request_ctx,
    };
    let request_ctx = if request_ctx.deadline().is_some() {
        request_ctx
    } else {
        request_ctx.with_timeout(DEFAULT_QUERY_REQUEST_TIMEOUT)
    };

    // Match Go pkg/querier/worker/scheduler_processor.go:254-289: extract parent trace/baggage
    // from HttpRequest or ProtobufRequest.Metadata, start `runRequest: <desc>` when valid, and
    // propagate active TraceContext through both WorkerContext and task-local storage.
    let (active_trace, started_span) =
        if let Some(rt) = mimir_common::tracing::global_tracing().filter(|t| t.enabled) {
            let extracted = extract_request_trace_context(&request, &rt.propagators);
            if extracted.is_valid() {
                let (span_ctx, parent_span_id) =
                    mimir_common::tracing::start_server_span_context_with_runtime(
                        rt, &extracted, false,
                    );
                let start_ns = mimir_common::tracing::now_unix_nanos();
                let desc = request_span_description(&request);
                let recording = (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| {
                    (
                        rt.service_name.clone(),
                        span_ctx.clone(),
                        parent_span_id,
                        format!("runRequest: {desc}"),
                        start_ns,
                    )
                });
                (Some((span_ctx, rt.propagators.clone())), recording)
            } else if extracted.has_propagation_data() {
                (Some((extracted, rt.propagators.clone())), None)
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };

    let request_ctx = match active_trace.as_ref() {
        Some((tc, _)) => request_ctx.with_trace_context(tc.clone()),
        None => request_ctx,
    };

    let exec_fut = async {
        match &request.payload {
            Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::HttpRequest(
                http_request,
            )) => {
                if let Some((tc, propagators)) = active_trace.as_ref() {
                    let mut http_request = http_request.clone();
                    mimir_common::httpgrpcutil::inject_into_httpgrpc_request(
                        &mut http_request,
                        tc,
                        propagators,
                    );
                    run_http_request(
                        &worker,
                        &request_ctx,
                        &logger,
                        request.query_id,
                        &request.frontend_address,
                        stats,
                        &http_request,
                    )
                    .await;
                } else {
                    run_http_request(
                        &worker,
                        &request_ctx,
                        &logger,
                        request.query_id,
                        &request.frontend_address,
                        stats,
                        http_request,
                    )
                    .await;
                }
            }
            Some(mimir_proto::schedulerpb::scheduler_to_querier::Payload::ProtobufRequest(
                protobuf_request,
            )) => {
                run_protobuf_request(
                    &worker,
                    &request_ctx,
                    &logger,
                    request.query_id,
                    &request.frontend_address,
                    protobuf_request,
                )
                .await;
            }
            None => {
                let response = HttpResponse {
                    code: 400,
                    headers: Vec::new(),
                    body: format!("unknown request payload type {:?}", request.payload)
                        .into_bytes()
                        .into(),
                };
                send_http_response_to_query_frontend(
                    &worker,
                    &request_ctx,
                    &logger,
                    request.query_id,
                    &request.frontend_address,
                    None,
                    response,
                    false,
                )
                .await;
            }
        }
    };

    if let Some((tc, _)) = active_trace.as_ref() {
        mimir_common::tracing::with_trace_context(tc.clone(), exec_fut).await;
    } else {
        exec_fut.await;
    }

    if let Some((service_name, span_ctx, parent_span_id, name, start_time_unix_nano)) = started_span
    {
        let mut exported = mimir_common::tracing::ExportedSpan {
            service_name,
            trace_id: span_ctx.trace_id,
            span_id: span_ctx.span_id,
            parent_span_id,
            name,
            kind: 1, // OTLP SPAN_KIND_INTERNAL
            start_time_unix_nano,
            end_time_unix_nano: mimir_common::tracing::now_unix_nanos(),
            attributes: Vec::new(),
            status_error: false,
        };
        if let Some(ref ts) = span_ctx.tracestate {
            exported.set_trace_state(ts.clone());
        }
        mimir_common::tracing::export_span(exported);
    }

    if let Err(err) = client
        .send(QuerierToScheduler {
            querier_id: String::new(),
        })
        .await
    {
        if is_eof(err.as_ref()) {
            let start = std::time::Instant::now();
            while !have_scheduler_stream_error.load(Ordering::Acquire)
                && start.elapsed() < Duration::from_millis(500)
            {
                let notified = have_notify.notified();
                if have_scheduler_stream_error.load(Ordering::Acquire) {
                    break;
                }
                let _ = tokio::time::timeout(Duration::from_millis(10), notified).await;
            }
        }
        if !have_scheduler_stream_error.load(Ordering::Acquire) {
            log_error(
                &logger,
                &[
                    ("msg", "error notifying scheduler about finished query"),
                    ("err", &err.to_string()),
                    ("addr", &address),
                ],
            );
        } else {
            let (canceled, stream_error_text) = scheduler_stream_error
                .lock()
                .as_ref()
                .map(|failure| (failure.canceled, failure.text.clone()))
                .unwrap_or_default();
            if canceled {
                log_debug(
                    &logger,
                    &[
                        (
                            "msg",
                            "could not notify scheduler about finished query because query execution was cancelled",
                        ),
                        ("err", &stream_error_text),
                        ("addr", &address),
                    ],
                );
            } else {
                log_error(
                    &logger,
                    &[
                        (
                            "msg",
                            "error notifying scheduler about finished query after the scheduler stream failed",
                        ),
                        ("err", &err.to_string()),
                        ("addr", &address),
                        ("schedulerStreamError", &stream_error_text),
                    ],
                );
            }
        }
    }
}

fn is_eof(err: &(dyn StdError + 'static)) -> bool {
    err.downcast_ref::<std::io::Error>()
        .map(|err| err.kind() == std::io::ErrorKind::UnexpectedEof)
        .unwrap_or_else(|| err.to_string() == "EOF")
}

pub fn format_grpc_error(err: &(dyn StdError + 'static)) -> String {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(status) = err.downcast_ref::<tonic::Status>() {
            let code = match status.code() {
                tonic::Code::Cancelled => "Canceled",
                tonic::Code::Unknown => "Unknown",
                tonic::Code::DeadlineExceeded => "DeadlineExceeded",
                tonic::Code::Unavailable => "Unavailable",
                tonic::Code::Internal => "Internal",
                tonic::Code::InvalidArgument => "InvalidArgument",
                tonic::Code::NotFound => "NotFound",
                tonic::Code::AlreadyExists => "AlreadyExists",
                tonic::Code::PermissionDenied => "PermissionDenied",
                tonic::Code::ResourceExhausted => "ResourceExhausted",
                tonic::Code::FailedPrecondition => "FailedPrecondition",
                tonic::Code::Aborted => "Aborted",
                tonic::Code::OutOfRange => "OutOfRange",
                tonic::Code::Unimplemented => "Unimplemented",
                tonic::Code::DataLoss => "DataLoss",
                tonic::Code::Unauthenticated => "Unauthenticated",
                tonic::Code::Ok => "OK",
            };
            return format!("rpc error: code = {code} desc = {}", status.message());
        }
        current = err.source();
    }
    err.to_string()
}

struct CompletionGuard(QueryCompletion);
impl Drop for CompletionGuard {
    fn drop(&mut self) {
        self.0.complete();
    }
}

struct InflightGuard(Arc<AtomicBool>);
impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[async_trait]
impl Processor for Arc<SchedulerProcessor> {
    async fn process_queries_on_single_stream(
        &self,
        worker_ctx: &WorkerContext,
        conn: &Connection,
        address: &str,
    ) {
        let scheduler_client = (self.scheduler_client_factory)(conn);
        let execution = super::util::new_execution_context(worker_ctx, &self.log);
        let (exec_ctx, exec_cancel, inflight) =
            (execution.context, execution.cancel, execution.inflight);
        let _guard = CancelOnDrop(
            exec_cancel,
            "querier query-scheduler processing loop terminated",
        );
        let mut backoff = Backoff::with_cancel_flag(
            BackoffConfig {
                min_backoff: Duration::from_millis(250),
                max_backoff: Duration::from_secs(2),
                max_retries: 0,
            },
            cancellation_flag(&exec_ctx),
        );
        while backoff.ongoing() {
            let mut result = scheduler_client.querier_loop(&exec_ctx).await;
            if let Ok(client) = &result {
                result = client
                    .send(QuerierToScheduler {
                        querier_id: self.querier_id.clone(),
                    })
                    .await
                    .map(|_| client.clone());
            }
            match result {
                Ok(client) => {
                    if let Err(err) = self
                        .querier_loop(&exec_ctx, client, address, &inflight)
                        .await
                    {
                        if !is_err_cancel(err.as_ref(), &logger_with_addr(&self.log, address)) {
                            if !is_scheduler_not_running_error(err.as_ref()) {
                                log_error(
                                    &self.log,
                                    &[
                                        ("msg", "error processing requests from scheduler"),
                                        ("err", &err.to_string()),
                                        ("addr", address),
                                    ],
                                );
                            }
                            backoff.wait().await;
                            continue;
                        }
                    }
                    backoff.reset();
                }
                Err(err) => {
                    log_warn(
                        &self.log,
                        &[
                            ("msg", "error contacting scheduler"),
                            ("err", &err.to_string()),
                            ("addr", address),
                        ],
                    );
                    backoff.wait().await;
                }
            }
        }
    }

    async fn notify_shutdown(&self, ctx: &WorkerContext, conn: &Connection, address: &str) {
        let client = (self.scheduler_client_factory)(conn);
        let notify_ctx = if ctx.deadline().is_some() {
            ctx.clone()
        } else {
            ctx.with_timeout(NOTIFY_SHUTDOWN_TIMEOUT)
        };
        let request = NotifyQuerierShutdownRequest {
            querier_id: self.querier_id.clone(),
        };
        if let Err(err) = client.notify_querier_shutdown(&notify_ctx, request).await {
            log_warn(
                &self.log,
                &[
                    (
                        "msg",
                        "failed to notify querier shutdown to query-scheduler",
                    ),
                    ("address", address),
                    ("err", &err.to_string()),
                ],
            );
        }
    }
}

fn cancellation_flag(ctx: &WorkerContext) -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let out = flag.clone();
    let ctx = ctx.clone();
    std::thread::spawn(move || {
        ctx.wait_canceled_blocking();
        out.store(true, Ordering::Release);
    });
    flag
}

fn logger_with_addr(logger: &Arc<dyn Logger>, address: &str) -> Arc<dyn Logger> {
    super::context::logger_with_fields(logger, &[("addr", address)])
}

struct CancelOnDrop(Arc<dyn Fn(String) + Send + Sync>, &'static str);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        (self.0)(self.1.to_string());
    }
}

pub async fn run_http_request(
    processor: &SchedulerProcessor,
    ctx: &WorkerContext,
    logger: &Arc<dyn Logger>,
    query_id: u64,
    frontend_address: &str,
    stats: Option<Arc<SafeStats>>,
    request: &HttpRequest,
) {
    let mut response = match processor.http_handler.handle(ctx, request).await {
        Ok(response) => response,
        Err(err) => http_response_from_error(err.as_ref()).unwrap_or_else(|| HttpResponse {
            code: 500,
            headers: Vec::new(),
            body: err.to_string().into_bytes().into(),
        }),
    };
    let max_message_size = processor.max_message_size();
    let msg_size = response_size(&response);
    if msg_size >= max_message_size {
        log_error(
            logger,
            &[
                ("msg", "response larger than max message size"),
                ("size", &msg_size.to_string()),
                ("max_message_size", &max_message_size.to_string()),
            ],
        );
        response = HttpResponse {
            code: 413,
            headers: Vec::new(),
            body: format!(
                "response larger than the max message size ({msg_size} vs {max_message_size})"
            )
            .into_bytes()
            .into(),
        };
    }
    let has_stream_header = remove_streaming_header(&mut response.headers);
    let should_stream =
        has_stream_header && response.body.len() > RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES;
    let stats = stats.map(|stats| Arc::new(stats.copy()));
    send_http_response_to_query_frontend(
        processor,
        ctx,
        logger,
        query_id,
        frontend_address,
        stats,
        response,
        should_stream,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub async fn send_http_response_to_query_frontend(
    processor: &SchedulerProcessor,
    ctx: &WorkerContext,
    logger: &Arc<dyn Logger>,
    query_id: u64,
    frontend_address: &str,
    stats: Option<Arc<SafeStats>>,
    response: HttpResponse,
    should_stream: bool,
) {
    let frontend_ctx = ctx.without_cancel();
    let mut last_err: Option<BoxError> = None;
    for _ in 0..MAX_NOTIFY_FRONTEND_RETRIES {
        let client = match processor
            .frontend_pool
            .get_client_for(frontend_address)
            .await
        {
            Ok(client) => client,
            Err(err) => {
                log_warn(
                    logger,
                    &[
                        ("msg", "error getting frontend client"),
                        ("err", &err.to_string()),
                        ("frontend", frontend_address),
                        ("query_id", &query_id.to_string()),
                    ],
                );
                return;
            }
        };
        let result = if should_stream {
            (processor.stream_response)(
                frontend_ctx.clone(),
                ctx.clone(),
                client,
                query_id,
                response.clone(),
                stats.clone(),
                logger.clone(),
            )
            .await
        } else {
            client
                .query_result_for_context(
                    &frontend_ctx,
                    QueryResultRequest {
                        query_id,
                        http_response: Some(response.clone()),
                        stats: stats_to_proto(stats.clone()),
                    },
                )
                .await
                .map(|_| ())
        };
        match result {
            Ok(()) => return,
            Err(err) => {
                log_warn(
                    logger,
                    &[
                        ("msg", "retrying to notify frontend about finished query"),
                        ("err", &err.to_string()),
                        ("frontend", frontend_address),
                        ("query_id", &query_id.to_string()),
                    ],
                );
                last_err = Some(err);
                tokio::time::sleep(FRONTEND_BACKOFF_MIN).await;
            }
        }
    }
    if let Some(err) = last_err {
        log_error(
            logger,
            &[
                ("msg", "error notifying frontend about finished query"),
                ("err", &err.to_string()),
                ("frontend", frontend_address),
                ("query_id", &query_id.to_string()),
            ],
        );
    }
}

fn default_stream_response(
    ctx: WorkerContext,
    request_ctx: WorkerContext,
    client: Arc<dyn FrontendClient>,
    query_id: u64,
    response: HttpResponse,
    stats: Option<Arc<SafeStats>>,
    logger: Arc<dyn Logger>,
) -> Pin<Box<dyn Future<Output = Result<(), BoxError>> + Send>> {
    Box::pin(async move {
        let stream = client.query_result_stream(&ctx).await.map_err(|err| {
            Box::new(super::stream_writer::StreamError(format!(
                "error creating stream to frontend: {err}"
            ))) as BoxError
        })?;
        let metadata = QueryResultStreamRequest {
            query_id,
            data: Some(Data::Metadata(QueryResultMetadata {
                code: response.code,
                headers: response.headers.clone(),
                stats: stats_to_proto(stats),
            })),
        };
        if let Err(err) = stream.send(metadata).await {
            return Err(Box::new(super::stream_writer::StreamError(format!(
                "error sending initial response to frontend: {err}"
            ))) as BoxError);
        }
        let mut offset = 0;
        while offset < response.body.len() {
            if request_ctx.is_canceled() {
                log_warn(
                    &logger,
                    &[
                        ("msg", "response stream aborted"),
                        ("cause", &request_ctx.cause().unwrap_or_default()),
                    ],
                );
                break;
            }
            let end = (offset + RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES).min(response.body.len());
            let chunk = response.body[offset..end].to_vec();
            let message = QueryResultStreamRequest {
                query_id,
                data: Some(Data::Body(mimir_proto::frontendv2pb::QueryResultBody {
                    chunk,
                })),
            };
            if let Err(err) = stream.send(message).await {
                log_warn(
                    &logger,
                    &[
                        (
                            "msg",
                            "error streaming response body to frontend, aborting response stream",
                        ),
                        ("err", &err.to_string()),
                    ],
                );
                break;
            }
            offset = end;
        }
        let _ = stream.close_and_recv().await;
        Ok(())
    })
}

async fn run_protobuf_request(
    processor: &SchedulerProcessor,
    ctx: &WorkerContext,
    logger: &Arc<dyn Logger>,
    query_id: u64,
    frontend_address: &str,
    request: &mimir_proto::schedulerpb::ProtobufRequest,
) {
    let writer = Arc::new(
        GrpcStreamWriter::new(
            query_id,
            frontend_address.to_string(),
            processor.frontend_pool.clone(),
            logger.clone(),
        )
        .with_org_id(ctx.org_id()),
    );
    let metadata = MapCarrier::from(metadata_slice_to_map(&request.metadata));
    processor
        .protobuf_handler
        .handle_protobuf(ctx, request.payload.as_ref(), metadata, writer.clone())
        .await;
    writer.close(ctx).await;
}

pub(crate) struct RealFrontendPool {
    clients: Mutex<HashMap<String, Arc<TonicFrontendClient>>>,
    grpc_config: mimir_proto::grpcclient::Config,
}

impl Default for RealFrontendPool {
    fn default() -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            grpc_config: mimir_proto::grpcclient::Config::default(),
        }
    }
}

impl RealFrontendPool {
    pub(crate) fn new(grpc_config: mimir_proto::grpcclient::Config) -> Self {
        Self {
            clients: Mutex::new(HashMap::new()),
            grpc_config,
        }
    }

    fn client_for(&self, address: &str) -> Result<Arc<TonicFrontendClient>, BoxError> {
        if let Some(client) = self.clients.lock().get(address) {
            return Ok(client.clone());
        }
        let channel = crate::grpc_client::channel(address, &self.grpc_config)
            .map_err(|err| Box::new(super::stream_writer::StreamError(err)) as BoxError)?;
        let channel = GrpcCompressionChannel::new(
            channel,
            &self.grpc_config.grpc_compression,
            self.grpc_config.max_recv_msg_size,
            self.grpc_config.max_send_msg_size,
        );
        let client = Arc::new(
            TonicFrontendClient::new(channel)
                .with_cluster_validation_label(&self.grpc_config.cluster_validation_label),
        );
        self.clients
            .lock()
            .insert(address.to_string(), client.clone());
        Ok(client)
    }
}

#[async_trait]
impl FrontendClientPool for RealFrontendPool {
    async fn get_client_for(&self, address: &str) -> Result<Arc<dyn FrontendClient>, BoxError> {
        Ok(self.client_for(address)?)
    }
}

pub(crate) struct TonicSchedulerClient {
    client: tokio::sync::Mutex<
        Option<
            mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient<
                GrpcCompressionChannel,
            >,
        >,
    >,
}

impl TonicSchedulerClient {
    pub(crate) fn new(conn: &Connection) -> Self {
        Self {
            client: tokio::sync::Mutex::new(conn.channel.clone().map(|channel| {
                mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient::new(
                    channel,
                )
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX)
            })),
        }
    }

    async fn client(
        &self,
    ) -> tokio::sync::MutexGuard<
        '_,
        Option<
            mimir_proto::schedulerpb::scheduler_for_querier_client::SchedulerForQuerierClient<
                GrpcCompressionChannel,
            >,
        >,
    > {
        self.client.lock().await
    }
}

#[async_trait]
impl SchedulerClient for TonicSchedulerClient {
    async fn querier_loop(
        &self,
        ctx: &WorkerContext,
    ) -> Result<Arc<dyn QuerierLoopClient>, BoxError> {
        let (tx, rx) = mpsc::channel::<QuerierToScheduler>(16);
        let mut client = self.client().await.clone().ok_or_else(|| {
            Box::new(super::stream_writer::StreamError(
                "no scheduler connection".to_string(),
            )) as BoxError
        })?;
        // grpc-go returns the stream once it is open; response headers follow only after the Go
        // scheduler received the first QuerierToScheduler, so waiting for them here deadlocks.
        let (opened_tx, opened_rx) = tokio::sync::oneshot::channel();
        let outbound = SignalOnFirstPoll {
            inner: tokio_stream::wrappers::ReceiverStream::new(rx),
            opened: Some(opened_tx),
        };
        let call = AbortOnDrop(tokio::spawn(async move {
            client
                .querier_loop(tonic::Request::new(outbound))
                .await
                .map(tonic::Response::into_inner)
        }));
        let opened = tokio::select! {
            opened = opened_rx => opened.is_ok(),
            _ = ctx.canceled() => return Err(Box::new(tonic::Status::cancelled("context canceled")) as BoxError),
        };
        let stream = if opened {
            ResponseStream::Pending(call)
        } else {
            let mut call = call;
            ResponseStream::Ready(Box::new(join_stream(&mut call.0).await?))
        };
        let context = ctx.child();
        Ok(Arc::new(TonicQuerierLoopClient {
            sender: tx,
            stream: tokio::sync::Mutex::new(stream),
            context,
        }))
    }

    async fn notify_querier_shutdown(
        &self,
        ctx: &WorkerContext,
        request: NotifyQuerierShutdownRequest,
    ) -> Result<NotifyQuerierShutdownResponse, BoxError> {
        let mut client = self.client().await;
        let Some(client) = client.as_mut() else {
            return Err(Box::new(super::stream_writer::StreamError(
                "no scheduler connection".to_string(),
            )) as BoxError);
        };
        let mut req = tonic::Request::new(request);
        let timeout = ctx
            .remaining_timeout()
            .unwrap_or(NOTIFY_SHUTDOWN_TIMEOUT)
            .max(Duration::from_millis(1));
        req.set_timeout(timeout);
        client
            .notify_querier_shutdown(req)
            .await
            .map(|response| response.into_inner())
            .map_err(|err| Box::new(err) as BoxError)
    }
}

type QuerierLoopCall =
    tokio::task::JoinHandle<Result<tonic::codec::Streaming<SchedulerToQuerier>, tonic::Status>>;

struct AbortOnDrop(QuerierLoopCall);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum ResponseStream {
    Pending(AbortOnDrop),
    Ready(Box<tonic::codec::Streaming<SchedulerToQuerier>>),
    Failed,
}

async fn join_stream(
    call: &mut QuerierLoopCall,
) -> Result<tonic::codec::Streaming<SchedulerToQuerier>, BoxError> {
    match call.await {
        Ok(result) => result.map_err(|err| Box::new(err) as BoxError),
        Err(err) => Err(Box::new(tonic::Status::cancelled(err.to_string())) as BoxError),
    }
}

/// Request stream reporting when the transport first polls it, i.e. once the HTTP/2 stream
/// carrying the call is open.
struct SignalOnFirstPoll<S> {
    inner: S,
    opened: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<S: futures::Stream + Unpin> futures::Stream for SignalOnFirstPoll<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        if let Some(opened) = self.opened.take() {
            let _ = opened.send(());
        }
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

#[cfg(test)]
#[path = "scheduler_processor_grpc_tests.rs"]
mod grpc_tests;

struct TonicQuerierLoopClient {
    sender: mpsc::Sender<QuerierToScheduler>,
    stream: tokio::sync::Mutex<ResponseStream>,
    context: WorkerContext,
}

#[async_trait]
impl QuerierLoopClient for TonicQuerierLoopClient {
    async fn send(&self, message: QuerierToScheduler) -> Result<(), BoxError> {
        self.sender
            .send(message)
            .await
            .map_err(|err| Box::new(super::stream_writer::StreamError(err.to_string())) as BoxError)
    }

    async fn recv(&self) -> Result<SchedulerToQuerier, BoxError> {
        let mut state = self.stream.lock().await;
        if let ResponseStream::Pending(call) = &mut *state {
            let stream = tokio::select! {
                biased;
                _ = self.context.canceled() => return Err(Box::new(tonic::Status::cancelled("context canceled")) as BoxError),
                stream = join_stream(&mut call.0) => stream,
            };
            *state = match stream {
                Ok(stream) => ResponseStream::Ready(Box::new(stream)),
                Err(err) => {
                    *state = ResponseStream::Failed;
                    return Err(err);
                }
            };
        }
        let ResponseStream::Ready(stream) = &mut *state else {
            return Err(Box::new(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "EOF")) as BoxError);
        };
        tokio::select! {
            biased;
            _ = self.context.canceled() => Err(Box::new(tonic::Status::cancelled("context canceled")) as BoxError),
            result = stream.message() => match result {
                Ok(Some(message)) => Ok(message),
                Ok(None) => Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "EOF",
                )) as BoxError),
                Err(err) => Err(Box::new(err) as BoxError),
            },
        }
    }

    fn context(&self) -> WorkerContext {
        self.context.clone()
    }
}

#[cfg(test)]
mod tracing_and_deadline_tests {
    use super::*;
    use mimir_proto::schedulerpb::{
        scheduler_for_querier_server::{SchedulerForQuerier, SchedulerForQuerierServer},
        scheduler_to_querier, MetadataItem, ProtobufRequest,
    };

    #[test]
    fn extract_request_trace_context_supports_http_and_protobuf_payloads() {
        let props = mimir_common::tracing::PropagatorSet::default();
        let http_req = SchedulerToQuerier {
            payload: Some(scheduler_to_querier::Payload::HttpRequest(HttpRequest {
                method: "GET".to_string(),
                url: "/prometheus/api/v1/metadata".to_string(),
                headers: vec![
                    Header {
                        key: "traceparent".to_string(),
                        values: vec![
                            "00-00000000000010010000000000000001-24c9199bc7d2dac9-01".to_string(),
                        ],
                    },
                    Header {
                        key: "tracestate".to_string(),
                        values: vec!["vendor=p1".to_string()],
                    },
                    Header {
                        key: "baggage".to_string(),
                        values: vec!["region=west".to_string()],
                    },
                ],
                body: Default::default(),
            })),
            ..Default::default()
        };
        let tc_http = extract_request_trace_context(&http_req, &props);
        assert!(tc_http.is_valid());
        assert_eq!(tc_http.trace_id_hex(), "00000000000010010000000000000001");
        assert_eq!(tc_http.tracestate.as_deref(), Some("vendor=p1"));
        assert_eq!(tc_http.baggage.as_deref(), Some("region=west"));
        assert_eq!(request_span_description(&http_req), "HTTP-over-gRPC");

        let proto_req = SchedulerToQuerier {
            payload: Some(scheduler_to_querier::Payload::ProtobufRequest(
                ProtobufRequest {
                    payload: Some(Any {
                        type_url: "type.googleapis.com/querierpb.LogicalPlanRequest".to_string(),
                        value: Vec::new(),
                    }),
                    metadata: vec![
                        MetadataItem {
                            key: "traceparent".to_string(),
                            value: vec![
                                "00-00000000000010010000000000000003-1122334455667788-01"
                                    .to_string(),
                            ],
                        },
                        MetadataItem {
                            key: "tracestate".to_string(),
                            value: vec!["vendor=mqe".to_string()],
                        },
                        MetadataItem {
                            key: "baggage".to_string(),
                            value: vec!["region=west".to_string()],
                        },
                    ],
                },
            )),
            ..Default::default()
        };
        let tc_proto = extract_request_trace_context(&proto_req, &props);
        assert!(tc_proto.is_valid());
        assert_eq!(tc_proto.trace_id_hex(), "00000000000010010000000000000003");
        assert_eq!(tc_proto.tracestate.as_deref(), Some("vendor=mqe"));
        assert_eq!(tc_proto.baggage.as_deref(), Some("region=west"));
        assert_eq!(
            request_span_description(&proto_req),
            "querierpb.LogicalPlanRequest"
        );
    }

    #[tokio::test]
    async fn notify_querier_shutdown_sends_grpc_timeout_header() {
        struct CaptureTimeoutScheduler {
            seen_timeout: Arc<Mutex<Option<String>>>,
        }

        #[async_trait]
        impl SchedulerForQuerier for CaptureTimeoutScheduler {
            type QuerierLoopStream =
                tokio_stream::wrappers::ReceiverStream<Result<SchedulerToQuerier, tonic::Status>>;

            async fn querier_loop(
                &self,
                _request: tonic::Request<tonic::Streaming<QuerierToScheduler>>,
            ) -> Result<tonic::Response<Self::QuerierLoopStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }

            async fn notify_querier_shutdown(
                &self,
                request: tonic::Request<NotifyQuerierShutdownRequest>,
            ) -> Result<tonic::Response<NotifyQuerierShutdownResponse>, tonic::Status> {
                let timeout = request
                    .metadata()
                    .get("grpc-timeout")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                *self.seen_timeout.lock() = timeout;
                Ok(tonic::Response::new(NotifyQuerierShutdownResponse {}))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(None));
        let svc = SchedulerForQuerierServer::new(CaptureTimeoutScheduler {
            seen_timeout: Arc::clone(&seen),
        });
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let conn = Connection::new(GrpcCompressionChannel::new(channel, "", 1 << 20, 1 << 20));
        let client = TonicSchedulerClient::new(&conn);
        let ctx = WorkerContext::background().with_timeout(NOTIFY_SHUTDOWN_TIMEOUT);
        client
            .notify_querier_shutdown(
                &ctx,
                NotifyQuerierShutdownRequest {
                    querier_id: "q-1".to_string(),
                },
            )
            .await
            .unwrap();

        assert!(
            seen.lock().is_some(),
            "NotifyQuerierShutdown must send grpc-timeout header"
        );
        srv.abort();
    }
}
