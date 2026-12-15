//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/limits.go
//! (engineQueryRequestRoundTripperHandler, convertToAPIError, unqueryableQueryable) and
//! promqlResultToSamples from querysharding.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{FloatHistogramPair, FloatSample};
use mimir_proto::queryrangepb::{NodeQueryCost, PrometheusData, PrometheusResponse, SampleStream};
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::selectors::{Storage, StorageQuerier};
use mimir_streamingpromql::types::{parse_explain_values, Error as EngineError, MimirQueryOpts};
use mimir_streamingpromql::{Engine, QueryErrorKind, Value};
use tokio::runtime::Handle;

use super::codec::{Codec, READ_CONSISTENCY_HEADER, READ_CONSISTENCY_MAX_DELAY_HEADER};
use super::limits::parallelism_limiter_from_context;
use super::mqe_sharding::api_error_kind;
use super::roundtrip::{
    APIError, APIErrorType, Context, HandlerResult, MetricsQueryHandler, MetricsQueryRequest,
    MiddlewareError, Response,
};
use crate::v2::frontend::{
    context_with_parallelism_limiter, context_with_user, ApiErrorKind, FrontendError,
    RequestContext,
};
use crate::v2::queue_reservation::{context_with_reservation_scope, QueueReservationScope};
use crate::v2::remoteexec::RemoteExecutionQueryContext;

pub const ROOT_QUERY_ID_CONTEXT_KEY: &str = "querymiddleware.root_query_id";

const ERR_SHOULD_NEVER_BE_QUERIED: &str = "this Queryable should never be queried as all selectors should be evaluated remotely: if you are seeing this, this is a bug";
const ERR_EXECUTING_QUERY_ROUND_TRIP_FINISHED: &str = "executing query round trip finished";

/// Go `unqueryableQueryable`: every selector must sit inside a remote execution group.
pub struct UnqueryableStorage;

impl Storage for UnqueryableStorage {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn StorageQuerier>, EngineError> {
        Err(EngineError::Message(ERR_SHOULD_NEVER_BE_QUERIED.into()))
    }
}

/// Go `NewEngineQueryRequestRoundTripperHandler`. The engine is synchronous, so `do_req` must
/// run on a blocking thread; `runtime` drives the asynchronous query-frontend transport.
pub struct EngineQueryRequestRoundTripperHandler {
    engine: Engine,
    storage: Arc<dyn Storage>,
    codec: Codec,
    use_queue_reservation: bool,
    runtime: Handle,
}

impl EngineQueryRequestRoundTripperHandler {
    pub fn new(engine: Engine, codec: Codec, use_queue_reservation: bool, runtime: Handle) -> Self {
        Self {
            engine,
            storage: Arc::new(UnqueryableStorage),
            codec,
            use_queue_reservation,
            runtime,
        }
    }

    /// Go `Codec.AddHeadersForMetricQueryRequest`: the injected consistency level and label
    /// policies, then the allowed request headers.
    fn headers_to_propagate(
        &self,
        ctx: &Context,
        req: &MetricsQueryRequest,
    ) -> Result<HashMap<String, Vec<String>>, MiddlewareError> {
        let mut headers: BTreeMap<String, Vec<String>> = BTreeMap::new();
        if let Some(level) = &ctx.read_consistency {
            headers
                .entry(READ_CONSISTENCY_HEADER.to_string())
                .or_default()
                .push(level.clone());
        }
        if let Some(delay) = ctx.read_consistency_max_delay.filter(|d| !d.is_zero()) {
            headers
                .entry(READ_CONSISTENCY_MAX_DELAY_HEADER.to_string())
                .or_default()
                .push(super::errors::go_duration_string(delay));
        }
        if let Some(policies) =
            ctx.value::<crate::labelaccess::LabelPolicySet>(crate::labelaccess::LABEL_POLICY_CONTEXT_KEY)
        {
            if !policies.is_empty() {
                let matchers = crate::labelaccess::inject_label_matchers_slice(&policies)
                    .map_err(MiddlewareError::internal)?;
                headers.insert(crate::labelaccess::HTTP_HEADER_KEY.to_string(), matchers);
            }
        }
        let request_headers = match req {
            MetricsQueryRequest::Range(r) => r.get_headers(),
            MetricsQueryRequest::Instant(r) => r.get_headers(),
            MetricsQueryRequest::RemoteRead(_) => &[],
        };
        for header in request_headers {
            if !self.codec.propagate_headers_metrics.contains(&header.name) {
                continue;
            }
            headers
                .entry(header.name.clone())
                .or_default()
                .extend(header.values.iter().cloned());
        }
        for (name, values) in req.get_options().propagated_headers {
            let entry = headers.entry(name).or_default();
            for value in values {
                if !entry.contains(&value) {
                    entry.push(value);
                }
            }
        }
        Ok(headers.into_iter().collect())
    }

    fn request_context(
        &self,
        ctx: &Context,
        headers: HashMap<String, Vec<String>>,
    ) -> Result<RequestContext, MiddlewareError> {
        if ctx.tenant_ids.is_empty() {
            return Err(MiddlewareError::bad_data("no org id"));
        }
        let mut request = context_with_user(&RequestContext::background(), &ctx.tenant_ids.join("|"))
            .with_headers_to_propagate(headers);
        if let Some(stats) = ctx.value::<SafeStats>(crate::v2::frontend::stats_key()) {
            request = request.with_stats((*stats).clone());
        }
        if let Some(root_query_id) = ctx.value::<String>(ROOT_QUERY_ID_CONTEXT_KEY) {
            request = request.with_root_query_id((*root_query_id).clone());
        }
        if let Some(limiter) = parallelism_limiter_from_context(ctx) {
            request = context_with_parallelism_limiter(&request, limiter);
        }
        if let Some(trace) =
            ctx.value::<mimir_common::tracing::TraceContext>(super::tripperware::TRACE_CONTEXT_KEY)
        {
            if trace.has_propagation_data() {
                let prop_ctx = match ctx.value::<mimir_common::tracing::PropagatorSet>(
                    super::tripperware::PROPAGATORS_CONTEXT_KEY,
                ) {
                    Some(props) => crate::v2::propagation_context_with_propagators(
                        (*trace).clone(),
                        (*props).clone(),
                    ),
                    None => crate::v2::propagation_context_from_trace_context((*trace).clone()),
                };
                request = request.with_propagation_context(prop_ctx);
            }
        }
        Ok(request)
    }

    fn evaluate(
        &self,
        ctx: &Context,
        request: &RequestContext,
        req: &MetricsQueryRequest,
    ) -> HandlerResult {
        struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }

        // Go pkg/streamingpromql/evaluator.go:73-78: propagate engine timeout into the
        // evaluation context so stalled remoteexec dispatches and stream reads cancel immediately.
        let (eval_request, _timeout_guard) = match self.engine.timeout().filter(|d| !d.is_zero()) {
            Some(timeout) => {
                let deadline = std::time::Instant::now() + timeout;
                let child = request.with_deadline(deadline);
                let watched = child.clone();
                let handle = self.runtime.spawn(async move {
                    tokio::select! {
                        () = tokio::time::sleep(timeout) => {
                            watched.cancel(FrontendError::DeadlineExceeded);
                        }
                        () = watched.cancelled() => {}
                    }
                });
                (child, AbortOnDrop(Some(handle)))
            }
            None => (request.clone(), AbortOnDrop(None)),
        };
        let request = &eval_request;
        let explain = req.get_explain();
        let stats_param = match req {
            MetricsQueryRequest::Range(r) => r.stats.as_str(),
            MetricsQueryRequest::Instant(r) => r.stats.as_str(),
            MetricsQueryRequest::RemoteRead(_) => "",
        };
        let opts = MimirQueryOpts::new(
            stats_param == "all",
            i64::try_from(req.get_lookback_delta().as_millis()).unwrap_or(i64::MAX),
            None,
            parse_explain_values(&explain),
        );
        let qctx = Arc::new(RemoteExecutionQueryContext::new(
            request.clone(),
            ctx.clone(),
            req.get_options(),
            req.get_hints(),
        ));
        let query = req.get_query();
        let created = match req {
            MetricsQueryRequest::Range(r) => self.engine.new_range_query_with_context(
                Arc::clone(&self.storage),
                &query,
                r.get_start(),
                r.get_end(),
                r.get_step(),
                Some(&opts),
                qctx.clone(),
            ),
            MetricsQueryRequest::Instant(r) => self.engine.new_instant_query_with_context(
                Arc::clone(&self.storage),
                &query,
                r.get_time(),
                Some(&opts),
                qctx.clone(),
            ),
            MetricsQueryRequest::RemoteRead(_) => {
                return Err(MiddlewareError::from(
                    "unknown metrics query request type: *querymiddleware.remoteReadQueryRequest",
                ));
            }
        };
        let mut q = created.map_err(|err| {
            let kind = if request.is_cancelled()
                && matches!(request.cause(), FrontendError::DeadlineExceeded)
            {
                QueryErrorKind::Timeout
            } else {
                QueryErrorKind::Other
            };
            convert_to_api_error(&qctx, &err, kind, APIErrorType::Internal)
        })?;
        let _cancel_watch = q.cancellation_token().map(|flag| {
            let watched = request.clone();
            if watched.is_cancelled() {
                flag.store(true, std::sync::atomic::Ordering::Release);
                AbortOnDrop(None)
            } else {
                AbortOnDrop(Some(self.runtime.spawn(async move {
                    watched.cancelled().await;
                    flag.store(true, std::sync::atomic::Ordering::Release);
                })))
            }
        });

        let res = q.exec();
        if let Some(err) = &res.error {
            let (effective_msg, effective_kind) = if res.error_kind == QueryErrorKind::Canceled
                && request.is_cancelled()
                && matches!(request.cause(), FrontendError::DeadlineExceeded)
            {
                ("context deadline exceeded: query timed out", QueryErrorKind::Timeout)
            } else {
                (err.as_str(), res.error_kind)
            };
            return Err(convert_to_api_error(
                &qctx,
                effective_msg,
                effective_kind,
                APIErrorType::Exec,
            ));
        }
        let (result_type, data) = promql_result_to_samples(&res.value);

        if let Some(local_stats) = request.stats() {
            local_stats.add_samples_processed(res.stats.samples.total_samples.max(0) as u64);
            local_stats.add_equivalent_samples_read(res.stats.samples.samples_read.max(0) as u64);
        }
        let node_cost = q
            .node_costs()
            .iter()
            .map(|cost| NodeQueryCost {
                node_id: cost.node_id,
                samples_read: cost.samples_read,
            })
            .collect();
        q.close();

        Ok(Response::Prometheus(PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: result_type.to_string(),
                result: data,
            }),
            error_type: String::new(),
            error: String::new(),
            headers: Vec::new(),
            warnings: res.warnings,
            infos: res.infos,
            node_cost,
        }))
    }
}

impl MetricsQueryHandler for EngineQueryRequestRoundTripperHandler {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        let headers = self.headers_to_propagate(ctx, req)?;
        let request = self.request_context(ctx, headers)?;
        if let Some(cancellation) = ctx.cancellation.clone() {
            let watched = request.clone();
            self.runtime.spawn(async move {
                tokio::select! {
                    () = cancellation.cancelled() => {
                        let cause = cancellation.cause().unwrap_or_else(|| "context canceled".to_string());
                        watched.cancel(FrontendError::Canceled(cause));
                    }
                    () = watched.cancelled() => {}
                }
            });
        }
        let result = with_evaluation_reservation(&request, self.use_queue_reservation, |request| {
            self.evaluate(ctx, request, req)
        });
        request.cancel(FrontendError::Canceled(
            ERR_EXECUTING_QUERY_ROUND_TRIP_FINISHED.to_string(),
        ));
        result
    }
}

/// Go `convertToAPIError`: typed errors keep their type, everything else gets `fallback`.
fn convert_to_api_error(
    qctx: &RemoteExecutionQueryContext,
    message: &str,
    error_kind: QueryErrorKind,
    fallback: APIErrorType,
) -> MiddlewareError {
    if let Some(typed) = qctx.typed_error(message) {
        return MiddlewareError::from_api(frontend_error_to_api_error(typed, fallback));
    }
    // Go apierror.TypeForError: typed deadline exceeded -> Timeout (503, non-retryable),
    // typed canceled -> Canceled (499), planner range-vector/string error -> BadData (400).
    let error_type = match error_kind {
        QueryErrorKind::Timeout => APIErrorType::Timeout,
        QueryErrorKind::Canceled => APIErrorType::Canceled,
        QueryErrorKind::Other => {
            if message.starts_with("query expression produces a ") {
                APIErrorType::BadData
            } else {
                fallback
            }
        }
    };
    MiddlewareError::from_api(APIError::new(error_type, message))
}

fn api_error_type(kind: ApiErrorKind) -> APIErrorType {
    match kind {
        ApiErrorKind::None => APIErrorType::None,
        ApiErrorKind::Timeout => APIErrorType::Timeout,
        ApiErrorKind::Canceled => APIErrorType::Canceled,
        ApiErrorKind::Exec => APIErrorType::Exec,
        ApiErrorKind::BadData => APIErrorType::BadData,
        ApiErrorKind::Internal => APIErrorType::Internal,
        ApiErrorKind::Unavailable => APIErrorType::Unavailable,
        ApiErrorKind::NotFound => APIErrorType::NotFound,
        ApiErrorKind::TooManyRequests => APIErrorType::TooManyRequests,
        ApiErrorKind::TooLargeEntry => APIErrorType::TooLargeEntry,
        ApiErrorKind::NotAcceptable => APIErrorType::NotAcceptable,
        ApiErrorKind::CostLimit => APIErrorType::CostLimit,
    }
}

/// Go `apierror.TypeForError` over the query-frontend's transport errors.
pub fn frontend_error_to_api_error(err: FrontendError, fallback: APIErrorType) -> APIError {
    let message = err.to_string();
    let error_type = match err {
        FrontendError::Api(api) => api_error_type(api.error_type),
        FrontendError::Canceled(_) | FrontendError::StreamClosed => APIErrorType::Canceled,
        FrontendError::DeadlineExceeded => APIErrorType::Timeout,
        FrontendError::HttpGrpc { code, .. } => match code {
            400 => APIErrorType::BadData,
            404 => APIErrorType::NotFound,
            413 => APIErrorType::TooLargeEntry,
            429 => APIErrorType::TooManyRequests,
            499 => APIErrorType::Canceled,
            500 => APIErrorType::Internal,
            503 => APIErrorType::Unavailable,
            _ => fallback,
        },
        _ => fallback,
    };
    APIError::new(error_type, message)
}

#[allow(dead_code)]
fn middleware_api_kind(t: APIErrorType) -> ApiErrorKind {
    api_error_kind(t)
}

fn labels_to_adapters(labels: &mimir_streamingpromql::Labels) -> Vec<LabelAdapter> {
    labels
        .iter()
        .map(|(name, value)| LabelAdapter {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect()
}

fn encode_float_histogram(
    h: &mimir_streamingpromql::FloatHistogram,
) -> mimir_proto::cortexpb::FloatHistogram {
    let spans = |spans: &[mimir_tsdb::chunkenc::HistogramSpan]| {
        spans
            .iter()
            .map(|span| mimir_proto::cortexpb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect()
    };
    mimir_proto::cortexpb::FloatHistogram {
        count: h.count,
        sum: h.sum,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        negative_spans: spans(&h.negative_spans),
        negative_buckets: h.negative_buckets.clone(),
        positive_spans: spans(&h.positive_spans),
        positive_buckets: h.positive_buckets.clone(),
        counter_reset_hint: h.counter_reset_hint as u32,
        custom_values: h.custom_values.clone(),
    }
}

/// Go `promqlResultToSamples`.
pub fn promql_result_to_samples(value: &Value) -> (&'static str, Vec<SampleStream>) {
    let result_type = value.value_type().as_str();
    let streams = match value {
        Value::String(s) => vec![SampleStream {
            labels: vec![LabelAdapter {
                name: "value".to_string(),
                value: s.v.clone(),
            }],
            samples: vec![FloatSample {
                timestamp_ms: s.t,
                value: 0.0,
            }],
            histograms: Vec::new(),
        }],
        Value::Scalar(s) => vec![SampleStream {
            labels: Vec::new(),
            samples: vec![FloatSample {
                timestamp_ms: s.t,
                value: s.v,
            }],
            histograms: Vec::new(),
        }],
        Value::Vector(samples) => samples
            .iter()
            .map(|sample| {
                let mut stream = SampleStream {
                    labels: labels_to_adapters(&sample.metric),
                    samples: Vec::new(),
                    histograms: Vec::new(),
                };
                match &sample.h {
                    Some(h) => stream.histograms.push(FloatHistogramPair {
                        timestamp_ms: sample.t,
                        histogram: Some(encode_float_histogram(h)),
                    }),
                    None => stream.samples.push(FloatSample {
                        timestamp_ms: sample.t,
                        value: sample.f,
                    }),
                }
                stream
            })
            .collect(),
        Value::Matrix(series) => series
            .iter()
            .map(|series| SampleStream {
                labels: labels_to_adapters(&series.metric),
                samples: series
                    .floats
                    .iter()
                    .map(|p| FloatSample {
                        timestamp_ms: p.t,
                        value: p.f,
                    })
                    .collect(),
                histograms: series
                    .histograms
                    .iter()
                    .map(|p| FloatHistogramPair {
                        timestamp_ms: p.t,
                        histogram: p.h.as_deref().map(encode_float_histogram),
                    })
                    .collect(),
            })
            .collect(),
    };
    (result_type, streams)
}

/// One scope per engine evaluation, not per HTTP request: a retry or split
/// must not inherit a reservation sealed by an earlier evaluation.
pub fn with_evaluation_reservation<T, E>(
    parent: &RequestContext,
    enabled: bool,
    evaluate: impl FnOnce(&RequestContext) -> Result<T, E>,
) -> Result<T, E> {
    if !enabled {
        return evaluate(parent);
    }
    struct Guard {
        scope: QueueReservationScope,
        aborted: bool,
    }
    impl Drop for Guard {
        fn drop(&mut self) {
            self.scope.close(self.aborted);
        }
    }
    let mut guard = Guard {
        scope: QueueReservationScope::new(),
        aborted: true,
    };
    let ctx = context_with_reservation_scope(&parent.child(), guard.scope.clone());
    let result = evaluate(&ctx);
    guard.aborted = result.is_err();
    result
}
