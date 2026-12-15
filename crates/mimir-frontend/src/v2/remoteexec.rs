//! Ported from github.com/grafana/mimir/pkg/frontend/v2/remoteexec.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::evaluate_query_response::Message as ResponseMessage;
use mimir_proto::querierpb::{
    self, EvaluateQueryRequest, EvaluateQueryResponse, EvaluateQueryResponseEvaluationCompleted,
    EvaluationNode,
};
use mimir_proto::statspb::{SafeStats, Stats};
use mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats;
use mimir_streamingpromql::optimize::plan::remoteexec::{
    GroupEvaluator, GroupEvaluatorFactory, InstantVectorRemoteExecutionResponse,
    RangeVectorRemoteExecutionResponse, RemoteExecutionResponse, ScalarRemoteExecutionResponse,
};
use mimir_streamingpromql::planning::{
    default_query_plan_encoding_options, minimum_required_plan_version, Node, QueriedTimeRange,
    QueryContext, QueryContextValue, QueryParameters, QueryPlan, QUERY_PLAN_VERSION_ZERO,
};
use mimir_streamingpromql::types::annotations::{Annotation, AnnotationDetail, AnnotationKind};
use mimir_streamingpromql::types::{
    ensure_fpoint_capacity_power_of_two, ensure_hpoint_capacity_power_of_two, Annotations, Error,
    FPoint, FPointRingBuffer, HPoint, HPointRingBuffer, InstantVectorSeriesData, Labels,
    OperatorEvaluationStats, QueryTimeRange, RangeVectorStepData, ScalarData, SeriesMetadata,
    F_POINT_SIZE, H_POINT_SIZE,
};
use parking_lot::Mutex;
use prost::Message;
use tokio::runtime::Handle;

use crate::querymiddleware::model_extra::{Hints, RequestOptions};
use crate::v2::frontend::{ApiError, ApiErrorKind, Config, Frontend, FrontendError, RequestContext};
use crate::v2::queue_reservation::{
    context_with_reservation_member, reservation_scope_from_context, QueueReservationScopeMember,
};

pub const ERR_MULTIPLE_EAGER_LOADING_NEXT_CALLS: &str =
    "multiple pending calls to eagerLoadingResponseStream.Next()";
pub const ERR_REQUEST_ALREADY_SENT: &str =
    "can't call enqueueEvaluation() after the request was already sent";
pub const ERR_REQUEST_NOT_SENT: &str =
    "can't call getNextMessageForStream() before the request was sent";
pub const ERR_UNEXPECTED_END_OF_STREAM: &str = "expected EvaluateQueryResponse, got end of stream";

/// The per-query state the engine terminal handler hands to the planner and the remote
/// execution materializers (Go: the request `ctx`).
pub struct RemoteExecutionQueryContext {
    pub request: RequestContext,
    pub middleware: crate::querymiddleware::roundtrip::Context,
    pub options: RequestOptions,
    pub hints: Option<Hints>,
    errors: Mutex<Vec<FrontendError>>,
}

impl RemoteExecutionQueryContext {
    pub fn new(
        request: RequestContext,
        middleware: crate::querymiddleware::roundtrip::Context,
        options: RequestOptions,
        hints: Option<Hints>,
    ) -> Self {
        Self {
            request,
            middleware,
            options,
            hints,
            errors: Mutex::new(Vec::new()),
        }
    }

    /// Records a typed error so the caller can recover its API error type from the engine's
    /// string error (Go: `errors.As(err, &apiError)`).
    pub fn record_error(&self, err: FrontendError) -> Error {
        let message = err.to_string();
        self.errors.lock().push(err);
        Error::Message(message)
    }

    pub fn typed_error(&self, message: &str) -> Option<FrontendError> {
        self.errors
            .lock()
            .iter()
            .find(|err| err.to_string() == message)
            .cloned()
    }

    pub fn from_query_context(ctx: Option<&QueryContext>) -> Option<&Self> {
        ctx.and_then(|ctx| ctx.as_any().downcast_ref::<Self>())
    }
}

impl QueryContextValue for RemoteExecutionQueryContext {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn cache_disabled(&self) -> bool {
        self.options.cache_disabled
    }

    fn query_stats(&self) -> Option<mimir_proto::statspb::SafeStats> {
        self.request.stats()
    }

    fn add_results_cache_stats(&self, stats: mimir_streamingpromql::planning::ResultsCacheStats) {
        let Some(details) = self
            .middleware
            .value::<crate::querymiddleware::querydetails::SharedQueryDetails>(
                crate::querymiddleware::querydetails::QUERY_DETAILS_CONTEXT_KEY,
            )
        else {
            return;
        };
        let mut details = match details.write() {
            Ok(details) => details,
            Err(poisoned) => poisoned.into_inner(),
        };
        details.results_cache_hit_count += stats.hit_count;
        details.results_cache_miss_count += stats.miss_count;
        details.results_cache_hit_bytes += stats.hit_bytes;
        details.results_cache_miss_bytes += stats.miss_bytes;
        details.results_cache_set_count += stats.set_count;
    }
}

#[async_trait]
pub trait ProtobufFrontend: Send + Sync {
    async fn do_protobuf_request(
        &self,
        ctx: &RequestContext,
        request: EvaluateQueryRequest,
        min_t: SystemTime,
        max_t: SystemTime,
    ) -> Result<Arc<dyn ResponseStream>, FrontendError>;
}

/// The query-frontend's scheduler-backed protobuf transport (Go `*Frontend`).
pub struct FrontendProtobufClient(pub Arc<Frontend>);

#[async_trait]
impl ProtobufFrontend for FrontendProtobufClient {
    async fn do_protobuf_request(
        &self,
        ctx: &RequestContext,
        request: EvaluateQueryRequest,
        min_t: SystemTime,
        max_t: SystemTime,
    ) -> Result<Arc<dyn ResponseStream>, FrontendError> {
        let stream = self.0.do_protobuf_request(ctx, request, min_t, max_t).await?;
        Ok(stream)
    }
}

#[async_trait]
pub trait ResponseStream: Send + Sync {
    /// Returns the next message in the stream, or an error if the stream has ended or failed.
    async fn next(&self, ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError>;
    fn close(&self);
    fn close_completed(&self) {
        self.close();
    }
}

/// Go `RegisterRemoteExecutionMaterializers`. `runtime` drives the asynchronous transport
/// from the synchronous engine, which must run on a blocking thread.
pub fn register_remote_execution_materializers(
    engine: &mimir_streamingpromql::Engine,
    frontend: Arc<dyn ProtobufFrontend>,
    cfg: Config,
    runtime: Handle,
) -> Result<(), String> {
    let factory: GroupEvaluatorFactory =
        Arc::new(move |eager_load, query_parameters, memory_tracker, ctx| {
            Arc::new(RemoteExecutionGroupEvaluator::new(
                Arc::clone(&frontend),
                cfg.clone(),
                eager_load,
                query_parameters.clone(),
                memory_tracker,
                ctx.cloned(),
                runtime.clone(),
            )) as Arc<dyn GroupEvaluator>
        });
    mimir_streamingpromql::optimize::plan::remoteexec::register_remote_execution_materializers(
        engine, factory,
    )
}

/// Evaluates a group of one or more query plan nodes: prepares the request the frontend sends
/// to queriers, and buffers received messages so the remote execution operators can read them
/// in any order.
pub struct RemoteExecutionGroupEvaluator {
    inner: Arc<GroupInner>,
}

struct GroupInner {
    frontend: Arc<dyn ProtobufFrontend>,
    cfg: Config,
    eager_load: bool,
    query_parameters: QueryParameters,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    query_context: Option<QueryContext>,
    runtime: Handle,
    state: Mutex<GroupState>,
}

struct GroupState {
    stream: Option<Arc<dyn ResponseStream>>,
    streams: Vec<NodeStreamState>,
    request_node_index_to_stream: HashMap<i64, usize>,
    request_sent: bool,
    per_node_stats: HashMap<i64, EncodedOperatorEvaluationStats>,
    reservation_member: Option<QueueReservationScopeMember>,
    reservation_registered: bool,
    combined_annotations: Option<querierpb::Annotations>,
    per_node_annotations: HashMap<i64, querierpb::Annotations>,
}

struct NodeStreamState {
    node: Box<dyn Node>,
    time_range: QueryTimeRange,
    finished: bool,
    buffer: ResponseStreamBuffer,
    node_index: i64,
}

impl RemoteExecutionGroupEvaluator {
    pub fn new(
        frontend: Arc<dyn ProtobufFrontend>,
        cfg: Config,
        eager_load: bool,
        query_parameters: QueryParameters,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        query_context: Option<QueryContext>,
        runtime: Handle,
    ) -> Self {
        Self {
            inner: Arc::new(GroupInner {
                frontend,
                cfg,
                eager_load,
                query_parameters,
                memory_tracker,
                query_context,
                runtime,
                state: Mutex::new(GroupState {
                    stream: None,
                    streams: Vec::new(),
                    request_node_index_to_stream: HashMap::new(),
                    request_sent: false,
                    per_node_stats: HashMap::new(),
                    reservation_member: None,
                    reservation_registered: false,
                    combined_annotations: None,
                    per_node_annotations: HashMap::new(),
                }),
            }),
        }
    }

    pub fn node_stream_count(&self) -> usize {
        self.inner.state.lock().streams.len()
    }

    pub fn node_stream_buffer_len(&self, index: usize) -> usize {
        self.inner
            .state
            .lock()
            .streams
            .get(index)
            .map(|stream| stream.buffer.len())
            .unwrap_or(0)
    }

    fn enqueue_evaluation(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<usize, Error> {
        self.inner.enqueue_evaluation(node, time_range)
    }
}

impl GroupInner {
    fn request_context(&self) -> RequestContext {
        RemoteExecutionQueryContext::from_query_context(self.query_context.as_ref())
            .map(|ctx| ctx.request.clone())
            .unwrap_or_else(RequestContext::background)
    }

    fn error(&self, err: FrontendError) -> Error {
        match RemoteExecutionQueryContext::from_query_context(self.query_context.as_ref()) {
            Some(ctx) => ctx.record_error(err),
            None => Error::Message(err.to_string()),
        }
    }

    fn enqueue_evaluation(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<usize, Error> {
        let mut state = self.state.lock();
        if state.request_sent {
            return Err(Error::Message(ERR_REQUEST_ALREADY_SENT.into()));
        }
        if self.cfg.queue_reservation_enabled && !state.reservation_registered {
            state.reservation_registered = true;
            if let Some(scope) = reservation_scope_from_context(&self.request_context()) {
                let member = scope.register().map_err(|err| self.error(err))?;
                state.reservation_member = Some(member);
            }
        }
        let idx = state.streams.len();
        state.streams.push(NodeStreamState {
            node,
            time_range,
            finished: false,
            buffer: ResponseStreamBuffer::new(Arc::clone(&self.memory_tracker)),
            node_index: -1,
        });
        Ok(idx)
    }

    fn send_request(self: &Arc<Self>) -> Result<(), Error> {
        let mut state = self.state.lock();
        if state.request_sent {
            return Ok(());
        }
        state.request_sent = true;
        if state.streams.iter().all(|stream| stream.finished) {
            // All nodes were closed already, nothing to do.
            return Ok(());
        }

        let mut version = QUERY_PLAN_VERSION_ZERO;
        for stream in &state.streams {
            version = version.max(minimum_required_plan_version(
                stream.node.as_ref(),
                stream.time_range,
            )?);
        }
        let subset_plan = QueryPlan {
            root: None,
            parameters: Some(self.query_parameters.clone()),
            version,
        };
        let nodes: Vec<&dyn Node> = state.streams.iter().map(|s| s.node.as_ref()).collect();
        let (plan, node_indices) =
            subset_plan.to_encoded_plan(default_query_plan_encoding_options(), &nodes)?;
        let mut request = EvaluateQueryRequest {
            plan,
            nodes: Vec::with_capacity(node_indices.len()),
            batch_size: self.cfg.remote_execution_batch_size,
            series_metadata_batch_size: self.cfg.remote_execution_series_metadata_batch_size,
            enable_per_node_annotations: true,
        };

        let mut overall_queried_time_range = QueriedTimeRange::no_data();
        state.request_node_index_to_stream = HashMap::with_capacity(state.streams.len());
        for (stream_idx, node_idx) in node_indices.iter().enumerate() {
            state.streams[stream_idx].node_index = *node_idx;
            state.request_node_index_to_stream.insert(*node_idx, stream_idx);
        }
        for stream in &state.streams {
            let queried_time_range = stream
                .node
                .queried_time_range(stream.time_range, self.cfg.look_back_delta)?;
            overall_queried_time_range = overall_queried_time_range.union(queried_time_range);
            request.nodes.push(EvaluationNode {
                node_index: stream.node_index,
                time_range: stream.time_range.encode(),
            });
        }

        let ctx = self.request_context();
        if let Some(stats) = ctx.stats() {
            stats.add_remote_execution_requests(1);
        }
        let request_ctx = match &state.reservation_member {
            Some(member) => context_with_reservation_member(&ctx, member.clone()),
            None => ctx.clone(),
        };
        drop(state);

        let min_t = millis_to_system_time(overall_queried_time_range.min_t);
        let max_t = millis_to_system_time(overall_queried_time_range.max_t);
        if request_ctx.is_cancelled() {
            return Err(self.error(request_ctx.cause()));
        }
        let frontend = Arc::clone(&self.frontend);
        let stream = self
            .runtime
            .block_on(async move {
                tokio::select! {
                    biased;
                    () = request_ctx.cancelled() => Err(request_ctx.cause()),
                    res = frontend.do_protobuf_request(&request_ctx, request, min_t, max_t) => res,
                }
            })
            .map_err(|err| self.error(err))?;
        let stream = if self.eager_load {
            Arc::new(EagerLoadingResponseStream::new(
                ctx,
                stream,
                Arc::clone(&self.memory_tracker),
                &self.runtime,
            )) as Arc<dyn ResponseStream>
        } else {
            stream
        };
        self.state.lock().stream = Some(stream);
        Ok(())
    }

    fn get_next_message_for_stream(
        &self,
        stream_idx: usize,
    ) -> Result<EvaluateQueryResponse, Error> {
        {
            let mut state = self.state.lock();
            if !state.request_sent {
                return Err(Error::Message(ERR_REQUEST_NOT_SENT.into()));
            }
            let stream = &mut state.streams[stream_idx];
            if stream.finished {
                return Err(Error::Message(format!(
                    "can't read next message for node stream at index {}, as it is already finished",
                    stream.node_index
                )));
            }
            if stream.buffer.any() {
                let buffered = stream.buffer.pop();
                if let Some(err) = buffered.err {
                    return Err(self.error(err));
                }
                return evaluate_query_response(buffered.payload);
            }
        }

        loop {
            let payload = self.read_next_message()?;
            let response = match &payload.data {
                Some(Data::EvaluateQueryResponse(response)) => response,
                other => {
                    return Err(Error::Message(format!(
                        "expected EvaluateQueryResponse, got {}",
                        data_type_name(other)
                    )))
                }
            };
            let target = self.node_stream_for_response(response)?;
            if target == stream_idx {
                return evaluate_query_response(Some(payload));
            }
            let mut state = self.state.lock();
            let target_stream = &mut state.streams[target];
            if target_stream.finished {
                // The node stream is already finished, drop the message.
                continue;
            }
            target_stream
                .buffer
                .push(BufferedMessage {
                    payload: Some(payload),
                    err: None,
                })
                .map_err(|err| self.error(err))?;
        }
    }

    fn node_stream_for_response(&self, response: &EvaluateQueryResponse) -> Result<usize, Error> {
        let node_index = match &response.message {
            Some(ResponseMessage::SeriesMetadata(m)) => m.node_index,
            Some(ResponseMessage::StringValue(m)) => m.node_index,
            Some(ResponseMessage::ScalarValue(m)) => m.node_index,
            Some(ResponseMessage::InstantVectorSeriesData(m)) => m.node_index,
            Some(ResponseMessage::RangeVectorStepData(m)) => m.node_index,
            other => {
                return Err(Error::Message(format!(
                    "getNodeStreamState: unexpected message type {}, this is a bug",
                    response_message_type_name(other)
                )))
            }
        };
        let state = self.state.lock();
        if let Some(idx) = state.request_node_index_to_stream.get(&node_index) {
            return Ok(*idx);
        }
        let known: Vec<i64> = state.request_node_index_to_stream.keys().copied().collect();
        Err(Error::Message(format!(
            "received message of type {} for node with index {node_index}, expected nodes with indices {}",
            response_message_type_name(&response.message),
            go_int_slice(&known)
        )))
    }

    fn read_next_message(&self) -> Result<QueryResultStreamRequest, Error> {
        let stream = self
            .state
            .lock()
            .stream
            .clone()
            .ok_or_else(|| Error::Message(ERR_UNEXPECTED_END_OF_STREAM.into()))?;
        let ctx = self.request_context();
        if ctx.is_cancelled() {
            return Err(self.error(translate_read_error(ctx.cause())));
        }
        self.runtime
            .block_on(async move {
                tokio::select! {
                    biased;
                    () = ctx.cancelled() => Err(ctx.cause()),
                    res = stream.next(&ctx) => res,
                }
            })
            .map_err(|err| self.error(translate_read_error(err)))
    }

    fn finished_reading_stream(&self, stream_idx: usize) -> Result<Stats, Error> {
        {
            let mut state = self.state.lock();
            if state.streams[stream_idx].finished {
                return Err(Error::Message(format!(
                    "can't call FinishedReading for node stream index {}, as it is already finished",
                    state.streams[stream_idx].node_index
                )));
            }
            mark_stream_as_finished(&mut state, stream_idx);
            if !all_finished(&state) {
                // The last node to call FinishedReading gets the evaluation information.
                return Ok(Stats::default());
            }
        }

        let result = loop {
            match self.try_to_read_evaluation_completed() {
                Ok(Some(stats)) => break Ok(stats),
                Ok(None) => continue,
                Err(err) => break Err(err),
            }
        };
        self.on_all_streams_finished(result.is_ok());
        result
    }

    fn try_to_read_evaluation_completed(&self) -> Result<Option<Stats>, Error> {
        let message = self.read_next_message()?;
        let response = match message.data {
            Some(Data::EvaluateQueryResponse(response)) => response,
            other => {
                return Err(Error::Message(format!(
                    "expected EvaluateQueryResponse, got {}",
                    data_type_name(&other)
                )))
            }
        };
        let Some(ResponseMessage::EvaluationCompleted(completion)) = response.message else {
            return Ok(None);
        };
        let (combined, overall_stats, per_node_stats, per_node_annotations) =
            decode_evaluation_completed_message(completion);
        let mut state = self.state.lock();
        state.combined_annotations = combined;
        state.per_node_stats = per_node_stats;
        state.per_node_annotations = per_node_annotations;
        Ok(Some(overall_stats))
    }

    fn stats_for_stream(
        &self,
        stream_idx: usize,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut state = self.state.lock();
        if !all_finished(&state) {
            return Err(Error::Message(format!(
                "attempted to get stats for node stream index {stream_idx}, but one or more nodes are not finished"
            )));
        }
        let node_index = state.streams[stream_idx].node_index;
        let time_range = state.streams[stream_idx].time_range;

        // A querier without per-node annotations sends all annotations of the group at once:
        // return them to the first node that calls Finalize.
        let annotations = match state.combined_annotations.take() {
            Some(combined) => decode_annotations(&combined),
            None => state
                .per_node_annotations
                .get(&node_index)
                .map(decode_annotations)
                .unwrap_or_default(),
        };

        let query_stats = self.request_context().stats().unwrap_or_default();
        if state.per_node_stats.is_empty() {
            // An old querier without per-node evaluation stats: return an empty set of stats.
            let stats = OperatorEvaluationStats::new_with_tracker(
                time_range,
                Arc::clone(&self.memory_tracker),
                query_stats,
                0,
            )?;
            return Ok((stats, annotations));
        }
        let encoded = state.per_node_stats.get(&node_index).ok_or_else(|| {
            Error::Message(format!(
                "attempted to get stats for node {node_index}, but the querier did not return any stats for that node"
            ))
        })?;
        let stats = OperatorEvaluationStats::decode(encoded, &self.memory_tracker, query_stats)?;
        Ok((stats, annotations))
    }

    fn close_stream(&self, stream_idx: usize) {
        let all = {
            let mut state = self.state.lock();
            mark_stream_as_finished(&mut state, stream_idx);
            all_finished(&state)
        };
        if all {
            self.on_all_streams_finished(false);
        }
    }

    fn on_all_streams_finished(&self, completed: bool) {
        let stream = self.state.lock().stream.take();
        if let Some(stream) = stream {
            if completed {
                stream.close_completed();
            } else {
                stream.close();
            }
        }
    }
}

fn mark_stream_as_finished(state: &mut GroupState, stream_idx: usize) {
    let stream = &mut state.streams[stream_idx];
    if stream.finished {
        return;
    }
    stream.finished = true;
    stream.buffer.close();
}

fn all_finished(state: &GroupState) -> bool {
    state.streams.iter().all(|stream| stream.finished)
}

fn evaluate_query_response(
    payload: Option<QueryResultStreamRequest>,
) -> Result<EvaluateQueryResponse, Error> {
    match payload.and_then(|payload| payload.data) {
        Some(Data::EvaluateQueryResponse(response)) => Ok(response),
        other => Err(Error::Message(format!(
            "expected EvaluateQueryResponse, got {}",
            data_type_name(&other)
        ))),
    }
}

fn data_type_name(data: &Option<Data>) -> &'static str {
    match data {
        Some(Data::Metadata(_)) => "*frontendv2pb.QueryResultStreamRequest_Metadata",
        Some(Data::Body(_)) => "*frontendv2pb.QueryResultStreamRequest_Body",
        Some(Data::Error(_)) => "*frontendv2pb.QueryResultStreamRequest_Error",
        Some(Data::EvaluateQueryResponse(_)) => {
            "*frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse"
        }
        None => "<nil>",
    }
}

fn response_message_type_name(message: &Option<ResponseMessage>) -> &'static str {
    match message {
        Some(ResponseMessage::SeriesMetadata(_)) => "*querierpb.EvaluateQueryResponse_SeriesMetadata",
        Some(ResponseMessage::StringValue(_)) => "*querierpb.EvaluateQueryResponse_StringValue",
        Some(ResponseMessage::ScalarValue(_)) => "*querierpb.EvaluateQueryResponse_ScalarValue",
        Some(ResponseMessage::InstantVectorSeriesData(_)) => {
            "*querierpb.EvaluateQueryResponse_InstantVectorSeriesData"
        }
        Some(ResponseMessage::RangeVectorStepData(_)) => {
            "*querierpb.EvaluateQueryResponse_RangeVectorStepData"
        }
        Some(ResponseMessage::EvaluationCompleted(_)) => {
            "*querierpb.EvaluateQueryResponse_EvaluationCompleted"
        }
        None => "<nil>",
    }
}

fn go_int_slice(values: &[i64]) -> String {
    let parts: Vec<String> = values.iter().map(|v| v.to_string()).collect();
    format!("[{}]", parts.join(" "))
}

fn millis_to_system_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

/// Translates querier errors to the errors callers should see. "Not acceptable" means the
/// querier didn't understand the plan version: a query-frontend bug or misconfiguration, so it is
/// an internal error rather than an HTTP 406.
pub fn translate_read_error(err: FrontendError) -> FrontendError {
    match err {
        FrontendError::Api(api) if api.error_type == ApiErrorKind::NotAcceptable => {
            FrontendError::Api(ApiError::new(
                ApiErrorKind::Internal,
                format!("querier rejected request as not acceptable: {}", api.message),
            ))
        }
        other => other,
    }
}

type DecodedEvaluationCompleted = (
    Option<querierpb::Annotations>,
    Stats,
    HashMap<i64, EncodedOperatorEvaluationStats>,
    HashMap<i64, querierpb::Annotations>,
);

/// Go `decodeEvaluationCompletedMessage`. The combined annotations are absent when empty, like
/// Go's `Annotations.Decode` returning nil.
pub fn decode_evaluation_completed_message(
    message: EvaluateQueryResponseEvaluationCompleted,
) -> DecodedEvaluationCompleted {
    let combined = (!message.annotations.warnings.is_empty()
        || !message.annotations.infos.is_empty())
    .then_some(message.annotations);
    (
        combined,
        message.stats,
        message.per_node_stats,
        message.per_node_annotations,
    )
}

#[derive(Clone)]
struct RemoteAnnotationDetail;

impl AnnotationDetail for RemoteAnnotationDetail {
    fn render(&self, base: &str, _query: &str, _pos: mimir_promql::PositionRange) -> String {
        base.to_string()
    }

    fn merge(&self, _previous: &Annotation) -> Option<Annotation> {
        None
    }

    fn key(&self, base: &str) -> String {
        base.to_string()
    }

    fn clone_box(&self) -> Box<dyn AnnotationDetail> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Go `querierpb.Annotations.Decode`: the querier already rendered the annotations.
pub fn decode_annotations(annotations: &querierpb::Annotations) -> Annotations {
    let mut decoded = Annotations::new();
    for info in &annotations.infos {
        decoded.add(Annotation::new(
            AnnotationKind::Info,
            info.clone(),
            Default::default(),
            Box::new(RemoteAnnotationDetail),
        ));
    }
    for warning in &annotations.warnings {
        decoded.add(Annotation::new(
            AnnotationKind::Warning,
            warning.clone(),
            Default::default(),
            Box::new(RemoteAnnotationDetail),
        ));
    }
    decoded
}

impl GroupEvaluator for RemoteExecutionGroupEvaluator {
    fn create_scalar_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error> {
        let stream_idx = self.enqueue_evaluation(node, time_range)?;
        Ok(Box::new(ScalarExecutionResponse {
            group: Arc::clone(&self.inner),
            stream_idx,
            closed: false,
        }))
    }

    fn create_instant_vector_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn InstantVectorRemoteExecutionResponse>, Error> {
        let stream_idx = self.enqueue_evaluation(node, time_range)?;
        Ok(Box::new(InstantVectorExecutionResponse {
            group: Arc::clone(&self.inner),
            stream_idx,
            current_batch: std::collections::VecDeque::new(),
            closed: false,
        }))
    }

    fn create_range_vector_execution(
        &self,
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
    ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
        let stream_idx = self.enqueue_evaluation(node, time_range)?;
        let tracker = Arc::clone(&self.inner.memory_tracker);
        Ok(Box::new(RangeVectorExecutionResponse {
            group: Arc::clone(&self.inner),
            stream_idx,
            current_series_index: -1,
            floats: FPointRingBuffer::new(Arc::clone(&tracker)),
            histograms: HPointRingBuffer::new(tracker),
            closed: false,
        }))
    }

    fn local_stats(&self) -> Option<SafeStats> {
        self.inner.request_context().stats()
    }
}

fn account(
    tracker: &MemoryConsumptionTracker,
    bytes: u64,
    source: MemoryConsumptionSource,
) -> Result<(), Error> {
    tracker
        .increase_memory_consumption_by_source(bytes, source)
        .map_err(Error::from)
}

fn decode_fpoints(
    samples: &[mimir_proto::cortexpb::FloatSample],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<FPoint>, Error> {
    let points: Vec<FPoint> = samples
        .iter()
        .map(|s| FPoint::new(s.timestamp_ms, s.value))
        .collect();
    account(
        tracker,
        points.capacity() as u64 * F_POINT_SIZE,
        MemoryConsumptionSource::FPointSlices,
    )?;
    ensure_fpoint_capacity_power_of_two(points, tracker).map_err(Error::from)
}

fn decode_hpoints(
    histograms: &[mimir_proto::cortexpb::FloatHistogramPair],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<HPoint>, Error> {
    let points: Vec<HPoint> = histograms
        .iter()
        .map(|pair| {
            HPoint::new(
                pair.timestamp_ms,
                pair.histogram.as_ref().map(|h| Arc::new(decode_float_histogram(h))),
            )
        })
        .collect();
    account(
        tracker,
        points.capacity() as u64 * H_POINT_SIZE,
        MemoryConsumptionSource::HPointSlices,
    )?;
    ensure_hpoint_capacity_power_of_two(points, tracker).map_err(Error::from)
}

/// Go `mimirpb.FloatHistogram` -> `histogram.FloatHistogram` cast.
pub fn decode_float_histogram(
    h: &mimir_proto::cortexpb::FloatHistogram,
) -> mimir_tsdb::chunkenc::FloatHistogram {
    use mimir_tsdb::chunkenc::{CounterResetHint, HistogramSpan};
    let spans = |spans: &[mimir_proto::cortexpb::BucketSpan]| {
        spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect()
    };
    mimir_tsdb::chunkenc::FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            1 => CounterResetHint::CounterReset,
            2 => CounterResetHint::NotCounterReset,
            3 => CounterResetHint::GaugeType,
            _ => CounterResetHint::UnknownCounterReset,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: spans(&h.positive_spans),
        negative_spans: spans(&h.negative_spans),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn decode_series_metadata(s: &querierpb::SeriesMetadata) -> SeriesMetadata {
    SeriesMetadata {
        labels: Labels::from_pairs(
            s.labels
                .iter()
                .map(|label| (label.name.as_str(), label.value.as_str())),
        ),
        drop_name: s.drop_name,
    }
}

/// Go `readSeriesMetadata`.
fn read_series_metadata(
    group: &GroupInner,
    stream_idx: usize,
) -> Result<Vec<SeriesMetadata>, Error> {
    let tracker = &group.memory_tracker;
    let mut combined: Option<Vec<SeriesMetadata>> = None;
    let mut capacity = 0usize;
    loop {
        let response = group.get_next_message_for_stream(stream_idx)?;
        let Some(ResponseMessage::SeriesMetadata(message)) = response.message else {
            return Err(Error::Message(format!(
                "expected SeriesMetadata, got {}",
                response_message_type_name(&response.message)
            )));
        };
        let total_series_count = message.total_series_count_for_node;
        let metadata = match combined.as_mut() {
            None => {
                let wanted = message.series.len().max(total_series_count.max(0) as usize);
                let slice =
                    mimir_streamingpromql::types::pool::get_series_metadata_slice(wanted, tracker)?;
                capacity = wanted.max(1).next_power_of_two();
                combined.insert(slice)
            }
            Some(metadata) => {
                if metadata.len() + message.series.len() > capacity {
                    return Err(Error::Message(format!(
                        "expected {capacity} series metadata, but got at least {}",
                        metadata.len() + message.series.len()
                    )));
                }
                metadata
            }
        };
        let decoded: Vec<SeriesMetadata> =
            message.series.iter().map(decode_series_metadata).collect();
        mimir_streamingpromql::types::append_series_metadata(metadata, &decoded, tracker)?;
        if metadata.len() as i64 >= total_series_count {
            // Either the querier doesn't batch (total 0) and there's one message, or this was
            // the last message.
            return Ok(combined.unwrap_or_default());
        }
    }
}

struct ScalarExecutionResponse {
    group: Arc<GroupInner>,
    stream_idx: usize,
    closed: bool,
}

impl RemoteExecutionResponse for ScalarExecutionResponse {
    fn start(&mut self) -> Result<(), Error> {
        self.group.send_request()
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        self.group.finished_reading_stream(self.stream_idx)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.group.stats_for_stream(self.stream_idx)
    }

    fn close(&mut self) {
        if self.closed {
            return;
        }
        self.group.close_stream(self.stream_idx);
        self.closed = true;
    }
}

impl ScalarRemoteExecutionResponse for ScalarExecutionResponse {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let response = self.group.get_next_message_for_stream(self.stream_idx)?;
        let Some(ResponseMessage::ScalarValue(scalar)) = response.message else {
            return Err(Error::Message(format!(
                "expected ScalarValue, got {}",
                response_message_type_name(&response.message)
            )));
        };
        Ok(ScalarData {
            samples: decode_fpoints(&scalar.values, &self.group.memory_tracker)?,
        })
    }
}

struct InstantVectorExecutionResponse {
    group: Arc<GroupInner>,
    stream_idx: usize,
    current_batch: std::collections::VecDeque<querierpb::InstantVectorSeriesData>,
    closed: bool,
}

impl RemoteExecutionResponse for InstantVectorExecutionResponse {
    fn start(&mut self) -> Result<(), Error> {
        self.group.send_request()
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        self.group.finished_reading_stream(self.stream_idx)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.group.stats_for_stream(self.stream_idx)
    }

    fn close(&mut self) {
        if self.closed {
            return;
        }
        self.group.close_stream(self.stream_idx);
        self.current_batch.clear();
        self.closed = true;
    }
}

impl InstantVectorRemoteExecutionResponse for InstantVectorExecutionResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
        read_series_metadata(&self.group, self.stream_idx)
    }

    fn get_next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let tracker = &self.group.memory_tracker;
        if self.current_batch.is_empty() {
            let response = self.group.get_next_message_for_stream(self.stream_idx)?;
            let Some(ResponseMessage::InstantVectorSeriesData(data)) = response.message else {
                return Err(Error::Message(format!(
                    "expected InstantVectorSeriesData, got {}",
                    response_message_type_name(&response.message)
                )));
            };
            self.current_batch = data.series.into();
        }
        let series = self
            .current_batch
            .pop_front()
            .ok_or_else(|| Error::Message("received an empty InstantVectorSeriesData batch".into()))?;
        Ok(InstantVectorSeriesData {
            floats: decode_fpoints(&series.floats, tracker)?,
            histograms: decode_hpoints(&series.histograms, tracker)?,
        })
    }
}

struct RangeVectorExecutionResponse {
    group: Arc<GroupInner>,
    stream_idx: usize,
    current_series_index: i64,
    floats: FPointRingBuffer,
    histograms: HPointRingBuffer,
    closed: bool,
}

impl RemoteExecutionResponse for RangeVectorExecutionResponse {
    fn start(&mut self) -> Result<(), Error> {
        self.group.send_request()
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        self.group.finished_reading_stream(self.stream_idx)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.group.stats_for_stream(self.stream_idx)
    }

    fn close(&mut self) {
        if self.closed {
            return;
        }
        self.group.close_stream(self.stream_idx);
        let tracker = Arc::clone(&self.group.memory_tracker);
        self.floats.close(&tracker);
        self.histograms.close(&tracker);
        self.closed = true;
    }
}

impl RangeVectorRemoteExecutionResponse for RangeVectorExecutionResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
        read_series_metadata(&self.group, self.stream_idx)
    }

    fn advance_to_next_series(&mut self) -> Result<(), Error> {
        self.current_series_index += 1;
        Ok(())
    }

    fn get_next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        let tracker = Arc::clone(&self.group.memory_tracker);
        self.floats.release(&tracker);
        self.histograms.release(&tracker);

        let response = self.group.get_next_message_for_stream(self.stream_idx)?;
        let Some(ResponseMessage::RangeVectorStepData(data)) = response.message else {
            return Err(Error::Message(format!(
                "expected RangeVectorStepData, got {}",
                response_message_type_name(&response.message)
            )));
        };
        if data.series_index != self.current_series_index {
            return Err(Error::Message(format!(
                "expected data for series index {}, but got data for series index {}",
                self.current_series_index, data.series_index
            )));
        }
        let floats = decode_fpoints(&data.floats, &tracker)?;
        let histograms = decode_hpoints(&data.histograms, &tracker)?;
        self.floats.use_points(floats, &tracker)?;
        self.histograms.use_points(histograms, &tracker)?;
        Ok(RangeVectorStepData {
            floats: Some(self.floats.view_until_searching_backwards(data.range_end, None)),
            histograms: Some(
                self.histograms
                    .view_until_searching_backwards(data.range_end, None),
            ),
            mixed_in_extended_range: false,
            step_t: data.step_t,
            range_start: data.range_start,
            range_end: data.range_end,
            anchored: false,
            smoothed: false,
        })
    }
}

#[derive(Clone, Debug)]
pub struct BufferedMessage {
    pub payload: Option<QueryResultStreamRequest>,
    pub err: Option<FrontendError>,
}

/// Go `responseStreamBuffer`: a ring buffer of buffered messages whose payload sizes count
/// towards the query's memory consumption.
pub struct ResponseStreamBuffer {
    msgs: Vec<Option<BufferedMessage>>,
    start_index: usize,
    length: usize,
    memory_tracker: Arc<MemoryConsumptionTracker>,
}

impl ResponseStreamBuffer {
    pub fn new(memory_tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            msgs: Vec::new(),
            start_index: 0,
            length: 0,
            memory_tracker,
        }
    }

    /// Always succeeds when `msg.payload` is None.
    pub fn push(&mut self, msg: BufferedMessage) -> Result<(), FrontendError> {
        if let Some(payload) = &msg.payload {
            self.memory_tracker
                .increase_memory_consumption_by_source(
                    payload.encoded_len() as u64,
                    MemoryConsumptionSource::BufferedQuerierResponses,
                )
                .map_err(|err| FrontendError::message(err.to_string()))?;
        }
        if self.length == self.msgs.len() {
            let new_cap = (self.msgs.len() * 2).max(1);
            let mut new_msgs: Vec<Option<BufferedMessage>> = Vec::with_capacity(new_cap);
            new_msgs.extend(self.msgs.drain(self.start_index..));
            new_msgs.append(&mut self.msgs);
            new_msgs.resize_with(new_cap, || None);
            self.msgs = new_msgs;
            self.start_index = 0;
        }
        let new_index = (self.start_index + self.length) % self.msgs.len();
        self.msgs[new_index] = Some(msg);
        self.length += 1;
        Ok(())
    }

    pub fn pop(&mut self) -> BufferedMessage {
        if self.length == 0 {
            return BufferedMessage {
                payload: None,
                err: None,
            };
        }
        let msg = self.msgs[self.start_index].take().unwrap_or(BufferedMessage {
            payload: None,
            err: None,
        });
        self.length -= 1;
        if self.length == 0 {
            self.start_index = 0;
        } else {
            self.start_index = (self.start_index + 1) % self.msgs.len();
        }
        if let Some(payload) = &msg.payload {
            self.memory_tracker.decrease_memory_consumption_by_source(
                payload.encoded_len() as u64,
                MemoryConsumptionSource::BufferedQuerierResponses,
            );
        }
        msg
    }

    pub fn any(&self) -> bool {
        self.length > 0
    }

    pub fn len(&self) -> usize {
        self.length
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    pub fn start_index(&self) -> usize {
        self.start_index
    }

    pub fn capacity(&self) -> usize {
        self.msgs.len()
    }

    pub fn close(&mut self) {
        while self.any() {
            self.pop();
        }
        self.msgs = Vec::new();
    }
}

/// Go `eagerLoadingResponseStream`: reads and buffers every message of the inner stream as soon
/// as it arrives, so sharded legs can't deadlock waiting on each other.
pub struct EagerLoadingResponseStream {
    inner: Arc<dyn ResponseStream>,
    shared: Arc<EagerShared>,
}

struct EagerShared {
    state: Mutex<EagerState>,
    new_data_available: tokio::sync::Notify,
}

struct EagerState {
    buffer: Option<ResponseStreamBuffer>,
    buffered_err: Option<FrontendError>,
    next_pending: bool,
}

impl EagerLoadingResponseStream {
    pub fn new(
        ctx: RequestContext,
        inner: Arc<dyn ResponseStream>,
        memory_tracker: Arc<MemoryConsumptionTracker>,
        runtime: &Handle,
    ) -> Self {
        let shared = Arc::new(EagerShared {
            state: Mutex::new(EagerState {
                buffer: Some(ResponseStreamBuffer::new(memory_tracker)),
                buffered_err: None,
                next_pending: false,
            }),
            new_data_available: tokio::sync::Notify::new(),
        });
        let buffering = Arc::clone(&shared);
        let buffering_inner = Arc::clone(&inner);
        runtime.spawn(async move {
            loop {
                let result = buffering_inner.next(&ctx).await;
                let keep_going = {
                    let mut state = buffering.state.lock();
                    let Some(buffer) = state.buffer.as_mut() else {
                        // The stream was closed, don't buffer any more data.
                        break;
                    };
                    let ok = result.is_ok();
                    let msg = match result {
                        Ok(payload) => BufferedMessage {
                            payload: Some(payload),
                            err: None,
                        },
                        Err(err) => BufferedMessage {
                            payload: None,
                            err: Some(err),
                        },
                    };
                    match buffer.push(msg) {
                        Ok(()) => ok,
                        Err(err) => {
                            let _ = buffer.push(BufferedMessage {
                                payload: None,
                                err: Some(err),
                            });
                            false
                        }
                    }
                };
                buffering.new_data_available.notify_waiters();
                if !keep_going {
                    break;
                }
            }
        });
        Self { inner, shared }
    }

    pub fn buffer_len(&self) -> usize {
        self.shared
            .state
            .lock()
            .buffer
            .as_ref()
            .map(ResponseStreamBuffer::len)
            .unwrap_or(0)
    }

    fn pop(state: &mut EagerState) -> Option<Result<QueryResultStreamRequest, FrontendError>> {
        let buffer = state.buffer.as_mut()?;
        if !buffer.any() {
            return None;
        }
        let msg = buffer.pop();
        if let Some(err) = msg.err {
            state.buffered_err = Some(err.clone());
            return Some(Err(err));
        }
        Some(
            msg.payload
                .ok_or_else(|| FrontendError::message(ERR_UNEXPECTED_END_OF_STREAM)),
        )
    }
}

#[async_trait]
impl ResponseStream for EagerLoadingResponseStream {
    async fn next(&self, ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError> {
        let mut notified = std::pin::pin!(self.shared.new_data_available.notified());
        {
            let mut state = self.shared.state.lock();
            if let Some(err) = &state.buffered_err {
                return Err(err.clone());
            }
            if state.next_pending {
                return Err(FrontendError::message(ERR_MULTIPLE_EAGER_LOADING_NEXT_CALLS));
            }
            if state.buffer.is_none() {
                return Err(FrontendError::StreamClosed);
            }
            if let Some(result) = Self::pop(&mut state) {
                return result;
            }
            state.next_pending = true;
            notified.as_mut().enable();
        }
        loop {
            tokio::select! {
                _ = ctx.cancelled() => {
                    self.shared.state.lock().next_pending = false;
                    return Err(ctx.cause());
                }
                _ = &mut notified => {}
            }
            let mut state = self.shared.state.lock();
            if state.buffer.is_none() {
                state.next_pending = false;
                return Err(FrontendError::StreamClosed);
            }
            if let Some(result) = Self::pop(&mut state) {
                state.next_pending = false;
                return result;
            }
            notified.set(self.shared.new_data_available.notified());
            notified.as_mut().enable();
        }
    }

    fn close(&self) {
        // Closing the inner stream releases a pending read in the buffering task.
        self.inner.close();
        let mut state = self.shared.state.lock();
        if let Some(mut buffer) = state.buffer.take() {
            buffer.close();
        }
        drop(state);
        self.shared.new_data_available.notify_waiters();
    }

    fn close_completed(&self) {
        self.inner.close_completed();
        let mut state = self.shared.state.lock();
        if let Some(mut buffer) = state.buffer.take() {
            buffer.close();
        }
        drop(state);
        self.shared.new_data_available.notify_waiters();
    }
}

#[async_trait]
impl ResponseStream for crate::v2::frontend::ProtobufResponseStream {
    async fn next(&self, ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError> {
        self.next_async(ctx).await
    }

    fn close(&self) {
        crate::v2::frontend::ProtobufResponseStream::close(self);
    }

    fn close_completed(&self) {
        crate::v2::frontend::ProtobufResponseStream::close_completed(self);
    }
}
