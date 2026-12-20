//! W8-E0-D real-producer conformance: drive production worker/stream paths and
//! compare the emitted QueryErrorType with the querier-error-type Go oracle.
//!
//! Unlike the synthetic error-shape suite, this file obtains errors from the
//! real worker cancellation monitors, ProcessorManager, scheduler loop,
//! store-gateway reader, ingester reader, DistributorQueryable, and
//! Dispatcher::evaluate_query. The oracle is the only source of expected
//! classifications.
use mimir_common::errors::{
    go_find, go_is_context, CancellationError, ContextError, ErrorWithStatus, PlainError,
};
use mimir_common::propagation::{Context as PropagationContext, MapCarrier, NoopExtractor};
use mimir_config::CompartmentsConfig;
use mimir_conformance::oracle::{invoke_oracle, QuerierErrorTypeResponse};
use mimir_frontend::v2::frontendv2pb::{QueryResultStream, QueryResultStreamError};
use mimir_proto::client::streaming::{
    LimitError as StreamingLimitError, MemoryConsumptionTracker, QueryLimiter, QueryMetrics,
    QueryStreamClient, SeriesChunksStreamReader, StreamError as IngesterStreamError,
};
use mimir_proto::cortexpb::QueryErrorType;
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_proto::ingesterpb::{QueryStreamResponse, QueryStreamSeriesChunks};
use mimir_proto::querierpb::{EvaluateQueryRequest, EvaluationNode};
use mimir_proto::schedulerpb::{
    scheduler_to_querier, ProtobufRequest, QuerierToScheduler, SchedulerToQuerier,
};
use mimir_proto::storepb::SeriesResponse;
use mimir_querier::block_streaming::{
    BlocksStoreQueryableMetrics, StoreGatewayStreamClient, StoreGatewayStreamReader, StreamContext,
    StreamError as BlockStreamError,
};
use mimir_querier::blocks_store_queryable::{
    should_retry, ErrorSeriesSet, QueryError as BlocksQueryError,
};
use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics};
use mimir_querier::stats::SafeStats;
use mimir_querier::worker::config::Config as WorkerConfig;
use mimir_querier::worker::context::{nop_logger, WorkerContext, WorkerEndReason};
use mimir_querier::worker::processor::{
    BoxError, Connection, Processor, ProcessorManager, ProtobufRequestHandler, RequestHandler,
};
use mimir_querier::worker::scheduler_processor::{QuerierLoopClient, SchedulerProcessor};
use mimir_querier::worker::stream_writer::QueryResultWriter;
use mimir_querier::worker::util::new_execution_context;
use mimir_storage::lazyquery::{Context as LazyContext, Querier, Queryable, SelectHints};
use mimir_storage::series::{
    Annotations, ConcreteSeries, ConcreteSeriesSet, Series, SeriesSet, StorageError, ValueType,
};
use mimir_streamingpromql::planning::core::register_core_nodes;
use mimir_streamingpromql::planning::default_query_plan_encoding_options;
use mimir_streamingpromql::planning::Node as PlanNode;
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::QueryPlanner;
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::error::Error as StdError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, Mutex as AsyncMutex};
const SG_PREFIX: &str = "attempted to read series at index 0 from store-gateway chunks stream, but the stream has failed";
const INGESTER_PREFIX: &str =
    "attempted to read series at index 0 from ingester chunks stream, but the stream has failed";
const LIMIT_TEXT: &str = "the query hit the max number of chunks limit";
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Node {
    kind: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    code: i32,
    #[serde(default)]
    causes: Vec<String>,
    #[serde(default)]
    ctx_err: String,
    #[serde(default)]
    api_type: String,
    #[serde(default)]
    inner: Option<Box<Node>>,
}
#[derive(Debug, Clone, Serialize)]
struct OracleCase {
    name: String,
    fallback: String,
    err: Node,
}
#[derive(Debug, Serialize)]
struct OracleRequest {
    cases: Vec<OracleCase>,
}
use mimir_conformance::oracle::QuerierErrorTypeResult as OracleResult;
fn node(kind: &str) -> Node {
    Node {
        kind: kind.to_string(),
        msg: String::new(),
        code: 0,
        causes: Vec::new(),
        ctx_err: String::new(),
        api_type: String::new(),
        inner: None,
    }
}
fn msg(kind: &str, text: impl Into<String>) -> Node {
    Node {
        msg: text.into(),
        ..node(kind)
    }
}
fn inner(kind: &str, child: Node) -> Node {
    Node {
        inner: Some(Box::new(child)),
        ..node(kind)
    }
}
fn wrap(prefix: &str, child: Node) -> Node {
    Node {
        msg: prefix.to_string(),
        ..inner("wrap", child)
    }
}
fn translate(child: Node) -> Node {
    inner("translate", child)
}
fn grpc_status(code: i32, message: &str) -> Node {
    Node {
        code,
        ..msg("grpc_status", message)
    }
}
fn with_ctx(ctx_err: &str, child: Node) -> Node {
    Node {
        ctx_err: ctx_err.to_string(),
        ..inner("with_ctx", child)
    }
}
fn plain(message: impl Into<String>) -> Node {
    msg("plain", message)
}
fn cancellation(child: Node) -> Node {
    inner("cancellation", child)
}
fn httpgrpc(code: i32, message: &str) -> Node {
    Node {
        code,
        ..msg("httpgrpc", message)
    }
}
fn fetch_oracle(name: &str, fallback_name: &str, err: &Node) -> OracleResult {
    let response: QuerierErrorTypeResponse = invoke_oracle(
        "querier-error-type",
        &OracleRequest {
            cases: vec![OracleCase {
                name: name.to_string(),
                fallback: fallback_name.to_string(),
                err: err.clone(),
            }],
        },
    )
    .expect("invoke querier-error-type oracle");
    let result = response.results.into_iter().next().expect("one result");
    assert_eq!(result.name, name);
    result
}
fn query_error_status(typ: QueryErrorType) -> &'static str {
    match typ {
        QueryErrorType::None => "NONE",
        QueryErrorType::Timeout => "TIMEOUT",
        QueryErrorType::Canceled => "CANCELED",
        QueryErrorType::Execution => "EXECUTION",
        QueryErrorType::BadData => "BAD_DATA",
        QueryErrorType::Internal => "INTERNAL",
        QueryErrorType::Unavailable => "UNAVAILABLE",
        QueryErrorType::NotFound => "NOT_FOUND",
        QueryErrorType::NotAcceptable => "NOT_ACCEPTABLE",
        QueryErrorType::TooManyRequests => "TOO_MANY_REQUESTS",
        QueryErrorType::TooLargeEntry => "TOO_LARGE_ENTRY",
        QueryErrorType::CostLimit => "COST_LIMIT",
    }
}
fn assert_go_emitted(
    name: &str,
    fallback_name: &str,
    node: &Node,
    typ: QueryErrorType,
    message: &str,
) -> OracleResult {
    let go = fetch_oracle(name, fallback_name, node);
    assert_eq!(typ.go_string(), go.query_error_type, "{name}: type");
    assert_eq!(
        format!("ERROR_{}", query_error_status(typ)),
        go.status,
        "{name}: status"
    );
    assert_eq!(message, go.message, "{name}: message");
    go
}
fn assert_go_retry(name: &str, go: &OracleResult, err: &(dyn StdError + 'static)) {
    assert_eq!(
        should_retry(err),
        go.blocks_store_should_retry,
        "{name}: blocks_store_queryable::should_retry (Go blocksStoreShouldRetry={})",
        go.blocks_store_should_retry
    );
    assert_eq!(
        go.query_error_type == QueryErrorType::Internal.go_string(),
        go.retryable,
        "{name}: frontend apierror.IsRetryableAPIErrorType"
    );
}
fn assert_typed_cancellation(cause: &Arc<dyn StdError + Send + Sync>) {
    assert!(
        go_is_context(cause.as_ref(), ContextError::Canceled),
        "cause is not context.Canceled: {cause:?}"
    );
    assert!(
        go_find::<CancellationError>(cause.as_ref()).is_some(),
        "cause is not typed CancellationError: {cause:?}"
    );
}
fn test_engine() -> (Engine, QueryPlanner) {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = register_core_nodes();
    });
    let options = EngineOptions {
        pedantic: true,
        enable_common_subexpression_elimination: true,
        enable_subset_selector_elimination: true,
        enable_narrow_binary_selectors: true,
        enable_eliminate_deduplicate_and_merge: true,
        enable_propagate_matchers: true,
        enable_reduce_matchers: true,
        enable_multi_aggregation: true,
        enable_remove_statically_empty_expressions: true,
        enable_range_query_range_vector_cse: true,
        ..EngineOptions::default()
    };
    let limits = QueryLimits {
        enable_delayed_name_removal: true,
        ..QueryLimits::default()
    };
    let engine = Engine::new(options, limits).expect("engine");
    (engine.clone(), engine.planner().clone())
}
fn query_request(planner: &QueryPlanner, expression: &str) -> mimir_proto::prost_types::Any {
    let plan = planner
        .new_query_plan(
            expression,
            QueryTimeRange::new_instant(0),
            300_000,
            false,
            Vec::new(),
        )
        .expect("plan");
    let root = plan.root.as_deref().expect("root");
    let refs: Vec<&dyn PlanNode> = vec![root];
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &refs)
        .expect("encoded plan");
    let request = EvaluateQueryRequest {
        plan: encoded.clone(),
        nodes: indices
            .into_iter()
            .map(|node_index| EvaluationNode {
                node_index,
                time_range: encoded.time_range.clone(),
            })
            .collect(),
        batch_size: 1,
        series_metadata_batch_size: 0,
        enable_per_node_annotations: true,
    };
    mimir_proto::prost_types::Any {
        type_url: "type.googleapis.com/querierpb.EvaluateQueryRequest".to_string(),
        value: request.encode_to_vec(),
    }
}
#[derive(Clone, Default)]
struct TestStream {
    requests: Arc<Mutex<Vec<QueryResultStreamRequest>>>,
}
impl QueryResultStream for TestStream {
    fn write(
        &self,
        _ctx: &PropagationContext,
        request: &QueryResultStreamRequest,
    ) -> Result<(), QueryResultStreamError> {
        self.requests.lock().unwrap().push(request.clone());
        Ok(())
    }
    fn context(&self) -> PropagationContext {
        PropagationContext::background()
    }
    fn send_and_close(&self) -> Result<(), QueryResultStreamError> {
        Ok(())
    }
}
fn emitted_error(stream: &TestStream) -> (QueryErrorType, String) {
    let requests = stream.requests.lock().unwrap();
    let err = requests
        .iter()
        .rev()
        .find_map(|request| match &request.data {
            Some(Data::Error(err)) => Some(err),
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected an error message, got {requests:#?}"));
    (
        QueryErrorType::try_from(err.r#type).expect("valid query error type"),
        err.message.clone(),
    )
}
struct StaticSeriesQueryable {
    series: Vec<Arc<dyn Series>>,
}
impl Queryable for StaticSeriesQueryable {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        Ok(Box::new(StaticSeriesQuerier {
            series: self.series.clone(),
        }))
    }
}
struct StaticSeriesQuerier {
    series: Vec<Arc<dyn Series>>,
}
impl Querier for StaticSeriesQuerier {
    fn select(
        &self,
        _ctx: &LazyContext,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(ConcreteSeriesSet::from_sorted_series(self.series.clone()))
    }
    fn label_values(
        &self,
        _ctx: &LazyContext,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn label_names(
        &self,
        _ctx: &LazyContext,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }
    fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }
}
struct StaticErrorQueryable {
    err: StorageError,
}
impl Queryable for StaticErrorQueryable {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        Ok(Box::new(StaticErrorQuerier {
            err: self.err.clone(),
        }))
    }
}
struct StaticErrorQuerier {
    err: StorageError,
}
impl Querier for StaticErrorQuerier {
    fn select(
        &self,
        _ctx: &LazyContext,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(ErrorSeriesSet::new(self.err.clone()))
    }
    fn label_values(
        &self,
        _ctx: &LazyContext,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("unsupported".into())
    }
    fn label_names(
        &self,
        _ctx: &LazyContext,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("unsupported".into())
    }
    fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }
}
fn one_series_queryable() -> Arc<dyn Queryable> {
    let series = Arc::new(ConcreteSeries::new(
        Labels::from_pairs([("__name__", "my_series")]),
        vec![mimir_storage::series::SamplePair {
            timestamp: 0,
            value: 1.0,
        }],
        Vec::new(),
    )) as Arc<dyn Series>;
    Arc::new(StaticSeriesQueryable {
        series: vec![series],
    })
}
fn make_dispatcher(queryable: Arc<dyn Queryable>) -> (Dispatcher, mimir_proto::prost_types::Any) {
    let (engine, planner) = test_engine();
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable),
        Arc::new(RequestMetrics::new(None)),
        Arc::new(ServerMetrics::new(None, "cortex")),
        Arc::new(NoopExtractor),
        nop_logger(),
    );
    (dispatcher, query_request(&planner, "my_series"))
}
fn run_mqe_error(
    worker_ctx: &WorkerContext,
    queryable: Arc<dyn Queryable>,
) -> (QueryErrorType, String) {
    let (dispatcher, request) = make_dispatcher(queryable);
    let stream = TestStream::default();
    dispatcher.handle_protobuf(worker_ctx, Some(&request), None, Arc::new(stream.clone()));
    emitted_error(&stream)
}
fn run_storage_error_emitted(err: StorageError) -> (QueryErrorType, String) {
    run_mqe_error(
        &WorkerContext::background().with_org_id("tenant-1"),
        Arc::new(StaticErrorQueryable { err }),
    )
}
fn worker_ctx_with_cause(cause: Arc<dyn StdError + Send + Sync>) -> WorkerContext {
    let ctx = WorkerContext::background().with_org_id("tenant-1");
    ctx.cancel_with_error(cause, WorkerEndReason::Canceled);
    ctx
}
fn store_gateway_reader_error(
    ctx: StreamContext,
    client: Box<dyn StoreGatewayStreamClient>,
) -> BlockStreamError {
    let metrics = Arc::new(BlocksStoreQueryableMetrics::new(
        CompartmentsConfig::default(),
        None,
    ));
    let reader = StoreGatewayStreamReader::new(
        ctx,
        client,
        1,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(SafeStats::default()),
        metrics,
        None,
    );
    reader.start_buffering();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader_for_thread = Arc::clone(&reader);
    std::thread::spawn(move || {
        let _ = tx.send(reader_for_thread.get_chunks(0));
    });
    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(Err(err)) => {
            reader.abort();
            err
        }
        Ok(Ok(_)) => {
            reader.abort();
            panic!("store-gateway reader unexpectedly succeeded");
        }
        Err(_) => {
            reader.abort();
            panic!("store-gateway reader did not produce an error");
        }
    }
}
struct NoopStoreClient;
impl StoreGatewayStreamClient for NoopStoreClient {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, BlockStreamError> {
        Ok(None)
    }
}
fn assert_worker_cause_paths(name: &str, cause: Arc<dyn StdError + Send + Sync>) {
    assert_typed_cancellation(&cause);
    let display = cause.to_string();
    let inner = display
        .strip_prefix("context canceled: ")
        .unwrap_or(&display)
        .to_string();
    let worker = worker_ctx_with_cause(Arc::clone(&cause));
    let (mqe_type, mqe_message) = run_mqe_error(&worker, one_series_queryable());
    assert_go_emitted(
        &format!("{name}_mqe"),
        "execution",
        &cancellation(plain(inner.clone())),
        mqe_type,
        &mqe_message,
    );
    let sg_ctx = StreamContext::background();
    sg_ctx.cancel_with_error(
        Arc::clone(&cause),
        mimir_querier::block_streaming::EndReason::Canceled,
    );
    let sg_err = store_gateway_reader_error(sg_ctx, Box::new(NoopStoreClient));
    assert!(
        go_is_context(&sg_err, ContextError::Canceled),
        "store-gateway reader lost the typed cancellation cause"
    );
    let (sg_type, sg_message) = run_storage_error_emitted(StorageError::new(sg_err));
    let sg_message = sg_message
        .strip_prefix("attempted to read series at index 0 from store-gateway chunks stream, but the stream previously failed and returned an error: ")
        .unwrap_or(&sg_message);
    let sg_message = sg_message
        .strip_prefix("attempted to read series at index 0 from store-gateway chunks stream, but the stream has failed: ")
        .unwrap_or(sg_message);
    let sg_node = translate(wrap(
        "aborted stream because query was cancelled",
        cancellation(plain(inner)),
    ));
    assert_go_emitted(
        &format!("{name}_store_gateway"),
        "execution",
        &sg_node,
        sg_type,
        sg_message,
    );
}
#[tokio::test]
async fn worker_util_cancel_is_typed_and_observed_by_mqe_and_store_gateway() {
    let worker = WorkerContext::background();
    let execution = new_execution_context(&worker, &nop_logger());
    worker.cancel_with("worker stopped");
    tokio::time::timeout(Duration::from_secs(5), execution.context.canceled())
        .await
        .expect("execution context must be canceled");
    let cause = execution
        .context
        .cause_error()
        .expect("execution cancellation cause");
    assert_worker_cause_paths("worker_util", cause);
}
struct CaptureProcessor {
    entered: Arc<AtomicBool>,
    cause: Arc<Mutex<Option<Arc<dyn StdError + Send + Sync>>>>,
}
#[async_trait::async_trait]
impl Processor for CaptureProcessor {
    async fn process_queries_on_single_stream(
        &self,
        ctx: &WorkerContext,
        _conn: &Connection,
        _address: &str,
    ) {
        self.entered.store(true, Ordering::SeqCst);
        ctx.canceled().await;
        *self.cause.lock().unwrap() = ctx.cause_error();
    }
    async fn notify_shutdown(&self, _ctx: &WorkerContext, _conn: &Connection, _address: &str) {}
}
async fn wait_until(mut condition: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("condition was not met");
}
#[tokio::test]
async fn processor_cancel_is_typed_and_observed_by_mqe_and_store_gateway() {
    let entered = Arc::new(AtomicBool::new(false));
    let cause = Arc::new(Mutex::new(None));
    let processor = Arc::new(CaptureProcessor {
        entered: Arc::clone(&entered),
        cause: Arc::clone(&cause),
    });
    let manager = ProcessorManager::new(
        WorkerContext::background(),
        processor,
        Connection { channel: None },
        "frontend:9095".to_string(),
    );
    manager.concurrency(1, "start");
    manager.concurrency(0, "instance removed");
    wait_until(|| cause.lock().unwrap().is_some()).await;
    let cause = cause.lock().unwrap().clone().expect("processor cause");
    assert_worker_cause_paths("processor", cause);
}
struct NopHttp;
#[async_trait::async_trait]
impl RequestHandler for NopHttp {
    async fn handle(
        &self,
        _ctx: &WorkerContext,
        _request: &HttpRequest,
    ) -> Result<HttpResponse, BoxError> {
        Ok(HttpResponse::default())
    }
}
struct CaptureProtoHandler {
    entered: Arc<AtomicBool>,
    cause: Arc<Mutex<Option<Arc<dyn StdError + Send + Sync>>>>,
}
#[async_trait::async_trait]
impl ProtobufRequestHandler for CaptureProtoHandler {
    async fn handle_protobuf(
        &self,
        ctx: &WorkerContext,
        _payload: Option<&mimir_proto::prost_types::Any>,
        _metadata: MapCarrier,
        _stream: Arc<dyn QueryResultWriter>,
    ) {
        self.entered.store(true, Ordering::SeqCst);
        ctx.canceled().await;
        *self.cause.lock().unwrap() = ctx.cause_error();
        std::future::pending::<()>().await;
    }
}
struct FakeLoopClient {
    request: SchedulerToQuerier,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl QuerierLoopClient for FakeLoopClient {
    async fn send(&self, _message: QuerierToScheduler) -> Result<(), BoxError> {
        Ok(())
    }
    async fn recv(&self) -> Result<SchedulerToQuerier, BoxError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(self.request.clone())
        } else {
            Err(Box::new(PlainError::new("scheduler stream lost")))
        }
    }
    fn context(&self) -> WorkerContext {
        WorkerContext::background()
    }
}
#[tokio::test]
async fn scheduler_processor_cancel_is_typed_and_observed_by_mqe_and_store_gateway() {
    let entered = Arc::new(AtomicBool::new(false));
    let cause = Arc::new(Mutex::new(None));
    let handler = Arc::new(CaptureProtoHandler {
        entered: Arc::clone(&entered),
        cause: Arc::clone(&cause),
    });
    let processor = SchedulerProcessor::new(
        &WorkerConfig::default(),
        Arc::new(NopHttp),
        handler,
        nop_logger(),
        None,
    );
    let request = SchedulerToQuerier {
        query_id: 1,
        frontend_address: "frontend:9095".to_string(),
        user_id: "tenant-1".to_string(),
        payload: Some(scheduler_to_querier::Payload::ProtobufRequest(
            ProtobufRequest {
                payload: None,
                metadata: Vec::new(),
            },
        )),
        ..Default::default()
    };
    let client = Arc::new(FakeLoopClient {
        request,
        calls: AtomicUsize::new(0),
    });
    let exec_ctx = WorkerContext::background();
    let inflight = Arc::new(AtomicBool::new(false));
    let loop_task = {
        let processor = Arc::clone(&processor);
        let exec_ctx = exec_ctx.clone();
        let inflight = Arc::clone(&inflight);
        tokio::spawn(async move {
            processor
                .querier_loop(&exec_ctx, client, "scheduler:9095", &inflight)
                .await
        })
    };
    wait_until(|| entered.load(Ordering::SeqCst)).await;
    exec_ctx.cancel_with("worker shutdown");
    wait_until(|| cause.lock().unwrap().is_some()).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), loop_task).await;
    let cause = cause.lock().unwrap().clone().expect("scheduler cause");
    assert_worker_cause_paths("scheduler_processor", cause);
}
struct RemoteStoreClient;
impl StoreGatewayStreamClient for RemoteStoreClient {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, BlockStreamError> {
        let status = tonic::Status::cancelled("context canceled");
        let query_error = BlocksQueryError::from_status(status);
        Err(BlockStreamError::from_error(Arc::new(query_error)))
    }
}
#[test]
fn store_gateway_remote_canceled_is_internal_and_retried() {
    let err = store_gateway_reader_error(StreamContext::background(), Box::new(RemoteStoreClient));
    let go = fetch_oracle(
        "store_gateway_remote_canceled",
        "execution",
        &translate(wrap(SG_PREFIX, grpc_status(1, "context canceled"))),
    );
    assert_go_retry("store_gateway_remote_canceled", &go, &err);
    let (typ, message) = run_storage_error_emitted(StorageError::new(err));
    assert_eq!(typ.go_string(), go.query_error_type);
    assert_eq!(format!("ERROR_{}", query_error_status(typ)), go.status);
    assert_eq!(message, go.message);
}
struct PendingIngesterClient;
#[async_trait::async_trait]
impl QueryStreamClient for PendingIngesterClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, IngesterStreamError> {
        std::future::pending().await
    }
    fn close_send(&mut self) {}
}
struct RemoteIngesterClient;
#[async_trait::async_trait]
impl QueryStreamClient for RemoteIngesterClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, IngesterStreamError> {
        Err(IngesterStreamError::Status(Box::new(
            tonic::Status::cancelled("context canceled"),
        )))
    }
    fn close_send(&mut self) {}
}
fn new_ingester_reader(
    parent_rx: watch::Receiver<bool>,
    client: Box<dyn QueryStreamClient>,
    parent_cause: Arc<dyn Fn() -> Arc<dyn StdError + Send + Sync> + Send + Sync>,
) -> SeriesChunksStreamReader {
    SeriesChunksStreamReader::new_with_parent_cause(
        parent_rx,
        client,
        "ingester",
        1,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(|| {}),
        parent_cause,
    )
}
async fn distributor_stream_error(
    reader: Arc<AsyncMutex<SeriesChunksStreamReader>>,
) -> StorageError {
    use mimir_cmd::mimir_distributor::query::{
        CombinedQueryStreamResponse, StreamingSeries, StreamingSeriesSource,
    };
    use mimir_proto::compat::PromLabels;
    use mimir_querier::distributor_queryable::{
        Distributor, DistributorConfigProvider, DistributorQueryable,
    };
    struct FakeDistributor {
        response: Mutex<Option<CombinedQueryStreamResponse>>,
    }
    impl Distributor for FakeDistributor {
        fn query_stream(
            &self,
            _ctx: &LazyContext,
            _query_metrics: &QueryMetrics,
            _from: i64,
            _to: i64,
            _matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        ) -> Result<CombinedQueryStreamResponse, mimir_cmd::mimir_distributor::query::QueryError>
        {
            Ok(self
                .response
                .lock()
                .unwrap()
                .take()
                .expect("query_stream called twice"))
        }
        fn metrics_for_label_matchers(
            &self,
            _ctx: &LazyContext,
            _from: i64,
            _through: i64,
            _hints: Option<&SelectHints>,
            _matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        ) -> Result<Vec<PromLabels>, mimir_cmd::mimir_distributor::query::QueryError> {
            Ok(Vec::new())
        }
        fn label_values(
            &self,
            _ctx: &LazyContext,
            _from: i64,
            _to: i64,
            _label_name: &str,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        ) -> Result<Vec<String>, mimir_cmd::mimir_distributor::query::QueryError> {
            Ok(Vec::new())
        }
        fn label_names(
            &self,
            _ctx: &LazyContext,
            _from: i64,
            _to: i64,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_proto::client::compat::PromLabelMatcher],
        ) -> Result<Vec<String>, mimir_cmd::mimir_distributor::query::QueryError> {
            Ok(Vec::new())
        }
    }
    let response = CombinedQueryStreamResponse {
        streaming_series: vec![StreamingSeries {
            labels: PromLabels::from_strings(&["__name__", "my_series"]),
            sources: vec![StreamingSeriesSource {
                stream_reader: reader,
                series_index: 0,
            }],
        }],
        stream_readers: Vec::new(),
    };
    let distributor = FakeDistributor {
        response: Mutex::new(Some(response)),
    };
    let config: Arc<dyn DistributorConfigProvider> = Arc::new(|_user: &str| Duration::ZERO);
    let queryable = DistributorQueryable::new(
        distributor,
        config,
        Arc::new(QueryMetrics::new(None)),
        Arc::new(SafeStats::default()),
    );
    let querier = queryable.querier(0, 10).expect("distributor querier");
    let ctx = LazyContext {
        tenant_id: Some("tenant-1".to_string()),
        propagation: PropagationContext::background(),
    };
    let mut set = querier.select(&ctx, false, None, &[]);
    assert!(set.next(), "expected one streaming series");
    let series = set.at().expect("series");
    let mut iterator = series.iterator();
    while iterator.next() != ValueType::None {}
    iterator.err().expect("streaming series error")
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingester_parent_cancel_is_canceled_and_not_retried() {
    let (parent_tx, parent_rx) = watch::channel(false);
    let cause = Arc::new(CancellationError::msg("query cancelled"));
    let parent_cause: Arc<dyn Fn() -> Arc<dyn StdError + Send + Sync> + Send + Sync> = {
        let cause = Arc::clone(&cause);
        Arc::new(move || Arc::clone(&cause) as Arc<dyn StdError + Send + Sync>)
    };
    let mut reader = new_ingester_reader(parent_rx, Box::new(PendingIngesterClient), parent_cause);
    reader.start_buffering();
    let _ = parent_tx.send(true);
    let reader = Arc::new(AsyncMutex::new(reader));
    let storage_err = distributor_stream_error(Arc::clone(&reader)).await;
    let node = translate(wrap(
        INGESTER_PREFIX,
        wrap(
            "aborted stream because query was cancelled",
            cancellation(plain("query cancelled")),
        ),
    ));
    let go = fetch_oracle("ingester_parent_cancel", "execution", &node);
    assert_go_retry("ingester_parent_cancel", &go, storage_err.inner());
    let (typ, message) = run_storage_error_emitted(storage_err);
    assert_eq!(typ.go_string(), go.query_error_type);
    assert_eq!(format!("ERROR_{}", query_error_status(typ)), go.status);
    assert_eq!(message, go.message);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingester_remote_canceled_is_internal_and_retried() {
    let (_parent_tx, parent_rx) = watch::channel(false);
    let mut reader = new_ingester_reader(
        parent_rx,
        Box::new(RemoteIngesterClient),
        Arc::new(|| Arc::new(mimir_proto::grpcutil::ContextCanceledError)),
    );
    reader.start_buffering();
    let reader = Arc::new(AsyncMutex::new(reader));
    let storage_err = distributor_stream_error(Arc::clone(&reader)).await;
    let node = translate(wrap(INGESTER_PREFIX, grpc_status(1, "context canceled")));
    let go = fetch_oracle("ingester_remote_canceled", "execution", &node);
    assert_go_retry("ingester_remote_canceled", &go, storage_err.inner());
    let (typ, message) = run_storage_error_emitted(storage_err);
    assert_eq!(typ.go_string(), go.query_error_type);
    assert_eq!(format!("ERROR_{}", query_error_status(typ)), go.status);
    assert_eq!(message, go.message);
}
struct SlowSelectQueryable {
    entered: Arc<AtomicBool>,
}
impl Queryable for SlowSelectQueryable {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, StorageError> {
        Ok(Box::new(SlowSelectQuerier {
            entered: Arc::clone(&self.entered),
        }))
    }
}
struct SlowSeries {
    inner: Arc<dyn Series>,
}
impl Series for SlowSeries {
    fn labels(&self) -> Labels {
        self.inner.labels()
    }
    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        std::thread::sleep(Duration::from_millis(200));
        self.inner.iterator()
    }
}
fn slow_selector_queryable() -> Arc<dyn Queryable> {
    let mut series: Vec<Arc<dyn Series>> = (0..129)
        .map(|idx| {
            Arc::new(ConcreteSeries::new(
                Labels::from_pairs([("__name__", "my_series"), ("idx", &format!("{idx:03}"))]),
                vec![mimir_storage::series::SamplePair {
                    timestamp: 0,
                    value: 1.0,
                }],
                Vec::new(),
            )) as Arc<dyn Series>
        })
        .collect();
    series.sort_by_key(|series| series.labels());
    series[0] = Arc::new(SlowSeries {
        inner: Arc::clone(&series[0]),
    });
    Arc::new(StaticSeriesQueryable { series })
}
struct SlowSelectQuerier {
    entered: Arc<AtomicBool>,
}
impl SlowSelectQuerier {
    fn error_series_set(err: StorageError) -> Box<dyn SeriesSet> {
        Box::new(ErrorSeriesSet::new(err))
    }
}
impl Querier for SlowSelectQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.entered.store(true, Ordering::SeqCst);
        let cancellation = mimir_querier::query_context::query_cancellation(&ctx.propagation)
            .expect("dispatcher query cancellation");
        assert!(
            cancellation.wait_timeout(Duration::from_secs(5)),
            "local query timeout did not cancel the storage context"
        );
        let cause = cancellation.cause_error().unwrap_or_else(|| {
            Arc::new(ContextError::DeadlineExceeded) as Arc<dyn StdError + Send + Sync>
        });
        let err = ErrorWithStatus::new(
            "context deadline exceeded",
            tonic::Code::DeadlineExceeded,
            None,
        )
        .with_underlying_arc(cause)
        .with_ctx_err(ContextError::DeadlineExceeded);
        Self::error_series_set(StorageError::new(err))
    }
    fn label_values(
        &self,
        _ctx: &LazyContext,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("unsupported".into())
    }
    fn label_names(
        &self,
        _ctx: &LazyContext,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("unsupported".into())
    }
    fn close(&self) -> Result<(), StorageError> {
        Ok(())
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_timeout_seen_by_mqe_selector_is_timeout() {
    let (mut dispatcher, request) = make_dispatcher(slow_selector_queryable());
    dispatcher = dispatcher.with_query_timeout(Duration::from_millis(10));
    let worker = WorkerContext::background().with_org_id("tenant-1");
    let stream = TestStream::default();
    let handler_stream = stream.clone();
    tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker, Some(&request), None, Arc::new(handler_stream));
    })
    .await
    .expect("dispatcher");
    let (typ, message) = emitted_error(&stream);
    assert_go_emitted(
        "local_timeout_mqe",
        "execution",
        &msg("deadline_cause", "query timed out"),
        typ,
        &message,
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_timeout_seen_by_storage_is_internal() {
    let entered = Arc::new(AtomicBool::new(false));
    let (mut dispatcher, request) = make_dispatcher(Arc::new(SlowSelectQueryable {
        entered: Arc::clone(&entered),
    }));
    dispatcher = dispatcher.with_query_timeout(Duration::from_millis(10));
    let worker = WorkerContext::background().with_org_id("tenant-1");
    let stream = TestStream::default();
    let handler_stream = stream.clone();
    tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker, Some(&request), None, Arc::new(handler_stream));
    })
    .await
    .expect("dispatcher");
    assert!(entered.load(Ordering::SeqCst));
    let (typ, message) = emitted_error(&stream);
    assert_go_emitted(
        "local_timeout_storage",
        "execution",
        &translate(with_ctx(
            "deadline",
            grpc_status(4, "context deadline exceeded"),
        )),
        typ,
        &message,
    );
}
struct LimitAfterFinalSeriesClient {
    step: usize,
}
#[async_trait::async_trait]
impl QueryStreamClient for LimitAfterFinalSeriesClient {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, IngesterStreamError> {
        let current = self.step;
        self.step += 1;
        if current == 0 {
            Ok(Some(QueryStreamResponse {
                streaming_series_chunks: vec![QueryStreamSeriesChunks {
                    series_index: 0,
                    chunks: Vec::new(),
                }],
                ..Default::default()
            }))
        } else {
            Err(IngesterStreamError::Limit(StreamingLimitError(
                LIMIT_TEXT.to_string(),
            )))
        }
    }
    fn close_send(&mut self) {}
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_series_limit_error_preserves_limit_classification() {
    let (_parent_tx, parent_rx) = watch::channel(false);
    let mut reader = new_ingester_reader(
        parent_rx,
        Box::new(LimitAfterFinalSeriesClient { step: 0 }),
        Arc::new(|| Arc::new(mimir_proto::grpcutil::ContextCanceledError)),
    );
    reader.start_buffering();
    let err = tokio::time::timeout(Duration::from_secs(5), reader.get_chunks(0))
        .await
        .expect("reader must finish")
        .expect_err("final-series error");
    assert!(err.is_limit(), "expected limit error, got {err:?}");
    let expected_message = format!("{INGESTER_PREFIX}: {LIMIT_TEXT}");
    assert_eq!(err.to_string(), expected_message);
    let (typ, message) = run_storage_error_emitted(StorageError::new(err));
    assert_go_emitted(
        "final_series_limit",
        "execution",
        &translate(msg("limit", expected_message)),
        typ,
        &message,
    );
}
#[test]
fn should_retry_matches_go_for_store_retry_and_frontend_retryability() {
    // gRPC Unavailable and ResourceExhausted: shouldRetry=true but frontend
    // apierror.IsRetryableAPIErrorType=false (only INTERNAL is retried).
    let unavailable = BlocksQueryError::from_status(tonic::Status::unavailable("boom"));
    let go = fetch_oracle("retry_unavailable", "execution", &grpc_status(14, "boom"));
    assert!(go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_unavailable", &go, &unavailable);
    let exhausted = BlocksQueryError::from_status(tonic::Status::resource_exhausted("boom"));
    let go = fetch_oracle(
        "retry_resource_exhausted",
        "execution",
        &grpc_status(8, "boom"),
    );
    assert!(go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_resource_exhausted", &go, &exhausted);
    let internal = BlocksQueryError::from_status(tonic::Status::internal("boom"));
    let go = fetch_oracle("retry_internal", "execution", &grpc_status(13, "boom"));
    assert!(go.blocks_store_should_retry);
    assert!(go.retryable);
    assert_go_retry("retry_internal", &go, &internal);
    let canceled = BlocksQueryError::canceled("context canceled");
    let go = fetch_oracle("retry_canceled", "execution", &node("context_canceled"));
    assert!(!go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_canceled", &go, &canceled);
    let timeout = BlocksQueryError::deadline_exceeded("context deadline exceeded");
    let go = fetch_oracle("retry_timeout", "execution", &node("deadline_exceeded"));
    assert!(!go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_timeout", &go, &timeout);
    let status = mimir_proto::grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            headers: Vec::new(),
            body: b"err-mimir-max-chunks-per-query".to_vec().into(),
        },
        "err-mimir-max-chunks-per-query",
    );
    let execution = BlocksQueryError::from_status(status);
    let go = fetch_oracle(
        "retry_execution",
        "execution",
        &httpgrpc(422, "err-mimir-max-chunks-per-query"),
    );
    assert!(!go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_execution", &go, &execution);
    let plain_err = BlocksQueryError::new("boom");
    let go = fetch_oracle("retry_plain", "execution", &plain("boom"));
    assert!(go.blocks_store_should_retry);
    assert!(!go.retryable);
    assert_go_retry("retry_plain", &go, &plain_err);
}
