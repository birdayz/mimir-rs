//! Regression tests for query-level in-flight memory tracker cleanup in the querier dispatcher.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::propagation::NoopExtractor;
use mimir_frontend::v2::frontendv2pb::{QueryResultStream, QueryResultStreamError};
use mimir_proto::client::streaming::{
    memory_consumption_tracker_from_context, MemoryConsumptionTracker,
};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::evaluate_query_response::Message as ResponseMessage;
use mimir_proto::querierpb::{
    Error as QueryError, EvaluateQueryRequest, EvaluateQueryResponse, EvaluationNode,
};
use mimir_proto::statspb::{SafeStats, Stats};
use mimir_proto::streamingpromqlpb::core::{
    DataLabelSelectorDetails, LabelMatcher, MatrixSelectorDetails, NumberLiteralDetails,
    VectorSelectorDetails,
};
use mimir_querier::dispatcher::Dispatcher;
use mimir_querier::worker::context::WorkerContext;
use mimir_storage::lazyquery::{Context as QueryableContext, Querier, Queryable, SelectHints};
use mimir_storage::series::{Annotations, ConcreteSeries, Series, SeriesSet};
use mimir_streamingpromql::optimize::plan::remoteexec::{
    register_remote_execution_materializers, GroupEvaluator, GroupEvaluatorFactory,
    RangeVectorRemoteExecutionResponse, RemoteExecutionConsumer, RemoteExecutionGroup,
    RemoteExecutionResponse, ScalarRemoteExecutionResponse,
};
use mimir_streamingpromql::planning::{
    core::{register_core_nodes, DataLabelSelector, MatrixSelector, NumberLiteral, VectorSelector},
    default_query_plan_encoding_options, Node, QueryParameters, QueryPlan, QUERY_PLAN_V12,
    QUERY_PLAN_VERSION_ZERO,
};
use mimir_streamingpromql::types::{
    pool::{
        get_fpoint_slice, get_series_metadata_slice, LabelsMemoryAccounting, F_POINT_SIZE,
        H_POINT_SIZE,
    },
    Annotations as MqAnnotations, Error, FPoint, FPointRingBuffer, HPoint, HPointRingBuffer,
    Labels, OperatorEvaluationStats, QueryTimeRange, RangeVectorStepData, ScalarData,
    SeriesMetadata, EOS,
};
use mimir_streamingpromql::{
    Engine, EngineOptions, InflightMemoryConsumptionTracker, QueryLimits, QueryPlanner,
};
use prometheus::Registry;
use prost::Message;

const CURRENT_BYTES: &str =
    "cortex_querier_inflight_query_current_estimated_memory_consumption_bytes";
const SAMPLED_COUNT: &str = "cortex_querier_inflight_query_sampled_count";
const MAX_AGE_SECONDS: &str = "cortex_querier_inflight_query_max_age_seconds";

struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

type ResponseObserver = Arc<dyn Fn(&QueryResultStreamRequest) + Send + Sync>;
type CompletionObserver = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
struct TestStream {
    requests: Arc<Mutex<Vec<QueryResultStreamRequest>>>,
    fail_writes: bool,
    on_response: Option<ResponseObserver>,
    on_evaluation_completed: Option<CompletionObserver>,
}

impl TestStream {
    fn new(fail_writes: bool) -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            fail_writes,
            on_response: None,
            on_evaluation_completed: None,
        }
    }

    fn with_response_observer(
        mut self,
        observer: impl Fn(&QueryResultStreamRequest) + Send + Sync + 'static,
    ) -> Self {
        self.on_response = Some(Arc::new(observer));
        self
    }

    fn with_completion_observer(mut self, observer: impl Fn() + Send + Sync + 'static) -> Self {
        self.on_evaluation_completed = Some(Arc::new(observer));
        self
    }

    fn requests(&self) -> Vec<QueryResultStreamRequest> {
        self.requests
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }
}

impl QueryResultStream for TestStream {
    fn write(
        &self,
        _ctx: &mimir_common::propagation::Context,
        request: &QueryResultStreamRequest,
    ) -> Result<(), QueryResultStreamError> {
        if self.fail_writes {
            return Err(QueryResultStreamError::Closed);
        }
        let decoded = QueryResultStreamRequest::decode(request.encode_to_vec().as_slice())
            .map_err(|err| QueryResultStreamError::transport(err.to_string()))?;
        if let Some(observer) = &self.on_response {
            observer(&decoded);
        }
        if let Some(observer) = &self.on_evaluation_completed {
            if matches!(
                &decoded.data,
                Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                    message: Some(ResponseMessage::EvaluationCompleted(_))
                }))
            ) {
                observer();
            }
        }
        self.requests
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(decoded);
        Ok(())
    }

    fn context(&self) -> mimir_common::propagation::Context {
        mimir_common::propagation::Context::background()
    }

    fn send_and_close(&self) -> Result<(), QueryResultStreamError> {
        Ok(())
    }
}

#[derive(Clone, Default)]
struct TrackerCapture(Arc<Mutex<Option<Arc<MemoryConsumptionTracker>>>>);

impl TrackerCapture {
    fn record_from_context(&self) {
        if let Ok(tracker) = memory_consumption_tracker_from_context() {
            self.set(tracker);
        }
    }

    fn set(&self, tracker: Arc<MemoryConsumptionTracker>) {
        *self.0.lock().unwrap_or_else(|err| err.into_inner()) = Some(tracker);
    }

    fn get(&self) -> Option<Arc<MemoryConsumptionTracker>> {
        self.0.lock().unwrap_or_else(|err| err.into_inner()).clone()
    }
}

struct MemoryQueryable {
    storage: mimir_streamingpromql::MemoryStorage,
    tracker_capture: Option<TrackerCapture>,
}

impl Queryable for MemoryQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        let series = self
            .storage
            .series
            .iter()
            .map(|series| {
                let mut samples = Vec::new();
                for sample in series.samples() {
                    if let mimir_streamingpromql::StorageSample::Float(point) = sample {
                        samples.push(mimir_storage::series::SamplePair {
                            timestamp: point.t,
                            value: point.f,
                        });
                    }
                }
                Arc::new(ConcreteSeries::new(
                    series.labels().clone(),
                    samples,
                    Vec::new(),
                )) as Arc<dyn Series>
            })
            .collect();
        Ok(Box::new(MemoryQuerier {
            series,
            tracker_capture: self.tracker_capture.clone(),
        }))
    }
}

struct MemoryQuerier {
    series: Vec<Arc<dyn Series>>,
    tracker_capture: Option<TrackerCapture>,
}

impl Querier for MemoryQuerier {
    fn select(
        &self,
        _ctx: &QueryableContext,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        if let Some(capture) = &self.tracker_capture {
            capture.record_from_context();
        }
        Box::new(VecSeriesSet {
            series: self.series.clone(),
            next: 0,
            current: None,
        })
    }

    fn label_values(
        &self,
        _ctx: &QueryableContext,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("not implemented".into())
    }

    fn label_names(
        &self,
        _ctx: &QueryableContext,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Err("not implemented".into())
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

struct VecSeriesSet {
    series: Vec<Arc<dyn Series>>,
    next: usize,
    current: Option<Arc<dyn Series>>,
}

impl SeriesSet for VecSeriesSet {
    fn next(&mut self) -> bool {
        let Some(next) = self.series.get(self.next).cloned() else {
            self.current = None;
            return false;
        };
        self.next += 1;
        self.current = Some(next);
        true
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

fn test_engine(
    tracker: Arc<InflightMemoryConsumptionTracker>,
    limits: QueryLimits,
) -> (Engine, QueryPlanner) {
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
    let engine = Engine::new(options, limits)
        .expect("engine")
        .with_memory_tracker_factory(tracker);
    (engine.clone(), engine.planner().clone())
}

fn find_root(root: &dyn Node) -> Box<dyn Node> {
    root.clone_box()
}

fn encode_any(body: &EvaluateQueryRequest) -> mimir_proto::prost_types::Any {
    mimir_proto::prost_types::Any {
        type_url: "type.googleapis.com/querierpb.EvaluateQueryRequest".into(),
        value: body.encode_to_vec(),
    }
}

fn request_for_nodes(
    nodes: &[&dyn Node],
    time_range: QueryTimeRange,
) -> mimir_proto::prost_types::Any {
    let plan = QueryPlan {
        root: nodes.first().map(|node| node.clone_box()),
        parameters: Some(QueryParameters {
            original_expression: "test expression".into(),
            time_range,
            lookback_delta: Duration::from_secs(300),
            ..QueryParameters::default()
        }),
        version: QUERY_PLAN_VERSION_ZERO,
    };
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), nodes)
        .expect("encoded plan");
    encode_any(&EvaluateQueryRequest {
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
        enable_per_node_annotations: false,
    })
}

fn query_request(
    planner: &QueryPlanner,
    expression: &str,
    time_range: QueryTimeRange,
    batch_size: u64,
) -> mimir_proto::prost_types::Any {
    let plan = planner
        .new_query_plan(expression, time_range, 300_000, false, Vec::new())
        .expect("plan");
    let root = find_root(plan.root.as_deref().expect("root"));
    let (encoded, indices) = plan
        .to_encoded_plan(
            default_query_plan_encoding_options(),
            &[root.as_ref() as &dyn Node],
        )
        .expect("encoded plan");
    encode_any(&EvaluateQueryRequest {
        plan: encoded.clone(),
        nodes: indices
            .into_iter()
            .map(|node_index| EvaluationNode {
                node_index,
                time_range: encoded.time_range.clone(),
            })
            .collect(),
        batch_size,
        series_metadata_batch_size: 0,
        enable_per_node_annotations: true,
    })
}

fn metric_value(registry: &Registry, name: &str) -> f64 {
    let families = registry.gather();
    let family = families
        .iter()
        .find(|family| family.get_name() == name)
        .unwrap_or_else(|| panic!("metric {name} not registered"));
    assert_eq!(family.get_metric().len(), 1, "metric {name}");
    family.get_metric()[0].get_gauge().get_value()
}

fn assert_no_inflight(registry: &Registry) {
    assert_eq!(metric_value(registry, CURRENT_BYTES), 0.0, "current bytes");
    assert_eq!(metric_value(registry, SAMPLED_COUNT), 0.0, "sampled count");
    assert_eq!(metric_value(registry, MAX_AGE_SECONDS), 0.0, "max age");
}

fn memory_tracker_factory() -> (Registry, Arc<InflightMemoryConsumptionTracker>) {
    let registry = Registry::new();
    let tracker = InflightMemoryConsumptionTracker::new(Some(&registry), None);
    (registry, tracker)
}

fn tenant_context() -> WorkerContext {
    WorkerContext::background().with_org_id("tenant-1")
}

fn new_dispatcher(
    tracker: Arc<InflightMemoryConsumptionTracker>,
    limits: QueryLimits,
    queryable: Arc<dyn Queryable>,
) -> (Dispatcher, QueryPlanner) {
    let (engine, _planner) = test_engine(tracker, limits);
    let planner = engine.planner().clone();
    (dispatcher_for_engine(engine, queryable), planner)
}

fn dispatcher_for_engine(engine: Engine, queryable: Arc<dyn Queryable>) -> Dispatcher {
    Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable),
        Arc::new(mimir_querier::dispatcher::RequestMetrics::new(None)),
        Arc::new(mimir_querier::dispatcher::ServerMetrics::new(
            None, "cortex",
        )),
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    )
}

fn run_query(
    dispatcher: &Dispatcher,
    request: &mimir_proto::prost_types::Any,
    stream: Arc<TestStream>,
) {
    dispatcher.handle_protobuf(&tenant_context(), Some(request), None, stream);
}

fn assert_query_succeeded(stream: &TestStream) {
    let requests = stream.requests();
    assert!(
        requests.iter().any(|request| matches!(
            &request.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(
                    mimir_proto::querierpb::evaluate_query_response::Message::EvaluationCompleted(
                        _
                    )
                )
            }))
        )),
        "{requests:#?}"
    );
}

#[test]
fn dispatcher_deregisters_and_releases_tracker_on_success() {
    let (registry, tracker) = memory_tracker_factory();
    let storage = mimir_streamingpromql::test_engine::load(
        r#"load 1m
  some_metric{idx="0"} 0+1x10
  some_metric{idx="1"} 1+2x10
"#,
    )
    .expect("storage");
    let capture = TrackerCapture::default();
    let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable {
        storage,
        tracker_capture: Some(capture.clone()),
    });
    let (dispatcher, planner) = new_dispatcher(tracker, QueryLimits::default(), queryable);
    let request = query_request(
        &planner,
        "sum(some_metric)",
        QueryTimeRange::new_instant(60_000),
        1,
    );

    for _ in 0..500 {
        let stream = Arc::new(TestStream::new(false));
        run_query(&dispatcher, &request, stream.clone());
        assert_query_succeeded(&stream);
        assert_no_inflight(&registry);
        let query_tracker = capture.get().expect("query tracker captured");
        assert_eq!(
            query_tracker.current_estimated_memory_consumption_bytes(),
            0,
            "per-query tracker must be fully released"
        );
    }
}

#[test]
fn dispatcher_releases_tracker_on_error_and_failed_write() {
    for (fail_writes, max_memory) in [(false, 1), (true, 0)] {
        let (registry, tracker) = memory_tracker_factory();
        let storage = mimir_streamingpromql::test_engine::load(
            r#"load 1m
  some_metric{idx="0"} 0+1x10
"#,
        )
        .expect("storage");
        let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable {
            storage,
            tracker_capture: None,
        });
        let limits = QueryLimits {
            max_estimated_memory_consumption_per_query: max_memory,
            ..QueryLimits::default()
        };
        let (dispatcher, planner) = new_dispatcher(tracker, limits, queryable);
        let request = query_request(
            &planner,
            "some_metric",
            QueryTimeRange::new_instant(60_000),
            1,
        );
        let stream = Arc::new(TestStream::new(fail_writes));
        run_query(&dispatcher, &request, stream);
        assert_no_inflight(&registry);
    }
}

#[test]
fn dispatcher_releases_tracker_when_worker_cancels_a_stalled_query() {
    struct BlockingQueryable {
        entered: std::sync::mpsc::Sender<()>,
    }

    impl Queryable for BlockingQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(BlockingQuerier {
                entered: self.entered.clone(),
            }))
        }
    }

    struct BlockingQuerier {
        entered: std::sync::mpsc::Sender<()>,
    }

    impl Querier for BlockingQuerier {
        fn select(
            &self,
            ctx: &QueryableContext,
            _sort_series: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let _ = self.entered.send(());
            let cancel = mimir_querier::query_context::query_cancellation(&ctx.propagation)
                .expect("dispatcher attaches cancellation");
            while !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(1));
            }
            Box::new(VecSeriesSet {
                series: Vec::new(),
                next: 0,
                current: None,
            })
        }

        fn label_values(
            &self,
            _ctx: &QueryableContext,
            _name: &str,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Err("not implemented".into())
        }

        fn label_names(
            &self,
            _ctx: &QueryableContext,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Err("not implemented".into())
        }

        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let (registry, tracker) = memory_tracker_factory();
    let (entered, entered_rx) = std::sync::mpsc::channel();
    let queryable: Arc<dyn Queryable> = Arc::new(BlockingQueryable { entered });
    let (dispatcher, planner) = {
        let (dispatcher, planner) =
            new_dispatcher(Arc::clone(&tracker), QueryLimits::default(), queryable);
        (
            dispatcher.with_query_timeout(Duration::from_secs(30)),
            planner,
        )
    };
    let request = query_request(&planner, "some_metric", QueryTimeRange::new_instant(0), 1);
    let stream = Arc::new(TestStream::new(false));
    let worker_ctx = tenant_context();
    let query_worker_ctx = worker_ctx.clone();
    let query = std::thread::spawn(move || {
        run_query(&dispatcher, &request, stream);
    });
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("query reaches storage");
    query_worker_ctx.cancel("test cancellation");
    query.join().expect("dispatcher thread");
    assert_no_inflight(&registry);
    let sentinel = tracker.new_memory_consumption_tracker(0, "sentinel", None);
    assert_eq!(sentinel.current_estimated_memory_consumption_bytes(), 0);
    assert!(tracker.is_tracking(&sentinel));
    tracker.deregister(&sentinel);
    assert!(!tracker.is_tracking(&sentinel));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RangeShape {
    SingleHalf,
    Wrapped,
}

#[derive(Clone)]
struct SharedSlot<T>(Arc<Mutex<Option<T>>>);

impl<T: Clone> SharedSlot<T> {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }

    fn set(&self, value: T) {
        *self.0.lock().unwrap_or_else(|err| err.into_inner()) = Some(value);
    }

    fn get(&self) -> Option<T> {
        self.0.lock().unwrap_or_else(|err| err.into_inner()).clone()
    }
}

fn test_metadata(
    tracker: &MemoryConsumptionTracker,
    metric_name: &str,
) -> Result<Vec<SeriesMetadata>, Error> {
    let mut metadata = get_series_metadata_slice(1, tracker)?;
    let labels = Labels::from_pairs([("__name__", metric_name)]);
    tracker.increase_memory_consumption_for_labels_compat(&labels)?;
    metadata.push(SeriesMetadata {
        labels,
        drop_name: false,
    });
    Ok(metadata)
}

fn append_range_points(
    floats: &mut FPointRingBuffer,
    histograms: &mut HPointRingBuffer,
    tracker: &MemoryConsumptionTracker,
    shape: RangeShape,
) -> Result<(), Error> {
    match shape {
        RangeShape::SingleHalf => {
            for t in 3..=5 {
                floats.append(FPoint::new(t, t as f64), tracker)?;
                histograms.append(HPoint::new(t, None), tracker)?;
            }
        }
        RangeShape::Wrapped => {
            for t in 1..=4 {
                floats.append(FPoint::new(t, t as f64), tracker)?;
                histograms.append(HPoint::new(t, None), tracker)?;
            }
            floats.discard_points_at_or_before(2);
            histograms.discard_points_at_or_before(2);
            // Fits in the remaining capacity, leaving first_index > 0 and wrapping the view.
            floats.append(FPoint::new(5, 5.0), tracker)?;
            histograms.append(HPoint::new(5, None), tracker)?;
        }
    }
    Ok(())
}

fn test_eval_stats() -> OperatorEvaluationStats {
    OperatorEvaluationStats::new(QueryTimeRange::new_instant(0), 0, SafeStats::new())
}

struct MockRangeResponse {
    tracker: Arc<MemoryConsumptionTracker>,
    shape: RangeShape,
    shape_capture: Arc<Mutex<Vec<(usize, usize)>>>,
    metadata: Option<Vec<SeriesMetadata>>,
    returned_step: bool,
    closed: Arc<AtomicBool>,
}

impl RemoteExecutionResponse for MockRangeResponse {
    fn start(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        Ok(Stats::default())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, MqAnnotations), Error> {
        Ok((test_eval_stats(), MqAnnotations::new()))
    }

    fn close(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(mut metadata) = self.metadata.take() {
            mimir_streamingpromql::types::pool::put_series_metadata_slice(
                &mut metadata,
                &self.tracker,
            );
        }
    }
}

impl RangeVectorRemoteExecutionResponse for MockRangeResponse {
    fn get_series_metadata(&mut self) -> Result<Vec<SeriesMetadata>, Error> {
        self.metadata.take().ok_or(Error::Eos)
    }

    fn advance_to_next_series(&mut self) -> Result<(), Error> {
        self.returned_step = false;
        Ok(())
    }

    fn get_next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        if self.returned_step {
            return Err(EOS);
        }
        self.returned_step = true;

        // The response ring buffers are accounted on the remote side. Use an independent tracker
        // so only the dispatcher's combine accounting is visible here.
        let buffer_tracker = Arc::new(MemoryConsumptionTracker::unlimited());
        let mut floats = FPointRingBuffer::new(Arc::clone(&buffer_tracker));
        let mut histograms = HPointRingBuffer::new(Arc::clone(&buffer_tracker));
        append_range_points(&mut floats, &mut histograms, &buffer_tracker, self.shape)?;
        let float_view = floats.view_all(None);
        let histogram_view = histograms.view_all(None);
        let (float_head, float_tail) = float_view.points();
        self.shape_capture
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push((float_head.len(), float_tail.len()));
        floats.close(&buffer_tracker);
        histograms.close(&buffer_tracker);
        Ok(RangeVectorStepData {
            floats: Some(float_view),
            histograms: Some(histogram_view),
            mixed_in_extended_range: false,
            step_t: 5,
            range_start: 0,
            range_end: 5,
            anchored: false,
            smoothed: false,
        })
    }
}

struct MockScalarResponse {
    tracker: Arc<MemoryConsumptionTracker>,
    value: f64,
    returned: bool,
    closed: Arc<AtomicBool>,
}

impl RemoteExecutionResponse for MockScalarResponse {
    fn start(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<Stats, Error> {
        Ok(Stats::default())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, MqAnnotations), Error> {
        Ok((test_eval_stats(), MqAnnotations::new()))
    }

    fn close(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

impl ScalarRemoteExecutionResponse for MockScalarResponse {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        if self.returned {
            return Err(EOS);
        }
        self.returned = true;
        let mut samples = get_fpoint_slice(1, &self.tracker)?;
        samples.push(FPoint::new(0, self.value));
        Ok(ScalarData { samples })
    }
}

struct MockGroupEvaluator {
    tracker: Arc<MemoryConsumptionTracker>,
    range_shape: RangeShape,
    scalar_value: f64,
    shape_capture: Arc<Mutex<Vec<(usize, usize)>>>,
    closed: Arc<AtomicBool>,
}

impl GroupEvaluator for MockGroupEvaluator {
    fn create_scalar_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<Box<dyn ScalarRemoteExecutionResponse>, Error> {
        Ok(Box::new(MockScalarResponse {
            tracker: Arc::clone(&self.tracker),
            value: self.scalar_value,
            returned: false,
            closed: Arc::clone(&self.closed),
        }))
    }

    fn create_instant_vector_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<
        Box<
            dyn mimir_streamingpromql::optimize::plan::remoteexec::InstantVectorRemoteExecutionResponse,
        >,
        Error,
    >{
        Err(Error::Message("not needed by these tests".into()))
    }

    fn create_range_vector_execution(
        &self,
        _node: Box<dyn Node>,
        _time_range: QueryTimeRange,
    ) -> Result<Box<dyn RangeVectorRemoteExecutionResponse>, Error> {
        Ok(Box::new(MockRangeResponse {
            tracker: Arc::clone(&self.tracker),
            shape: self.range_shape,
            shape_capture: Arc::clone(&self.shape_capture),
            metadata: Some(test_metadata(&self.tracker, "remote_metric")?),
            returned_step: false,
            closed: Arc::clone(&self.closed),
        }))
    }

    fn local_stats(&self) -> Option<SafeStats> {
        None
    }
}

fn remote_query_request(
    node: Box<dyn Node>,
    time_range: QueryTimeRange,
) -> mimir_proto::prost_types::Any {
    let mut group = RemoteExecutionGroup::new(true);
    group.nodes.push(node);
    let consumer = RemoteExecutionConsumer::new(0, group);
    let plan = QueryPlan {
        root: Some(Box::new(consumer)),
        parameters: Some(QueryParameters {
            original_expression: "remote test expression".into(),
            time_range,
            lookback_delta: Duration::from_secs(300),
            ..QueryParameters::default()
        }),
        version: QUERY_PLAN_V12,
    };
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &[])
        .expect("encoded plan");
    encode_any(&EvaluateQueryRequest {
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
    })
}

struct RemoteFixture {
    dispatcher: Dispatcher,
    registry: Registry,
    query_tracker: SharedSlot<Arc<MemoryConsumptionTracker>>,
    shape_capture: Arc<Mutex<Vec<(usize, usize)>>>,
    closed: Arc<AtomicBool>,
}

fn remote_fixture(range_shape: RangeShape, scalar_value: f64) -> RemoteFixture {
    let (registry, tracker) = memory_tracker_factory();
    let query_tracker = SharedSlot::new();
    let shape_capture = Arc::new(Mutex::new(Vec::new()));
    let closed = Arc::new(AtomicBool::new(false));

    let (engine, _planner) = test_engine(Arc::clone(&tracker), QueryLimits::default());
    let evaluator: GroupEvaluatorFactory = {
        let query_tracker = query_tracker.clone();
        let shape_capture = Arc::clone(&shape_capture);
        let closed = Arc::clone(&closed);
        Arc::new(
            move |_eager_load: bool,
                  _params: &QueryParameters,
                  tracker: Arc<MemoryConsumptionTracker>,
                  _ctx: Option<&mimir_streamingpromql::planning::QueryContext>| {
                query_tracker.set(Arc::clone(&tracker));
                Arc::new(MockGroupEvaluator {
                    tracker,
                    range_shape,
                    scalar_value,
                    shape_capture: Arc::clone(&shape_capture),
                    closed: Arc::clone(&closed),
                }) as Arc<dyn GroupEvaluator>
            },
        )
    };
    register_remote_execution_materializers(&engine, evaluator).expect("register remote nodes");
    let storage = mimir_streamingpromql::test_engine::load("load 1m\n  unused 1\n").unwrap();
    let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable {
        storage,
        tracker_capture: None,
    });
    RemoteFixture {
        dispatcher: dispatcher_for_engine(engine, queryable),
        registry,
        query_tracker,
        shape_capture,
        closed,
    }
}

fn range_step_responses(stream: &TestStream) -> Vec<(usize, usize)> {
    stream
        .requests()
        .iter()
        .filter_map(|request| match &request.data {
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::RangeVectorStepData(data)),
            })) => Some((data.floats.len(), data.histograms.len())),
            _ => None,
        })
        .collect()
}

fn scalar_responses(stream: &TestStream) -> Vec<f64> {
    stream
        .requests()
        .iter()
        .filter_map(|request| match &request.data {
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::ScalarValue(data)),
            })) => data.values.first().map(|sample| sample.value),
            _ => None,
        })
        .collect()
}

fn range_request() -> mimir_proto::prost_types::Any {
    remote_query_request(
        Box::new(MatrixSelector {
            node_id: 0,
            details: MatrixSelectorDetails {
                range: mimir_proto::well_known::GoDuration(300_000_000_000),
                ..MatrixSelectorDetails::default()
            },
        }),
        QueryTimeRange::new_instant(60_000),
    )
}

fn scalar_request() -> mimir_proto::prost_types::Any {
    remote_query_request(
        Box::new(NumberLiteral {
            node_id: 0,
            details: NumberLiteralDetails {
                value: 12.5,
                ..NumberLiteralDetails::default()
            },
        }),
        QueryTimeRange::new_instant(0),
    )
}

fn observed_tracker_bytes(
    tracker: SharedSlot<Arc<MemoryConsumptionTracker>>,
    matches: impl Fn(&QueryResultStreamRequest) -> bool + Send + Sync + 'static,
) -> (
    Arc<Mutex<Vec<u64>>>,
    impl Fn(&QueryResultStreamRequest) + Send + Sync + 'static,
) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let callback = {
        let observed = Arc::clone(&observed);
        move |request: &QueryResultStreamRequest| {
            if matches(request) {
                let tracker = tracker.get().expect("query tracker set by factory");
                observed
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .push(tracker.current_estimated_memory_consumption_bytes());
            }
        }
    };
    (observed, callback)
}

#[test]
fn dispatcher_remote_range_vector_single_half_borrows_without_tracking() {
    let fixture = remote_fixture(RangeShape::SingleHalf, 0.0);
    let (observed, observe) = observed_tracker_bytes(fixture.query_tracker.clone(), |request| {
        matches!(
            &request.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::RangeVectorStepData(_))
            }))
        )
    });
    let request = range_request();
    let stream = Arc::new(TestStream::new(false).with_response_observer(observe));

    run_query(&fixture.dispatcher, &request, Arc::clone(&stream));

    assert_query_succeeded(&stream);
    assert_eq!(range_step_responses(&stream), vec![(3, 3)]);
    assert_eq!(
        fixture
            .shape_capture
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_slice(),
        &[(3, 0)]
    );
    let observed = observed
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    assert!(!observed.is_empty());
    assert!(
        observed.iter().all(|bytes| *bytes == 0),
        "single-half views must not be charged: {observed:?}"
    );
    assert_eq!(
        fixture
            .query_tracker
            .get()
            .expect("query tracker")
            .current_estimated_memory_consumption_bytes(),
        0
    );
    assert_no_inflight(&fixture.registry);
}

#[test]
fn dispatcher_remote_range_vector_wrapped_halves_charge_and_release() {
    let fixture = remote_fixture(RangeShape::Wrapped, 0.0);
    let (observed, observe) = observed_tracker_bytes(fixture.query_tracker.clone(), |request| {
        matches!(
            &request.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::RangeVectorStepData(_))
            }))
        )
    });
    let request = range_request();
    let stream = Arc::new(TestStream::new(false).with_response_observer(observe));

    run_query(&fixture.dispatcher, &request, Arc::clone(&stream));

    assert_query_succeeded(&stream);
    assert_eq!(range_step_responses(&stream), vec![(3, 3)]);
    assert_eq!(
        fixture
            .shape_capture
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_slice(),
        &[(2, 1)]
    );
    let expected_combined_bytes = 4 * (F_POINT_SIZE + H_POINT_SIZE);
    let observed = observed
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    assert!(
        observed
            .iter()
            .any(|bytes| *bytes >= expected_combined_bytes),
        "wrapped views must be combined and charged: {observed:?}"
    );
    assert_eq!(
        fixture
            .query_tracker
            .get()
            .expect("query tracker")
            .current_estimated_memory_consumption_bytes(),
        0
    );
    assert_no_inflight(&fixture.registry);
}

#[test]
fn dispatcher_remote_scalar_charges_and_releases_samples() {
    let fixture = remote_fixture(RangeShape::SingleHalf, 12.5);
    let (observed, observe) = observed_tracker_bytes(fixture.query_tracker.clone(), |request| {
        matches!(
            &request.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::ScalarValue(_))
            }))
        )
    });
    let request = scalar_request();
    let stream = Arc::new(TestStream::new(false).with_response_observer(observe));

    run_query(&fixture.dispatcher, &request, Arc::clone(&stream));

    assert_query_succeeded(&stream);
    assert_eq!(scalar_responses(&stream), vec![12.5]);
    let observed = observed
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    let expected_scalar_bytes = F_POINT_SIZE;
    assert!(
        observed.iter().any(|bytes| *bytes >= expected_scalar_bytes),
        "scalar samples must be charged while writing: {observed:?}"
    );
    assert_eq!(
        fixture
            .query_tracker
            .get()
            .expect("query tracker")
            .current_estimated_memory_consumption_bytes(),
        0
    );
    assert_no_inflight(&fixture.registry);
}

#[test]
fn dispatcher_closes_operators_after_evaluation_completed() {
    let fixture = remote_fixture(RangeShape::SingleHalf, 12.5);
    let request = scalar_request();
    let stream = Arc::new(TestStream::new(false).with_completion_observer({
        let operators_closed = Arc::clone(&fixture.closed);
        move || {
            assert!(
                !operators_closed.load(Ordering::SeqCst),
                "operators must not be closed while evaluation_completed is running"
            );
        }
    }));

    run_query(&fixture.dispatcher, &request, Arc::clone(&stream));

    assert!(
        fixture.closed.load(Ordering::SeqCst),
        "operators must be closed after evaluation_completed returns"
    );
    let query_tracker = fixture.query_tracker.get().expect("query tracker");
    assert_eq!(
        query_tracker.current_estimated_memory_consumption_bytes(),
        0,
        "operators must be closed after evaluation_completed returns"
    );
    assert_no_inflight(&fixture.registry);
}

#[test]
fn dispatcher_info_nodes_fail_before_streaming_series_metadata() {
    let (registry, tracker) = memory_tracker_factory();
    let storage = mimir_streamingpromql::test_engine::load("load 1m\n  some_metric 1+1x3\n")
        .expect("storage");
    let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable {
        storage,
        tracker_capture: None,
    });
    let (dispatcher, _planner) = new_dispatcher(tracker, QueryLimits::default(), queryable);
    let vector = VectorSelector {
        node_id: 1,
        details: VectorSelectorDetails {
            matchers: vec![LabelMatcher {
                r#type: 0,
                name: "__name__".into(),
                value: "some_metric".into(),
            }],
            ..VectorSelectorDetails::default()
        },
    };
    let info = DataLabelSelector {
        node_id: 2,
        details: DataLabelSelectorDetails::default(),
    };
    let request = request_for_nodes(
        &[&vector as &dyn Node, &info as &dyn Node],
        QueryTimeRange::new_instant(60_000),
    );
    let stream = Arc::new(TestStream::new(false));

    run_query(&dispatcher, &request, Arc::clone(&stream));

    assert!(
        !stream.requests().iter().any(|request| matches!(
            &request.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::SeriesMetadata(_))
            }))
        )),
        "Info must fail up front, before any node streams metadata"
    );
    let errors: Vec<String> = stream
        .requests()
        .iter()
        .filter_map(|request| match &request.data {
            Some(Data::Error(QueryError { message, .. })) => Some(message.clone()),
            _ => None,
        })
        .collect();
    assert!(
        errors
            .iter()
            .any(|message| message.contains("data label selector cannot be evaluated")),
        "{errors:#?}"
    );
    assert_no_inflight(&registry);
}

#[test]
fn query_close_releases_remaining_tracked_memory_after_observer_errors() {
    let (registry, tracker) = memory_tracker_factory();
    let storage = mimir_streamingpromql::test_engine::load(
        r#"load 1m
  some_metric{idx="0"} 0+1x10
  some_metric{idx="1"} 1+2x10
"#,
    )
    .expect("storage");
    let limits = QueryLimits {
        max_fetched_series_per_query: 1,
        ..QueryLimits::default()
    };
    let engine = Engine::new(EngineOptions::default(), limits)
        .expect("engine")
        .with_memory_tracker_factory(Arc::clone(&tracker));
    let mut query = engine
        .new_instant_query(storage, "some_metric", 60_000)
        .expect("query");
    let result = query.exec();
    assert!(result.error.is_some(), "{result:?}");
    query.close();
    assert_no_inflight(&registry);
}

#[test]
fn sampled_tracker_is_registered_even_before_the_first_query() {
    let (registry, _tracker) = memory_tracker_factory();
    assert_no_inflight(&registry);
}
