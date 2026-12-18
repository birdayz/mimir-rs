//! Regression tests for query-level in-flight memory tracker cleanup in the querier dispatcher.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::propagation::NoopExtractor;
use mimir_frontend::v2::frontendv2pb::{QueryResultStream, QueryResultStreamError};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::{EvaluateQueryRequest, EvaluateQueryResponse, EvaluationNode};
use mimir_querier::dispatcher::Dispatcher;
use mimir_querier::worker::context::WorkerContext;
use mimir_storage::lazyquery::{Context as QueryableContext, Querier, Queryable, SelectHints};
use mimir_storage::series::{Annotations, ConcreteSeries, Series, SeriesSet};
use mimir_streamingpromql::planning::{
    core::register_core_nodes, default_query_plan_encoding_options, Node,
};
use mimir_streamingpromql::types::QueryTimeRange;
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

#[derive(Clone)]
struct TestStream {
    requests: Arc<Mutex<Vec<QueryResultStreamRequest>>>,
    fail_writes: bool,
}

impl TestStream {
    fn new(fail_writes: bool) -> Self {
        Self {
            requests: Arc::new(Mutex::new(Vec::new())),
            fail_writes,
        }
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

struct MemoryQueryable {
    storage: mimir_streamingpromql::MemoryStorage,
}

impl Queryable for MemoryQueryable {
    fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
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
        Ok(Box::new(MemoryQuerier { series }))
    }
}

struct MemoryQuerier {
    series: Vec<Arc<dyn Series>>,
}

impl Querier for MemoryQuerier {
    fn select(
        &self,
        _ctx: &QueryableContext,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn SeriesSet> {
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
    ) -> Result<(Vec<String>, Annotations), String> {
        Err("not implemented".into())
    }

    fn label_names(
        &self,
        _ctx: &QueryableContext,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        Err("not implemented".into())
    }

    fn close(&self) -> Result<(), String> {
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

    fn err(&self) -> Option<String> {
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
    let (engine, planner) = test_engine(tracker, limits);
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable),
        Arc::new(mimir_querier::dispatcher::RequestMetrics::new(None)),
        Arc::new(mimir_querier::dispatcher::ServerMetrics::new(
            None, "cortex",
        )),
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    (dispatcher, planner)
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
    let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable { storage });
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
        let queryable: Arc<dyn Queryable> = Arc::new(MemoryQueryable { storage });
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
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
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
        ) -> Result<(Vec<String>, Annotations), String> {
            Err("not implemented".into())
        }

        fn label_names(
            &self,
            _ctx: &QueryableContext,
            _hints: Option<&mimir_storage::lazyquery::LabelHints>,
            _matchers: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), String> {
            Err("not implemented".into())
        }

        fn close(&self) -> Result<(), String> {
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
