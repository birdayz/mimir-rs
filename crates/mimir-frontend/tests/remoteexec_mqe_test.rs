//! Ported from github.com/grafana/mimir/pkg/frontend/v2/remoteexec_test.go: the tests that drive
//! the Mimir query engine through the engine terminal handler against a fake query-scheduler
//! (TestMaxQueryParallelismWithRemoteExecution, TestMQEFannedOutQuerySharesOneRootQueryID,
//! TestMQEQueueReservation_OneReservationPerEvaluation,
//! TestRemoteExecution_ManyQuerierFailuresFailRootQueryOnce).
//!
//! Go's cases with splitting inside MQE are not ported: the planner has no TimeRangeSplit pass
//! (tracked in PORT_STATUS.md).

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_frontend::querymiddleware::engine::{
    EngineQueryRequestRoundTripperHandler, ROOT_QUERY_ID_CONTEXT_KEY,
};
use mimir_frontend::querymiddleware::limits::{
    context_with_parallelism_limiter, MockLimits, ParallelismLimiter,
};
use mimir_frontend::querymiddleware::mqe_sharding::{CardinalityEstimator, ShardingOptimizationPass};
use mimir_frontend::querymiddleware::mqe_subqueryspinoff::SubquerySpinOffOptimizationPass;
use mimir_frontend::querymiddleware::querysharding::QuerySharder;
use mimir_frontend::querymiddleware::retry::is_retryable_api_error;
use mimir_frontend::querymiddleware::roundtrip::{
    APIErrorType, Context, MetricsQueryHandler, MetricsQueryRequest,
};
use mimir_frontend::querymiddleware::subqueryspinoff::metrics::Metrics;
use mimir_frontend::querymiddleware::subqueryspinoff::Options;
use mimir_frontend::querymiddleware::{
    parse_query, Codec, PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
};
use mimir_frontend::v2::frontend::{context_with_user, Config, Frontend, RequestContext};
use mimir_frontend::v2::frontend_scheduler_adapter::decode_any;
use mimir_frontend::v2::remoteexec::{register_remote_execution_materializers, FrontendProtobufClient};
use mimir_proto::cortexpb::QueryErrorType;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::scheduler_for_frontend_server::{
    SchedulerForFrontend, SchedulerForFrontendServer,
};
use mimir_proto::schedulerpb::{
    FrontendToScheduler, FrontendToSchedulerType, SchedulerToFrontend, SchedulerToFrontendStatus,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

include!("common/remoteexec_messages.rs");

const USER: &str = "the-user";
const ROOT_QUERY_ID: &str = "3f2b7c14-9d5a-4e61-8b0f-6a2c9d4e7f10";
const LOOKBACK_DELTA: Duration = Duration::from_secs(7 * 60);

type ReplyFn = dyn Fn(Arc<Frontend>, &FrontendToScheduler) -> SchedulerToFrontend + Send + Sync;

struct Scheduler {
    frontend: Mutex<Option<Arc<Frontend>>>,
    messages: Mutex<Vec<FrontendToScheduler>>,
    reply: Arc<ReplyFn>,
    supported: AtomicBool,
}

struct SchedulerSvc {
    state: Arc<Scheduler>,
}

#[tonic::async_trait]
impl SchedulerForFrontend for SchedulerSvc {
    type FrontendLoopStream = ReceiverStream<Result<SchedulerToFrontend, tonic::Status>>;

    async fn frontend_loop(
        &self,
        request: tonic::Request<tonic::Streaming<FrontendToScheduler>>,
    ) -> Result<tonic::Response<Self::FrontendLoopStream>, tonic::Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(64);
        let state = self.state.clone();
        tokio::spawn(async move {
            while let Ok(Some(message)) = inbound.message().await {
                state.messages.lock().push(message.clone());
                let frontend = state.frontend.lock().clone();
                let mut reply = match frontend {
                    Some(frontend) => (state.reply)(frontend, &message),
                    None => ok_reply(),
                };
                if message.r#type == FrontendToSchedulerType::INIT as i32 {
                    reply.status = SchedulerToFrontendStatus::OK as i32;
                    reply.queue_reservation_supported = state.supported.load(Ordering::Acquire);
                }
                if tx.send(Ok(reply)).await.is_err() {
                    break;
                }
            }
        });
        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

struct Fixture {
    frontend: Arc<Frontend>,
    scheduler: Arc<Scheduler>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.frontend.scheduler_workers().stop_all();
        self.task.abort();
    }
}

fn ok_reply() -> SchedulerToFrontend {
    SchedulerToFrontend {
        status: SchedulerToFrontendStatus::OK as i32,
        ..SchedulerToFrontend::default()
    }
}

async fn wait_for_mqe(what: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("condition did not become true");
}

async fn setup(
    queue_reservation_enabled: bool,
    queue_reservation_supported: bool,
    reply: Arc<ReplyFn>,
) -> Fixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind scheduler");
    let address = listener.local_addr().expect("scheduler address");
    let scheduler = Arc::new(Scheduler {
        frontend: Mutex::new(None),
        messages: Mutex::new(Vec::new()),
        reply,
        supported: AtomicBool::new(queue_reservation_supported),
    });
    let service = SchedulerSvc {
        state: scheduler.clone(),
    };
    let task = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(SchedulerForFrontendServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    let config = Config {
        scheduler_address: address.to_string(),
        worker_concurrency: 5,
        queue_reservation_enabled,
        look_back_delta: LOOKBACK_DELTA,
        query_store_after: Duration::from_secs(12 * 3600),
        ..Config::default()
    };
    let frontend = Frontend::new(
        config,
        Arc::new(|_: &str| Duration::from_secs(13 * 3600)),
        None,
    )
    .expect("frontend");
    *scheduler.frontend.lock() = Some(frontend.clone());
    frontend
        .start_and_await_running()
        .await
        .expect("start frontend");
    let scheduler_for_init = scheduler.clone();
    wait_for_mqe(move || {
        scheduler_for_init
            .messages
            .lock()
            .iter()
            .any(|message| message.r#type == FrontendToSchedulerType::INIT as i32)
    })
    .await;
    if queue_reservation_supported {
        let frontend = frontend.clone();
        wait_for_mqe(move || frontend.scheduler_workers().reservation_streams().count() > 0).await;
    }
    Fixture {
        frontend,
        scheduler,
        task,
    }
}

fn scheduler_messages(
    scheduler: &Scheduler,
    typ: FrontendToSchedulerType,
) -> Vec<FrontendToScheduler> {
    scheduler
        .messages
        .lock()
        .iter()
        .filter(|message| message.r#type == typ as i32)
        .cloned()
        .collect()
}

fn request_from_enqueue(message: &FrontendToScheduler) -> EvaluateQueryRequest {
    match &message.payload {
        Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(
            request,
        )) => {
            decode_any(request.payload.as_ref().expect("protobuf payload")).expect("decode request")
        }
        other => panic!("expected protobuf payload, got {other:?}"),
    }
}

fn request_node_index(message: &FrontendToScheduler) -> i64 {
    let request = request_from_enqueue(message);
    assert_eq!(request.nodes.len(), 1);
    request.nodes[0].node_index
}

fn success_messages(node_index: i64) -> Vec<QueryResultStreamRequest> {
    vec![
        remoteexec::new_series_metadata(node_index, false, &[]),
        remoteexec::new_evaluation_completed(0, Vec::new(), Vec::new()),
    ]
}

/// Sends the messages for one sub-request; returns false when the frontend dropped it.
async fn send_response(
    frontend: Arc<Frontend>,
    user: &str,
    query_id: u64,
    messages: Vec<QueryResultStreamRequest>,
) -> bool {
    let context = context_with_user(&RequestContext::background(), user);
    let mut messages: std::collections::VecDeque<_> = messages
        .into_iter()
        .map(|mut message| {
            message.query_id = query_id;
            message
        })
        .collect();
    let Some(first) = messages.pop_front() else {
        return true;
    };
    let Ok(request) = frontend
        .receive_first_stream_message(&context, Some(first.clone()))
        .await
    else {
        return false;
    };
    frontend
        .receive_result_for_protobuf_request(&request, first, || Ok(messages.pop_front()))
        .await
        .is_ok()
}

fn spawn_response(
    frontend: Arc<Frontend>,
    message: &FrontendToScheduler,
    responses: Vec<QueryResultStreamRequest>,
    delay: Duration,
    before: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let user = message.user_id.clone();
    let query_id = message.query_id;
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        if let Some(before) = before {
            before();
        }
        send_response(frontend, &user, query_id, responses).await;
    });
}

struct Planner {
    sharding: bool,
    spin_off: Option<Metrics>,
    total_shards: usize,
}

fn engine(planner: Planner, limits: Arc<MockLimits>) -> mimir_streamingpromql::Engine {
    let opts = mimir_streamingpromql::EngineOptions::default();
    let mut query_planner = mimir_streamingpromql::engine::QueryPlanner::new(opts.clone());
    query_planner.register_query_plan_optimization_pass(Arc::new(
        mimir_streamingpromql::optimize::plan::remoteexec::OptimizationPass::new(),
    ));
    if let Some(metrics) = planner.spin_off {
        query_planner.register_ast_optimization_pass(Arc::new(
            SubquerySpinOffOptimizationPass::new(
                limits.clone(),
                Arc::new(|_| 1000),
                Options::default(),
                metrics,
            ),
        ));
    }
    if planner.sharding {
        let sharding_limits = Arc::new(MockLimits {
            total_shards: planner.total_shards,
            ..MockLimits::default()
        });
        query_planner.register_ast_optimization_pass(Arc::new(ShardingOptimizationPass::new(
            QuerySharder::new(sharding_limits, 0, Default::default()),
            CardinalityEstimator::None,
        )));
    }
    mimir_streamingpromql::Engine::new_with_planner(
        opts,
        mimir_streamingpromql::QueryLimits::default(),
        query_planner,
    )
    .unwrap()
}

fn handler(
    fixture: &Fixture,
    engine: mimir_streamingpromql::Engine,
    queue_reservation_enabled: bool,
) -> Arc<EngineQueryRequestRoundTripperHandler> {
    let cfg = Config {
        look_back_delta: LOOKBACK_DELTA,
        queue_reservation_enabled,
        ..Config::default()
    };
    register_remote_execution_materializers(
        &engine,
        Arc::new(FrontendProtobufClient(fixture.frontend.clone())),
        cfg,
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    Arc::new(EngineQueryRequestRoundTripperHandler::new(
        engine,
        Codec::default(),
        queue_reservation_enabled,
        tokio::runtime::Handle::current(),
    ))
}

fn middleware_context(max_parallelism: usize, root_query_id: Option<&str>) -> Context {
    let mut ctx = Context::background().with_tenant(USER);
    if let Some(root) = root_query_id {
        ctx = ctx.with_value(ROOT_QUERY_ID_CONTEXT_KEY, root.to_string());
    }
    context_with_parallelism_limiter(&ctx, Arc::new(ParallelismLimiter::new(max_parallelism)))
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn range_request(expr: &str, range: Duration, step_ms: i64) -> MetricsQueryRequest {
    let end = now_ms();
    MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
        "/api/v1/query_range".to_string(),
        vec![],
        end - range.as_millis() as i64,
        end,
        step_ms,
        Duration::from_secs(300),
        Some(parse_query(expr).unwrap()),
        Default::default(),
        None,
        String::new(),
        vec![],
    ))
}

fn instant_request(expr: &str) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::new(
        "/api/v1/query".to_string(),
        vec![],
        now_ms(),
        Duration::from_secs(300),
        Some(parse_query(expr).unwrap()),
        Default::default(),
        None,
        String::new(),
        vec![],
    ))
}

async fn run(
    handler: Arc<EngineQueryRequestRoundTripperHandler>,
    ctx: Context,
    request: MetricsQueryRequest,
) -> Result<mimir_frontend::querymiddleware::roundtrip::Response, mimir_frontend::querymiddleware::MiddlewareError> {
    tokio::task::spawn_blocking(move || handler.do_req(&ctx, &request))
        .await
        .unwrap()
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestMaxQueryParallelismWithRemoteExecution
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_max_query_parallelism_with_remote_execution() {
    for mqe_sharding in [false, true] {
        const MAX_QUERY_PARALLELISM: usize = 2;
        let count = Arc::new(AtomicI64::new(0));
        let max_concurrent = Arc::new(AtomicI64::new(0));
        let reply: Arc<ReplyFn> = {
            let count = count.clone();
            let max_concurrent = max_concurrent.clone();
            Arc::new(move |frontend, message| {
                if message.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                    let current = count.fetch_add(1, Ordering::SeqCst) + 1;
                    max_concurrent.fetch_max(current, Ordering::SeqCst);
                    let count = count.clone();
                    spawn_response(
                        frontend,
                        message,
                        success_messages(request_node_index(message)),
                        Duration::from_millis(20),
                        Some(Arc::new(move || {
                            count.fetch_sub(1, Ordering::SeqCst);
                        })),
                    );
                }
                ok_reply()
            })
        };
        let fixture = setup(false, false, reply).await;
        let limits = Arc::new(MockLimits::default());
        let handler = handler(
            &fixture,
            engine(
                Planner {
                    sharding: mqe_sharding,
                    spin_off: None,
                    total_shards: MAX_QUERY_PARALLELISM * 3,
                },
                limits,
            ),
            false,
        );
        let request = range_request("sum(foo)", Duration::from_secs(3600), 1000);
        let ctx = middleware_context(MAX_QUERY_PARALLELISM, None);
        let mut tasks = Vec::new();
        for _ in 0..MAX_QUERY_PARALLELISM + 10 {
            tasks.push(run(handler.clone(), ctx.clone(), request.clone()));
        }
        for result in futures::future::join_all(tasks).await {
            result.expect("query");
        }
        let max = max_concurrent.load(Ordering::SeqCst);
        assert!(max > 0, "expected at least one query to be executed");
        assert!(
            max <= MAX_QUERY_PARALLELISM as i64,
            "max query parallelism {max} went over the configured limit of {MAX_QUERY_PARALLELISM} (mqe sharding: {mqe_sharding})"
        );
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestMQEFannedOutQuerySharesOneRootQueryID
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mqe_fanned_out_query_shares_one_root_query_id() {
    for (name, expr, instant, spin_off) in [
        ("sharding only", "sum(foo)", false, false),
        ("sharding and subquery spin-off", "max_over_time(sum(rate(metric_a[1m]))[48h:1m])", true, true),
    ] {
        let enqueued_ids = Arc::new(Mutex::new(Vec::<String>::new()));
        let reply: Arc<ReplyFn> = {
            let enqueued_ids = enqueued_ids.clone();
            Arc::new(move |frontend, message| {
                if message.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                    enqueued_ids.lock().push(message.root_query_id.clone());
                    spawn_response(frontend, message, success_messages(request_node_index(message)), Duration::ZERO, None);
                }
                ok_reply()
            })
        };
        let fixture = setup(false, false, reply).await;
        let registry = prometheus::Registry::new();
        let metrics = Metrics::new(Some(&registry));
        let limits = Arc::new(MockLimits {
            subquery_spin_off_enabled: true,
            ..MockLimits::default()
        });
        let handler = handler(
            &fixture,
            engine(
                Planner {
                    sharding: true,
                    spin_off: spin_off.then(|| metrics.clone()),
                    total_shards: 4 * 3,
                },
                limits,
            ),
            false,
        );
        let request = if instant {
            instant_request(expr)
        } else {
            range_request(expr, Duration::from_secs(72 * 3600), 3_600_000)
        };
        run(handler, middleware_context(256, Some(ROOT_QUERY_ID)), request)
            .await
            .unwrap_or_else(|err| panic!("{name}: {err:?}"));
        if spin_off {
            assert_eq!(metrics.spin_off_successes.get(), 1.0, "{name}: expression must qualify for spin-off");
        }
        let ids = enqueued_ids.lock();
        assert!(ids.len() > 1, "{name}: expected MQE to fan the query out into more than one sub-request");
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(id, ROOT_QUERY_ID, "{name}: sub-request {} of {} reported a different root query ID", i + 1, ids.len());
        }
    }
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestMQEQueueReservation_OneReservationPerEvaluation
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mqe_queue_reservation_one_reservation_per_evaluation() {
    for (name, expr, instant, spin_off, querier_error) in [
        ("sharding", "sum(foo)", false, false, false),
        ("sharding and subquery spin-off", "max_over_time(sum(rate(metric_a[1m]))[48h:1m])", true, true, false),
        ("evaluation fails", "sum(foo)", false, false, true),
    ] {
        const MAX_PARALLELISM: usize = 2;
        let reply: Arc<ReplyFn> = Arc::new(move |frontend, message| {
            if message.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                let responses = if querier_error {
                    vec![remoteexec::new_error_message(QueryErrorType::Internal, "querier failed")]
                } else {
                    success_messages(request_node_index(message))
                };
                spawn_response(frontend, message, responses, Duration::ZERO, None);
            }
            ok_reply()
        });
        let fixture = setup(true, true, reply).await;
        let limits = Arc::new(MockLimits {
            subquery_spin_off_enabled: true,
            ..MockLimits::default()
        });
        let handler = handler(
            &fixture,
            engine(
                Planner {
                    sharding: true,
                    spin_off: spin_off.then(|| Metrics::new(None)),
                    total_shards: 4 * 3,
                },
                limits,
            ),
            true,
        );
        let request = if instant {
            instant_request(expr)
        } else {
            range_request(expr, Duration::from_secs(72 * 3600), 3_600_000)
        };
        let result = run(handler, middleware_context(MAX_PARALLELISM, None), request).await;
        let reserves = scheduler_messages(&fixture.scheduler, FrontendToSchedulerType::RESERVE);
        assert_eq!(reserves.len(), 1, "{name}: one MQE evaluation must send one reservation");
        for enqueue in scheduler_messages(&fixture.scheduler, FrontendToSchedulerType::ENQUEUE) {
            assert_eq!(enqueue.reservation_id, reserves[0].reservation_id, "{name}");
        }
        let reservation_id = reserves[0].reservation_id.clone();
        if querier_error {
            let err = result.expect_err("querier error");
            assert!(format!("{err:?}").contains("querier failed"), "{name}: {err:?}");
            let scheduler = fixture.scheduler.clone();
            let id = reservation_id.clone();
            wait_for_mqe(move || abort_ids(&scheduler) == vec![id.clone()]).await;
            assert!(scheduler_messages(&fixture.scheduler, FrontendToSchedulerType::COMPLETE_RESERVATION).is_empty(), "{name}");
            continue;
        }
        result.unwrap_or_else(|err| panic!("{name}: {err:?}"));
        let enqueues = scheduler_messages(&fixture.scheduler, FrontendToSchedulerType::ENQUEUE);
        assert!(enqueues.len() > 1, "{name}: expected MQE to fan the query out into more than one sub-request");
        assert_eq!(reserves[0].slots as usize, MAX_PARALLELISM.min(enqueues.len()), "{name}");
        let scheduler = fixture.scheduler.clone();
        let id = reservation_id.clone();
        wait_for_mqe(move || {
            scheduler_messages(&scheduler, FrontendToSchedulerType::COMPLETE_RESERVATION)
                .iter()
                .map(|m| m.reservation_id.clone())
                .collect::<Vec<_>>()
                == vec![id.clone()]
        })
        .await;
        assert!(abort_ids(&fixture.scheduler).is_empty(), "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_sharded_avg_shares_one_remote_exec_group_per_shard() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, message| {
        if message.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            let req = request_from_enqueue(message);
            let mut responses = Vec::new();
            for node in &req.nodes {
                responses.push(remoteexec::new_series_metadata(node.node_index, false, &[]));
            }
            responses.push(remoteexec::new_evaluation_completed(0, Vec::new(), Vec::new()));
            spawn_response(frontend, message, responses, Duration::ZERO, None);
        }
        ok_reply()
    });
    let fixture = setup(false, false, reply).await;
    let limits = Arc::new(MockLimits::default());
    let handler = handler(
        &fixture,
        engine(
            Planner {
                sharding: true,
                spin_off: None,
                total_shards: 4,
            },
            limits,
        ),
        false,
    );
    let request = range_request(
        "avg without (instance) (wt_gauge)",
        Duration::from_secs(300),
        60_000,
    );
    run(handler, middleware_context(16, Some(ROOT_QUERY_ID)), request)
        .await
        .expect("sharded avg evaluation must succeed");

    let enqueues = scheduler_messages(&fixture.scheduler, FrontendToSchedulerType::ENQUEUE);
    assert_eq!(
        enqueues.len(),
        4,
        "4-shard avg must issue exactly 4 remote execution requests (one per shard), not 8"
    );
    use mimir_proto::streamingpromqlpb::core::{AggregationOperation, VectorSelectorDetails};
    use mimir_proto::streamingpromqlpb::multiaggregation::MultiAggregationInstanceDetails;
    use mimir_proto::streamingpromqlpb::planning::NodeType;
    use prost::Message as _;

    fn find_shard_value(
        nodes: &[mimir_proto::streamingpromqlpb::planning::EncodedNode],
        idx: usize,
    ) -> Option<String> {
        let node = nodes.get(idx)?;
        if node.node_type == NodeType::NODE_TYPE_VECTOR_SELECTOR as i32 {
            let selector = VectorSelectorDetails::decode(node.details.as_slice()).ok()?;
            for m in selector.matchers {
                if m.name == "__query_shard__" {
                    return Some(m.value);
                }
            }
        }
        for &child in &node.children {
            if let Some(shard) = find_shard_value(nodes, child as usize) {
                return Some(shard);
            }
        }
        None
    }

    let mut seen_shards = HashSet::new();
    for (idx, enqueue) in enqueues.iter().enumerate() {
        let eval_req = request_from_enqueue(enqueue);
        assert_eq!(
            eval_req.nodes.len(),
            2,
            "shard request {idx} must bundle both sum and count MultiAggregationInstance nodes"
        );
        let mut ops = HashSet::new();
        let mut shard_ids = HashSet::new();
        for eval_node in &eval_req.nodes {
            let plan_node = &eval_req.plan.nodes[eval_node.node_index as usize];
            let details = MultiAggregationInstanceDetails::decode(plan_node.details.as_slice())
                .expect("decode MultiAggregationInstanceDetails");
            let agg = details.aggregation.expect("aggregation details");
            ops.insert(agg.op);
            let shard = find_shard_value(&eval_req.plan.nodes, eval_node.node_index as usize)
                .expect("each evaluation node must trace down to a __query_shard__ selector");
            shard_ids.insert(shard);
        }
        assert_eq!(
            ops,
            HashSet::from([
                AggregationOperation::AGGREGATION_SUM as i32,
                AggregationOperation::AGGREGATION_COUNT as i32,
            ]),
            "shard request {idx} must pair one sum and one count aggregation"
        );
        assert_eq!(
            shard_ids.len(),
            1,
            "shard request {idx} sum and count must target the same shard, got {shard_ids:?}"
        );
        seen_shards.extend(shard_ids);
    }
    assert_eq!(
        seen_shards,
        HashSet::from([
            "1_of_4".to_string(),
            "2_of_4".to_string(),
            "3_of_4".to_string(),
            "4_of_4".to_string(),
        ]),
        "expected all 4 distinct shards to be evaluated"
    );
}

fn abort_ids(scheduler: &Scheduler) -> Vec<String> {
    scheduler_messages(scheduler, FrontendToSchedulerType::CANCEL)
        .into_iter()
        .filter(|message| message.query_id == 0)
        .map(|message| message.reservation_id)
        .collect()
}

// Upstream: pkg/frontend/v2/remoteexec_test.go::TestRemoteExecution_ManyQuerierFailuresFailRootQueryOnce
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_remote_execution_many_querier_failures_fail_root_query_once() {
    const MAX_QUERY_PARALLELISM: usize = 8;
    // The mock limits give 3 x 8 = 24 shards, and sharding rounds that up to the next power of two.
    const SUB_REQUESTS_PER_RUN: usize = 32;
    const QUERIER_CANCELLED: &str = "context canceled: querier worker context cancelled";
    const QUERIER_DISCONNECTED: &str =
        "failed to receive response from querier 'querier-1': querier disconnected ungracefully";
    const ROOT: &str = "8d0f5c2e-3b7a-4c1d-9e6f-2a4b7c9d1e3f";
    let rewritten_cancel = format!(
        "query cancelled in the querier, although the caller did not cancel it: {QUERIER_CANCELLED}"
    );

    type FirstRunReply = fn(usize) -> (u8, Duration);
    let cases: Vec<(&str, FirstRunReply, Vec<String>)> = vec![
        ("all in-flight sub-requests cancelled at once", |_| (0, Duration::ZERO), vec![rewritten_cancel.clone()]),
        ("cancellations spread over time, latest sub-request first", |i| (0, Duration::from_millis(2 * MAX_QUERY_PARALLELISM.saturating_sub(i) as u64)), vec![rewritten_cancel.clone()]),
        ("some sub-requests succeed before the cancellations", |i| if i % 2 == 1 { (2, Duration::ZERO) } else { (0, Duration::from_millis(5)) }, vec![rewritten_cancel.clone()]),
        ("query-scheduler error first, then cancellations", |i| if i % 2 == 1 { (1, Duration::ZERO) } else { (0, Duration::from_millis(5)) }, vec![QUERIER_DISCONNECTED.to_string(), rewritten_cancel.clone()]),
    ];
    for (name, first_run_reply, expected_errs) in cases {
        let first_run = Arc::new(AtomicBool::new(true));
        let enqueued = Arc::new(AtomicUsize::new(0));
        let all_in_flight = Arc::new(tokio::sync::Notify::new());
        let all_in_flight_flag = Arc::new(AtomicBool::new(false));
        let query_ids = Arc::new(Mutex::new((Vec::<u64>::new(), Vec::<u64>::new())));
        let root_ids = Arc::new(Mutex::new(Vec::<String>::new()));
        let reply: Arc<ReplyFn> = {
            let (first_run, enqueued, all_in_flight, all_in_flight_flag, query_ids, root_ids) = (
                first_run.clone(),
                enqueued.clone(),
                all_in_flight.clone(),
                all_in_flight_flag.clone(),
                query_ids.clone(),
                root_ids.clone(),
            );
            Arc::new(move |frontend, message| {
                if message.r#type != FrontendToSchedulerType::ENQUEUE as i32 {
                    return ok_reply();
                }
                let i = enqueued.fetch_add(1, Ordering::SeqCst) + 1;
                let node_index = request_node_index(message);
                let is_first_run = first_run.load(Ordering::SeqCst);
                {
                    let mut ids = query_ids.lock();
                    if is_first_run { ids.0.push(message.query_id) } else { ids.1.push(message.query_id) }
                }
                root_ids.lock().push(message.root_query_id.clone());
                if !is_first_run {
                    spawn_response(frontend, message, success_messages(node_index), Duration::ZERO, None);
                    return ok_reply();
                }
                if i == MAX_QUERY_PARALLELISM {
                    all_in_flight_flag.store(true, Ordering::SeqCst);
                    all_in_flight.notify_waiters();
                }
                let (kind, delay) = first_run_reply(i);
                let responses = match kind {
                    0 => vec![remoteexec::new_error_message(QueryErrorType::Canceled, QUERIER_CANCELLED)],
                    1 => vec![remoteexec::new_error_message(QueryErrorType::Internal, QUERIER_DISCONNECTED)],
                    _ => success_messages(node_index),
                };
                let user = message.user_id.clone();
                let query_id = message.query_id;
                let all_in_flight = all_in_flight.clone();
                let all_in_flight_flag = all_in_flight_flag.clone();
                tokio::spawn(async move {
                    let notified = all_in_flight.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if !all_in_flight_flag.load(Ordering::SeqCst) {
                        notified.await;
                    }
                    tokio::time::sleep(delay).await;
                    send_response(frontend, &user, query_id, responses).await;
                });
                ok_reply()
            })
        };
        let fixture = setup(false, false, reply).await;
        let limits = Arc::new(MockLimits::default());
        let handler = handler(
            &fixture,
            engine(
                Planner {
                    sharding: true,
                    spin_off: None,
                    total_shards: MAX_QUERY_PARALLELISM * 3,
                },
                limits,
            ),
            false,
        );
        let request = instant_request("sum(foo)");
        let err = run(handler.clone(), middleware_context(MAX_QUERY_PARALLELISM, Some(ROOT)), request.clone())
            .await
            .expect_err("first run must fail");
        let api = err.api_error.clone().expect("API error");
        assert!(expected_errs.contains(&api.message), "{name}: {}", api.message);
        assert_eq!(api.error_type, APIErrorType::Internal, "{name}");
        assert!(is_retryable_api_error(api.error_type), "{name}: the retry middleware retries this error");
        assert!(enqueued.load(Ordering::SeqCst) >= MAX_QUERY_PARALLELISM, "{name}");

        let frontend = fixture.frontend.clone();
        wait_for_mqe(move || frontend.inflight_request_count().get() == 0.0).await;

        first_run.store(false, Ordering::SeqCst);
        enqueued.store(0, Ordering::SeqCst);
        run(handler, middleware_context(MAX_QUERY_PARALLELISM, Some(ROOT)), request)
            .await
            .unwrap_or_else(|err| panic!("{name}: second run: {err:?}"));
        assert_eq!(enqueued.load(Ordering::SeqCst), SUB_REQUESTS_PER_RUN, "{name}");
        for id in root_ids.lock().iter() {
            assert_eq!(id, ROOT, "{name}");
        }
        let ids = query_ids.lock();
        assert_eq!(ids.1.len(), SUB_REQUESTS_PER_RUN, "{name}");
        let first: HashSet<u64> = ids.0.iter().copied().collect();
        for id in &ids.1 {
            assert!(!first.contains(id), "{name}: each sub-request of the second run gets a new query ID");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mqe_tripperware_propagates_active_frontend_span_and_baggage_into_enqueue() {
    use std::collections::HashMap;
    use mimir_common::tracing::{PropagatorSet, TraceContext};
    use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
    use mimir_frontend::querymiddleware::{Config as QmConfig, RoundTripper};

    type CapturedMetadata = Arc<Mutex<Vec<HashMap<String, Vec<String>>>>>;
    let seen_metadata: CapturedMetadata = Arc::new(Mutex::new(Vec::new()));
    let reply: Arc<ReplyFn> = {
        let seen_metadata = Arc::clone(&seen_metadata);
        Arc::new(move |frontend, message| {
            if message.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                if let Some(
                    mimir_proto::schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(
                        proto_req,
                    ),
                ) = &message.payload
                {
                    let mut map: HashMap<String, Vec<String>> = HashMap::new();
                    for entry in &proto_req.metadata {
                        map.insert(entry.key.clone(), entry.value.clone());
                    }
                    seen_metadata.lock().push(map);
                }
                spawn_response(
                    frontend,
                    message,
                    success_messages(request_node_index(message)),
                    Duration::ZERO,
                    None,
                );
            }
            ok_reply()
        })
    };

    let fixture = setup(false, false, reply).await;
    let limits = Arc::new(MockLimits::default());
    let eng = engine(
        Planner {
            sharding: false,
            spin_off: None,
            total_shards: 1,
        },
        limits,
    );
    let mqe_handler = handler(&fixture, eng, false);

    let qm_cfg = QmConfig {
        enable_remote_execution: true,
        ..QmConfig::default()
    };
    let tripperware = TripperwareBuilder::new(
        qm_cfg,
        Arc::new(MockLimits::default()),
        Codec::default(),
    )
    .with_engine_handler(mqe_handler)
    .build();
    struct UnreachableDownstream;
    impl RoundTripper for UnreachableDownstream {
        fn round_trip(
            &self,
            _request: &http::Request<Vec<u8>>,
        ) -> Result<http::Response<Vec<u8>>, mimir_frontend::querymiddleware::MiddlewareError> {
            panic!("MQE remote execution must not call legacy HTTP downstream");
        }
    }
    let rt = tripperware(Arc::new(UnreachableDownstream));

    let active_span = TraceContext {
        trace_id: [0x12; 16],
        span_id: [0x34; 8],
        sampled: true,
        trace_flags: 0x01,
        remote: false,
        jaeger_debug_id: None,
        tracestate: Some("vendor=mqe".to_string()),
        baggage: Some("region=west".to_string()),
    };

    let end_s = now_ms() / 1000;
    let start_s = end_s - 60;
    for uri in [
        format!("/prometheus/api/v1/query?query=up&time={end_s}"),
        format!("/prometheus/api/v1/query_range?query=up&start={start_s}&end={end_s}&step=30"),
    ] {
        seen_metadata.lock().clear();
        let mut req = http::Request::builder()
            .method("GET")
            .uri(&uri)
            .header("X-Scope-OrgID", USER)
            .header(
                "traceparent",
                "00-12121212121212121212121212121212-9999999999999999-01",
            )
            .header("baggage", "region=west")
            .body(Vec::new())
            .unwrap();
        req.extensions_mut().insert(active_span.clone());
        req.extensions_mut().insert(PropagatorSet::default());

        let rt_clone = Arc::clone(&rt);
        let resp = tokio::task::spawn_blocking(move || rt_clone.round_trip(&req))
            .await
            .unwrap()
            .expect("MQE tripperware round_trip must succeed");
        assert_eq!(resp.status(), http::StatusCode::OK);

        let captured = seen_metadata.lock();
        assert!(
            !captured.is_empty(),
            "expected at least one MQE ENQUEUE for {uri}"
        );
        for md in captured.iter() {
            assert_eq!(
                md.get("traceparent").and_then(|v| v.first()).map(String::as_str),
                Some(active_span.to_traceparent().as_str()),
                "MQE ENQUEUE must carry active frontend span ID, not caller span ID ({uri})"
            );
            assert_eq!(
                md.get("tracestate").and_then(|v| v.first()).map(String::as_str),
                Some("vendor=mqe")
            );
            assert_eq!(
                md.get("baggage").and_then(|v| v.first()).map(String::as_str),
                Some("region=west")
            );
            assert_eq!(
                md.get("uber-trace-id").and_then(|v| v.first()).map(String::as_str),
                Some(active_span.to_uber_trace_id().as_str())
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frontend_querier_timeout_cancels_stalled_remoteexec_with_zero_retries_and_typed_classification() {
    use mimir_frontend::querymiddleware::retry::{new_retry_middleware, RecordingRetryObserver};
    use mimir_frontend::v2::frontend::FrontendError;
    use mimir_frontend::v2::remoteexec::{ProtobufFrontend, ResponseStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant, SystemTime};
    use tokio::sync::Notify;

    const FAKE_GUARD_TIMEOUT: Duration = Duration::from_secs(3);

    struct StalledStream {
        entered: Arc<AtomicBool>,
        entered_notify: Arc<Notify>,
    }
    #[async_trait::async_trait]
    impl ResponseStream for StalledStream {
        async fn next(&self, _ctx: &RequestContext) -> Result<QueryResultStreamRequest, FrontendError> {
            self.entered.store(true, Ordering::SeqCst);
            self.entered_notify.notify_waiters();
            tokio::time::sleep(FAKE_GUARD_TIMEOUT).await;
            Err(FrontendError::internal(
                "fake stalled stream guard expired without cancellation",
            ))
        }
        fn close(&self) {}
    }

    struct StalledFrontend {
        stall_stream_read: bool,
        calls: Arc<AtomicUsize>,
        entered: Arc<AtomicBool>,
        entered_notify: Arc<Notify>,
    }
    #[async_trait::async_trait]
    impl ProtobufFrontend for StalledFrontend {
        async fn do_protobuf_request(
            &self,
            _ctx: &RequestContext,
            _request: EvaluateQueryRequest,
            _min_t: SystemTime,
            _max_t: SystemTime,
        ) -> Result<Arc<dyn ResponseStream>, FrontendError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.stall_stream_read {
                Ok(Arc::new(StalledStream {
                    entered: Arc::clone(&self.entered),
                    entered_notify: Arc::clone(&self.entered_notify),
                }))
            } else {
                self.entered.store(true, Ordering::SeqCst);
                self.entered_notify.notify_waiters();
                tokio::time::sleep(FAKE_GUARD_TIMEOUT).await;
                Err(FrontendError::internal(
                    "fake stalled dispatch guard expired without cancellation",
                ))
            }
        }
    }

    for stall_stream_read in [false, true] {
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicBool::new(false));
        let entered_notify = Arc::new(Notify::new());
        let mut engine = engine(Planner { sharding: false, spin_off: None, total_shards: 0 }, Arc::new(MockLimits::default()));
        engine.set_timeout(Some(Duration::from_millis(80)));
        let cfg = Config {
            look_back_delta: LOOKBACK_DELTA,
            ..Config::default()
        };
        register_remote_execution_materializers(
            &engine,
            Arc::new(StalledFrontend {
                stall_stream_read,
                calls: Arc::clone(&calls),
                entered: Arc::clone(&entered),
                entered_notify: Arc::clone(&entered_notify),
            }),
            cfg,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let base_handler = Arc::new(EngineQueryRequestRoundTripperHandler::new(
            engine,
            Codec::default(),
            false,
            tokio::runtime::Handle::current(),
        ));
        let retries = Arc::new(RecordingRetryObserver::default());
        let wrapped = new_retry_middleware(5, Arc::clone(&retries) as _).wrap(base_handler);

        let stats = mimir_proto::statspb::SafeStats::new();
        let ctx = middleware_context(4, Some("q-timeout"))
            .with_value(mimir_frontend::v2::frontend::stats_key(), stats.clone());
        let req = instant_request("sum(up)");

        let started = Instant::now();
        let waiter_notified = entered_notify.notified();
        let join = tokio::task::spawn_blocking(move || wrapped.do_req(&ctx, &req));
        if !entered.load(Ordering::SeqCst) {
            tokio::time::timeout(Duration::from_secs(2), waiter_notified)
                .await
                .expect("stalled remoteexec did not enter dispatch/read");
        }
        assert!(
            entered.load(Ordering::SeqCst),
            "stall_stream_read={stall_stream_read}: expected synchronization on entry to dispatch/read"
        );
        let err = tokio::time::timeout(Duration::from_secs(5), join)
            .await
            .expect("stalled remoteexec hung past outer test guard")
            .unwrap()
            .expect_err("stalled remoteexec must fail at querier.timeout deadline");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "stall_stream_read={stall_stream_read}: took {:?}, deadline did not wake remoteexec",
            started.elapsed()
        );
        let api_err = err.api_error.expect("typed APIError expected");
        assert_eq!(
            api_err.error_type,
            APIErrorType::Timeout,
            "stall_stream_read={stall_stream_read}: expected Timeout (503), got {api_err:?}"
        );
        assert_eq!(
            retries.retries.load(Ordering::SeqCst),
            0,
            "stall_stream_read={stall_stream_read}: retry middleware must NOT retry Timeout"
        );
        assert_eq!(stats.load_retries(), 0);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "stall_stream_read={stall_stream_read}: remoteexec must be dispatched exactly once"
        );
    }

    // Verify an arbitrary PromQL regex error containing literal "context deadline exceeded"
    // is NOT misclassified as APIErrorType::Timeout!
    let mut engine = engine(Planner { sharding: false, spin_off: None, total_shards: 0 }, Arc::new(MockLimits::default()));
    engine.set_timeout(Some(Duration::from_secs(5)));
    let base_handler = Arc::new(EngineQueryRequestRoundTripperHandler::new(
        engine,
        Codec::default(),
        false,
        tokio::runtime::Handle::current(),
    ));
    let ctx = middleware_context(4, Some("q-regex"));
    let bad_regex_req = instant_request(
        r#"label_replace(vector(1), "dst", "$1", "src", "context deadline exceeded[")"#,
    );
    let err = tokio::task::spawn_blocking(move || base_handler.do_req(&ctx, &bad_regex_req))
        .await
        .unwrap()
        .expect_err("invalid regex must error");
    let api_err = err.api_error.expect("APIError expected");
    assert_ne!(
        api_err.error_type,
        APIErrorType::Timeout,
        "invalid regex containing 'context deadline exceeded' must NEVER be classified as Timeout: {api_err:?}"
    );

    // Verify engine timeout starts AFTER planning (Go Evaluator.Evaluate): even with a 1ns
    // timeout, a planner 400 error (e.g. range-vector instant query) stays BadData, NEVER Timeout!
    let mut tiny_engine = self::engine(
        Planner { sharding: false, spin_off: None, total_shards: 0 },
        Arc::new(MockLimits::default()),
    );
    tiny_engine.set_timeout(Some(Duration::from_nanos(1)));
    let tiny_handler = Arc::new(EngineQueryRequestRoundTripperHandler::new(
        tiny_engine,
        Codec::default(),
        false,
        tokio::runtime::Handle::current(),
    ));
    let ctx = middleware_context(4, Some("q-plan-400"));
    let bad_plan_req = range_request("up[5m]", Duration::from_secs(600), 60_000);
    let err = tokio::task::spawn_blocking(move || tiny_handler.do_req(&ctx, &bad_plan_req))
        .await
        .unwrap()
        .expect_err("range vector instant query must fail in planning");
    let api_err = err.api_error.expect("APIError expected");
    assert_eq!(
        api_err.error_type,
        APIErrorType::BadData,
        "planner 400 error must NEVER be turned into 503 Timeout even under 1ns timeout: {api_err:?}"
    );
}
