//! Worker handler precedence, remote-read, current-thread block_on, and fan-out pool trace/deadline tests.

use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::tracing::TraceContext;
use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics};
use mimir_querier::worker::context::WorkerContext;
use mimir_querier::worker::{ProtobufRequestHandler, RequestHandler};
use mimir_storage::lazyquery::{
    Annotations, Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, Series, SeriesIterator, SeriesSet, ValueType};
use mimir_tsdb::matcher::LabelMatcher;

use super::querier_propagation_e2e_tests::{
    build_mqe_any_payload, test_module_with_queryable, BoundedRendezvous, NoopWriter, TestNopLogger,
};
use super::*;

// =========================================================================
// 3. Real WorkerHttpHandler & WorkerProtobufHandler trace precedence
//    (worker-only B, baggage-only B, active A + worker B, absent) +
//    HTTP worker-vs-param deadline competition (F19, F20, F21, F22, F29)
// =========================================================================

#[tokio::test(flavor = "multi_thread")]
async fn worker_http_and_protobuf_handlers_enforce_trace_precedence_and_deadline_competition() {
    #[derive(Default)]
    struct Seen {
        prop: Option<TraceContext>,
        stream_dl: Option<Instant>,
        ring_dl: Option<tokio::time::Instant>,
        called: bool,
    }
    struct ProbeQueryable(Arc<parking_lot::Mutex<Seen>>);
    struct ProbeQuerier(Arc<parking_lot::Mutex<Seen>>);
    impl Queryable for ProbeQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> std::result::Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(ProbeQuerier(Arc::clone(&self.0))))
        }
    }
    impl Querier for ProbeQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let mut s = self.0.lock();
            s.called = true;
            s.prop = mimir_common::tracing::current_propagation_context();
            s.stream_dl = mimir_querier::query_context::query_cancellation(&ctx.propagation)
                .and_then(|c| c.deadline());
            s.ring_dl = query_context_with_propagation("tenant-a".to_string(), &ctx.propagation)
                .ring
                .deadline();
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> std::result::Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let seen = Arc::new(parking_lot::Mutex::new(Seen::default()));
    let q: Arc<dyn Queryable> = Arc::new(ProbeQueryable(Arc::clone(&seen)));
    let module = test_module_with_queryable(Arc::clone(&q), Duration::from_secs(300));
    let http_handler = WorkerHttpHandler {
        module: Arc::clone(&module),
        no_auth_tenant: None,
    };
    let dispatcher = Arc::new(
        Dispatcher::new(
            Some(Arc::clone(&module.streaming_engine)),
            Some(Arc::clone(&q)),
            Arc::new(RequestMetrics::new(None)),
            Arc::new(ServerMetrics::new(None, "cortex")),
            Arc::new(mimir_common::propagation::NoopExtractor),
            Arc::new(TestNopLogger),
        )
        .with_query_timeout(Duration::from_secs(200)),
    );
    let pb_handler = WorkerProtobufHandler { dispatcher };

    let tc_a = TraceContext {
        trace_id: [0xaa; 16],
        span_id: [0x11; 8],
        sampled: true,
        trace_flags: 0x01,
        baggage: Some("who=active-a".to_string()),
        ..TraceContext::default()
    };
    let tc_b = TraceContext {
        trace_id: [0xbb; 16],
        span_id: [0x22; 8],
        sampled: true,
        trace_flags: 0x01,
        baggage: Some("who=worker-b".to_string()),
        ..TraceContext::default()
    };
    let tc_baggage_only = TraceContext {
        baggage: Some("who=baggage-only-b".to_string()),
        ..TraceContext::default()
    };

    let make_http_req = |url: &str| mimir_proto::httpgrpcpb::HttpRequest {
        method: "GET".to_string(),
        url: url.to_string(),
        headers: vec![mimir_proto::httpgrpcpb::Header {
            key: "X-Scope-OrgID".to_string(),
            values: vec!["tenant-a".to_string()],
        }],
        body: bytes::Bytes::new(),
    };
    let pb_payload = build_mqe_any_payload("up", 1000);

    // --- Real WorkerHttpHandler precedence: B-only, baggage-only B, A+B -> A, None -> None ---
    for (label, active, worker_tc, expected) in [
        (
            "worker-only B",
            None,
            Some(tc_b.clone()),
            Some(tc_b.clone()),
        ),
        (
            "worker-only baggage B",
            None,
            Some(tc_baggage_only.clone()),
            Some(tc_baggage_only.clone()),
        ),
        (
            "active A beats worker B",
            Some(tc_a.clone()),
            Some(tc_b.clone()),
            Some(tc_a.clone()),
        ),
        ("untraced", None, None, None),
    ] {
        *seen.lock() = Seen::default();
        let mut wctx = WorkerContext::background().with_org_id("tenant-a");
        if let Some(wtc) = worker_tc.clone() {
            wctx = wctx.with_trace_context(wtc);
        }
        let req = make_http_req("/prometheus/api/v1/query?query=up&time=1");
        let resp = match active.clone() {
            Some(a) => {
                mimir_common::tracing::with_trace_context(a, http_handler.handle(&wctx, &req))
                    .await
                    .unwrap()
            }
            None => http_handler.handle(&wctx, &req).await.unwrap(),
        };
        assert_eq!(resp.code, 200, "WorkerHttpHandler {label}");
        assert!(seen.lock().called, "WorkerHttpHandler {label}");
        assert_eq!(seen.lock().prop, expected, "WorkerHttpHandler {label}");

        // Same matrix on REAL WorkerProtobufHandler!
        *seen.lock() = Seen::default();
        match active {
            Some(a) => {
                mimir_common::tracing::with_trace_context(
                    a,
                    pb_handler.handle_protobuf(
                        &wctx,
                        Some(&pb_payload),
                        mimir_common::propagation::MapCarrier::new(),
                        Arc::new(NoopWriter),
                    ),
                )
                .await;
            }
            None => {
                pb_handler
                    .handle_protobuf(
                        &wctx,
                        Some(&pb_payload),
                        mimir_common::propagation::MapCarrier::new(),
                        Arc::new(NoopWriter),
                    )
                    .await;
            }
        }
        assert!(seen.lock().called, "WorkerProtobufHandler {label}");
        assert_eq!(seen.lock().prop, expected, "WorkerProtobufHandler {label}");
    }

    // --- HTTP WorkerContext deadline vs ?timeout= competition (both orderings, exact/bracketed) ---
    // Ordering 1: worker deadline (40s) < ?timeout=120s -> exact worker deadline wins.
    *seen.lock() = Seen::default();
    let tight_worker_dl = Instant::now() + Duration::from_secs(40);
    let wctx_tight = WorkerContext::background()
        .with_org_id("tenant-a")
        .with_deadline(tight_worker_dl);
    let resp = http_handler
        .handle(
            &wctx_tight,
            &make_http_req("/prometheus/api/v1/query?query=up&time=1&timeout=120s"),
        )
        .await
        .unwrap();
    assert_eq!(resp.code, 200);
    assert_eq!(seen.lock().stream_dl, Some(tight_worker_dl));
    assert_eq!(
        seen.lock().ring_dl,
        Some(tokio::time::Instant::from_std(tight_worker_dl))
    );

    // Ordering 2: ?timeout=30s < worker deadline (180s) -> bracketed lower + upper bound around now + 30s.
    *seen.lock() = Seen::default();
    let loose_worker_dl = Instant::now() + Duration::from_secs(180);
    let wctx_loose = WorkerContext::background()
        .with_org_id("tenant-a")
        .with_deadline(loose_worker_dl);
    let before = Instant::now();
    let resp = http_handler
        .handle(
            &wctx_loose,
            &make_http_req("/prometheus/api/v1/query?query=up&time=1&timeout=30s"),
        )
        .await
        .unwrap();
    let after = Instant::now();
    assert_eq!(resp.code, 200);
    let param_dl = seen.lock().stream_dl.expect("param deadline seeded");
    assert!(
        param_dl >= before + Duration::from_secs(30),
        "lower bound: {param_dl:?} vs {before:?}"
    );
    assert!(
        param_dl <= after + Duration::from_secs(30),
        "upper bound: {param_dl:?} vs {after:?}"
    );
    assert!(param_dl < loose_worker_dl);
    assert_eq!(
        seen.lock().ring_dl,
        Some(tokio::time::Instant::from_std(param_dl))
    );
}

// =========================================================================
// 4. Remote-read XOR & default SAMPLES: worker deadline + captured A vs
//    poller B + untraced None NEVER bleeds poller baggage (F7, F9, F14, F15, F23)
// =========================================================================

#[tokio::test(flavor = "multi_thread")]
async fn remote_read_xor_and_samples_propagate_worker_deadline_and_never_adopt_poller_baggage() {
    use mimir_querier::remote_read::{Query as RrQuery, ReadRequest, RemoteLabelMatcher};
    use prost::Message as _;

    #[derive(Default)]
    struct RrProbe {
        select_prop: Option<TraceContext>,
        select_dl: Option<Instant>,
        next_props: Vec<Option<TraceContext>>,
    }

    struct OneIter(bool);
    impl SeriesIterator for OneIter {
        fn next(&mut self) -> ValueType {
            if self.0 {
                self.0 = false;
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn seek(&mut self, t: i64) -> ValueType {
            if self.0 && t <= 1000 {
                self.0 = false;
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn at(&self) -> (i64, f64) {
            (1000, 1.0)
        }
        fn at_histogram(&self) -> (i64, mimir_storage::series::Histogram) {
            unreachable!()
        }
        fn at_float_histogram(&self) -> (i64, mimir_storage::series::FloatHistogram) {
            unreachable!()
        }
        fn at_t(&self) -> i64 {
            1000
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }
    struct OneSeries;
    impl Series for OneSeries {
        fn labels(&self) -> mimir_tsdb::labels::Labels {
            mimir_tsdb::labels::Labels::from_pairs(vec![("__name__", "up"), ("job", "demo")])
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(OneIter(true))
        }
    }
    struct CaptureSet {
        emitted: bool,
        probe: Arc<parking_lot::Mutex<RrProbe>>,
    }
    impl SeriesSet for CaptureSet {
        fn next(&mut self) -> bool {
            self.probe
                .lock()
                .next_props
                .push(mimir_common::tracing::current_propagation_context());
            if self.emitted {
                false
            } else {
                self.emitted = true;
                true
            }
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            self.emitted.then(|| Arc::new(OneSeries) as Arc<dyn Series>)
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    struct RrQueryable(Arc<parking_lot::Mutex<RrProbe>>);
    struct RrQuerier(Arc<parking_lot::Mutex<RrProbe>>);
    impl Queryable for RrQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> std::result::Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(RrQuerier(Arc::clone(&self.0))))
        }
    }
    impl Querier for RrQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let mut p = self.0.lock();
            p.select_prop = mimir_common::tracing::current_propagation_context();
            p.select_dl = mimir_querier::query_context::query_cancellation(&ctx.propagation)
                .and_then(|c| c.deadline());
            Box::new(CaptureSet {
                emitted: false,
                probe: Arc::clone(&self.0),
            })
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> std::result::Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let make_rr_req = |accepted: Vec<i32>| {
        let req = ReadRequest {
            queries: vec![RrQuery {
                start_timestamp_ms: 0,
                end_timestamp_ms: 10_000,
                matchers: vec![RemoteLabelMatcher {
                    r#type: 0,
                    name: "job".to_string(),
                    value: "demo".to_string(),
                }],
                hints: None,
            }],
            accepted_response_types: accepted,
        };
        let body = snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .unwrap();
        axum::http::Request::builder()
            .method("POST")
            .uri("/prometheus/api/v1/read")
            .header("X-Scope-OrgID", "tenant-a")
            .header("Content-Type", "application/x-protobuf")
            .body(axum::body::Body::from(body))
            .unwrap()
    };

    let tc_a = TraceContext {
        trace_id: [0x11; 16],
        span_id: [0x22; 8],
        sampled: true,
        trace_flags: 0x01,
        baggage: Some("req=a".to_string()),
        ..TraceContext::default()
    };
    let tc_b = TraceContext {
        trace_id: [0x99; 16],
        span_id: [0x88; 8],
        sampled: true,
        trace_flags: 0x01,
        baggage: Some("poller=unrelated-b".to_string()),
        ..TraceContext::default()
    };

    // (a) Bounded XOR remote read with WorkerContext deadline + captured A, polled under unrelated poller B.
    let probe = Arc::new(parking_lot::Mutex::new(RrProbe::default()));
    let module = test_module_with_queryable(
        Arc::new(RrQueryable(Arc::clone(&probe))),
        Duration::from_secs(60),
    );
    let worker_dl = Instant::now() + Duration::from_secs(45);
    let worker_ctx = WorkerContext::background().with_deadline(worker_dl);
    let resp_a = mimir_common::tracing::with_trace_context(
        tc_a.clone(),
        super::querier_api::route_query_request_with_context(
            Arc::clone(&module),
            make_rr_req(vec![1]),
            Some(worker_ctx),
        ),
    )
    .await;
    assert_eq!(resp_a.status(), 200);
    assert_eq!(
        resp_a
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS),
        "XOR remote read must return streamed STREAMED_XOR_CHUNKS content type"
    );
    assert!(
        probe.lock().next_props.is_empty(),
        "streamed XOR response must not iterate SeriesSet before body polling"
    );
    let bytes_a = mimir_common::tracing::with_trace_context(
        tc_b.clone(),
        axum::body::to_bytes(resp_a.into_body(), usize::MAX),
    )
    .await
    .unwrap();
    assert!(!bytes_a.is_empty());
    assert_eq!(
        probe.lock().select_dl,
        Some(worker_dl),
        "XOR remote read must receive WorkerContext deadline at Select"
    );
    assert_eq!(
        probe.lock().select_prop.as_ref(),
        Some(&tc_a),
        "XOR remote read must see Trace A at Select"
    );
    assert!(
        !probe.lock().next_props.is_empty(),
        "XOR body poll must iterate SeriesSet"
    );
    assert!(
        probe
            .lock()
            .next_props
            .iter()
            .all(|p| p.as_ref() == Some(&tc_a)),
        "every XOR body poll under poller B must retain Trace A, got: {:?}",
        probe.lock().next_props
    );

    // (b) Untraced XOR remote read polled under unrelated poller B MUST remain untraced (F14 / F15)!
    *probe.lock() = RrProbe::default();
    let resp_none = super::querier_api::route_query_request_with_context(
        Arc::clone(&module),
        make_rr_req(vec![1]),
        None,
    )
    .await;
    assert_eq!(resp_none.status(), 200);
    assert_eq!(
        resp_none
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS),
        "untraced XOR remote read must return streamed STREAMED_XOR_CHUNKS content type"
    );
    assert!(
        probe.lock().next_props.is_empty(),
        "untraced streamed XOR response must not iterate SeriesSet before body polling"
    );
    let bytes_none = mimir_common::tracing::with_trace_context(
        tc_b.clone(),
        axum::body::to_bytes(resp_none.into_body(), usize::MAX),
    )
    .await
    .unwrap();
    assert!(!bytes_none.is_empty());
    assert_eq!(probe.lock().select_prop, None);
    assert!(
        !probe.lock().next_props.is_empty(),
        "untraced XOR body poll must iterate SeriesSet"
    );
    assert!(
        probe.lock().next_props.iter().all(Option::is_none),
        "untraced XOR response polled inside unrelated trace/baggage scope must NEVER adopt poller baggage, got: {:?}",
        probe.lock().next_props
    );

    // (b2) Baggage-only XOR remote read polled under unrelated poller B MUST retain request baggage only!
    let tc_xor_baggage = TraceContext {
        baggage: Some("xor=baggage-only".to_string()),
        ..TraceContext::default()
    };
    *probe.lock() = RrProbe::default();
    let resp_bag = mimir_common::tracing::with_trace_context(
        tc_xor_baggage.clone(),
        super::querier_api::route_query_request_with_context(
            Arc::clone(&module),
            make_rr_req(vec![1]),
            None,
        ),
    )
    .await;
    assert_eq!(resp_bag.status(), 200);
    assert_eq!(
        resp_bag
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some(mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS),
    );
    assert!(probe.lock().next_props.is_empty());
    let bytes_bag = mimir_common::tracing::with_trace_context(
        tc_b.clone(),
        axum::body::to_bytes(resp_bag.into_body(), usize::MAX),
    )
    .await
    .unwrap();
    assert!(!bytes_bag.is_empty());
    assert_eq!(probe.lock().select_prop.as_ref(), Some(&tc_xor_baggage));
    assert!(!probe.lock().next_props.is_empty());
    assert!(
        probe.lock().next_props.iter().all(|p| p.as_ref() == Some(&tc_xor_baggage)),
        "baggage-only XOR body poll under poller B must retain request baggage without adopting poller B, got: {:?}",
        probe.lock().next_props
    );

    // (c) Default SAMPLES remote read (empty accepted_response_types) with traced AND baggage-only + worker deadline.
    for tc in [
        tc_a.clone(),
        TraceContext {
            baggage: Some("samples=baggage-only".to_string()),
            ..TraceContext::default()
        },
    ] {
        *probe.lock() = RrProbe::default();
        let samples_dl = Instant::now() + Duration::from_secs(50);
        let resp_samples = mimir_common::tracing::with_trace_context(
            tc.clone(),
            super::querier_api::route_query_request_with_context(
                Arc::clone(&module),
                make_rr_req(Vec::new()),
                Some(WorkerContext::background().with_deadline(samples_dl)),
            ),
        )
        .await;
        assert_eq!(resp_samples.status(), 200);
        assert_eq!(
            resp_samples
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/x-protobuf"),
        );
        assert!(
            !probe.lock().next_props.is_empty(),
            "buffered SAMPLES response iterates SeriesSet during dispatch"
        );
        let bytes = axum::body::to_bytes(resp_samples.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(probe.lock().select_dl, Some(samples_dl));
        assert_eq!(probe.lock().select_prop.as_ref(), Some(&tc));
    }
}

// =========================================================================
// 5. Current-thread block_on scoped-thread bridge (F16, F29)
// =========================================================================

#[tokio::test(flavor = "current_thread")]
async fn block_on_current_thread_bridge_propagates_trace_and_baggage_to_scoped_thread() {
    let caller_tid = std::thread::current().id();
    let traced = TraceContext {
        trace_id: [0x44; 16],
        span_id: [0x55; 8],
        sampled: true,
        trace_flags: 0x01,
        tracestate: Some("ct=1".to_string()),
        baggage: Some("rt=current_thread".to_string()),
        ..TraceContext::default()
    };
    let baggage_only = TraceContext {
        baggage: Some("rt=baggage-only".to_string()),
        ..TraceContext::default()
    };

    for expected in [Some(traced), Some(baggage_only), None] {
        let (worker_tid, observed) = match expected.clone() {
            Some(tc) => {
                mimir_common::tracing::with_trace_context(tc, async {
                    block_on(async {
                        (
                            std::thread::current().id(),
                            mimir_common::tracing::current_propagation_context(),
                        )
                    })
                })
                .await
            }
            None => block_on(async {
                (
                    std::thread::current().id(),
                    mimir_common::tracing::current_propagation_context(),
                )
            }),
        };
        assert_ne!(
            worker_tid, caller_tid,
            "current_thread block_on must execute on a scoped OS thread"
        );
        assert_eq!(observed, expected);
    }
}

// =========================================================================
// 6. Isolated QuerierFanOutPool reused-helper non-leaking test (F18, F29)
// =========================================================================

#[test]
fn querier_fan_out_pool_propagates_trace_and_baggage_to_reused_helper_without_leaking() {
    struct IdQuerier {
        id: usize,
        rv: Arc<BoundedRendezvous>,
        caller_tid: std::thread::ThreadId,
        helper_tid: Arc<parking_lot::Mutex<Option<std::thread::ThreadId>>>,
    }
    impl Querier for IdQuerier {
        fn select(
            &self,
            _: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> std::result::Result<(Vec<String>, Annotations), mimir_storage::series::StorageError>
        {
            self.rv.meet();
            if self.id == 1 {
                let tid = std::thread::current().id();
                assert_ne!(
                    tid, self.caller_tid,
                    "second querier must execute on mimir-querier-fanout helper thread"
                );
                *self.helper_tid.lock() = Some(tid);
            }
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> std::result::Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let pool = QuerierFanOutPool::new(1);
    let caller_tid = std::thread::current().id();

    let run_batch = |tc: Option<TraceContext>, label: &str| {
        let rv = BoundedRendezvous::new();
        let helper_tid = Arc::new(parking_lot::Mutex::new(None));
        let queriers: Vec<Box<dyn Querier>> = (0..2)
            .map(|id| {
                Box::new(IdQuerier {
                    id,
                    rv: Arc::clone(&rv),
                    caller_tid,
                    helper_tid: Arc::clone(&helper_tid),
                }) as Box<dyn Querier>
            })
            .collect();
        let invoke = || {
            let (results, _qs) = fan_out_queriers_on_pool(&pool, queriers, |q| {
                let _ = q.label_names(&LazyContext::default(), None, &[]);
                mimir_common::tracing::current_propagation_context()
            });
            results
        };
        let results = match tc {
            Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, invoke),
            None => invoke(),
        };
        rv.assert_concurrent(label);
        let htid = helper_tid.lock().expect("helper thread ran task 1");
        (results, htid)
    };

    let traced = TraceContext {
        trace_id: [0x61; 16],
        span_id: [0x62; 8],
        sampled: true,
        trace_flags: 0x01,
        tracestate: Some("fo=1".to_string()),
        baggage: Some("pool=fanout".to_string()),
        ..TraceContext::default()
    };
    let (res1, htid1) = run_batch(Some(traced.clone()), "traced fan-out batch");
    assert_eq!(res1, vec![Some(traced.clone()), Some(traced)]);

    let baggage_only = TraceContext {
        baggage: Some("pool=fanout-baggage-only".to_string()),
        ..TraceContext::default()
    };
    let (res2, htid2) = run_batch(Some(baggage_only.clone()), "baggage-only fan-out batch");
    assert_eq!(
        htid2, htid1,
        "1-helper pool must reuse the same helper thread"
    );
    assert_eq!(res2, vec![Some(baggage_only.clone()), Some(baggage_only)]);

    let (res3, htid3) = run_batch(None, "untraced fan-out batch");
    assert_eq!(
        htid3, htid1,
        "1-helper pool must reuse the same helper thread"
    );
    assert_eq!(
        res3,
        vec![None, None],
        "reused fan-out helper must not leak prior trace/baggage"
    );
}
