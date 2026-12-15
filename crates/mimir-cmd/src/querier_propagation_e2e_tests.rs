//! Cross-PR trace-context, baggage, and deadline propagation end-to-end regression tests.
//!
//! Covers:
//! - Production `WireInstrumentedIngesterQueryPool` -> loopback tonic `IngesterServer` for
//!   bounded HTTP and MQE protobuf queries, empty `x-scope-orgid`, `__only_replica__`,
//!   baggage-only propagation, and exported `IngesterClientSpan` parent ancestry.
//! - Production `BlocksStoreQueryable` -> `StoreGatewayClientFactory` -> loopback tonic
//!   `StoreGatewayServer` for bounded HTTP queries and exported client span ancestry.
//! - Exact absolute deadline + custom cause propagation into `RingContext` (including
//!   ring-first expiry preserving MQE's local timeout cause).
//! - Real `WorkerHttpHandler` and `WorkerProtobufHandler` trace precedence (worker-only,
//!   baggage-only, active-beats-worker, and absent) plus worker-vs-param deadline competition.
//! - Remote-read XOR (bounded worker deadline, captured A vs poller B, untraced None vs
//!   poller B) and default `SAMPLES` (traced + baggage-only).
//! - Current-thread `block_on` scoped-thread trace/baggage bridge.
//! - Isolated `QuerierFanOutPool` reused-helper trace/baggage non-leaking with bounded rendezvous.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::tracing::{ExportedSpan, PropagatorSet, SamplerKind, TraceContext, TracingRuntime};
use mimir_config::{LimitsConfig, MimirConfig, Overrides};
use mimir_querier::block_streaming::StreamContext;
use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics};
use mimir_querier::worker::context::WorkerContext;
use mimir_querier::worker::stream_writer::QueryResultWriter;
use mimir_querier::worker::ProtobufRequestHandler;
use mimir_ring::ring::replication_set_tracker::RingContext;
use mimir_storage::lazyquery::Queryable;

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

fn md_to_map(md: &tonic::metadata::MetadataMap) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for kv in md.iter() {
        if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv {
            if let Ok(s) = v.to_str() {
                m.insert(k.as_str().to_string(), s.to_string());
            }
        }
    }
    m
}

pub(super) struct BoundedRendezvous {
    arrived: AtomicUsize,
    met: AtomicBool,
    timed_out: AtomicBool,
}

impl BoundedRendezvous {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            arrived: AtomicUsize::new(0),
            met: AtomicBool::new(false),
            timed_out: AtomicBool::new(false),
        })
    }

    pub(super) fn meet(&self) {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if self.arrived.load(Ordering::SeqCst) >= 2 {
                self.met.store(true, Ordering::SeqCst);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        self.timed_out.store(true, Ordering::SeqCst);
    }

    pub(super) fn assert_concurrent(&self, what: &str) {
        assert!(
            !self.timed_out.load(Ordering::SeqCst),
            "{what}: participant timed out"
        );
        assert!(self.met.load(Ordering::SeqCst), "{what}");
    }
}

pub(super) fn test_module_with_queryable(q: Arc<dyn Queryable>, query_timeout: Duration) -> Arc<QuerierModule> {
    use mimir_promql::engine as classic;
    use mimir_streamingpromql::Engine as StreamingEngine;
    Arc::new(QuerierModule {
        queryable: Arc::clone(&q),
        search_queryable: Arc::clone(&q),
        ruler_queryable: Arc::clone(&q),
        request_metrics: Arc::new(RequestMetrics::new(None)),
        classic_engine: Arc::new(classic::Engine::new(classic::engine::EngineOpts::default())),
        streaming_engine: Arc::new(
            StreamingEngine::new(
                mimir_streamingpromql::EngineOptions::default(),
                mimir_streamingpromql::QueryLimits::default(),
            )
            .unwrap(),
        ),
        service: basic_service(None, None, None),
        ring: None,
        extra_services: Vec::new(),
        engine: "mimir".to_string(),
        fallback: false,
        overrides: Overrides::new(LimitsConfig::default()),
        distributor: None,
        register_query_api: true,
        register_worker_module: false,
        register_querier_ring: false,
        tenant_federation_enabled: false,
        tenant_federation_max_tenants: 0,
        label_access_control_enabled: false,
        exemplar_tenants_queried: None,
        config: Arc::new(MimirConfig::default()),
        query_timeout,
    })
}

pub(super) fn build_mqe_any_payload(expr: &str, eval_ms: i64) -> mimir_proto::prost_types::Any {
    use mimir_streamingpromql::planning::{
        core::register_core_nodes, default_query_plan_encoding_options, Node,
    };
    use mimir_streamingpromql::types::QueryTimeRange;
    use mimir_streamingpromql::{Engine as StreamingEngine, EngineOptions, QueryLimits};
    use prost::Message as _;

    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = register_core_nodes();
    });

    let engine = StreamingEngine::new(EngineOptions::default(), QueryLimits::default()).unwrap();
    let plan = engine
        .planner()
        .new_query_plan(
            expr,
            QueryTimeRange::new_instant(eval_ms),
            300_000,
            false,
            Vec::new(),
        )
        .unwrap();
    let root = plan.root.as_deref().unwrap();
    let refs: Vec<&dyn Node> = vec![root];
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &refs)
        .unwrap();
    let eval_req = mimir_proto::querierpb::EvaluateQueryRequest {
        plan: encoded.clone(),
        nodes: indices
            .into_iter()
            .map(|node_index| mimir_proto::querierpb::EvaluationNode {
                node_index,
                time_range: encoded.time_range.clone(),
            })
            .collect(),
        batch_size: 100,
        series_metadata_batch_size: 0,
        enable_per_node_annotations: false,
    };
    mimir_proto::prost_types::Any {
        type_url: "type.googleapis.com/querierpb.EvaluateQueryRequest".to_string(),
        value: eval_req.encode_to_vec(),
    }
}

pub(super) struct NoopWriter;
#[async_trait::async_trait]
impl QueryResultWriter for NoopWriter {
    async fn write(
        &self,
        _: &WorkerContext,
        _: mimir_proto::frontendv2pb::QueryResultStreamRequest,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn close(&self, _: &WorkerContext) {}
}

pub(super) struct TestNopLogger;
impl mimir_common::logging::Logger for TestNopLogger {
    fn log(&self, _: mimir_common::logging::LogLevel, _: &[(&str, &str)]) {}
}

// =========================================================================
// 1. Exact absolute deadline + custom cause propagation into RingContext (F4, F17, F19, F20)
// =========================================================================

#[test]
fn ring_context_cancelled_by_preserves_exact_absolute_deadline_and_ring_first_local_timeout_cause() {
    // Pure sync test (no Tokio watcher task): verifies exact absolute deadline forwarding
    // without duration rebasing, both orderings of two bounded inputs, and ring-first expiry
    // preserving MQE's local timeout cause.
    let base_unbounded = RingContext::background();
    let cancel_unbounded = StreamContext::background();
    assert!(ring_context_cancelled_by(&base_unbounded, cancel_unbounded)
        .deadline()
        .is_none());

    // Exact absolute deadline equality (no remaining-duration rebase drift).
    let target_dl = Instant::now() + Duration::from_secs(120);
    let cancel_bounded = StreamContext::background();
    cancel_bounded.set_deadline(target_dl);
    let derived = ring_context_cancelled_by(&base_unbounded, cancel_bounded);
    assert_eq!(
        derived.deadline(),
        Some(tokio::time::Instant::from_std(target_dl)),
        "RingContext deadline must equal the exact absolute StreamContext deadline"
    );

    // Ordering 1: base deadline < stream deadline -> base deadline wins.
    let earlier_dl = Instant::now() + Duration::from_secs(30);
    let later_dl = Instant::now() + Duration::from_secs(90);
    let (base_earlier, _c1) = base_unbounded.with_deadline(tokio::time::Instant::from_std(earlier_dl));
    let stream_later = StreamContext::background();
    stream_later.set_deadline(later_dl);
    let derived_base_wins = ring_context_cancelled_by(&base_earlier, stream_later);
    assert_eq!(
        derived_base_wins.deadline(),
        Some(tokio::time::Instant::from_std(earlier_dl))
    );

    // Ordering 2: stream deadline < base deadline -> stream deadline wins.
    let (base_later, _c2) = base_unbounded.with_deadline(tokio::time::Instant::from_std(later_dl));
    let stream_earlier = StreamContext::background();
    stream_earlier.set_deadline(earlier_dl);
    let derived_stream_wins = ring_context_cancelled_by(&base_later, stream_earlier);
    assert_eq!(
        derived_stream_wins.deadline(),
        Some(tokio::time::Instant::from_std(earlier_dl))
    );

    // F4: Ring-first expiry preserves MQE's local timeout cause even without a watcher task.
    const LOCAL_CAUSE: &str = "context deadline exceeded: query timed out";
    let local_stream = StreamContext::background();
    local_stream.set_deadline_with_cause_and_origin(
        Instant::now() + Duration::from_millis(25),
        LOCAL_CAUSE,
        1,
    );
    let ring_with_local_cause = ring_context_cancelled_by(&base_unbounded, local_stream);
    assert!(!ring_with_local_cause.is_canceled());
    std::thread::sleep(Duration::from_millis(40));
    // Ring observes its own expiry directly before any stream watcher runs.
    let cause_str = ring_with_local_cause
        .cause()
        .expect("ring must observe its own deadline expiry")
        .to_string();
    assert_eq!(
        cause_str, LOCAL_CAUSE,
        "ring-first expiry must preserve MQE's local timeout cause"
    );
}

// =========================================================================
// 2. End-to-end tonic gRPC tests through REAL WireInstrumentedIngesterQueryPool
//    and REAL BlocksStoreQueryable -> StoreGatewayClientFactory (F3, F5, F6)
// =========================================================================

#[tokio::test(flavor = "multi_thread")]
async fn production_wire_ingester_pool_and_store_gateway_e2e_propagate_headers_and_spans() {
    use futures::FutureExt as _;
    use mimir_distributor::distributor::{
        Config as DistributorConfig, Distributor, IngesterPushClient, IngesterPushPool, PushRing,
    };
    use mimir_distributor::query::{IngesterClientPool as _, MimirQueryRing};
    use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
    use mimir_proto::ingesterpb::{
        ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryRequest, ExemplarQueryResponse,
        LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest,
        LabelNamesResponse, LabelValuesCardinalityRequest, LabelValuesCardinalityResponse,
        LabelValuesRequest, LabelValuesResponse, MetricsForLabelMatchersRequest,
        MetricsForLabelMatchersResponse, MetricsMetadataRequest, MetricsMetadataResponse,
        QueryRequest as IngesterQueryRequest, QueryStreamResponse, SearchLabelNamesRequest,
        SearchLabelValuesRequest, SearchResultBatch, UserStatsRequest, UserStatsResponse,
        UsersStatsResponse,
    };
    use mimir_proto::ringpb::{Desc as RingDesc, InstanceDesc, InstanceState};
    use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
    use mimir_proto::storepb::{
        LabelNamesRequest as SgLabelNamesRequest, LabelNamesResponse as SgLabelNamesResponse,
        LabelValuesRequest as SgLabelValuesRequest, LabelValuesResponse as SgLabelValuesResponse,
        SearchLabelNamesRequest as SgSearchNamesReq, SearchLabelValuesRequest as SgSearchValsReq,
        SearchResultBatch as SgSearchResultBatch, SeriesRequest as SgSeriesRequest,
        SeriesResponse as SgSeriesResponse,
    };
    use mimir_querier::blocks_consistency_checker::BlocksConsistency;
    use mimir_querier::blocks_store_queryable::{
        BlockClients, BlocksFinder, BlocksStoreCompartment, BlocksStoreQueryContext,
        BlocksStoreQueryable, BlocksStoreSet, BlocksStoreSetResult, QueryError as StoreQueryError,
    };
    use mimir_querier::store_gateway_client::new_store_gateway_client_factory;
    use mimir_ring::kv::inmemory::InMemoryKv;
    use mimir_ring::kv::KvClient as _;
    use mimir_ring::ring::model::ring_desc_codec;
    use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
    use mimir_ring::ring::{Ring, RingSettings};
    use mimir_storage::tsdb_blocks::bucketindex::{Block as IndexBlock, Blocks, Metadata as IndexMetadata};
    use mimir_storegateway::dynamic_replication::NopDynamicReplication;
    use tokio_stream::wrappers::ReceiverStream;

    struct NoopPushPool;
    impl IngesterPushPool for NoopPushPool {
        fn get_client_for_instance<'a>(
            &'a self,
            _: &'a InstanceDesc,
        ) -> futures::future::BoxFuture<
            'a,
            std::result::Result<Arc<dyn IngesterPushClient>, Arc<dyn std::error::Error + Send + Sync>>,
        > {
            async {
                Err(Arc::new(std::io::Error::other("unused"))
                    as Arc<dyn std::error::Error + Send + Sync>)
            }
            .boxed()
        }
    }

    struct CaptureIngester {
        md_log: Arc<parking_lot::Mutex<Vec<HashMap<String, String>>>>,
    }

    #[tonic::async_trait]
    impl Ingester for CaptureIngester {
        type QueryStreamStream = ReceiverStream<std::result::Result<QueryStreamResponse, tonic::Status>>;
        type LabelNamesAndValuesStream =
            ReceiverStream<std::result::Result<LabelNamesAndValuesResponse, tonic::Status>>;
        type LabelValuesCardinalityStream =
            ReceiverStream<std::result::Result<LabelValuesCardinalityResponse, tonic::Status>>;
        type ActiveSeriesStream = ReceiverStream<std::result::Result<ActiveSeriesResponse, tonic::Status>>;
        type SearchLabelNamesStream = ReceiverStream<std::result::Result<SearchResultBatch, tonic::Status>>;
        type SearchLabelValuesStream = ReceiverStream<std::result::Result<SearchResultBatch, tonic::Status>>;

        async fn push(
            &self,
            _r: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
        ) -> std::result::Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn query_stream(
            &self,
            r: tonic::Request<IngesterQueryRequest>,
        ) -> std::result::Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
            self.md_log.lock().push(md_to_map(r.metadata()));
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            let _ = tx
                .send(Ok(QueryStreamResponse {
                    is_end_of_series_stream: true,
                    ..Default::default()
                }))
                .await;
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }
        async fn query_exemplars(
            &self,
            _r: tonic::Request<ExemplarQueryRequest>,
        ) -> std::result::Result<tonic::Response<ExemplarQueryResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn label_values(
            &self,
            _r: tonic::Request<LabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<LabelValuesResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn label_names(
            &self,
            r: tonic::Request<LabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<LabelNamesResponse>, tonic::Status> {
            self.md_log.lock().push(md_to_map(r.metadata()));
            Ok(tonic::Response::new(LabelNamesResponse::default()))
        }
        async fn user_stats(
            &self,
            _r: tonic::Request<UserStatsRequest>,
        ) -> std::result::Result<tonic::Response<UserStatsResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn all_user_stats(
            &self,
            _r: tonic::Request<UserStatsRequest>,
        ) -> std::result::Result<tonic::Response<UsersStatsResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn metrics_for_label_matchers(
            &self,
            _r: tonic::Request<MetricsForLabelMatchersRequest>,
        ) -> std::result::Result<tonic::Response<MetricsForLabelMatchersResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn metrics_metadata(
            &self,
            _r: tonic::Request<MetricsMetadataRequest>,
        ) -> std::result::Result<tonic::Response<MetricsMetadataResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn label_names_and_values(
            &self,
            _r: tonic::Request<LabelNamesAndValuesRequest>,
        ) -> std::result::Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn label_values_cardinality(
            &self,
            _r: tonic::Request<LabelValuesCardinalityRequest>,
        ) -> std::result::Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn active_series(
            &self,
            _r: tonic::Request<ActiveSeriesRequest>,
        ) -> std::result::Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn search_label_names(
            &self,
            _r: tonic::Request<SearchLabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn search_label_values(
            &self,
            _r: tonic::Request<SearchLabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    struct CaptureStoreGateway {
        md_log: Arc<parking_lot::Mutex<Vec<HashMap<String, String>>>>,
        block_id: String,
    }

    #[tonic::async_trait]
    impl StoreGateway for CaptureStoreGateway {
        type SeriesStream = ReceiverStream<std::result::Result<SgSeriesResponse, tonic::Status>>;
        type SearchLabelNamesStream =
            ReceiverStream<std::result::Result<SgSearchResultBatch, tonic::Status>>;
        type SearchLabelValuesStream =
            ReceiverStream<std::result::Result<SgSearchResultBatch, tonic::Status>>;

        async fn series(
            &self,
            r: tonic::Request<SgSeriesRequest>,
        ) -> std::result::Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
            self.md_log.lock().push(md_to_map(r.metadata()));
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            let _ = tx
                .send(Ok(SgSeriesResponse {
                    result: Some(mimir_proto::storepb::series_response::Result::ResponseHints(
                        mimir_proto::storepb::SeriesResponseHints {
                            queried_blocks: vec![mimir_proto::storepb::Block {
                                id: self.block_id.clone(),
                            }],
                        },
                    )),
                }))
                .await;
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }
        async fn label_names(
            &self,
            r: tonic::Request<SgLabelNamesRequest>,
        ) -> std::result::Result<tonic::Response<SgLabelNamesResponse>, tonic::Status> {
            self.md_log.lock().push(md_to_map(r.metadata()));
            Ok(tonic::Response::new(SgLabelNamesResponse {
                names: vec!["__name__".to_string()],
                warnings: Vec::new(),
                response_hints: None,
            }))
        }
        async fn label_values(
            &self,
            _r: tonic::Request<SgLabelValuesRequest>,
        ) -> std::result::Result<tonic::Response<SgLabelValuesResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn search_label_names(
            &self,
            _r: tonic::Request<SgSearchNamesReq>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
        async fn search_label_values(
            &self,
            _r: tonic::Request<SgSearchValsReq>,
        ) -> std::result::Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
            Err(tonic::Status::unimplemented("unused"))
        }
    }

    // Boot real loopback Ingester and StoreGateway tonic servers.
    let ing_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ing_addr = ing_listener.local_addr().unwrap();
    let ing_md_log = Arc::new(parking_lot::Mutex::new(Vec::<HashMap<String, String>>::new()));
    let ing_srv = tokio::spawn({
        let ing_md_log = Arc::clone(&ing_md_log);
        async move {
            let _ = tonic::transport::Server::builder()
                .add_service(IngesterServer::new(CaptureIngester { md_log: ing_md_log }))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(ing_listener))
                .await;
        }
    });

    let block_id = ulid::Ulid::from_parts(1000, 1);
    let sg_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sg_addr = sg_listener.local_addr().unwrap();
    let sg_md_log = Arc::new(parking_lot::Mutex::new(Vec::<HashMap<String, String>>::new()));
    let sg_srv = tokio::spawn({
        let sg_md_log = Arc::clone(&sg_md_log);
        let block_id_str = block_id.to_string();
        async move {
            let _ = tonic::transport::Server::builder()
                .add_service(StoreGatewayServer::new(CaptureStoreGateway {
                    md_log: sg_md_log,
                    block_id: block_id_str,
                }))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(sg_listener))
                .await;
        }
    });

    // Shared hermetic TracingRuntime with all 3 propagators (W3C, Baggage, Jaeger) + span capture.
    let exported_spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
    let spans_cap = Arc::clone(&exported_spans);
    let tracing_rt = Arc::new(TracingRuntime {
        enabled: true,
        service_name: "mimir-querier".to_string(),
        propagators: PropagatorSet::default(),
        sampler: SamplerKind::ParentBasedAlwaysOn,
        resource_attributes: Vec::new(),
        exporter: Some(Arc::new(move |s| spans_cap.lock().push(s))),
    });

    // Build real Ring with 1 ACTIVE ingester pointing at ing_addr (so available_replicas == 1).
    let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let mut ring_desc = RingDesc::default();
    ring_desc.ingesters.insert(
        "ing-1".to_string(),
        InstanceDesc {
            addr: ing_addr.to_string(),
            timestamp: now_sec,
            state: InstanceState::Active as i32,
            tokens: vec![1, 100, 200],
            zone: "zone-a".to_string(),
            registered_timestamp: now_sec,
            ..Default::default()
        },
    );
    kv.cas(
        "ring",
        Box::new(move |_| Ok(mimir_ring::kv::CasOutcome::Update(Box::new(ring_desc.clone())))),
    )
    .await
    .unwrap();
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        "ingester",
        "ring",
        kv,
        Arc::new(DefaultReplicationStrategy),
        None,
    )
    .unwrap();
    let ring_svc = Arc::clone(&ring).into_service();
    {
        use mimir_common::services::{Service as _, ServiceContext};
        ring_svc
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        ring_svc.await_running().await.unwrap();
    }

    // Build REAL WireInstrumentedIngesterQueryPool (with test tracing_override).
    let reg = Registry::new();
    let op_metrics = register_querier_operational_metrics(&reg, None, false).unwrap();
    let mut ing_cfg = mimir_config::IngesterClientConfig::default();
    ing_cfg.grpc_client_config.cluster_validation.label = "prod-cluster".to_string();
    let wire_pool = Arc::new(
        WireInstrumentedIngesterQueryPool::new(&ing_cfg, Arc::clone(&op_metrics.ingester_client))
            .unwrap()
            .with_tracing_override(Arc::clone(&tracing_rt)),
    );
    let wire_pool_dyn: Arc<dyn mimir_distributor::query::IngesterClientPool> =
        Arc::clone(&wire_pool) as _;

    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let push_ring: Arc<dyn PushRing> = ring.clone();
    let mut dist_builder = Distributor::builder(
        DistributorConfig::default(),
        Arc::clone(&overrides),
        push_ring,
        Arc::new(NoopPushPool),
    );
    dist_builder.query_ring = Some(Arc::new(MimirQueryRing::new(Arc::clone(&ring))));
    dist_builder.query_client_pool = Some(Arc::clone(&wire_pool_dyn));
    let distributor = Arc::new(dist_builder.build());

    // Build REAL BlocksStoreQueryable backed by real StoreGatewayClientFactory -> loopback StoreGatewayServer.
    struct OneBlockFinder(ulid::Ulid);
    impl BlocksFinder for OneBlockFinder {
        fn get_blocks(
            &self,
            _ctx: &BlocksStoreQueryContext,
            _user_id: &str,
            min_t: i64,
            max_t: i64,
        ) -> std::result::Result<(Blocks, Option<IndexMetadata>), StoreQueryError> {
            Ok((
                Blocks(vec![IndexBlock {
                    id: self.0,
                    min_time: min_t.min(0),
                    max_time: max_t.max(i64::MAX / 2),
                    ..Default::default()
                }]),
                None,
            ))
        }
    }
    struct OneStoreSet {
        client: Arc<dyn mimir_querier::blocks_store_queryable::BlocksStoreClient>,
        block_id: ulid::Ulid,
    }
    impl BlocksStoreSet for OneStoreSet {
        fn get_clients_for(
            &self,
            _user_id: &str,
            _blocks: &Blocks,
            _exclude: &HashMap<ulid::Ulid, Vec<String>>,
        ) -> BlocksStoreSetResult {
            let clients: BlockClients = vec![(Arc::clone(&self.client), vec![vec![self.block_id]])];
            Ok(clients)
        }
    }
    let sg_factory = new_store_gateway_client_factory(
        mimir_proto::grpcclient::Config {
            cluster_validation_label: "prod-cluster".to_string(),
            ..Default::default()
        },
        None,
        None,
    )
    .with_tracing_override(Arc::clone(&tracing_rt));
    let sg_client = sg_factory
        .from_instance(&InstanceDesc {
            addr: sg_addr.to_string(),
            zone: "zone-a".to_string(),
            ..Default::default()
        })
        .unwrap();
    let store_queryable: Arc<dyn Queryable> = Arc::new(
        BlocksStoreQueryable::new(
            vec![BlocksStoreCompartment::from_arcs(
                Arc::new(OneBlockFinder(block_id)),
                Arc::new(OneStoreSet {
                    client: Arc::new(RemoteStoreClient {
                        inner: sg_client,
                        remote_address: sg_addr.to_string(),
                        remote_zone: "zone-a".to_string(),
                    }),
                    block_id,
                }),
            )],
            MimirConfig::default().compartments,
            Arc::new(NopDynamicReplication::new(1)),
            Arc::new(BlocksConsistency::new(Duration::ZERO, None)),
            Arc::new(|_: &str| Duration::ZERO),
            Duration::ZERO,
            256,
            None,
        )
        .unwrap(),
    );

    // Wire REAL production query plane with WireInstrumentedIngesterQueryPool + real BlocksStoreQueryable!
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(b"querier:\n  query_store_after: 0s\n", false)
        .unwrap();
    let planner = querier_query_planner(&cfg, &reg).unwrap();
    let plane = new_query_plane_with_ops(
        &cfg,
        &overrides,
        Some(&distributor),
        Arc::clone(&store_queryable),
        planner,
        None,
        &reg,
        Some(QuerierModuleOps {
            metrics: op_metrics,
            ingester_pool: Some(Arc::clone(&wire_pool_dyn)),
        }),
    )
    .unwrap();
    let module = test_module_with_queryable(Arc::clone(&plane.queryable), Duration::from_secs(120));

    let req_tc = TraceContext {
        trace_id: [0xab; 16],
        span_id: [0xcd; 8],
        sampled: true,
        trace_flags: 0x01,
        remote: false,
        jaeger_debug_id: None,
        tracestate: Some("k=v".to_string()),
        baggage: Some("env=staging,tier=hot".to_string()),
    };

    // (a) Bounded HTTP /api/v1/query through REAL WireInstrumentedIngesterQueryPool & StoreGateway!
    let eval_sec = now_sec;
    let http_resp = mimir_common::tracing::with_trace_context(
        req_tc.clone(),
        super::querier_api::serve_query_http(
            Arc::clone(&module),
            &mimir_proto::httpgrpcpb::HttpRequest {
                method: "GET".to_string(),
                url: format!("/prometheus/api/v1/query?query=up&time={eval_sec}&timeout=45s"),
                headers: vec![mimir_proto::httpgrpcpb::Header {
                    key: "X-Scope-OrgID".to_string(),
                    values: vec!["tenant-a".to_string()],
                }],
                body: bytes::Bytes::new(),
            },
        ),
    )
    .await;
    assert_eq!(http_resp.code, 200, "{}", String::from_utf8_lossy(&http_resp.body));

    // Verify ACTUAL outbound gRPC headers received by loopback IngesterServer!
    let ing_md = {
        let log = ing_md_log.lock();
        assert!(!log.is_empty(), "IngesterServer must receive QueryStream RPC");
        log.last().unwrap().clone()
    };
    let ing_timeout = parse_grpc_timeout(
        ing_md
            .get("grpc-timeout")
            .expect("WireInstrumentedIngesterQueryPool MUST send grpc-timeout"),
    );
    assert!(
        ing_timeout > Duration::from_secs(20) && ing_timeout <= Duration::from_secs(46),
        "unexpected ingester grpc-timeout: {ing_timeout:?}"
    );
    assert_eq!(ing_md.get("x-scope-orgid").map(String::as_str), Some("tenant-a"));
    assert_eq!(ing_md.get("x-cluster").map(String::as_str), Some("prod-cluster"));
    // Classic ring (ingest_storage_enabled=false) does not set available_replicas; __only_replica__
    // injection when available_replicas == 1 is asserted in (b) below via context_with_available_replicas.
    assert_eq!(ing_md.get("tracestate").map(String::as_str), Some("k=v"));
    assert_eq!(
        ing_md.get("baggage").map(String::as_str),
        Some("env=staging,tier=hot")
    );
    let ing_wire_tp = mimir_common::tracing::parse_traceparent(
        ing_md
            .get("traceparent")
            .expect("WireInstrumentedIngesterQueryPool MUST inject traceparent"),
    )
    .expect("valid traceparent");
    assert_eq!(ing_wire_tp.trace_id, req_tc.trace_id);
    assert_ne!(ing_wire_tp.span_id, req_tc.span_id, "client RPC must start a child span");
    let ing_uber = ing_md
        .get("uber-trace-id")
        .expect("WireInstrumentedIngesterQueryPool MUST inject uber-trace-id");
    assert!(
        ing_uber.contains(&ing_wire_tp.span_id_hex()),
        "uber-trace-id {ing_uber} must match child span {}",
        ing_wire_tp.span_id_hex()
    );
    {
        let spans = exported_spans.lock();
        let matching: Vec<_> = spans
            .iter()
            .filter(|s| {
                s.name == "cortex.Ingester/QueryStream"
                    && s.trace_id == req_tc.trace_id
                    && s.span_id == ing_wire_tp.span_id
                    && s.parent_span_id == Some(req_tc.span_id)
            })
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "WireInstrumentedIngesterQueryPool must export exactly one QueryStream CLIENT span"
        );
        let span = matching[0];
        assert_eq!(span.kind, 3, "QueryStream span must be SPAN_KIND_CLIENT");
        assert!(!span.status_error, "clean empty QueryStream must NOT export error status");
        assert!(
            span.attributes.iter().any(|a| {
                a.key == "rpc.response.status_code"
                    && matches!(
                        &a.value,
                        mimir_common::tracing::SpanAttrValue::String(v) if v == "OK"
                    )
            }),
            "clean empty QueryStream span must record rpc.response.status_code == OK, got: {:?}",
            span.attributes
        );
    }

    // Verify ACTUAL outbound gRPC headers received by loopback StoreGatewayServer!
    let sg_md = {
        let log = sg_md_log.lock();
        assert!(!log.is_empty(), "StoreGatewayServer must receive Series RPC");
        log.last().unwrap().clone()
    };
    let sg_timeout = parse_grpc_timeout(
        sg_md
            .get("grpc-timeout")
            .expect("StoreGateway client MUST receive grpc-timeout from bounded HTTP query"),
    );
    assert!(
        sg_timeout > Duration::from_secs(20) && sg_timeout <= Duration::from_secs(46),
        "unexpected store-gateway grpc-timeout: {sg_timeout:?}"
    );
    assert_eq!(sg_md.get("tracestate").map(String::as_str), Some("k=v"));
    assert_eq!(
        sg_md.get("baggage").map(String::as_str),
        Some("env=staging,tier=hot")
    );
    let sg_wire_tp = mimir_common::tracing::parse_traceparent(
        sg_md
            .get("traceparent")
            .expect("StoreGateway client MUST receive traceparent"),
    )
    .expect("valid store-gateway traceparent");
    assert_eq!(sg_wire_tp.trace_id, req_tc.trace_id);
    assert_ne!(sg_wire_tp.span_id, req_tc.span_id);
    assert!(
        exported_spans.lock().iter().any(|s| {
            s.name == "gatewaypb.StoreGateway/Series"
                && s.trace_id == req_tc.trace_id
                && s.span_id == sg_wire_tp.span_id
                && s.parent_span_id == Some(req_tc.span_id)
        }),
        "StoreGateway client must export child span with request parent_span_id"
    );

    // (b) Empty x-scope-orgid (""), __only_replica__: true (available_replicas == 1),
    //     grpc-timeout, AND baggage-only request through WireInstrumentedIngesterQueryPool!
    let inst = InstanceDesc {
        addr: ing_addr.to_string(),
        zone: "zone-a".to_string(),
        ..Default::default()
    };
    let wire_client = wire_pool.get_client_for_instance(&inst).await.unwrap();
    let single_replica_ctx = mimir_ring::ring::replication_set::context_with_available_replicas(
        &RingContext::background(),
        1,
    );
    let (empty_org_ctx, _c_empty) = single_replica_ctx.with_timeout(Duration::from_secs(33));
    let baggage_only_tc = TraceContext {
        baggage: Some("fed=empty-segment".to_string()),
        ..TraceContext::default()
    };
    mimir_common::tracing::with_trace_context(baggage_only_tc, async {
        wire_client
            .label_names(&empty_org_ctx, "", &LabelNamesRequest::default())
            .await
            .unwrap();
    })
    .await;
    let empty_md = ing_md_log.lock().last().unwrap().clone();
    assert_eq!(
        empty_md.get("x-scope-orgid").map(String::as_str),
        Some(""),
        "WireInstrumentedIngesterQueryPool MUST send empty x-scope-orgid (\"\") matching Go dskit/user/grpc.go:46"
    );
    assert_eq!(
        empty_md.get("__only_replica__").map(String::as_str),
        Some("true"),
        "WireInstrumentedIngesterQueryPool MUST inject __only_replica__: true when available_replicas == 1"
    );
    assert_eq!(
        empty_md.get("baggage").map(String::as_str),
        Some("fed=empty-segment"),
        "baggage-only propagation must survive WireInstrumentedIngesterQueryPool"
    );
    let empty_timeout = parse_grpc_timeout(
        empty_md
            .get("grpc-timeout")
            .expect("empty-org RPC must carry grpc-timeout"),
    );
    assert!(
        empty_timeout > Duration::from_secs(15) && empty_timeout <= Duration::from_secs(34),
        "unexpected empty-org grpc-timeout: {empty_timeout:?}"
    );

    // (c) Bounded MQE protobuf query through REAL WorkerProtobufHandler -> Dispatcher ->
    //     DistributorAdapter -> WireInstrumentedIngesterQueryPool -> loopback IngesterServer!
    let mqe_tc = TraceContext {
        trace_id: [0x22; 16],
        span_id: [0x33; 8],
        sampled: true,
        trace_flags: 0x01,
        remote: false,
        jaeger_debug_id: None,
        tracestate: Some("mqe=1".to_string()),
        baggage: Some("engine=mqe".to_string()),
    };
    let dispatcher = Arc::new(
        Dispatcher::new(
            Some(Arc::clone(&module.streaming_engine)),
            Some(Arc::clone(&plane.queryable)),
            Arc::new(RequestMetrics::new(None)),
            Arc::new(ServerMetrics::new(None, "cortex")),
            Arc::new(mimir_common::propagation::NoopExtractor),
            Arc::new(TestNopLogger),
        )
        .with_query_timeout(Duration::from_secs(55)),
    );
    let pb_handler = WorkerProtobufHandler { dispatcher };
    let mqe_payload = build_mqe_any_payload("up", eval_sec * 1000);
    let mqe_worker_ctx = WorkerContext::background()
        .with_org_id("tenant-mqe")
        .with_trace_context(mqe_tc.clone())
        .with_timeout(Duration::from_secs(120));
    ing_md_log.lock().clear();
    pb_handler
        .handle_protobuf(
            &mqe_worker_ctx,
            Some(&mqe_payload),
            mimir_common::propagation::MapCarrier::new(),
            Arc::new(NoopWriter),
        )
        .await;
    let mqe_ing_md = {
        let log = ing_md_log.lock();
        assert!(!log.is_empty(), "MQE protobuf query must hit loopback IngesterServer");
        log.last().unwrap().clone()
    };
    let mqe_timeout = parse_grpc_timeout(
        mqe_ing_md
            .get("grpc-timeout")
            .expect("MQE query through WireInstrumentedIngesterQueryPool MUST send grpc-timeout"),
    );
    assert!(
        mqe_timeout > Duration::from_secs(25) && mqe_timeout <= Duration::from_secs(56),
        "unexpected MQE ingester grpc-timeout: {mqe_timeout:?}"
    );
    assert_eq!(mqe_ing_md.get("x-scope-orgid").map(String::as_str), Some("tenant-mqe"));
    assert_eq!(mqe_ing_md.get("tracestate").map(String::as_str), Some("mqe=1"));
    assert_eq!(mqe_ing_md.get("baggage").map(String::as_str), Some("engine=mqe"));
    let mqe_wire_tp = mimir_common::tracing::parse_traceparent(
        mqe_ing_md
            .get("traceparent")
            .expect("MQE query MUST inject traceparent"),
    )
    .expect("valid MQE traceparent");
    assert_eq!(mqe_wire_tp.trace_id, mqe_tc.trace_id);
    assert_ne!(mqe_wire_tp.span_id, mqe_tc.span_id);
    {
        let spans = exported_spans.lock();
        let matching: Vec<_> = spans
            .iter()
            .filter(|s| {
                s.name == "cortex.Ingester/QueryStream"
                    && s.trace_id == mqe_tc.trace_id
                    && s.span_id == mqe_wire_tp.span_id
                    && s.parent_span_id == Some(mqe_tc.span_id)
            })
            .collect();
        assert_eq!(
            matching.len(),
            1,
            "MQE QueryStream must export exactly one CLIENT span with worker trace parent"
        );
        let span = matching[0];
        assert_eq!(span.kind, 3, "MQE QueryStream span must be SPAN_KIND_CLIENT");
        assert!(!span.status_error, "clean empty MQE QueryStream must NOT export error status");
        assert!(
            span.attributes.iter().any(|a| {
                a.key == "rpc.response.status_code"
                    && matches!(
                        &a.value,
                        mimir_common::tracing::SpanAttrValue::String(v) if v == "OK"
                    )
            }),
            "clean empty MQE QueryStream span must record rpc.response.status_code == OK, got: {:?}",
            span.attributes
        );
    }

    // Separate abandoned-before-EOS case: opening a QueryStream and dropping it without reading
    // EOS/EOF must still export a CANCELLED error CLIENT span.
    exported_spans.lock().clear();
    let drop_tc = TraceContext {
        trace_id: [0x99; 16],
        span_id: [0x88; 8],
        sampled: true,
        trace_flags: 0x01,
        ..TraceContext::default()
    };
    {
        let stream = mimir_common::tracing::with_trace_context(
            drop_tc.clone(),
            wire_client.query_stream(
                &RingContext::background(),
                "tenant-drop",
                &IngesterQueryRequest::default(),
            ),
        )
        .await
        .expect("query_stream open must succeed");
        drop(stream);
    }
    {
        let spans = exported_spans.lock();
        let matching: Vec<_> = spans
            .iter()
            .filter(|s| {
                s.name == "cortex.Ingester/QueryStream"
                    && s.trace_id == drop_tc.trace_id
                    && s.parent_span_id == Some(drop_tc.span_id)
            })
            .collect();
        assert_eq!(matching.len(), 1, "dropped-before-EOS QueryStream must export one CLIENT span");
        assert_eq!(matching[0].kind, 3);
        assert!(matching[0].status_error, "dropped-before-EOS QueryStream must export error status");
        assert!(
            matching[0].attributes.iter().any(|a| {
                a.key == "rpc.response.status_code"
                    && matches!(
                        &a.value,
                        mimir_common::tracing::SpanAttrValue::String(v) if v == "CANCELLED"
                    )
            }),
            "dropped-before-EOS QueryStream must record CANCELLED, got: {:?}",
            matching[0].attributes
        );
    }

    // Cleanup background servers & ring service.
    {
        use mimir_common::services::Service as _;
        ring_svc.stop_async();
        let _ = ring_svc.await_terminated().await;
    }
    ing_srv.abort();
    sg_srv.abort();
}

