//! End-to-end regression tests for the querier's ingester and store-gateway stream lifecycle.
//!
//! Real tonic gRPC servers (ingester and store-gateway) count their open response streams; the
//! real querier wiring (HTTP API -> engines -> MultiQuerier -> distributor / blocks-store
//! queryables -> gRPC clients) runs against them, and every way a query can end must leave
//! zero open server-side streams.

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use mimir_config::LimitsConfig;
use mimir_distributor::distributor_test_support::{prepare, PrepConfig};
use mimir_distributor::query::{DistributorQuery, QueryConfig, QueryLimits, QueryRing};
use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
use mimir_querier::blocks_consistency_checker::BlocksConsistency;
use mimir_querier::blocks_store_queryable::BlocksFinder;
use mimir_querier::worker::context::WorkerContext;
use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet};
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks, Metadata};
use tokio_stream::wrappers::ReceiverStream;

use super::*;

const TENANT: &str = "soak-tenant";
const NAME_LABEL: &str = "__name__";
const FAILING_METRIC: &str = "failing_metric";
const KNOWN_METRICS: [&str; 3] = ["soak_gauge", "soak_requests_total", FAILING_METRIC];

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Counts an open RPC; dropping the response stream (completion, client RST_STREAM, server
/// shutdown) releases it.
struct OpenStream(Arc<AtomicUsize>);

impl OpenStream {
    fn enter(counter: &Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(counter))
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct TrackedStream<T> {
    rx: ReceiverStream<Result<T, tonic::Status>>,
    _open: OpenStream,
}

impl<T> tokio_stream::Stream for TrackedStream<T> {
    type Item = Result<T, tonic::Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.rx).poll_next(cx)
    }
}

fn tracked<T: Send + 'static>(
    counter: &Arc<AtomicUsize>,
    messages: Vec<Result<T, tonic::Status>>,
    delay: Duration,
    hold_open: bool,
) -> TrackedStream<T> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        for message in messages {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let failed = message.is_err();
            if tx.send(message).await.is_err() || failed {
                return;
            }
        }
        if hold_open {
            tx.closed().await;
        }
    });
    TrackedStream {
        rx: ReceiverStream::new(rx),
        _open: OpenStream::enter(counter),
    }
}

/// How a fake server answers one streaming query.
#[derive(Clone)]
struct Behavior {
    series_per_metric: usize,
    /// Delay before each message after the first; the stream is backpressured by a one-slot
    /// channel, so a slow reader stalls the server.
    message_delay: Duration,
    /// Keep the stream open after the last message instead of finishing it.
    hold_open: bool,
}

impl Behavior {
    fn fast() -> Self {
        Self {
            series_per_metric: 8,
            message_delay: Duration::ZERO,
            hold_open: false,
        }
    }

    fn slow() -> Self {
        Self {
            series_per_metric: 200,
            message_delay: Duration::from_secs(10),
            hold_open: true,
        }
    }
}

fn series_labels(metric: &str, i: usize) -> Vec<(String, String)> {
    vec![
        (NAME_LABEL.to_string(), metric.to_string()),
        ("i".to_string(), format!("{i:03}")),
    ]
}

fn requested_metrics<'a>(
    names: impl Iterator<Item = (&'a str, bool, &'a str)>,
) -> Vec<&'static str> {
    let mut metrics: Vec<&'static str> = KNOWN_METRICS.to_vec();
    for (name, equal, value) in names {
        if name == NAME_LABEL && equal {
            metrics.retain(|metric| *metric == value);
        }
    }
    metrics
}

fn xor_samples(now: i64, count: usize) -> (i64, i64, Vec<u8>) {
    let mut chunk =
        mimir_storage::chunk::new_for_encoding(mimir_storage::chunk::Encoding::PrometheusXorChunk)
            .unwrap();
    let start = now - (count as i64) * 1_000;
    for k in 0..count {
        chunk
            .add(mimir_storage::chunk::SamplePair {
                timestamp: start + (k as i64 + 1) * 1_000,
                value: k as f64,
            })
            .unwrap();
    }
    (start + 1_000, now, chunk.marshal().unwrap())
}

// ---------------------------------------------------------------------------------------------
// Fake ingester
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct IngesterProbe {
    open: Arc<AtomicUsize>,
    started: Arc<AtomicUsize>,
    behavior: Arc<parking_lot::Mutex<Behavior>>,
}

impl IngesterProbe {
    fn new() -> Self {
        Self {
            open: Arc::new(AtomicUsize::new(0)),
            started: Arc::new(AtomicUsize::new(0)),
            behavior: Arc::new(parking_lot::Mutex::new(Behavior::fast())),
        }
    }

    fn set(&self, behavior: Behavior) {
        *self.behavior.lock() = behavior;
    }
}

struct FakeIngester(IngesterProbe);

type BoxedStream<T> =
    Pin<Box<dyn tokio_stream::Stream<Item = Result<T, tonic::Status>> + Send + 'static>>;

fn unimplemented<T>() -> Result<tonic::Response<T>, tonic::Status> {
    Err(tonic::Status::unimplemented(
        "not used by the stream lifecycle tests",
    ))
}

#[tonic::async_trait]
impl Ingester for FakeIngester {
    async fn push(
        &self,
        _request: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
    ) -> Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status> {
        unimplemented()
    }

    type QueryStreamStream = TrackedStream<mimir_proto::ingesterpb::QueryStreamResponse>;

    async fn query_stream(
        &self,
        request: tonic::Request<mimir_proto::ingesterpb::QueryRequest>,
    ) -> Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
        use mimir_proto::ingesterpb::{
            Chunk, QueryStreamResponse, QueryStreamSeries, QueryStreamSeriesChunks,
        };
        let probe = &self.0;
        let behavior = probe.behavior.lock().clone();
        let request = request.into_inner();
        let metrics = requested_metrics(
            request
                .matchers
                .iter()
                .map(|m| (m.name.as_str(), m.r#type == 0, m.value.as_str())),
        );
        let now = now_ms();
        let (min_t, max_t, data) = xor_samples(now, 10);

        let mut headers = Vec::new();
        let mut chunk_messages = Vec::new();
        let mut index = 0u64;
        for metric in metrics {
            for i in 0..behavior.series_per_metric {
                headers.push(QueryStreamSeries {
                    labels: series_labels(metric, i)
                        .into_iter()
                        .map(|(name, value)| {
                            mimir_proto::cortexpb::LabelPair::from_strs(name, value)
                        })
                        .collect(),
                    chunk_count: 1,
                });
                chunk_messages.push((metric, index, data.clone()));
                index += 1;
            }
        }
        let mut messages = vec![Ok(QueryStreamResponse {
            streaming_series: headers,
            ..Default::default()
        })];
        messages.push(Ok(QueryStreamResponse {
            is_end_of_series_stream: true,
            ..Default::default()
        }));
        for (n, (metric, series_index, data)) in chunk_messages.into_iter().enumerate() {
            if metric == FAILING_METRIC && n > 0 {
                messages.push(Err(tonic::Status::internal("injected ingester failure")));
                break;
            }
            messages.push(Ok(QueryStreamResponse {
                streaming_series_chunks: vec![QueryStreamSeriesChunks {
                    series_index,
                    chunks: vec![Chunk {
                        start_timestamp_ms: min_t,
                        end_timestamp_ms: max_t,
                        encoding: mimir_storage::chunk::Encoding::PrometheusXorChunk as i32,
                        data: data.into(),
                    }],
                }],
                ..Default::default()
            }));
        }
        probe.started.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(tracked(
            &probe.open,
            messages,
            behavior.message_delay,
            behavior.hold_open,
        )))
    }

    async fn query_exemplars(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::ExemplarQueryRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::ExemplarQueryResponse>, tonic::Status>
    {
        unimplemented()
    }

    async fn label_values(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::LabelValuesRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelValuesResponse>, tonic::Status> {
        unimplemented()
    }

    async fn label_names(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::LabelNamesRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::LabelNamesResponse>, tonic::Status> {
        unimplemented()
    }

    async fn user_stats(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::UserStatsResponse>, tonic::Status> {
        unimplemented()
    }

    async fn all_user_stats(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::UserStatsRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::UsersStatsResponse>, tonic::Status> {
        unimplemented()
    }

    async fn metrics_for_label_matchers(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::MetricsForLabelMatchersRequest>,
    ) -> Result<
        tonic::Response<mimir_proto::ingesterpb::MetricsForLabelMatchersResponse>,
        tonic::Status,
    > {
        unimplemented()
    }

    async fn metrics_metadata(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::MetricsMetadataRequest>,
    ) -> Result<tonic::Response<mimir_proto::ingesterpb::MetricsMetadataResponse>, tonic::Status>
    {
        unimplemented()
    }

    type LabelNamesAndValuesStream =
        BoxedStream<mimir_proto::ingesterpb::LabelNamesAndValuesResponse>;

    async fn label_names_and_values(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::LabelNamesAndValuesRequest>,
    ) -> Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status> {
        unimplemented()
    }

    type LabelValuesCardinalityStream =
        BoxedStream<mimir_proto::ingesterpb::LabelValuesCardinalityResponse>;

    async fn label_values_cardinality(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::LabelValuesCardinalityRequest>,
    ) -> Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status> {
        unimplemented()
    }

    type ActiveSeriesStream = BoxedStream<mimir_proto::ingesterpb::ActiveSeriesResponse>;

    async fn active_series(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::ActiveSeriesRequest>,
    ) -> Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
        unimplemented()
    }

    type SearchLabelNamesStream = BoxedStream<mimir_proto::ingesterpb::SearchResultBatch>;

    async fn search_label_names(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::SearchLabelNamesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
        unimplemented()
    }

    type SearchLabelValuesStream = BoxedStream<mimir_proto::ingesterpb::SearchResultBatch>;

    async fn search_label_values(
        &self,
        _request: tonic::Request<mimir_proto::ingesterpb::SearchLabelValuesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
        unimplemented()
    }
}

async fn serve_ingester(service: impl Ingester) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(
                IngesterServer::new(service)
                    .max_decoding_message_size(usize::MAX)
                    .max_encoding_message_size(usize::MAX),
            )
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    addr
}

// ---------------------------------------------------------------------------------------------
// Fake store-gateway
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct StoreGatewayProbe {
    open: Arc<AtomicUsize>,
    started: Arc<AtomicUsize>,
    behavior: Arc<parking_lot::Mutex<Behavior>>,
    block: ulid::Ulid,
}

impl StoreGatewayProbe {
    fn new() -> Self {
        Self {
            open: Arc::new(AtomicUsize::new(0)),
            started: Arc::new(AtomicUsize::new(0)),
            behavior: Arc::new(parking_lot::Mutex::new(Behavior::fast())),
            block: ulid::Ulid::from_parts(1, 7),
        }
    }

    fn set(&self, behavior: Behavior) {
        *self.behavior.lock() = behavior;
    }
}

struct FakeStoreGateway(StoreGatewayProbe);

#[tonic::async_trait]
impl StoreGateway for FakeStoreGateway {
    type SeriesStream = TrackedStream<mimir_proto::storepb::SeriesResponse>;

    async fn series(
        &self,
        request: tonic::Request<mimir_proto::storepb::SeriesRequest>,
    ) -> Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
        use mimir_proto::storepb::{
            series_response::Result as Reply, AggrChunk, Chunk as PbChunk, SeriesResponse,
            SeriesResponseHints, StreamingChunks, StreamingChunksBatch, StreamingChunksEstimate,
            StreamingSeries, StreamingSeriesBatch,
        };
        let probe = &self.0;
        let behavior = probe.behavior.lock().clone();
        let request = request.into_inner();
        let metrics = requested_metrics(request.matchers.iter().map(|m| {
            (
                m.name.as_str(),
                m.r#type == mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
                m.value.as_str(),
            )
        }));
        let (min_t, max_t, data) = xor_samples(now_ms(), 10);
        let reply = |result| {
            Ok(SeriesResponse {
                result: Some(result),
            })
        };

        let mut series = Vec::new();
        for metric in &metrics {
            for i in 0..behavior.series_per_metric {
                series.push(series_labels(metric, i));
            }
        }
        let mut messages = vec![
            reply(Reply::ResponseHints(SeriesResponseHints {
                queried_blocks: vec![mimir_proto::storepb::Block {
                    id: probe.block.to_string(),
                }],
            })),
            reply(Reply::StreamingSeries(StreamingSeriesBatch {
                series: series
                    .iter()
                    .map(|labels| StreamingSeries {
                        labels: labels
                            .iter()
                            .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                                name: name.clone(),
                                value: value.clone(),
                            })
                            .collect(),
                    })
                    .collect(),
                is_end_of_series_stream: true,
            })),
            reply(Reply::StreamingChunksEstimate(StreamingChunksEstimate {
                estimated_chunk_count: series.len() as u64,
            })),
        ];
        for (index, labels) in series.iter().enumerate() {
            if labels[0].1 == FAILING_METRIC && index > 0 {
                messages.push(Err(tonic::Status::internal(
                    "injected store-gateway failure",
                )));
                break;
            }
            messages.push(reply(Reply::StreamingChunks(StreamingChunksBatch {
                series: vec![StreamingChunks {
                    series_index: index as u64,
                    chunks: vec![AggrChunk {
                        min_time: min_t,
                        max_time: max_t,
                        raw: PbChunk {
                            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
                            data: data.clone().into(),
                        },
                    }],
                }],
            })));
        }
        probe.started.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(tracked(
            &probe.open,
            messages,
            behavior.message_delay,
            behavior.hold_open,
        )))
    }

    async fn label_names(
        &self,
        _request: tonic::Request<mimir_proto::storepb::LabelNamesRequest>,
    ) -> Result<tonic::Response<mimir_proto::storepb::LabelNamesResponse>, tonic::Status> {
        unimplemented()
    }

    async fn label_values(
        &self,
        _request: tonic::Request<mimir_proto::storepb::LabelValuesRequest>,
    ) -> Result<tonic::Response<mimir_proto::storepb::LabelValuesResponse>, tonic::Status> {
        unimplemented()
    }

    type SearchLabelNamesStream = BoxedStream<mimir_proto::storepb::SearchResultBatch>;

    async fn search_label_names(
        &self,
        _request: tonic::Request<mimir_proto::storepb::SearchLabelNamesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
        unimplemented()
    }

    type SearchLabelValuesStream = BoxedStream<mimir_proto::storepb::SearchResultBatch>;

    async fn search_label_values(
        &self,
        _request: tonic::Request<mimir_proto::storepb::SearchLabelValuesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
        unimplemented()
    }
}

async fn serve_store_gateway(service: impl StoreGateway) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(
                StoreGatewayServer::new(service)
                    .max_decoding_message_size(usize::MAX)
                    .max_encoding_message_size(usize::MAX),
            )
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    addr
}

// ---------------------------------------------------------------------------------------------
// Real querier wiring
// ---------------------------------------------------------------------------------------------

struct SingleInstanceRing(InstanceDesc);

impl SingleInstanceRing {
    fn set(&self) -> ReplicationSet {
        ReplicationSet {
            instances: vec![self.0.clone()],
            ..Default::default()
        }
    }
}

impl QueryRing for SingleInstanceRing {
    fn get_replication_set_for_operation(
        &self,
        _op: Operation,
    ) -> Result<ReplicationSet, mimir_distributor::query::QueryError> {
        Ok(self.set())
    }

    fn get_all_healthy(
        &self,
        _op: Operation,
    ) -> Result<ReplicationSet, mimir_distributor::query::QueryError> {
        Ok(self.set())
    }

    fn shuffle_shard(&self, _user_id: &str, _shard_size: usize) -> Arc<dyn QueryRing> {
        Arc::new(SingleInstanceRing(self.0.clone()))
    }

    fn shuffle_shard_with_lookback(
        &self,
        _user_id: &str,
        _shard_size: usize,
        _lookback: Duration,
        _now: std::time::SystemTime,
    ) -> Arc<dyn QueryRing> {
        Arc::new(SingleInstanceRing(self.0.clone()))
    }

    fn replication_factor(&self) -> usize {
        1
    }

    fn instances_with_tokens_count(&self) -> usize {
        1
    }
}

/// A distributor whose read path talks gRPC to the ingester at `addr`.
fn distributor_for(addr: SocketAddr, overrides: &Overrides) -> Arc<Distributor> {
    let mut distributor = prepare(PrepConfig::default()).remove(0).distributor;
    let ring = SingleInstanceRing(InstanceDesc {
        id: "ingester-0".to_string(),
        addr: addr.to_string(),
        zone: String::new(),
        state: InstanceState::Active as i32,
        ..Default::default()
    });
    let pool = Arc::new(
        crate::ingester_query_client::GrpcIngesterQueryPool::new(
            &mimir_config::IngesterClientConfig::default(),
        )
        .unwrap(),
    );
    distributor.query = Arc::new(DistributorQuery::new(
        QueryConfig {
            streaming_chunks_per_ingester_series_buffer_size: 256,
            ..Default::default()
        },
        Arc::new(overrides.clone()) as Arc<dyn QueryLimits>,
        Arc::new(ring),
        pool,
    ));
    Arc::new(distributor)
}

struct FixedFinder(ulid::Ulid);

impl BlocksFinder for FixedFinder {
    fn get_blocks(
        &self,
        _ctx: &BlocksStoreQueryContext,
        _user_id: &str,
        _min_t: i64,
        _max_t: i64,
    ) -> Result<(Blocks, Option<Metadata>), QueryError> {
        Ok((
            Blocks(vec![Block {
                id: self.0,
                min_time: 0,
                max_time: i64::MAX / 2,
                ..Block::default()
            }]),
            Some(Metadata {
                version: 1,
                updated_at: 0,
            }),
        ))
    }
}

struct FixedStores {
    client: Arc<dyn mimir_querier::store_gateway_client::BlocksStoreClient>,
    addr: SocketAddr,
    block: ulid::Ulid,
}

impl BlocksStoreSet for FixedStores {
    fn get_clients_for(
        &self,
        _user_id: &str,
        _blocks: &Blocks,
        _exclude: &std::collections::HashMap<ulid::Ulid, Vec<String>>,
    ) -> Result<Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<ulid::Ulid>>)>, QueryError> {
        Ok(vec![(
            Arc::new(RemoteStoreClient {
                inner: Arc::clone(&self.client),
                remote_address: self.addr.to_string(),
                remote_zone: String::new(),
            }) as Arc<dyn BlocksStoreClient>,
            vec![vec![self.block]],
        )])
    }
}

/// A queryable that fails the test if a read reaches it.
struct UnexpectedStore;

impl Queryable for UnexpectedStore {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Err(mimir_storage::series::StorageError::msg(
            "the block store must not be queried",
        ))
    }
}

fn store_queryable(
    addr: SocketAddr,
    block: ulid::Ulid,
    overrides: &Overrides,
    registry: &Registry,
) -> Arc<dyn Queryable> {
    let factory = mimir_querier::store_gateway_client::new_store_gateway_client_factory(
        mimir_proto::grpcclient::Config::default(),
        Some(registry),
        None,
    );
    let client = factory
        .from_instance(&InstanceDesc {
            addr: addr.to_string(),
            zone: "zone-a".to_string(),
            ..Default::default()
        })
        .unwrap();
    let compartment = BlocksStoreCompartment::from_arcs(
        Arc::new(FixedFinder(block)),
        Arc::new(FixedStores {
            client,
            addr,
            block,
        }),
    );
    let limits = Arc::new(StoreLimits {
        overrides: overrides.clone(),
    });
    Arc::new(
        BlocksStoreQueryable::new(
            vec![compartment],
            MimirConfig::default().compartments.clone(),
            Arc::new(NopDynamicReplication::new(1)),
            Arc::new(BlocksConsistency::new(
                Duration::from_secs(3 * 60),
                Some(registry),
            )),
            limits,
            Duration::ZERO,
            256,
            Some(registry),
        )
        .unwrap(),
    )
}

struct Fixture {
    module: Arc<QuerierModule>,
    registry: Registry,
}

/// The querier module of `initQuerier`: the real query plane over the given ingester and
/// block-store back ends, served by the named engine.
fn fixture(
    engine: &str,
    distributor: Option<Arc<Distributor>>,
    store: Arc<dyn Queryable>,
    query_store: bool,
    limits: LimitsConfig,
) -> Fixture {
    let registry = Registry::new();
    let engine_registry = Registry::new();
    let mut cfg = MimirConfig::default();
    if query_store {
        cfg.load_config_from_bytes(b"querier:\n  query_store_after: 0s\n", false)
            .unwrap();
    }
    let overrides = Overrides::new(limits);
    let planner = querier_query_planner(&cfg, &engine_registry).unwrap();
    let plane = new_query_plane(
        &cfg,
        &overrides,
        distributor.as_ref(),
        store,
        planner,
        None,
        &engine_registry,
    )
    .unwrap();
    let search_queryable =
        querier_search_queryable(Arc::clone(&plane.queryable), false, false, None).unwrap();
    let queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::clone(
            &search_queryable,
        )),
    );
    let module = QuerierModule {
        queryable: Arc::clone(&queryable),
        search_queryable,
        ruler_queryable: queryable,
        request_metrics: Arc::new(RequestMetrics::new(Some(&Registry::new()))),
        classic_engine: Arc::clone(&plane.classic_engine),
        streaming_engine: Arc::clone(&plane.streaming_engine),
        service: basic_service(None, None, None),
        ring: None,
        extra_services: Vec::new(),
        engine: engine.to_string(),
        fallback: false,
        overrides,
        distributor,
        register_query_api: true,
        register_worker_module: false,
        register_querier_ring: false,
        tenant_federation_enabled: false,
        tenant_federation_max_tenants: 0,
        label_access_control_enabled: false,
        exemplar_tenants_queried: None,
        config: Arc::new(cfg),
        query_timeout: Duration::from_secs(120),
    };
    Fixture {
        module: Arc::new(module),
        registry,
    }
}

fn percent_encode(raw: &str) -> String {
    raw.bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn query_request(query: &str, extra: &str) -> mimir_proto::httpgrpcpb::HttpRequest {
    mimir_proto::httpgrpcpb::HttpRequest {
        method: "GET".to_string(),
        url: format!(
            "/prometheus/api/v1/query?query={}&time={}{extra}",
            percent_encode(query),
            now_ms() as f64 / 1000.0
        ),
        headers: vec![mimir_proto::httpgrpcpb::Header {
            key: "X-Scope-OrgID".to_string(),
            values: vec![TENANT.to_string()],
        }],
        body: Default::default(),
    }
}

async fn run_query(
    fixture: &Fixture,
    query: &str,
    extra: &str,
    worker: Option<WorkerContext>,
) -> (i32, String) {
    let response = querier_api::serve_query_http_with_context(
        Arc::clone(&fixture.module),
        &query_request(query, extra),
        worker,
    )
    .await;
    (
        response.code,
        String::from_utf8_lossy(&response.body).into_owned(),
    )
}

/// Every server-side stream must be released shortly after the query is over.
async fn assert_drained(open: &AtomicUsize, context: &str) {
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        if open.load(Ordering::SeqCst) == 0 {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "{context}: {} server-side stream(s) still open 500ms after the query ended",
                open.load(Ordering::SeqCst)
            );
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_started(started: &AtomicUsize, at_least: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while started.load(Ordering::SeqCst) < at_least {
        assert!(Instant::now() < deadline, "the server never saw the query");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

const ENGINES: [&str; 2] = ["mimir", "prometheus"];

const QUERY_SHAPES: [&str; 8] = [
    "sum(soak_gauge)",
    "count(soak_gauge)",
    "topk(1, soak_gauge)",
    "absent(other_metric)",
    "sort_desc(soak_gauge)",
    "sum(rate(soak_requests_total[1m]))",
    "soak_gauge + on(i) soak_requests_total",
    "soak_gauge + failing_metric",
];

// ---------------------------------------------------------------------------------------------
// Ingester
// ---------------------------------------------------------------------------------------------

fn ingester_fixture(
    engine: &str,
    probe: &IngesterProbe,
    addr: SocketAddr,
    limits: LimitsConfig,
) -> Fixture {
    let _ = probe;
    let overrides = Overrides::new(limits.clone());
    fixture(
        engine,
        Some(distributor_for(addr, &overrides)),
        Arc::new(UnexpectedStore),
        false,
        limits,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingester_streams_are_released_after_every_query_shape() {
    let probe = IngesterProbe::new();
    let addr = serve_ingester(FakeIngester(probe.clone())).await;
    for engine in ENGINES {
        let fixture = ingester_fixture(engine, &probe, addr, LimitsConfig::default());
        for query in QUERY_SHAPES {
            probe.set(Behavior {
                message_delay: Duration::from_millis(2),
                ..Behavior::fast()
            });
            let (code, body) = run_query(&fixture, query, "", None).await;
            assert!(
                code == 200 || query.contains(FAILING_METRIC),
                "{engine} {query}: {code} {body}"
            );
            assert_drained(&probe.open, &format!("{engine} {query}")).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingester_streams_are_released_when_a_series_limit_aborts_the_query_early() {
    let probe = IngesterProbe::new();
    let addr = serve_ingester(FakeIngester(probe.clone())).await;
    let mut limits = LimitsConfig::default();
    limits.max_fetched_series_per_query = 3;
    for engine in ENGINES {
        let fixture = ingester_fixture(engine, &probe, addr, limits.clone());
        probe.set(Behavior {
            series_per_metric: 50,
            message_delay: Duration::from_millis(20),
            hold_open: true,
        });
        let started = Instant::now();
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "", None).await;
        assert_ne!(code, 200, "{engine}: {body}");
        assert!(body.contains("series"), "{engine}: {body}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{engine}: the query waited for the stream instead of aborting"
        );
        assert_drained(&probe.open, engine).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingester_streams_are_released_when_the_worker_cancels_mid_flight() {
    let probe = IngesterProbe::new();
    let addr = serve_ingester(FakeIngester(probe.clone())).await;
    for engine in ENGINES {
        let fixture = ingester_fixture(engine, &probe, addr, LimitsConfig::default());
        for query in [
            "sum(soak_gauge)",
            "topk(1, soak_gauge)",
            "soak_gauge + on(i) soak_requests_total",
        ] {
            probe.set(Behavior::slow());
            let before = probe.started.load(Ordering::SeqCst);
            let worker = WorkerContext::background();
            let task = {
                let worker = worker.clone();
                let module = Arc::clone(&fixture.module);
                tokio::spawn(async move {
                    querier_api::serve_query_http_with_context(
                        module,
                        &query_request(query, ""),
                        Some(worker),
                    )
                    .await
                })
            };
            wait_started(&probe.started, before + 1).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                probe.open.load(Ordering::SeqCst) > 0,
                "{engine} {query}: no open stream"
            );
            let cancelled_at = Instant::now();
            worker.cancel("context canceled");
            let response = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap_or_else(|_| panic!("{engine} {query}: the query ignored the cancellation"))
                .unwrap();
            assert_eq!(response.code, 499, "{engine} {query}: {:?}", response.body);
            assert!(cancelled_at.elapsed() < Duration::from_secs(1));
            assert_drained(&probe.open, &format!("{engine} {query}")).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingester_streams_are_released_on_query_timeout() {
    let probe = IngesterProbe::new();
    let addr = serve_ingester(FakeIngester(probe.clone())).await;
    for engine in ENGINES {
        let fixture = ingester_fixture(engine, &probe, addr, LimitsConfig::default());
        probe.set(Behavior::slow());
        let started = Instant::now();
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "&timeout=300ms", None).await;
        if engine == "prometheus" {
            assert_eq!(code, 503, "{engine}: {body}");
            assert!(
                body.contains("query timed out in query execution"),
                "{engine}: {body}"
            );
        } else {
            assert_eq!(code, 500, "{engine}: {body}");
            assert!(
                body.contains("context deadline exceeded"),
                "{engine}: {body}"
            );
        }
        assert!(started.elapsed() < Duration::from_secs(2), "{engine}");
        assert_drained(&probe.open, engine).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ingester_streams_are_released_when_the_http_request_is_dropped() {
    let probe = IngesterProbe::new();
    let addr = serve_ingester(FakeIngester(probe.clone())).await;
    for engine in ENGINES {
        let fixture = ingester_fixture(engine, &probe, addr, LimitsConfig::default());
        probe.set(Behavior::slow());
        let before = probe.started.load(Ordering::SeqCst);
        let abandoned = tokio::time::timeout(
            Duration::from_millis(400),
            run_query(&fixture, "sum(soak_gauge)", "", None),
        )
        .await;
        assert!(
            abandoned.is_err(),
            "{engine}: the slow query must still be running"
        );
        assert!(probe.started.load(Ordering::SeqCst) > before, "{engine}");
        assert_drained(&probe.open, engine).await;
    }
}

// ---------------------------------------------------------------------------------------------
// Store-gateway
// ---------------------------------------------------------------------------------------------

fn client_request_count(registry: &Registry, status_code: &str) -> u64 {
    registry
        .gather()
        .iter()
        .filter(|family| {
            family.get_name() == mimir_querier::store_gateway_client::CLIENT_REQUEST_DURATION_METRIC
        })
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            let label = |name: &str| {
                metric
                    .get_label()
                    .iter()
                    .find(|l| l.get_name() == name)
                    .map(|l| l.get_value().to_string())
                    .unwrap_or_default()
            };
            label("operation") == "/gatewaypb.StoreGateway/Series"
                && label("status_code") == status_code
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

/// A store-only fixture; the client metrics land in the fixture's own registry.
async fn store_fixture(
    engine: &str,
    probe: &StoreGatewayProbe,
    addr: SocketAddr,
    limits: LimitsConfig,
) -> Fixture {
    let _ = probe;
    let overrides = Overrides::new(limits.clone());
    let registry = Registry::new();
    let store = store_queryable(addr, probe.block, &overrides, &registry);
    let mut fixture = fixture(engine, None, store, true, limits);
    fixture.registry = registry;
    fixture
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_gateway_streams_are_released_after_every_query_shape() {
    let probe = StoreGatewayProbe::new();
    let addr = serve_store_gateway(FakeStoreGateway(probe.clone())).await;
    for engine in ENGINES {
        let fixture = store_fixture(engine, &probe, addr, LimitsConfig::default()).await;
        for query in QUERY_SHAPES {
            probe.set(Behavior {
                message_delay: Duration::from_millis(2),
                ..Behavior::fast()
            });
            let (code, body) = run_query(&fixture, query, "", None).await;
            assert!(
                code == 200 || query.contains(FAILING_METRIC),
                "{engine} {query}: {code} {body}"
            );
            assert_drained(&probe.open, &format!("{engine} {query}")).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_store_gateway_streams_are_recorded_as_2xx() {
    let probe = StoreGatewayProbe::new();
    let addr = serve_store_gateway(FakeStoreGateway(probe.clone())).await;
    for engine in ENGINES {
        let fixture = store_fixture(engine, &probe, addr, LimitsConfig::default()).await;
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "", None).await;
        assert_eq!(code, 200, "{engine}: {body}");
        assert_drained(&probe.open, engine).await;
        assert!(
            client_request_count(&fixture.registry, "2xx") >= 1,
            "{engine}"
        );
        assert_eq!(
            client_request_count(&fixture.registry, "cancel"),
            0,
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_gateway_streams_are_released_and_recorded_as_cancel_when_the_worker_cancels() {
    let probe = StoreGatewayProbe::new();
    let addr = serve_store_gateway(FakeStoreGateway(probe.clone())).await;
    for engine in ENGINES {
        let fixture = store_fixture(engine, &probe, addr, LimitsConfig::default()).await;
        for query in [
            "sum(soak_gauge)",
            "topk(1, soak_gauge)",
            "soak_gauge + on(i) soak_requests_total",
        ] {
            probe.set(Behavior::slow());
            let before = probe.started.load(Ordering::SeqCst);
            let cancels_before = client_request_count(&fixture.registry, "cancel");
            let worker = WorkerContext::background();
            let task = {
                let worker = worker.clone();
                let module = Arc::clone(&fixture.module);
                tokio::spawn(async move {
                    querier_api::serve_query_http_with_context(
                        module,
                        &query_request(query, ""),
                        Some(worker),
                    )
                    .await
                })
            };
            wait_started(&probe.started, before + 1).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert!(
                probe.open.load(Ordering::SeqCst) > 0,
                "{engine} {query}: no open stream"
            );
            worker.cancel("context canceled");
            let response = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap_or_else(|_| panic!("{engine} {query}: the query ignored the cancellation"))
                .unwrap();
            assert_eq!(response.code, 499, "{engine} {query}: {:?}", response.body);
            assert_drained(&probe.open, &format!("{engine} {query}")).await;
            let deadline = Instant::now() + Duration::from_millis(500);
            while client_request_count(&fixture.registry, "cancel") <= cancels_before {
                assert!(
                    Instant::now() < deadline,
                    "{engine} {query}: no cancel was recorded for the abandoned Series stream"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_gateway_streams_are_released_when_a_series_limit_aborts_the_query_early() {
    let probe = StoreGatewayProbe::new();
    let addr = serve_store_gateway(FakeStoreGateway(probe.clone())).await;
    let mut limits = LimitsConfig::default();
    limits.max_fetched_series_per_query = 3;
    for engine in ENGINES {
        let fixture = store_fixture(engine, &probe, addr, limits.clone()).await;
        probe.set(Behavior {
            series_per_metric: 50,
            message_delay: Duration::from_millis(20),
            hold_open: true,
        });
        let started = Instant::now();
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "", None).await;
        assert_ne!(code, 200, "{engine}: {body}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{engine}: {body}"
        );
        assert_drained(&probe.open, engine).await;
        assert!(
            client_request_count(&fixture.registry, "cancel") >= 1,
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_gateway_streams_are_released_on_query_timeout_and_dropped_requests() {
    let probe = StoreGatewayProbe::new();
    let addr = serve_store_gateway(FakeStoreGateway(probe.clone())).await;
    for engine in ENGINES {
        let fixture = store_fixture(engine, &probe, addr, LimitsConfig::default()).await;
        probe.set(Behavior::slow());
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "&timeout=300ms", None).await;
        if engine == "prometheus" {
            assert_eq!(code, 503, "{engine}: {body}");
            assert!(
                body.contains("query timed out in query execution"),
                "{engine}: {body}"
            );
        } else {
            assert_eq!(code, 500, "{engine}: {body}");
            assert!(
                body.contains("\"errorType\":\"internal\""),
                "{engine}: {body}"
            );
            assert!(
                body.contains("context deadline exceeded"),
                "{engine}: {body}"
            );
        }
        assert_drained(&probe.open, &format!("{engine} timeout")).await;

        let before = probe.started.load(Ordering::SeqCst);
        let abandoned = tokio::time::timeout(
            Duration::from_millis(400),
            run_query(&fixture, "sum(soak_gauge)", "", None),
        )
        .await;
        assert!(
            abandoned.is_err(),
            "{engine}: the slow query must still be running"
        );
        assert!(probe.started.load(Ordering::SeqCst) > before, "{engine}");
        assert_drained(&probe.open, &format!("{engine} dropped request")).await;
    }
}

// ---------------------------------------------------------------------------------------------
// Real store-gateway bucket stores
// ---------------------------------------------------------------------------------------------

mod real_store {
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
    use mimir_storage::tsdb_blocks::bucketindex::{write_index, Updater};
    use mimir_storage::BucketClient;
    use mimir_storegateway::bucket_stores::{BucketStores, SeriesResponseStream};
    use mimir_tsdb::block::BlockMetaCompaction;
    use mimir_tsdb::compact::{
        encode_samples_into_chunks, write_block_from_series, CompactionSeries, DecodedSample,
        SampleValue,
    };
    use mimir_tsdb::labels::Labels as TsdbLabels;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjPath;
    use object_store::{
        GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOpts, PutOptions, PutPayload, PutResult,
    };

    use super::*;

    /// Delays every ranged read once armed, so a series stream stays in flight long enough to
    /// be abandoned.
    #[derive(Debug)]
    pub struct DelayStore {
        inner: InMemory,
        delay_ms: AtomicU64,
    }

    impl DelayStore {
        pub fn set_delay(&self, delay: Duration) {
            self.delay_ms
                .store(delay.as_millis() as u64, Ordering::SeqCst);
        }
    }

    impl std::fmt::Display for DelayStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "DelayStore")
        }
    }

    #[async_trait]
    impl ObjectStore for DelayStore {
        async fn put_opts(
            &self,
            l: &ObjPath,
            p: PutPayload,
            o: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(l, p, o).await
        }
        async fn put_multipart_opts(
            &self,
            l: &ObjPath,
            o: PutMultipartOpts,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(l, o).await
        }
        async fn get_opts(&self, l: &ObjPath, o: GetOptions) -> object_store::Result<GetResult> {
            let delay = self.delay_ms.load(Ordering::SeqCst);
            if o.range.is_some() && !o.head && delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            self.inner.get_opts(l, o).await
        }
        async fn delete(&self, l: &ObjPath) -> object_store::Result<()> {
            self.inner.delete(l).await
        }
        fn list(&self, p: Option<&ObjPath>) -> BoxStream<'_, object_store::Result<ObjectMeta>> {
            self.inner.list(p)
        }
        async fn list_with_delimiter(
            &self,
            p: Option<&ObjPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(p).await
        }
        async fn copy(&self, from: &ObjPath, to: &ObjPath) -> object_store::Result<()> {
            self.inner.copy(from, to).await
        }
        async fn copy_if_not_exists(
            &self,
            from: &ObjPath,
            to: &ObjPath,
        ) -> object_store::Result<()> {
            self.inner.copy_if_not_exists(from, to).await
        }
    }

    pub struct RealStores {
        pub stores: Arc<BucketStores>,
        pub delay: Arc<DelayStore>,
        pub block: ulid::Ulid,
        pub registry: Registry,
        _dirs: (tempfile::TempDir, tempfile::TempDir),
    }

    /// A real TSDB block (200 float series) uploaded to a delayed in-memory bucket and loaded
    /// by real bucket stores.
    pub fn real_stores() -> RealStores {
        let now = super::now_ms();
        let (mint, maxt) = (now - 30 * 60_000, now + 60_000);
        let delay = Arc::new(DelayStore {
            inner: InMemory::new(),
            delay_ms: AtomicU64::new(0),
        });
        let bucket = BucketClient::from_object_store(delay.clone(), "test", "INMEMORY");
        let stage = tempfile::tempdir().unwrap();
        let mut series: Vec<(TsdbLabels, Vec<DecodedSample>)> = Vec::new();
        for metric in ["soak_gauge", "soak_requests_total"] {
            for i in 0..100 {
                let samples = (mint..now)
                    .step_by(15_000)
                    .map(|t| DecodedSample {
                        st: 0,
                        t,
                        value: SampleValue::Float((t - mint) as f64 / 1000.0 + i as f64),
                    })
                    .collect();
                series.push((
                    TsdbLabels::from_pairs([
                        ("__name__", metric),
                        ("i", format!("{i:03}").as_str()),
                    ]),
                    samples,
                ));
            }
        }
        series.sort_by(|a, b| a.0.cmp(&b.0));
        let compaction_series = series
            .into_iter()
            .map(|(labels, samples)| CompactionSeries {
                labels,
                chunks: encode_samples_into_chunks(&samples, 20).unwrap(),
                tombstones: Vec::new(),
            })
            .collect();
        let meta = write_block_from_series(
            stage.path(),
            mint,
            maxt,
            compaction_series,
            BlockMetaCompaction {
                level: 1,
                ..Default::default()
            },
            false,
            0,
        )
        .unwrap()
        .unwrap();
        let block_dir = stage.path().join(meta.ulid.to_string());
        let user_bucket = bucket.for_user(TENANT);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut shipped = ShipperBlockMeta::read_from_dir(&block_dir).unwrap();
            shipped.compaction.sources = vec![meta.ulid];
            shipped.thanos.source = SourceType::Receive;
            mimir_storage::shipper::upload_block(&user_bucket, &block_dir, Some(shipped))
                .await
                .unwrap();
            let (index, partials) = Updater::new(&user_bucket, "", 1, 1)
                .update_index(None)
                .await
                .unwrap();
            assert!(partials.is_empty());
            write_index(&user_bucket, "", &index).await.unwrap();
        });

        let registry = Registry::new();
        let sync = tempfile::tempdir().unwrap();
        let mut cfg = mimir_config::BucketStoreConfig::default();
        cfg.index_header.lazy_loading_enabled = true;
        cfg.max_concurrent = 100;
        cfg.ignore_blocks_within = mimir_config::GoDuration(0);
        let stores = BucketStores::with_registry(bucket, Some(&registry))
            .try_with_bucket_store_config(cfg)
            .unwrap()
            .with_sync_dir(sync.path().to_string_lossy().into_owned());
        stores.initial_sync().unwrap();
        // Load the lazy index-header before any delay is armed.
        stores
            .series(
                TENANT,
                &mimir_proto::storepb::SeriesRequest {
                    min_time: mint,
                    max_time: maxt,
                    matchers: vec![mimir_proto::storepb::LabelMatcher {
                        r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
                        name: NAME_LABEL.to_string(),
                        value: "warmup_no_such_metric".to_string(),
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
        RealStores {
            stores: Arc::new(stores),
            delay,
            block: meta.ulid,
            registry,
            _dirs: (stage, sync),
        }
    }

    pub fn gate_queries_in_flight(registry: &Registry) -> f64 {
        registry
            .gather()
            .iter()
            .filter(|family| family.get_name() == "cortex_bucket_stores_gate_queries_in_flight")
            .flat_map(|family| family.get_metric().iter())
            .filter(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "gate" && l.get_value() == "query")
            })
            .map(|m| m.get_gauge().get_value())
            .sum()
    }

    pub struct CountedSeries {
        inner: SeriesResponseStream,
        _open: OpenStream,
    }

    impl tokio_stream::Stream for CountedSeries {
        type Item = Result<mimir_proto::storepb::SeriesResponse, tonic::Status>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            cx: &mut TaskContext<'_>,
        ) -> Poll<Option<Self::Item>> {
            self.inner.as_mut().poll_next(cx)
        }
    }

    /// The gRPC face of the real bucket stores, counting open Series streams.
    pub struct RealStoreGateway {
        pub stores: Arc<BucketStores>,
        pub open: Arc<AtomicUsize>,
        pub started: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl StoreGateway for RealStoreGateway {
        type SeriesStream = CountedSeries;

        async fn series(
            &self,
            request: tonic::Request<mimir_proto::storepb::SeriesRequest>,
        ) -> Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
            let open = OpenStream::enter(&self.open);
            self.started.fetch_add(1, Ordering::SeqCst);
            Ok(tonic::Response::new(CountedSeries {
                inner: self.stores.series_stream(TENANT, request.into_inner()),
                _open: open,
            }))
        }

        async fn label_names(
            &self,
            _request: tonic::Request<mimir_proto::storepb::LabelNamesRequest>,
        ) -> Result<tonic::Response<mimir_proto::storepb::LabelNamesResponse>, tonic::Status>
        {
            unimplemented()
        }

        async fn label_values(
            &self,
            _request: tonic::Request<mimir_proto::storepb::LabelValuesRequest>,
        ) -> Result<tonic::Response<mimir_proto::storepb::LabelValuesResponse>, tonic::Status>
        {
            unimplemented()
        }

        type SearchLabelNamesStream = BoxedStream<mimir_proto::storepb::SearchResultBatch>;

        async fn search_label_names(
            &self,
            _request: tonic::Request<mimir_proto::storepb::SearchLabelNamesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
            unimplemented()
        }

        type SearchLabelValuesStream = BoxedStream<mimir_proto::storepb::SearchResultBatch>;

        async fn search_label_values(
            &self,
            _request: tonic::Request<mimir_proto::storepb::SearchLabelValuesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
            unimplemented()
        }
    }
}

async fn assert_gate_drained(registry: &Registry, context: &str) {
    let deadline = Instant::now() + Duration::from_millis(500);
    while real_store::gate_queries_in_flight(registry) != 0.0 {
        assert!(
            Instant::now() < deadline,
            "{context}: gate_queries_in_flight is still {} 500ms after the query ended",
            real_store::gate_queries_in_flight(registry)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_bucket_stores_release_the_query_gate_and_unload_blocks_after_abandoned_queries() {
    let real = tokio::task::spawn_blocking(real_store::real_stores)
        .await
        .unwrap();
    let open = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(AtomicUsize::new(0));
    let addr = serve_store_gateway(real_store::RealStoreGateway {
        stores: Arc::clone(&real.stores),
        open: Arc::clone(&open),
        started: Arc::clone(&started),
    })
    .await;

    for engine in ENGINES {
        let overrides = Overrides::new(LimitsConfig::default());
        let client_registry = Registry::new();
        let store = store_queryable(addr, real.block, &overrides, &client_registry);
        let fixture = fixture(engine, None, store, true, LimitsConfig::default());

        for query in [
            "sum(soak_gauge)",
            "count(soak_requests_total)",
            "topk(1, soak_gauge)",
            "absent(other_metric)",
        ] {
            let (code, body) = run_query(&fixture, query, "", None).await;
            assert_eq!(code, 200, "{engine} {query}: {body}");
            assert_drained(&open, &format!("{engine} {query}")).await;
            assert_gate_drained(&real.registry, &format!("{engine} {query}")).await;
        }
        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "", None).await;
        assert!(body.contains("\"value\""), "{engine}: {code} {body}");

        real.delay.set_delay(Duration::from_millis(300));
        for query in ["sum(soak_gauge)", "soak_gauge + on(i) soak_requests_total"] {
            let before = started.load(Ordering::SeqCst);
            let worker = WorkerContext::background();
            let task = {
                let worker = worker.clone();
                let module = Arc::clone(&fixture.module);
                tokio::spawn(async move {
                    querier_api::serve_query_http_with_context(
                        module,
                        &query_request(query, ""),
                        Some(worker),
                    )
                    .await
                })
            };
            wait_started(&started, before + 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            worker.cancel("context canceled");
            let response = tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap_or_else(|_| panic!("{engine} {query}: the query ignored the cancellation"))
                .unwrap();
            assert_eq!(response.code, 499, "{engine} {query}: {:?}", response.body);
            assert_drained(&open, &format!("{engine} {query} cancelled")).await;
            assert_gate_drained(&real.registry, &format!("{engine} {query} cancelled")).await;
        }

        let (code, body) = run_query(&fixture, "sum(soak_gauge)", "&timeout=100ms", None).await;
        if engine == "prometheus" {
            assert_eq!(code, 503, "{engine}: {body}");
            assert!(
                body.contains("query timed out in query execution"),
                "{engine}: {body}"
            );
        } else {
            assert_eq!(code, 500, "{engine}: {body}");
            assert!(
                body.contains("\"errorType\":\"internal\""),
                "{engine}: {body}"
            );
            assert!(
                body.contains("context deadline exceeded"),
                "{engine}: {body}"
            );
        }
        assert_drained(&open, &format!("{engine} timeout")).await;
        assert_gate_drained(&real.registry, &format!("{engine} timeout")).await;

        let abandoned = tokio::time::timeout(
            Duration::from_millis(150),
            run_query(&fixture, "sum(soak_gauge)", "", None),
        )
        .await;
        assert!(
            abandoned.is_err(),
            "{engine}: the delayed query must still be running"
        );
        assert_drained(&open, &format!("{engine} dropped request")).await;
        assert_gate_drained(&real.registry, &format!("{engine} dropped request")).await;
        real.delay.set_delay(Duration::ZERO);
    }

    // No reader may pin the block any more, so unloading it must not wait.
    let store = real.stores.get_store(TENANT).expect("tenant store");
    let block = real.block;
    let started_unload = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || store.remove_block(block)),
    )
    .await
    .expect("unloading the block waited for a leaked reader")
    .unwrap()
    .unwrap();
    assert!(
        started_unload.elapsed() < Duration::from_millis(500),
        "closing the block took {:?}",
        started_unload.elapsed()
    );
    assert_eq!(real.stores.get_store(TENANT).unwrap().block_set.len(), 0);
}

// ---------------------------------------------------------------------------------------------
// Real ingester
// ---------------------------------------------------------------------------------------------

/// Counts open `QueryStream` RPCs of the real ingester service: a call is open until its
/// response body is dropped.
#[derive(Clone)]
struct CountingIngester {
    inner: mimir_ingester::IngesterZeroCopyServer,
    open: Arc<AtomicUsize>,
}

impl tonic::server::NamedService for CountingIngester {
    const NAME: &'static str = "cortex.Ingester";
}

struct CountedBody {
    inner: tonic::body::BoxBody,
    _open: Option<OpenStream>,
}

impl http_body::Body for CountedBody {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for CountingIngester {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>,
    >;

    fn poll_ready(&mut self, cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let open = (req.uri().path() == "/cortex.Ingester/QueryStream")
            .then(|| OpenStream::enter(&self.open));
        let response = self.inner.call(req);
        Box::pin(async move {
            let response = response.await?;
            Ok(response.map(|body| {
                tonic::body::BoxBody::new(CountedBody {
                    inner: body,
                    _open: open,
                })
            }))
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_ingester_flush_completes_after_mixed_query_shapes_and_cancellations() {
    use tower::ServiceExt;

    let tmp = tempfile::tempdir().unwrap();
    let mut ingester_cfg = mimir_config::IngesterConfig::default();
    ingester_cfg.ring.instance_id = "soak-ingester".to_string();
    let mut blocks_cfg = mimir_config::BlocksStorageConfig::default();
    blocks_cfg.tsdb.dir = tmp.path().join("tsdb").to_string_lossy().into_owned();
    blocks_cfg.bucket.backend_cfg.backend = "filesystem".to_string();
    blocks_cfg.bucket.backend_cfg.filesystem.dir =
        tmp.path().join("bucket").to_string_lossy().into_owned();
    blocks_cfg.tsdb.head_compaction_interval_jitter_enabled = false;
    blocks_cfg.tsdb.ship_concurrency = 1;
    blocks_cfg.tsdb.ship_interval = mimir_config::GoDuration::from_mins(1);
    blocks_cfg.tsdb.flush_blocks_on_shutdown = false;
    std::fs::create_dir_all(&blocks_cfg.tsdb.dir).unwrap();
    std::fs::create_dir_all(&blocks_cfg.bucket.backend_cfg.filesystem.dir).unwrap();
    let ingester = mimir_ingester::Ingester::new(
        ingester_cfg,
        blocks_cfg,
        mimir_config::IngestStorageConfig::default(),
        Overrides::new(LimitsConfig::default()),
        None,
        None,
        None,
        None,
        None,
        None,
    )
    .unwrap();
    ingester.start().await.unwrap();

    let now = now_ms();
    for step in 0..30i64 {
        let ts = now - (30 - step) * 1_000;
        let timeseries = ["soak_gauge", "soak_requests_total"]
            .into_iter()
            .flat_map(|metric| {
                (0..60).map(move |i| mimir_proto::cortexpb::TimeSeries {
                    labels: vec![
                        mimir_proto::cortexpb::LabelPair::from_strs(NAME_LABEL, metric),
                        mimir_proto::cortexpb::LabelPair::from_strs("i", format!("{i:03}")),
                    ],
                    samples: vec![mimir_proto::cortexpb::Sample {
                        value: (step * 10 + i) as f64,
                        timestamp_ms: ts,
                    }],
                    ..Default::default()
                })
            })
            .collect();
        ingester
            .push_grpc(
                TENANT,
                &mimir_proto::cortexpb::WriteRequest {
                    timeseries,
                    source: mimir_proto::cortexpb::write_request::SourceEnum::Api as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    let open = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = CountingIngester {
        inner: mimir_ingester::IngesterService::new(Arc::clone(&ingester)).into_server(),
        open: Arc::clone(&open),
    };
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });

    let overrides = Overrides::new(LimitsConfig::default());
    for engine in ENGINES {
        let fixture = Arc::new(fixture(
            engine,
            Some(distributor_for(addr, &overrides)),
            Arc::new(UnexpectedStore),
            false,
            LimitsConfig::default(),
        ));
        let shapes = [
            "sum(soak_gauge)",
            "count(soak_gauge)",
            "topk(1, soak_gauge)",
            "absent(other_metric)",
            "sort_desc(soak_gauge)",
            "sum(rate(soak_requests_total[1m]))",
            "soak_gauge + on(i) soak_requests_total",
            "sum(",
            "soak_gauge + on(i) other_metric",
        ];
        for round in 0..6usize {
            let mut tasks = Vec::new();
            for (n, query) in shapes.iter().enumerate() {
                let fixture = Arc::clone(&fixture);
                let query = query.to_string();
                tasks.push(tokio::spawn(async move {
                    let worker = WorkerContext::background();
                    let cancel_after = match (round + n) % 4 {
                        0 => Some(Duration::from_millis(0)),
                        1 => Some(Duration::from_millis(3 + n as u64)),
                        _ => None,
                    };
                    let extra = if (round + n) % 5 == 0 {
                        "&timeout=1ms"
                    } else {
                        ""
                    };
                    if let Some(after) = cancel_after {
                        let worker = worker.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(after).await;
                            worker.cancel("context canceled");
                        });
                    }
                    let (code, body) = run_query(&fixture, &query, extra, Some(worker)).await;
                    (query, code, body)
                }));
            }
            for task in tasks {
                let (query, code, body) = task.await.unwrap();
                let expected_mqe_deadline = code == 500
                    && engine == "mimir"
                    && body.contains("\"errorType\":\"internal\"")
                    && body.contains("context deadline exceeded");
                assert!(
                    matches!(code, 200 | 400 | 499 | 503) || expected_mqe_deadline,
                    "{engine} {query}: unexpected {code}: {body}"
                );
            }
        }
        assert_drained(&open, &format!("{engine} after the soak")).await;
    }

    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(5),
        mimir_ingester::ingester_router(Arc::clone(&ingester)).oneshot(
            http::Request::builder()
                .method(http::Method::POST)
                .uri("/ingester/flush?wait=true")
                .body(axum::body::Body::empty())
                .unwrap(),
        ),
    )
    .await
    .expect("/ingester/flush?wait=true did not finish within 5s after the soak")
    .unwrap();
    assert_eq!(response.status(), http::StatusCode::NO_CONTENT);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_drained(&open, "after the flush").await;
    ingester.stop().await.unwrap();
}
