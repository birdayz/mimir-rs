//! Querier target: HTTP PromQL API, dual query engines, rings and worker.
//!
//! Ported from pkg/mimir/modules.go initQuerier/initQuerierLifecycler and
//! pkg/api/api.go RegisterQueryAPI/RegisterQuerierRing.

#![allow(
    clippy::field_reassign_with_default,
    clippy::result_large_err,
    clippy::too_many_arguments
)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use axum::extract::{RawQuery, Request};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::services::{basic_service, Service, ServiceContext};
use mimir_common::tenant;
use mimir_config::{MimirConfig, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_distributor::query::{QueryContext, QueryMetrics};
use mimir_promql::engine as classic;
use mimir_proto::client::compat::PromLabelMatcher;
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_querier::blocks_consistency_checker::BlocksConsistency;
use mimir_querier::blocks_finder_bucket_index::{
    BucketIndexBlocksFinder, BucketIndexBlocksFinderConfig,
};
use mimir_querier::blocks_store_queryable::{
    BlocksFinder, BlocksStoreClient, BlocksStoreCompartment, BlocksStoreQueryContext,
    BlocksStoreQueryable, BlocksStoreSet, MergedSeriesSet, QueryError, SearchStream,
    SeriesStream,
};
use mimir_querier::blocks_store_replicated_set::{
    BlocksStoreLimits, BlocksStoreReplicationSet, RANDOM_LOAD_BALANCING,
};
use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics};
use mimir_querier::distributor_queryable::{
    Distributor as QuerierDistributor, DistributorConfigProvider, DistributorQueryable,
    DistributorSearch, MetricsMetadataRequest, ScrapeMetadata,
};
use mimir_querier::store_gateway_client::{
    new_ring_service_discovery, new_store_gateway_client_pool,
};
use mimir_querier::worker::{Config as WorkerConfig, ProtobufRequestHandler, RequestHandler};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::kv::multi::runtime_config_provider;
use mimir_ring::kv::{
    build_kv_client_with_multi_config_provider, registerer_with_kv_name, Registerer,
};
use mimir_ring::lifecycler::{
    AutoForgetDelegate, BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate,
    InstanceRegisterDelegate, LeaveOnStoppingDelegate,
};
use mimir_ring::ring::http::{RingPageHandler, StatusPageConfig};
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::util::{get_instance_addr, get_instance_port, join_host_port};
use mimir_ring::ring::{Ring, RingSettings};
use mimir_storage::lazyquery::{
    Annotations, Context as LazyContext, LabelHints, MetricMetadataFetcher, Querier, Queryable,
    SearchHints, SearchParams, SearchQuerier, SearchResultSet, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, Labels, SeriesSet, ValueType};
use mimir_storage::BucketClient;
use mimir_storegateway::dynamic_replication::NopDynamicReplication;
use mimir_streamingpromql::operators::selectors::{
    SelectHints as StorageSelectHints, Storage, StorageQuerier, StorageSample, StorageSeries,
    StorageSeriesIterator, StorageSeriesSet,
};
use mimir_streamingpromql::{Engine as StreamingEngine, EngineOptions, QueryLimits};
use mimir_tsdb::matcher::LabelMatcher;
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    extra_bool, extra_duration, extra_i64, extra_str, module_failure_listener,
    start_service, stop_service,
};

#[path = "querier_config.rs"]
pub(crate) mod querier_config;

#[path = "querier_api/mod.rs"]
pub(crate) mod querier_api;

pub(crate) const MODULE_NAME: &str = "querier";
const QUERIER_RING_KEY: &str = "querier";

const DISTRIBUTOR_QUERY_DURATION_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0,
];
const LABELS_PER_SAMPLE_BUCKETS: &[f64] = &[5.0, 10.0, 15.0, 20.0, 25.0];

#[derive(Clone)]
pub(crate) struct IngesterClientMetrics {
    pub request_duration: prometheus::HistogramVec,
    pub transferred_bytes: prometheus::CounterVec,
}

#[derive(Clone)]
pub(crate) struct QuerierOperationalMetrics {
    pub ingester_client: Arc<IngesterClientMetrics>,
    pub distributor_query_duration: prometheus::HistogramVec,
}

#[derive(Clone)]
pub(crate) struct QuerierModuleOps {
    pub metrics: Arc<QuerierOperationalMetrics>,
    pub ingester_pool: Option<Arc<dyn mimir_distributor::query::IngesterClientPool>>,
}

type ModuleOpsRegistry = std::collections::HashMap<
    usize,
    (std::sync::Weak<RequestMetrics>, QuerierModuleOps),
>;

/// Per-QuerierModule operational bindings keyed by the module's unique `Arc<RequestMetrics>`,
/// ensuring two querier instances sharing the same `Arc<Distributor>` remain isolated.
static MODULE_OPS: std::sync::LazyLock<parking_lot::Mutex<ModuleOpsRegistry>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(std::collections::HashMap::new()));

pub(crate) fn bind_module_ops(
    request_metrics: &Arc<RequestMetrics>,
    ops: QuerierModuleOps,
) {
    let mut map = MODULE_OPS.lock();
    map.retain(|_, (weak, _)| weak.strong_count() > 0);
    map.insert(
        Arc::as_ptr(request_metrics) as usize,
        (Arc::downgrade(request_metrics), ops),
    );
}

fn ops_for_module(module: &QuerierModule) -> Option<QuerierModuleOps> {
    let key = Arc::as_ptr(&module.request_metrics) as usize;
    let mut map = MODULE_OPS.lock();
    if let Some((weak, ops)) = map.get(&key) {
        if weak.upgrade().is_some() {
            return Some(ops.clone());
        }
        map.remove(&key);
    }
    None
}

pub(crate) fn observe_distributor_query_duration_direct(
    metrics: Option<&Arc<QuerierOperationalMetrics>>,
    distributor: &Arc<Distributor>,
    method: &str,
    ok: bool,
    elapsed: Duration,
) {
    let status = if ok { "200" } else { "500" };
    if let Some(metrics) = metrics {
        metrics
            .distributor_query_duration
            .with_label_values(&[method, status])
            .observe(elapsed.as_secs_f64());
    } else if let Some(dist_qd) = &distributor.metrics.query_duration {
        dist_qd
            .with_label_values(&[method, status])
            .observe(elapsed.as_secs_f64());
    }
}

pub(crate) fn observe_distributor_query_duration_for_module(
    module: &QuerierModule,
    distributor: &Arc<Distributor>,
    method: &str,
    ok: bool,
    elapsed: Duration,
) {
    let ops = ops_for_module(module);
    observe_distributor_query_duration_direct(
        ops.as_ref().map(|o| &o.metrics),
        distributor,
        method,
        ok,
        elapsed,
    );
}

fn grpc_code_to_go_string(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "Canceled",
        tonic::Code::Unknown => "Unknown",
        tonic::Code::InvalidArgument => "InvalidArgument",
        tonic::Code::DeadlineExceeded => "DeadlineExceeded",
        tonic::Code::NotFound => "NotFound",
        tonic::Code::AlreadyExists => "AlreadyExists",
        tonic::Code::PermissionDenied => "PermissionDenied",
        tonic::Code::ResourceExhausted => "ResourceExhausted",
        tonic::Code::FailedPrecondition => "FailedPrecondition",
        tonic::Code::Aborted => "Aborted",
        tonic::Code::OutOfRange => "OutOfRange",
        tonic::Code::Unimplemented => "Unimplemented",
        tonic::Code::Internal => "Internal",
        tonic::Code::Unavailable => "Unavailable",
        tonic::Code::DataLoss => "DataLoss",
        tonic::Code::Unauthenticated => "Unauthenticated",
    }
}

fn mask_http_status_code(code: i32) -> String {
    format!("{}xx", code / 100)
}

/// Ported from `dskit/middleware/grpc_instrumentation.go` (`UnaryClientInstrumentInterceptor`,
/// `StreamClientInstrumentInterceptor`, `statusCodeToString`): masks HTTP status codes to
/// families (`4xx`/`5xx`) and reports native gRPC status codes by Go name.
fn grpc_status_label_from_tonic_status(status: &tonic::Status) -> String {
    if let Some(http_resp) = crate::grpc::httpgrpc_response_from_error(status) {
        if (100..=599).contains(&http_resp.code) {
            return mask_http_status_code(http_resp.code);
        }
    }
    grpc_code_to_go_string(status.code()).to_string()
}

fn grpc_status_label_from_query_error(err: &mimir_distributor::query::QueryError) -> String {
    if let Some(http_resp) =
        mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error(err)
    {
        if (100..=599).contains(&http_resp.code) {
            return mask_http_status_code(http_resp.code);
        }
        return http_resp.code.to_string();
    }
    if let Some(status) = mimir_common::errors::extract_status_from_error_chain(err) {
        return grpc_status_label_from_tonic_status(&status);
    }
    if err.is_canceled() {
        return "Canceled".to_string();
    }
    "Unknown".to_string()
}

fn grpc_status_label_from_stream_error(
    err: &mimir_proto::client::streaming::StreamError,
) -> String {
    if err.is_canceled() {
        return "Canceled".to_string();
    }
    if let Some(status) = mimir_common::errors::extract_status_from_error_chain(err) {
        return grpc_status_label_from_tonic_status(&status);
    }
    "Unknown".to_string()
}

fn header_map_wire_bytes(headers: &http::HeaderMap) -> usize {
    headers
        .iter()
        .map(|(k, v)| k.as_str().len() + v.as_bytes().len())
        .sum()
}

#[derive(Clone)]
struct WireRpcTracker {
    operation: String,
    zone: String,
    metrics: Arc<IngesterClientMetrics>,
    started: std::time::Instant,
    finished: Arc<std::sync::atomic::AtomicBool>,
    empty_eos_ok: Arc<std::sync::atomic::AtomicBool>,
}

impl WireRpcTracker {
    fn add_bytes(&self, bytes: usize) {
        if bytes > 0 {
            self.metrics
                .transferred_bytes
                .with_label_values(&[self.zone.as_str()])
                .inc_by(bytes as f64);
        }
    }

    fn finish(&self, status: &str) {
        if !self.finished.swap(true, std::sync::atomic::Ordering::AcqRel) {
            self.metrics
                .request_duration
                .with_label_values(&[self.operation.as_str(), status])
                .observe(self.started.elapsed().as_secs_f64());
        }
    }
}

/// Extension carrying per-RPC tracking state between `WireInstrumentedIngesterQueryClient`
/// and `WireBytesChannel`.
#[derive(Clone)]
struct WireRpcContext {
    reached_transport: Arc<std::sync::atomic::AtomicBool>,
    empty_eos_ok: Arc<std::sync::atomic::AtomicBool>,
}

struct WireOutBody {
    inner: tonic::body::BoxBody,
    tracker: WireRpcTracker,
}

impl hyper::body::Body for WireOutBody {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<hyper::body::Frame<Self::Data>, Self::Error>>>
    {
        match std::pin::Pin::new(&mut self.inner).poll_frame(cx) {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.tracker.add_bytes(data.len());
                }
                std::task::Poll::Ready(Some(Ok(frame)))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

struct WireInBody<B> {
    inner: B,
    tracker: WireRpcTracker,
}

impl<B> Drop for WireInBody<B> {
    fn drop(&mut self) {
        let status = if self
            .tracker
            .empty_eos_ok
            .load(std::sync::atomic::Ordering::Acquire)
        {
            "OK"
        } else {
            "Canceled"
        };
        self.tracker.finish(status);
    }
}

impl<B> hyper::body::Body for WireInBody<B>
where
    B: hyper::body::Body<Data = bytes::Bytes> + Unpin,
{
    type Data = bytes::Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<hyper::body::Frame<Self::Data>, Self::Error>>>
    {
        match std::pin::Pin::new(&mut self.inner).poll_frame(cx) {
            std::task::Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.tracker.add_bytes(data.len());
                } else if let Some(trailers) = frame.trailers_ref() {
                    self.tracker.add_bytes(header_map_wire_bytes(trailers));
                    let label = tonic::Status::from_header_map(trailers)
                        .map(|s| grpc_status_label_from_tonic_status(&s))
                        .unwrap_or_else(|| "OK".to_string());
                    self.tracker.finish(&label);
                }
                std::task::Poll::Ready(Some(Ok(frame)))
            }
            std::task::Poll::Ready(None) => {
                self.tracker.finish("OK");
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Ready(Some(Err(err))) => {
                self.tracker.finish("Unavailable");
                std::task::Poll::Ready(Some(Err(err)))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

/// Transport-layer Tower service sitting BELOW `GrpcCompressionChannel` and ABOVE
/// `tonic::transport::Channel`, matching Go `pkg/util/grpcstats/bytes_tracker.go`
/// (`InHeader`, `InPayload`, `InTrailer`, `OutPayload` wire lengths including 5-byte gRPC
/// framing and post-compression payload sizes) and `dskit/middleware/grpc_instrumentation.go`.
#[derive(Clone)]
struct WireBytesChannel<S = tonic::transport::Channel> {
    inner: S,
    zone: String,
    metrics: Arc<IngesterClientMetrics>,
}

impl<S, B> tower::Service<http::Request<tonic::body::BoxBody>> for WireBytesChannel<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>, Response = http::Response<B>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: hyper::body::Body<Data = bytes::Bytes> + Unpin + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Response = http::Response<WireInBody<B>>;
    type Error = S::Error;
    type Future = futures::future::BoxFuture<
        'static,
        std::result::Result<Self::Response, Self::Error>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let operation = req.uri().path().to_string();
        let rpc_ctx = req.extensions().get::<WireRpcContext>().cloned();
        if let Some(ctx) = &rpc_ctx {
            ctx.reached_transport
                .store(true, std::sync::atomic::Ordering::Release);
        }
        let empty_eos_ok = rpc_ctx
            .map(|c| c.empty_eos_ok)
            .unwrap_or_else(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let tracker = WireRpcTracker {
            operation,
            zone: self.zone.clone(),
            metrics: Arc::clone(&self.metrics),
            started: std::time::Instant::now(),
            finished: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok,
        };
        let (parts, body) = req.into_parts();
        let out_body = tonic::body::BoxBody::new(WireOutBody {
            inner: body,
            tracker: tracker.clone(),
        });
        let fut = self.inner.call(http::Request::from_parts(parts, out_body));
        Box::pin(async move {
            match fut.await {
                Ok(resp) => {
                    tracker.add_bytes(header_map_wire_bytes(resp.headers()));
                    if resp.headers().contains_key(tonic::Status::GRPC_STATUS) {
                        let label = tonic::Status::from_header_map(resp.headers())
                            .map(|s| grpc_status_label_from_tonic_status(&s))
                            .unwrap_or_else(|| "OK".to_string());
                        tracker.finish(&label);
                    }
                    let (parts, body) = resp.into_parts();
                    Ok(http::Response::from_parts(
                        parts,
                        WireInBody {
                            inner: body,
                            tracker,
                        },
                    ))
                }
                Err(err) => {
                    tracker.finish("Unavailable");
                    Err(err)
                }
            }
        })
    }
}

struct WireQueryStreamClient {
    inner: Box<dyn mimir_proto::client::streaming::QueryStreamClient>,
    saw_any_series: bool,
    empty_eos_ok: Arc<std::sync::atomic::AtomicBool>,
}

#[tonic::async_trait]
impl mimir_proto::client::streaming::QueryStreamClient for WireQueryStreamClient {
    async fn recv(
        &mut self,
    ) -> std::result::Result<
        Option<mimir_proto::ingesterpb::QueryStreamResponse>,
        mimir_proto::client::streaming::StreamError,
    > {
        let res = self.inner.recv().await?;
        if let Some(msg) = &res {
            if !msg.streaming_series.is_empty() || !msg.streaming_series_chunks.is_empty() {
                self.saw_any_series = true;
            }
            if msg.is_end_of_series_stream && !self.saw_any_series {
                self.empty_eos_ok
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
        Ok(res)
    }

    fn close_send(&mut self) {
        self.inner.close_send();
    }
}

fn wire_request_with_user<T>(
    message: T,
    user: &str,
    ctx: &mimir_ring::ring::replication_set_tracker::RingContext,
    cluster_label: &str,
    rpc_ctx: WireRpcContext,
) -> std::result::Result<tonic::Request<T>, mimir_distributor::query::QueryError> {
    use mimir_distributor::query::QueryError;
    let mut request = tonic::Request::new(message);
    request.extensions_mut().insert(rpc_ctx);
    let md = request.metadata_mut();
    if !user.is_empty() {
        let value = user
            .parse()
            .map_err(|e| QueryError::message(format!("invalid tenant metadata: {e}")))?;
        md.insert(mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME, value);
    }
    if !cluster_label.is_empty() {
        let value = cluster_label
            .parse()
            .map_err(|e| QueryError::message(format!("invalid cluster validation label: {e}")))?;
        md.insert(
            crate::ingester_query_client::CLUSTER_VALIDATION_LABEL_MD_KEY,
            value,
        );
    }
    if let Some(consistency) = ctx
        .value::<mimir_querier::api::ReadConsistencyContext, mimir_querier::api::ReadConsistencyContext>()
    {
        let mut entries: Vec<_> = mimir_querier::api::client_metadata(&consistency)
            .into_iter()
            .collect();
        entries.sort();
        for (key, value) in entries {
            let key = tonic::metadata::MetadataKey::from_bytes(key.as_bytes()).map_err(|e| {
                QueryError::message(format!("invalid read consistency metadata key: {e}"))
            })?;
            let value = value.parse().map_err(|e| {
                QueryError::message(format!("invalid read consistency metadata: {e}"))
            })?;
            md.append(key, value);
        }
    }
    Ok(request)
}

async fn wire_until_done<T>(
    ctx: &mimir_ring::ring::replication_set_tracker::RingContext,
    rpc: impl std::future::Future<Output = std::result::Result<T, tonic::Status>>,
) -> std::result::Result<T, mimir_distributor::query::QueryError> {
    tokio::select! {
        biased;
        _ = ctx.done() => Err(mimir_distributor::query::QueryError::canceled()),
        res = rpc => res.map_err(mimir_distributor::query::QueryError::from),
    }
}

struct WireResponseStream<T> {
    inner: tonic::codec::Streaming<T>,
    ctx: mimir_ring::ring::replication_set_tracker::RingContext,
}

impl<T: Send + 'static> mimir_distributor::query::ResponseStream<T> for WireResponseStream<T> {
    fn recv<'a>(
        &'a mut self,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<Option<T>, mimir_distributor::query::QueryError>,
    > {
        Box::pin(async move { wire_until_done(&self.ctx, self.inner.message()).await })
    }
}

struct WireInstrumentedIngesterQueryClient {
    client: mimir_proto::ingesterpb::ingester_client::IngesterClient<
        crate::grpc::GrpcCompressionChannel<WireBytesChannel<tonic::transport::Channel>>,
    >,
    cluster_label: String,
    metrics: Arc<IngesterClientMetrics>,
}

impl WireInstrumentedIngesterQueryClient {
    fn new(
        channel: tonic::transport::Channel,
        settings: &mimir_common::grpc::GrpcClientSettings,
        cluster_label: String,
        zone: String,
        metrics: Arc<IngesterClientMetrics>,
    ) -> Self {
        let wire = WireBytesChannel {
            inner: channel,
            zone,
            metrics: Arc::clone(&metrics),
        };
        let compressed = crate::grpc::GrpcCompressionChannel::new(
            wire,
            &settings.grpc_compression,
            settings.max_recv_msg_size,
            settings.max_send_msg_size,
        );
        let client = mimir_proto::ingesterpb::ingester_client::IngesterClient::new(compressed)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Self {
            client,
            cluster_label,
            metrics,
        }
    }

    fn observe_pre_transport_error(
        &self,
        operation: &str,
        started: std::time::Instant,
        rpc_ctx: &WireRpcContext,
        err: &mimir_distributor::query::QueryError,
    ) {
        if !rpc_ctx
            .reached_transport
            .load(std::sync::atomic::Ordering::Acquire)
        {
            let status = grpc_status_label_from_query_error(err);
            self.metrics
                .request_duration
                .with_label_values(&[operation, status.as_str()])
                .observe(started.elapsed().as_secs_f64());
        }
    }
}

impl mimir_distributor::query::IngesterQueryClient for WireInstrumentedIngesterQueryClient {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::QueryRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<dyn mimir_proto::client::streaming::QueryStreamClient>,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/QueryStream",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.query_stream(request)).await {
                Ok(resp) => Ok(Box::new(WireQueryStreamClient {
                    inner: Box::new(resp.into_inner()),
                    saw_any_series: false,
                    empty_eos_ok: rpc_ctx.empty_eos_ok,
                }) as Box<dyn mimir_proto::client::streaming::QueryStreamClient>),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/QueryStream",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::ExemplarQueryRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::ExemplarQueryResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/QueryExemplars",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.query_exemplars(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/QueryExemplars",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn label_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::LabelValuesResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelValues",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.label_values(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/LabelValues",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn label_names<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelNamesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::LabelNamesResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelNames",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.label_names(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/LabelNames",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::MetricsForLabelMatchersRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::MetricsForLabelMatchersResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/MetricsForLabelMatchers",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.metrics_for_label_matchers(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/MetricsForLabelMatchers",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::MetricsMetadataRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::MetricsMetadataResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/MetricsMetadata",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.metrics_metadata(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/MetricsMetadata",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelNamesAndValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::LabelNamesAndValuesResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelNamesAndValues",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.label_names_and_values(request)).await {
                Ok(resp) => Ok(Box::new(WireResponseStream {
                    inner: resp.into_inner(),
                    ctx: ctx.clone(),
                })
                    as Box<
                        dyn mimir_distributor::query::ResponseStream<
                            mimir_proto::ingesterpb::LabelNamesAndValuesResponse,
                        >,
                    >),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelNamesAndValues",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelValuesCardinalityRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::LabelValuesCardinalityResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelValuesCardinality",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.label_values_cardinality(request)).await {
                Ok(resp) => Ok(Box::new(WireResponseStream {
                    inner: resp.into_inner(),
                    ctx: ctx.clone(),
                })
                    as Box<
                        dyn mimir_distributor::query::ResponseStream<
                            mimir_proto::ingesterpb::LabelValuesCardinalityResponse,
                        >,
                    >),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/LabelValuesCardinality",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn active_series<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::ActiveSeriesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::ActiveSeriesResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/ActiveSeries",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.active_series(request)).await {
                Ok(resp) => Ok(Box::new(WireResponseStream {
                    inner: resp.into_inner(),
                    ctx: ctx.clone(),
                })
                    as Box<
                        dyn mimir_distributor::query::ResponseStream<
                            mimir_proto::ingesterpb::ActiveSeriesResponse,
                        >,
                    >),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/ActiveSeries",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::SearchLabelNamesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::SearchResultBatch,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/SearchLabelNames",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.search_label_names(request)).await {
                Ok(resp) => Ok(Box::new(WireResponseStream {
                    inner: resp.into_inner(),
                    ctx: ctx.clone(),
                })
                    as Box<
                        dyn mimir_distributor::query::ResponseStream<
                            mimir_proto::ingesterpb::SearchResultBatch,
                        >,
                    >),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/SearchLabelNames",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::SearchLabelValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::SearchResultBatch,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(req.clone(), user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/SearchLabelValues",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            match wire_until_done(ctx, client.search_label_values(request)).await {
                Ok(resp) => Ok(Box::new(WireResponseStream {
                    inner: resp.into_inner(),
                    ctx: ctx.clone(),
                })
                    as Box<
                        dyn mimir_distributor::query::ResponseStream<
                            mimir_proto::ingesterpb::SearchResultBatch,
                        >,
                    >),
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/SearchLabelValues",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    Err(err)
                }
            }
        })
    }

    fn user_stats<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::UserStatsRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::UserStatsResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(*req, user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/UserStats",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.user_stats(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/UserStats",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::UserStatsRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::UsersStatsResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        let started = std::time::Instant::now();
        let rpc_ctx = WireRpcContext {
            reached_transport: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            empty_eos_ok: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        let request =
            wire_request_with_user(*req, user_id, ctx, &self.cluster_label, rpc_ctx.clone());
        Box::pin(async move {
            let mut client = self.client.clone();
            let request = match request {
                Ok(r) => r,
                Err(err) => {
                    self.observe_pre_transport_error(
                        "/cortex.Ingester/AllUserStats",
                        started,
                        &rpc_ctx,
                        &err,
                    );
                    return Err(err);
                }
            };
            let res = wire_until_done(ctx, client.all_user_stats(request))
                .await
                .map(|r| r.into_inner());
            if let Err(err) = &res {
                self.observe_pre_transport_error(
                    "/cortex.Ingester/AllUserStats",
                    started,
                    &rpc_ctx,
                    err,
                );
            }
            res
        })
    }
}

struct WireInstrumentedIngesterQueryPool {
    settings: mimir_common::grpc::GrpcClientSettings,
    cluster_label: String,
    metrics: Arc<IngesterClientMetrics>,
    clients: parking_lot::Mutex<
        std::collections::HashMap<(String, String), Arc<dyn mimir_distributor::query::IngesterQueryClient>>,
    >,
}

impl WireInstrumentedIngesterQueryPool {
    fn new(
        cfg: &mimir_config::IngesterClientConfig,
        metrics: Arc<IngesterClientMetrics>,
    ) -> Result<Self> {
        let (settings, cluster_label) = crate::ingester_query_client::ingester_client_settings(cfg)
            .map_err(|e| anyhow!("invalid ingester client config: {e}"))?;
        Ok(Self {
            settings,
            cluster_label,
            metrics,
            clients: parking_lot::Mutex::new(std::collections::HashMap::new()),
        })
    }
}

impl mimir_distributor::query::IngesterClientPool for WireInstrumentedIngesterQueryPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Arc<dyn mimir_distributor::query::IngesterQueryClient>,
            mimir_distributor::query::QueryError,
        >,
    > {
        let key = (instance.addr.clone(), instance.zone.clone());
        let existing = self.clients.lock().get(&key).cloned();
        Box::pin(async move {
            if let Some(client) = existing {
                return Ok(client);
            }
            let channel = self
                .settings
                .connect(&key.0)
                .map_err(mimir_distributor::query::QueryError::message)?
                .connect()
                .await
                .map_err(|e| mimir_distributor::query::QueryError::message(e.to_string()))?;
            let client: Arc<dyn mimir_distributor::query::IngesterQueryClient> =
                Arc::new(WireInstrumentedIngesterQueryClient::new(
                    channel,
                    &self.settings,
                    self.cluster_label.clone(),
                    key.1.clone(),
                    Arc::clone(&self.metrics),
                ));
            self.clients.lock().insert(key, Arc::clone(&client));
            Ok(client)
        })
    }
}

struct InstrumentedIngesterClientPool {
    inner: Arc<dyn mimir_distributor::query::IngesterClientPool>,
    metrics: Arc<IngesterClientMetrics>,
}

impl mimir_distributor::query::IngesterClientPool for InstrumentedIngesterClientPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Arc<dyn mimir_distributor::query::IngesterQueryClient>,
            mimir_distributor::query::QueryError,
        >,
    > {
        let zone = instance.zone.clone();
        let metrics = Arc::clone(&self.metrics);
        Box::pin(async move {
            let inner = self.inner.get_client_for_instance(instance).await?;
            Ok(Arc::new(InstrumentedIngesterQueryClient {
                inner,
                zone,
                metrics,
            }) as Arc<dyn mimir_distributor::query::IngesterQueryClient>)
        })
    }
}

struct InstrumentedIngesterQueryClient {
    inner: Arc<dyn mimir_distributor::query::IngesterQueryClient>,
    zone: String,
    metrics: Arc<IngesterClientMetrics>,
}

const GRPC_FRAME_HEADER_LEN: usize = 5;

impl InstrumentedIngesterQueryClient {
    fn add_bytes(&self, bytes: usize) {
        if bytes > 0 {
            self.metrics
                .transferred_bytes
                .with_label_values(&[self.zone.as_str()])
                .inc_by(bytes as f64);
        }
    }

    fn observe_unary<T: prost::Message>(
        &self,
        operation: &str,
        req_len: usize,
        started: std::time::Instant,
        res: &std::result::Result<T, mimir_distributor::query::QueryError>,
    ) {
        let elapsed = started.elapsed().as_secs_f64();
        let status = match res {
            Ok(resp) => {
                self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                self.add_bytes(GRPC_FRAME_HEADER_LEN + resp.encoded_len());
                "OK".to_string()
            }
            Err(err) => grpc_status_label_from_query_error(err),
        };
        self.metrics
            .request_duration
            .with_label_values(&[operation, status.as_str()])
            .observe(elapsed);
    }
}

struct InstrumentedQueryStreamClient {
    inner: Box<dyn mimir_proto::client::streaming::QueryStreamClient>,
    operation: &'static str,
    zone: String,
    metrics: Arc<IngesterClientMetrics>,
    started: std::time::Instant,
    finished: bool,
    saw_any_series: bool,
    saw_empty_eos: bool,
}

impl InstrumentedQueryStreamClient {
    fn finish(&mut self, status: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.metrics
            .request_duration
            .with_label_values(&[self.operation, status])
            .observe(self.started.elapsed().as_secs_f64());
    }
}

impl Drop for InstrumentedQueryStreamClient {
    fn drop(&mut self) {
        let status = if self.saw_empty_eos { "OK" } else { "Canceled" };
        self.finish(status);
    }
}

#[tonic::async_trait]
impl mimir_proto::client::streaming::QueryStreamClient for InstrumentedQueryStreamClient {
    async fn recv(
        &mut self,
    ) -> std::result::Result<
        Option<mimir_proto::ingesterpb::QueryStreamResponse>,
        mimir_proto::client::streaming::StreamError,
    > {
        use prost::Message;
        match self.inner.recv().await {
            Ok(Some(msg)) => {
                if !msg.streaming_series.is_empty()
                    || !msg.streaming_series_chunks.is_empty()
                {
                    self.saw_any_series = true;
                }
                if msg.is_end_of_series_stream && !self.saw_any_series {
                    self.saw_empty_eos = true;
                }
                self.metrics
                    .transferred_bytes
                    .with_label_values(&[self.zone.as_str()])
                    .inc_by((GRPC_FRAME_HEADER_LEN + msg.encoded_len()) as f64);
                Ok(Some(msg))
            }
            Ok(None) => {
                self.finish("OK");
                Ok(None)
            }
            Err(err) => {
                let status = grpc_status_label_from_stream_error(&err);
                self.finish(&status);
                Err(err)
            }
        }
    }

    fn close_send(&mut self) {
        self.inner.close_send();
    }
}

struct InstrumentedResponseStream<T: prost::Message + Send + 'static> {
    inner: Box<dyn mimir_distributor::query::ResponseStream<T>>,
    operation: &'static str,
    zone: String,
    metrics: Arc<IngesterClientMetrics>,
    started: std::time::Instant,
    finished: bool,
}

impl<T: prost::Message + Send + 'static> InstrumentedResponseStream<T> {
    fn finish(&mut self, status: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.metrics
            .request_duration
            .with_label_values(&[self.operation, status])
            .observe(self.started.elapsed().as_secs_f64());
    }
}

impl<T: prost::Message + Send + 'static> Drop for InstrumentedResponseStream<T> {
    fn drop(&mut self) {
        self.finish("Canceled");
    }
}

impl<T: prost::Message + Send + 'static> mimir_distributor::query::ResponseStream<T>
    for InstrumentedResponseStream<T>
{
    fn recv<'a>(
        &'a mut self,
    ) -> futures::future::BoxFuture<'a, std::result::Result<Option<T>, mimir_distributor::query::QueryError>>
    {
        Box::pin(async move {
            match self.inner.recv().await {
                Ok(Some(msg)) => {
                    self.metrics
                        .transferred_bytes
                        .with_label_values(&[self.zone.as_str()])
                        .inc_by((GRPC_FRAME_HEADER_LEN + msg.encoded_len()) as f64);
                    Ok(Some(msg))
                }
                Ok(None) => {
                    self.finish("OK");
                    Ok(None)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.finish(&status);
                    Err(err)
                }
            }
        })
    }
}

impl mimir_distributor::query::IngesterQueryClient for InstrumentedIngesterQueryClient {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::QueryRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<dyn mimir_proto::client::streaming::QueryStreamClient>,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.query_stream(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedQueryStreamClient {
                        inner: stream,
                        operation: "/cortex.Ingester/QueryStream",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                        saw_any_series: false,
                        saw_empty_eos: false,
                    }) as Box<dyn mimir_proto::client::streaming::QueryStreamClient>)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&["/cortex.Ingester/QueryStream", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::ExemplarQueryRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::ExemplarQueryResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.query_exemplars(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/QueryExemplars", req_len, started, &res);
            res
        })
    }

    fn label_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::LabelValuesResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.label_values(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelValues", req_len, started, &res);
            res
        })
    }

    fn label_names<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelNamesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::LabelNamesResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.label_names(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelNames", req_len, started, &res);
            res
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::MetricsForLabelMatchersRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::MetricsForLabelMatchersResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.metrics_for_label_matchers(ctx, user_id, req).await;
            self.observe_unary(
                "/cortex.Ingester/MetricsForLabelMatchers",
                req_len,
                started,
                &res,
            );
            res
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::MetricsMetadataRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::MetricsMetadataResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.metrics_metadata(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/MetricsMetadata", req_len, started, &res);
            res
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelNamesAndValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::LabelNamesAndValuesResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.label_names_and_values(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedResponseStream {
                        inner: stream,
                        operation: "/cortex.Ingester/LabelNamesAndValues",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                    })
                        as Box<
                            dyn mimir_distributor::query::ResponseStream<
                                mimir_proto::ingesterpb::LabelNamesAndValuesResponse,
                            >,
                        >)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&[
                            "/cortex.Ingester/LabelNamesAndValues",
                            status.as_str(),
                        ])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::LabelValuesCardinalityRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::LabelValuesCardinalityResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.label_values_cardinality(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedResponseStream {
                        inner: stream,
                        operation: "/cortex.Ingester/LabelValuesCardinality",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                    })
                        as Box<
                            dyn mimir_distributor::query::ResponseStream<
                                mimir_proto::ingesterpb::LabelValuesCardinalityResponse,
                            >,
                        >)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&[
                            "/cortex.Ingester/LabelValuesCardinality",
                            status.as_str(),
                        ])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn active_series<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::ActiveSeriesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::ActiveSeriesResponse,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.active_series(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedResponseStream {
                        inner: stream,
                        operation: "/cortex.Ingester/ActiveSeries",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                    })
                        as Box<
                            dyn mimir_distributor::query::ResponseStream<
                                mimir_proto::ingesterpb::ActiveSeriesResponse,
                            >,
                        >)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&["/cortex.Ingester/ActiveSeries", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::SearchLabelNamesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::SearchResultBatch,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.search_label_names(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedResponseStream {
                        inner: stream,
                        operation: "/cortex.Ingester/SearchLabelNames",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                    })
                        as Box<
                            dyn mimir_distributor::query::ResponseStream<
                                mimir_proto::ingesterpb::SearchResultBatch,
                            >,
                        >)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&["/cortex.Ingester/SearchLabelNames", status.as_str()])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::SearchLabelValuesRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            Box<
                dyn mimir_distributor::query::ResponseStream<
                    mimir_proto::ingesterpb::SearchResultBatch,
                >,
            >,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            match self.inner.search_label_values(ctx, user_id, req).await {
                Ok(stream) => {
                    self.add_bytes(GRPC_FRAME_HEADER_LEN + req_len);
                    Ok(Box::new(InstrumentedResponseStream {
                        inner: stream,
                        operation: "/cortex.Ingester/SearchLabelValues",
                        zone: self.zone.clone(),
                        metrics: Arc::clone(&self.metrics),
                        started,
                        finished: false,
                    })
                        as Box<
                            dyn mimir_distributor::query::ResponseStream<
                                mimir_proto::ingesterpb::SearchResultBatch,
                            >,
                        >)
                }
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&[
                            "/cortex.Ingester/SearchLabelValues",
                            status.as_str(),
                        ])
                        .observe(started.elapsed().as_secs_f64());
                    Err(err)
                }
            }
        })
    }

    fn user_stats<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::UserStatsRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::UserStatsResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/UserStats", req_len, started, &res);
            res
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        user_id: &'a str,
        req: &'a mimir_proto::ingesterpb::UserStatsRequest,
    ) -> futures::future::BoxFuture<
        'a,
        std::result::Result<
            mimir_proto::ingesterpb::UsersStatsResponse,
            mimir_distributor::query::QueryError,
        >,
    > {
        use prost::Message;
        let started = std::time::Instant::now();
        let req_len = req.encoded_len();
        Box::pin(async move {
            let res = self.inner.all_user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/AllUserStats", req_len, started, &res);
            res
        })
    }
}

pub(crate) fn distributor_query_with_ops(
    distributor: &Arc<Distributor>,
    ops: Option<&QuerierModuleOps>,
) -> mimir_distributor::query::DistributorQuery {
    let base = &distributor.query;
    let client_pool: Arc<dyn mimir_distributor::query::IngesterClientPool> = match ops {
        Some(ops) => match &ops.ingester_pool {
            Some(pool) => Arc::clone(pool),
            None => Arc::new(InstrumentedIngesterClientPool {
                inner: Arc::clone(&base.client_pool),
                metrics: Arc::clone(&ops.metrics.ingester_client),
            }),
        },
        None => Arc::clone(&base.client_pool),
    };
    mimir_distributor::query::DistributorQuery {
        config: base.config.clone(),
        limits: Arc::clone(&base.limits),
        ingesters_ring: Arc::clone(&base.ingesters_ring),
        partition_rings: base.partition_rings.clone(),
        compartment_router: base.compartment_router.clone(),
        client_pool,
        compartments_hit: base.compartments_hit.clone(),
    }
}

pub(crate) fn instrumented_distributor_query_for_module(
    module: &QuerierModule,
    distributor: &Arc<Distributor>,
) -> mimir_distributor::query::DistributorQuery {
    let ops = ops_for_module(module);
    distributor_query_with_ops(distributor, ops.as_ref())
}

type FrontendHealthCheckFn =
    dyn Fn(&str, Duration) -> futures::future::BoxFuture<'static, bool> + Send + Sync;

struct CachedFrontendEntry {
    client: Arc<dyn mimir_querier::worker::FrontendClient>,
    unhealthy_since: Option<std::time::Instant>,
}

/// Health-checked frontend client pool maintaining `cortex_querier_query_frontend_clients`,
/// matching Go `pkg/querier/worker/scheduler_processor.go:96-109` and
/// `dskit/ring/client/pool.go:271-288`.
struct HealthCheckedFrontendClientPool {
    inner: Arc<dyn mimir_querier::worker::stream_writer::FrontendClientPool>,
    clients: parking_lot::Mutex<std::collections::HashMap<String, CachedFrontendEntry>>,
    clients_gauge: prometheus::Gauge,
    health_check: Arc<FrontendHealthCheckFn>,
    check_interval: Duration,
    health_check_timeout: Duration,
    grace_period: Duration,
}

async fn grpc_frontend_health_check(address: String, timeout: Duration) -> bool {
    let endpoint = if address.contains("://") {
        address
    } else {
        format!("http://{address}")
    };
    let check = async {
        let ep = tonic::transport::Endpoint::from_shared(endpoint)
            .ok()?
            .connect_timeout(timeout)
            .timeout(timeout);
        let channel = ep.connect().await.ok()?;
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready().await.ok()?;
        let path = http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check");
        let codec = tonic::codec::ProstCodec::<
            crate::grpc::HealthCheckRequest,
            crate::grpc::HealthCheckResponse,
        >::default();
        let resp = grpc
            .unary(
                tonic::Request::new(crate::grpc::HealthCheckRequest {
                    service: String::new(),
                }),
                path,
                codec,
            )
            .await
            .ok()?;
        // grpc.health.v1.HealthCheckResponse.ServingStatus.SERVING == 1
        Some(resp.into_inner().status == 1)
    };
    tokio::time::timeout(timeout, check)
        .await
        .ok()
        .flatten()
        .unwrap_or(false)
}

impl HealthCheckedFrontendClientPool {
    fn new(
        inner: Arc<dyn mimir_querier::worker::stream_writer::FrontendClientPool>,
        clients_gauge: prometheus::Gauge,
        check_interval: Duration,
        health_check_timeout: Duration,
        grace_period: Duration,
    ) -> Arc<Self> {
        clients_gauge.set(0.0);
        let health_check: Arc<FrontendHealthCheckFn> = Arc::new(|addr, timeout| {
            let addr = addr.to_string();
            Box::pin(grpc_frontend_health_check(addr, timeout))
        });
        Arc::new(Self {
            inner,
            clients: parking_lot::Mutex::new(std::collections::HashMap::new()),
            clients_gauge,
            health_check,
            check_interval,
            health_check_timeout,
            grace_period,
        })
    }

    async fn remove_stale_clients(&self) {
        let addresses: Vec<String> = self.clients.lock().keys().cloned().collect();
        for addr in addresses {
            let healthy = (self.health_check)(&addr, self.health_check_timeout).await;
            let now = std::time::Instant::now();
            let evicted = {
                let mut clients = self.clients.lock();
                if healthy {
                    if let Some(entry) = clients.get_mut(&addr) {
                        entry.unhealthy_since = None;
                    }
                    None
                } else {
                    let should_evict = match clients.get_mut(&addr) {
                        Some(entry) => {
                            let since = *entry.unhealthy_since.get_or_insert(now);
                            now.duration_since(since) >= self.grace_period
                        }
                        None => false,
                    };
                    if should_evict {
                        let removed = clients.remove(&addr).map(|e| e.client);
                        self.clients_gauge.set(clients.len() as f64);
                        removed
                    } else {
                        None
                    }
                }
            };
            if let Some(client) = evicted {
                client.close();
            }
        }
    }

    fn close_all(&self) {
        let drained: Vec<_> = {
            let mut clients = self.clients.lock();
            let items = clients.drain().map(|(_, e)| e.client).collect();
            self.clients_gauge.set(0.0);
            items
        };
        for client in drained {
            client.close();
        }
    }

    fn into_service(self: &Arc<Self>) -> Arc<dyn Service> {
        let pool_run = Arc::clone(self);
        let pool_stop = Arc::clone(self);
        let interval = self.check_interval;
        basic_service(
            None,
            Some(Box::new(move |ctx| {
                let pool = Arc::clone(&pool_run);
                Box::pin(async move {
                    let mut ticker = tokio::time::interval(interval);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    ticker.tick().await;
                    loop {
                        tokio::select! {
                            _ = ctx.canceled() => break,
                            _ = ticker.tick() => {
                                pool.remove_stale_clients().await;
                            }
                        }
                    }
                    Ok(())
                })
            })),
            Some(Box::new(move |_err| {
                let pool = Arc::clone(&pool_stop);
                Box::pin(async move {
                    pool.close_all();
                    Ok(())
                })
            })),
        )
    }
}

impl Drop for HealthCheckedFrontendClientPool {
    fn drop(&mut self) {
        self.close_all();
    }
}

#[async_trait::async_trait]
impl mimir_querier::worker::stream_writer::FrontendClientPool for HealthCheckedFrontendClientPool {
    async fn get_client_for(
        &self,
        address: &str,
    ) -> std::result::Result<
        Arc<dyn mimir_querier::worker::FrontendClient>,
        mimir_querier::worker::processor::BoxError,
    > {
        if let Some(entry) = self.clients.lock().get(address) {
            return Ok(Arc::clone(&entry.client));
        }
        let client = self.inner.get_client_for(address).await?;
        let mut clients = self.clients.lock();
        let entry = clients
            .entry(address.to_string())
            .or_insert_with(|| CachedFrontendEntry {
                client: Arc::clone(&client),
                unhealthy_since: None,
            });
        let result = Arc::clone(&entry.client);
        self.clients_gauge.set(clients.len() as f64);
        Ok(result)
    }
}

struct QuerierWorkerNotifications {
    state: std::sync::Weak<mimir_querier::worker::worker::WorkerState>,
}

impl mimir_scheduler::schedulerdiscovery::Notifications for QuerierWorkerNotifications {
    fn instance_added(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        if let Some(state) = self.state.upgrade() {
            mimir_querier::worker::worker::instance_added(&state, instance);
        }
    }

    fn instance_removed(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        if let Some(state) = self.state.upgrade() {
            mimir_querier::worker::worker::instance_removed(&state, instance);
        }
    }

    fn instance_changed(&self, instance: mimir_scheduler::schedulerdiscovery::Instance) {
        if let Some(state) = self.state.upgrade() {
            mimir_querier::worker::worker::instance_changed(&state, instance);
        }
    }
}

fn resolve_worker_hostname() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .filter(|out| out.status.success())
                .and_then(|out| {
                    String::from_utf8(out.stdout)
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
        })
}

fn build_querier_worker_with_check_interval(
    mut cfg: WorkerConfig,
    http_handler: Arc<dyn RequestHandler>,
    protobuf_handler: Arc<dyn ProtobufRequestHandler>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    memberlist_kv: Option<Arc<MemberlistKv>>,
    check_interval: Duration,
    health_check_timeout: Duration,
) -> Result<(
    Arc<mimir_querier::worker::worker::QuerierWorker>,
    Arc<HealthCheckedFrontendClientPool>,
    String,
)> {
    if cfg.querier_id.is_empty() {
        cfg.querier_id = resolve_worker_hostname()
            .ok_or_else(|| anyhow!("failed to get hostname for configuring querier ID"))?;
    }
    if !cfg.is_scheduler_configured() {
        return Err(anyhow!("no query-scheduler address"));
    }
    mimir_querier::worker::context::log_info(
        &logger,
        &[
            ("msg", "Starting querier worker connected to query-scheduler"),
            ("scheduler", &cfg.scheduler_address),
        ],
    );
    let resolved_id = cfg.querier_id.clone();

    let frontend_clients_gauge = prometheus::Gauge::with_opts(prometheus::Opts::new(
        "cortex_querier_query_frontend_clients",
        "The current number of clients connected to query-frontend.",
    ))
    .map_err(|e| anyhow!("creating query frontend clients metric: {e}"))?;
    registry
        .register(Box::new(frontend_clients_gauge.clone()))
        .map_err(|e| anyhow!("registering query frontend clients metric: {e}"))?;

    let mut processor = Arc::try_unwrap(
        mimir_querier::worker::scheduler_processor::SchedulerProcessor::new(
            &cfg,
            http_handler,
            protobuf_handler,
            Arc::clone(&logger),
            Some(registry),
        ),
    )
    .ok()
    .expect("fresh SchedulerProcessor has unique Arc");
    let frontend_pool = HealthCheckedFrontendClientPool::new(
        Arc::clone(&processor.frontend_pool),
        frontend_clients_gauge,
        check_interval,
        health_check_timeout,
        cfg.query_frontend_grpc_client_config.health_check_grace_period,
    );
    let frontend_pool_service = frontend_pool.into_service();
    processor.frontend_pool =
        Arc::clone(&frontend_pool) as Arc<dyn mimir_querier::worker::stream_writer::FrontendClientPool>;
    let processor: Arc<dyn mimir_querier::worker::Processor> = Arc::new(Arc::new(processor));

    let discovery_cfg = cfg.query_scheduler_discovery.clone();
    let address = cfg.scheduler_address.clone();
    let lookup_period = cfg.dns_lookup_period;
    let discovery_registry = registry.clone();
    type WorkerServiceFactory = dyn Fn(
            Arc<mimir_querier::worker::worker::WorkerState>,
        ) -> std::result::Result<Box<dyn Service>, String>
        + Send
        + Sync;
    let factory: Arc<WorkerServiceFactory> = Arc::new(move |state| {
        let notifications = Arc::new(QuerierWorkerNotifications {
            state: Arc::downgrade(&state),
        });
        let service = mimir_scheduler::schedulerdiscovery::new_with_memberlist_and_registry(
            discovery_cfg.clone(),
            memberlist_kv.clone(),
            address.clone(),
            lookup_period,
            "querier".to_string(),
            notifications,
            Some(&discovery_registry),
        )?;
        Ok(Box::new(service) as Box<dyn Service>)
    });

    let worker = mimir_querier::worker::worker::new_querier_worker_with_processor(
        cfg.query_scheduler_grpc_client_config.clone(),
        cfg.max_concurrent_requests,
        logger,
        processor,
        Some(factory),
        vec![frontend_pool_service],
        None,
    )
    .map_err(|e| anyhow!("failed to create querier worker: {e}"))?;
    Ok((worker, frontend_pool, resolved_id))
}

fn build_querier_worker(
    cfg: WorkerConfig,
    http_handler: Arc<dyn RequestHandler>,
    protobuf_handler: Arc<dyn ProtobufRequestHandler>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    memberlist_kv: Option<Arc<MemberlistKv>>,
) -> Result<Arc<mimir_querier::worker::worker::QuerierWorker>> {
    // Match Go pkg/querier/worker/scheduler_processor.go:101-106.
    let (worker, _pool, _id) = build_querier_worker_with_check_interval(
        cfg,
        http_handler,
        protobuf_handler,
        logger,
        registry,
        memberlist_kv,
        Duration::from_secs(5),
        Duration::from_secs(1),
    )?;
    Ok(worker)
}

pub(crate) fn register_querier_operational_metrics(
    registry: &Registry,
    distributor: Option<&Arc<Distributor>>,
    standalone_querier: bool,
) -> Result<Arc<QuerierOperationalMetrics>> {
    // Prometheus v1.NewAPI registers remote.NewReadHandler's two collectors even though Mimir
    // routes /read to its own querier.RemoteReadHandler (which does not observe them).
    let queries = prometheus::Gauge::with_opts(prometheus::Opts::new(
        "prometheus_remote_read_handler_queries",
        "The current number of remote read queries that are either in execution or queued on the handler.",
    ))
    .map_err(|e| anyhow!("creating remote read queries metric: {e}"))?;
    registry
        .register(Box::new(queries))
        .map_err(|e| anyhow!("registering remote read queries metric: {e}"))?;

    // Match Prometheus storage/remote/read_handler.go:68-76 native-only histogram options.
    let mut gate_opts = mimir_common::native_histogram::HistogramOpts::new(
        "prometheus_remote_read_handler_gate_wait_duration_seconds",
        "How long a remote read request spent waiting for the concurrency gate, including requests canceled while waiting.",
    );
    gate_opts.native_histogram_bucket_factor = 1.1;
    gate_opts.native_histogram_max_bucket_number = 100;
    gate_opts.native_histogram_min_reset_duration = Duration::from_secs(3600);
    let gate_wait = mimir_common::native_histogram::SingleHistogram::new(gate_opts)
        .map_err(|e| anyhow!("creating remote read gate wait metric: {e}"))?;
    registry
        .register(Box::new(gate_wait))
        .map_err(|e| anyhow!("registering remote read gate wait metric: {e}"))?;

    let request_duration = prometheus::HistogramVec::new(
        prometheus::HistogramOpts::new(
            "cortex_ingester_client_request_duration_seconds",
            "Time spent doing Ingester requests.",
        )
        .buckets(prometheus::exponential_buckets(0.001, 4.0, 8).unwrap_or_default()),
        &["operation", "status_code"],
    )
    .map_err(|e| anyhow!("creating ingester client duration metric: {e}"))?;
    registry
        .register(Box::new(request_duration.clone()))
        .map_err(|e| anyhow!("registering ingester client duration metric: {e}"))?;

    let transferred_bytes = prometheus::CounterVec::new(
        prometheus::Opts::new(
            "cortex_ingester_client_transferred_bytes_total",
            "Total bytes transferred to/from the ingester.",
        ),
        &["ingester_zone"],
    )
    .map_err(|e| anyhow!("creating ingester client bytes metric: {e}"))?;
    registry
        .register(Box::new(transferred_bytes.clone()))
        .map_err(|e| anyhow!("registering ingester client bytes metric: {e}"))?;

    if let Some(distributor) = distributor {
        if let Some(old_qd) = &distributor.metrics.query_duration {
            let _ = registry.unregister(Box::new(old_qd.clone()));
        }
        if standalone_querier {
            if let Some(old_labels) = &distributor.metrics.labels_histogram {
                let _ = registry.unregister(Box::new(old_labels.clone()));
            }
            let labels_per_sample = prometheus::Histogram::with_opts(
                prometheus::HistogramOpts::new(
                    "cortex_labels_per_sample",
                    "Number of labels per sample.",
                )
                .buckets(LABELS_PER_SAMPLE_BUCKETS.to_vec()),
            )
            .map_err(|e| anyhow!("creating labels per sample metric: {e}"))?;
            registry
                .register(Box::new(labels_per_sample))
                .map_err(|e| anyhow!("registering labels per sample metric: {e}"))?;
        }
    }

    let distributor_query_duration = prometheus::HistogramVec::new(
        prometheus::HistogramOpts::new(
            "cortex_distributor_query_duration_seconds",
            "Time spent executing expression and exemplar queries.",
        )
        .buckets(DISTRIBUTOR_QUERY_DURATION_BUCKETS.to_vec()),
        &["method", "status_code"],
    )
    .map_err(|e| anyhow!("creating distributor query duration metric: {e}"))?;
    registry
        .register(Box::new(distributor_query_duration.clone()))
        .map_err(|e| anyhow!("registering distributor query duration metric: {e}"))?;

    Ok(Arc::new(QuerierOperationalMetrics {
        ingester_client: Arc::new(IngesterClientMetrics {
            request_duration,
            transferred_bytes,
        }),
        distributor_query_duration,
    }))
}

#[derive(Clone)]
pub(crate) struct QuerierModule {
    pub queryable: Arc<dyn Queryable>,
    /// The queryable of the search handlers: no error translation, like NewQuerierHandler.
    pub search_queryable: Arc<dyn Queryable>,
    /// The ruler's own queryable (initRuler querier.New): no tenant federation or LBAC wrapper.
    pub ruler_queryable: Arc<dyn Queryable>,
    pub request_metrics: Arc<RequestMetrics>,
    pub classic_engine: Arc<classic::Engine>,
    pub streaming_engine: Arc<StreamingEngine>,
    #[allow(dead_code)]
    pub service: Arc<dyn Service>,
    pub ring: Option<Arc<Ring>>,
    pub extra_services: Vec<(String, Arc<dyn Service>)>,
    pub engine: String,
    pub fallback: bool,
    pub overrides: Overrides,
    pub distributor: Option<Arc<Distributor>>,
    pub register_query_api: bool,
    #[allow(dead_code)]
    pub register_worker_module: bool,
    pub register_querier_ring: bool,
    pub tenant_federation_enabled: bool,
    pub tenant_federation_max_tenants: usize,
    pub label_access_control_enabled: bool,
    pub exemplar_tenants_queried: Option<prometheus::Histogram>,
    pub config: Arc<MimirConfig>,
    /// `querier.timeout`: bounds every query's backend reads even without a `timeout` parameter.
    pub query_timeout: Duration,
}

async fn with_query_context<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    mimir_proto::client::streaming::with_unlimited_memory_tracker(
        mimir_proto::client::streaming::with_new_series_labels_deduplicator(
            mimir_proto::client::streaming::SeriesDeduplicatorMetrics::new(None),
            future,
        ),
    )
    .await
}

fn block_on<F>(future: F) -> F::Output
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            use mimir_querier::error_translate_queryable as translate;
            let trace_ctx = mimir_common::tracing::current_propagation_context();
            let task = scope.spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| {
                        let value = match trace_ctx {
                            Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, || {
                                runtime.block_on(future)
                            }),
                            None => runtime.block_on(future),
                        };
                        (value, translate::take_last_error_classification())
                    })
            });
            match task.join() {
                Ok(Ok((value, classification))) => {
                    translate::restore_last_error_classification(classification);
                    value
                }
                Ok(Err(err)) => panic!("querier runtime failed: {err}"),
                Err(_) => panic!("querier runtime thread panicked"),
            }
        }),
        Err(_) => match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime.block_on(future),
            Err(err) => panic!("failed to build querier runtime: {err}"),
        },
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn query_engine(cfg: &MimirConfig) -> String {
    extra_str(cfg, &["querier", "query_engine"], "querier.query-engine", "mimir")
}

pub(crate) fn fallback_enabled(cfg: &MimirConfig) -> bool {
    extra_bool(
        cfg,
        &["querier", "enable_query_engine_fallback"],
        "querier.enable-query-engine-fallback",
        true,
    )
}

#[derive(Clone)]
pub(crate) struct DistributorAdapter {
    distributor: Arc<Distributor>,
    tenant: String,
    ops: Option<QuerierModuleOps>,
}

pub(crate) const READ_CONSISTENCY_CONTEXT_KEY: &str = "querier.read-consistency";

/// Port of pkg/querier/api/consistency.go `ConsistencyExtractor`.
pub(crate) struct ConsistencyExtractor;

impl mimir_common::propagation::Extractor for ConsistencyExtractor {
    fn extract_from_carrier(
        &self,
        ctx: &mimir_common::propagation::Context,
        carrier: &dyn mimir_common::propagation::Carrier,
    ) -> mimir_common::propagation::Result<mimir_common::propagation::Context> {
        use mimir_querier::api as qapi;
        let mut consistency = read_consistency(ctx).unwrap_or_default();
        let level = carrier.get(qapi::READ_CONSISTENCY_HEADER);
        if qapi::is_valid_read_consistency(&level) {
            consistency.level = Some(level);
        }
        let offsets = carrier.get(qapi::READ_CONSISTENCY_OFFSETS_HEADER);
        if !offsets.is_empty() {
            consistency.offsets = Some(qapi::EncodedOffsets(offsets));
        }
        let delay = carrier.get(qapi::READ_CONSISTENCY_MAX_DELAY_HEADER);
        if !delay.is_empty() {
            if let Ok(nanos) =
                mimir_frontend::querymiddleware::errors::parse_go_duration_nanos(&delay)
            {
                if nanos > 0 {
                    consistency.max_delay = Some(Duration::from_nanos(nanos as u64));
                }
            }
        }
        if consistency == mimir_querier::api::ReadConsistencyContext::default() {
            return Ok(ctx.clone());
        }
        Ok(ctx.with_typed_value::<mimir_querier::api::ReadConsistencyContext, _>(
            READ_CONSISTENCY_CONTEXT_KEY,
            consistency,
        ))
    }
}

pub(crate) fn read_consistency(
    ctx: &mimir_common::propagation::Context,
) -> Option<mimir_querier::api::ReadConsistencyContext> {
    ctx.typed_value::<mimir_querier::api::ReadConsistencyContext, mimir_querier::api::ReadConsistencyContext>(
        READ_CONSISTENCY_CONTEXT_KEY,
    )
    .cloned()
}

pub(crate) fn propagation_with_rule_query_context(
    ctx: &mimir_ruler::query_utils::QueryContext,
) -> mimir_common::propagation::Context {
    let max_delay = ctx.read_consistency_max_delay.filter(|d| !d.is_zero());
    let propagation = mimir_common::propagation::Context::background();
    if ctx.read_consistency.is_none() && max_delay.is_none() {
        return propagation;
    }
    let consistency = mimir_querier::api::ReadConsistencyContext {
        level: ctx.read_consistency.map(|l| l.as_str().to_string()),
        offsets: None,
        max_delay,
    };
    propagation.with_typed_value::<mimir_querier::api::ReadConsistencyContext, _>(
        READ_CONSISTENCY_CONTEXT_KEY,
        consistency,
    )
}

pub(crate) fn query_context_with_propagation(
    tenant_id: String,
    propagation: &mimir_common::propagation::Context,
) -> QueryContext {
    let base = match read_consistency(propagation) {
        Some(consistency) => mimir_ring::ring::replication_set_tracker::RingContext::background()
            .with_value::<mimir_querier::api::ReadConsistencyContext, _>(consistency),
        None => mimir_ring::ring::replication_set_tracker::RingContext::background(),
    };
    match mimir_querier::query_context::query_cancellation(propagation) {
        Some(cancellation) => QueryContext::with_ring(tenant_id, ring_context_cancelled_by(&base, cancellation)),
        None => QueryContext::with_ring(tenant_id, base),
    }
}

/// Derives a ring context that is cancelled together with the query, so ingester RPCs of an
/// abandoned query are dropped instead of running to completion.
fn ring_context_cancelled_by(
    base: &mimir_ring::ring::replication_set_tracker::RingContext,
    cancellation: mimir_querier::block_streaming::StreamContext,
) -> mimir_ring::ring::replication_set_tracker::RingContext {
    let (ring_ctx, ring_cancel) = match cancellation.deadline() {
        Some(deadline) => {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            base.with_timeout(remaining)
        }
        None => base.with_cancel_cause(),
    };
    let cancel_with_cause = move |cancellation: &mimir_querier::block_streaming::StreamContext| {
        let cause = cancellation
            .cause()
            .unwrap_or_else(|| "context canceled".to_string());
        ring_cancel.cancel(Some(Arc::new(std::io::Error::other(cause))));
    };
    if cancellation.is_cancelled() {
        cancel_with_cause(&cancellation);
        return ring_ctx;
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let ring_ctx_watch = ring_ctx.clone();
        handle.spawn(async move {
            tokio::select! {
                _ = cancellation.cancelled() => cancel_with_cause(&cancellation),
                _ = ring_ctx_watch.done() => {}
            }
        });
    }
    ring_ctx
}

/// Request-scoped values the querier read path propagates from HTTP headers.
#[cfg(test)]
pub(crate) fn query_propagation(headers: &HeaderMap) -> mimir_common::propagation::Context {
    query_propagation_with(headers, false)
}

/// The `propagation.MultiExtractor` initQuerier builds: the consistency extractor plus, with
/// `-auth.label-access-control-enabled`, `querier_labelaccess.NewExtractor`.
pub(crate) fn query_extractor(label_access_control_enabled: bool) -> mimir_common::propagation::MultiExtractor {
    let mut extractors: Vec<Box<dyn mimir_common::propagation::Extractor>> =
        vec![Box::new(ConsistencyExtractor)];
    if label_access_control_enabled {
        extractors.push(Box::new(mimir_querier::labelaccess::new_extractor()));
    }
    mimir_common::propagation::MultiExtractor::new(extractors)
}

/// UTF-8 aware HTTP header carrier so canonical Go microsecond durations (`10µs`) survive
/// header extraction instead of being dropped by `HeaderValue::to_str()` (ASCII-only).
struct Utf8HttpHeaderCarrier<'a>(&'a HeaderMap);

impl mimir_common::propagation::Carrier for Utf8HttpHeaderCarrier<'_> {
    fn get(&self, key: &str) -> String {
        self.0
            .get(key)
            .and_then(|v| std::str::from_utf8(v.as_bytes()).ok())
            .unwrap_or_default()
            .to_string()
    }

    fn get_all(&self, key: &str) -> Vec<String> {
        self.0
            .get_all(key)
            .iter()
            .filter_map(|v| std::str::from_utf8(v.as_bytes()).ok().map(str::to_string))
            .collect()
    }

    fn add(&mut self, _key: &str, _value: &str) {}
    fn set_all(&mut self, _key: &str, _value: Vec<String>) {}
}

pub(crate) fn query_propagation_with(
    headers: &HeaderMap,
    label_access_control_enabled: bool,
) -> mimir_common::propagation::Context {
    use mimir_common::propagation::Extractor;
    let carrier = Utf8HttpHeaderCarrier(headers);
    let background = mimir_common::propagation::Context::background();
    query_extractor(label_access_control_enabled)
        .extract_from_carrier(&background, &carrier)
        .unwrap_or(background)
}

impl DistributorAdapter {
    #[cfg(test)]
    pub(crate) fn with_tenant(distributor: Arc<Distributor>, tenant: String) -> Self {
        Self {
            distributor,
            tenant,
            ops: None,
        }
    }

    pub(crate) fn with_ops(
        distributor: Arc<Distributor>,
        tenant: String,
        ops: Option<QuerierModuleOps>,
    ) -> Self {
        Self {
            distributor,
            tenant,
            ops,
        }
    }

    pub(crate) fn for_module(
        module: &QuerierModule,
        distributor: Arc<Distributor>,
        tenant: String,
    ) -> Self {
        Self {
            distributor,
            tenant,
            ops: ops_for_module(module),
        }
    }

    fn metrics() -> QueryMetrics {
        QueryMetrics::new(None)
    }

    fn ctx(ctx: &LazyContext) -> QueryContext {
        let tenant_id = ctx.tenant_id.clone().unwrap_or_default();
        query_context_with_propagation(tenant_id, &ctx.propagation)
    }
}

impl DistributorAdapter {
    fn query(&self) -> mimir_distributor::query::DistributorQuery {
        distributor_query_with_ops(&self.distributor, self.ops.as_ref())
    }
}

impl QuerierDistributor for DistributorAdapter {
    fn query_stream(
        &self,
        ctx: &LazyContext,
        _query_metrics: &mimir_proto::client::streaming::QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> std::result::Result<
        mimir_distributor::query::CombinedQueryStreamResponse,
        mimir_distributor::query::QueryError,
    > {
        let query = self.query();
        let started = std::time::Instant::now();
        let res = block_on(query.query_stream(
            &Self::ctx(ctx),
            &Self::metrics(),
            from,
            to,
            matchers,
        ));
        observe_distributor_query_duration_direct(
            self.ops.as_ref().map(|o| &o.metrics),
            &self.distributor,
            "Distributor.QueryStream",
            res.is_ok(),
            started.elapsed(),
        );
        res
    }

    fn query_stream_shared(
        &self,
        ctx: &LazyContext,
        _query_metrics: &mimir_proto::client::streaming::QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> std::result::Result<
        mimir_distributor::query::SharedCombinedQueryStreamResponse,
        mimir_distributor::query::QueryError,
    > {
        let query = self.query();
        let started = std::time::Instant::now();
        let res = block_on(query.query_stream_shared(
            &Self::ctx(ctx),
            &Self::metrics(),
            from,
            to,
            matchers,
        ));
        observe_distributor_query_duration_direct(
            self.ops.as_ref().map(|o| &o.metrics),
            &self.distributor,
            "Distributor.QueryStream",
            res.is_ok(),
            started.elapsed(),
        );
        res
    }

    fn metrics_for_label_matchers(
        &self,
        ctx: &LazyContext,
        from: i64,
        through: i64,
        hints: Option<&SelectHints>,
        matchers: &[PromLabelMatcher],
    ) -> std::result::Result<Vec<mimir_proto::compat::PromLabels>, mimir_distributor::query::QueryError> {
        let hints = hints.map(|h| mimir_proto::client::compat::SelectHints { limit: h.limit });
        let query = self.query();
        block_on(query.metrics_for_label_matchers(
            &Self::ctx(ctx), from, through, hints.as_ref(), matchers,
        ))
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> std::result::Result<Vec<String>, mimir_distributor::query::QueryError> {
        let hints = hints.map(|h| mimir_proto::client::compat::LabelHints { limit: h.limit });
        let query = self.query();
        block_on(query.label_values_for_label_name(
            &Self::ctx(ctx), from, to, label_name, hints.as_ref(), matchers,
        ))
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        from: i64,
        to: i64,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> std::result::Result<Vec<String>, mimir_distributor::query::QueryError> {
        let hints = hints.map(|h| mimir_proto::client::compat::LabelHints { limit: h.limit });
        let query = self.query();
        block_on(query.label_names(
            &Self::ctx(ctx), from, to, hints.as_ref(), matchers,
        ))
    }

    fn search_label_names(
        &self,
        ctx: &LazyContext,
        from: i64,
        to: i64,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        let params = distributor_search_params(params);
        let hints = distributor_search_hints(hints);
        let query = self.query();
        let qctx = Self::ctx(ctx);
        block_on(async {
            drain_distributor_search(
                query
                    .search_label_names(&qctx, from, to, params.as_ref(), hints.as_ref(), matchers)
                    .await,
            )
            .await
        })
    }

    fn search_label_values(
        &self,
        ctx: &LazyContext,
        from: i64,
        to: i64,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        let params = distributor_search_params(params);
        let hints = distributor_search_hints(hints);
        let query = self.query();
        let qctx = Self::ctx(ctx);
        block_on(async {
            drain_distributor_search(
                query
                    .search_label_values(
                        &qctx,
                        from,
                        to,
                        name,
                        params.as_ref(),
                        hints.as_ref(),
                        matchers,
                    )
                    .await,
            )
            .await
        })
    }

    fn metrics_metadata(
        &self,
        ctx: &LazyContext,
        request: &MetricsMetadataRequest,
    ) -> std::result::Result<Vec<ScrapeMetadata>, mimir_distributor::query::QueryError> {
        self.fetch_metrics_metadata(&Self::ctx(ctx), request)
    }
}

impl DistributorSearch for DistributorAdapter {
    fn metrics_metadata(&self, request: &MetricsMetadataRequest) -> std::result::Result<Vec<ScrapeMetadata>, String> {
        self.fetch_metrics_metadata(&QueryContext::new(self.tenant.clone()), request)
            .map_err(|e| e.to_string())
    }
}

impl DistributorAdapter {
    fn fetch_metrics_metadata(
        &self,
        ctx: &QueryContext,
        request: &MetricsMetadataRequest,
    ) -> std::result::Result<Vec<ScrapeMetadata>, mimir_distributor::query::QueryError> {
        let req = mimir_proto::ingesterpb::MetricsMetadataRequest {
            metric_names: request.metric_names.clone(),
            metric: request.metric.clone(),
            limit: request.limit,
            limit_per_metric: request.limit_per_metric,
        };
        let query = self.query();
        block_on(query.metrics_metadata(ctx, &req)).map(|items| {
            items
                .into_iter()
                .map(|m| ScrapeMetadata {
                    metric_family: m.metric_family,
                    metric_type: format!("{:?}", m.metric_type).to_lowercase(),
                    help: m.help,
                    unit: m.unit,
                })
                .collect()
        })
    }
}

fn distributor_search_params(
    params: Option<&SearchParams>,
) -> Option<mimir_distributor::distributor_search::SearchParams> {
    params.map(|p| {
        mimir_distributor::distributor_search::SearchParams::from_fuzz_alg(
            p.terms.clone(),
            p.case_sensitive,
            distributor_fuzz_alg(p.fuzz_alg),
            p.fuzz_threshold,
        )
    })
}

fn distributor_fuzz_alg(
    alg: mimir_storage::lazyquery::SearchFuzzAlg,
) -> mimir_tsdb::search::FuzzAlg {
    use mimir_storage::lazyquery::SearchFuzzAlg;
    use mimir_tsdb::search::FuzzAlg;
    match alg {
        SearchFuzzAlg::Subsequence => FuzzAlg::Subsequence,
        SearchFuzzAlg::JaroWinkler => FuzzAlg::JaroWinkler,
        SearchFuzzAlg::SubstringLeft => FuzzAlg::SubstringLeft,
        SearchFuzzAlg::Substring => FuzzAlg::Substring,
    }
}

fn distributor_search_hints(hints: Option<&SearchHints>) -> Option<mimir_tsdb::search::SearchHints> {
    use mimir_storage::lazyquery::SearchOrdering;
    use mimir_tsdb::search::SearchOrdering as TsdbOrdering;
    hints.map(|h| mimir_tsdb::search::SearchHints {
        terms: h.terms.clone(),
        case_sensitive: h.case_sensitive,
        fuzz_alg: distributor_fuzz_alg(h.fuzz_alg),
        fuzz_threshold: h.fuzz_threshold,
        order_by: match h.order_by {
            SearchOrdering::ValueAsc => TsdbOrdering::ValueAsc,
            SearchOrdering::ValueDesc => TsdbOrdering::ValueDesc,
            SearchOrdering::ScoreDesc => TsdbOrdering::ScoreDesc,
        },
        limit: h.limit,
    })
}

/// Drains the distributor's async search set into a lazyquery result set, keeping its results,
/// warnings and error.
async fn drain_distributor_search(
    set: std::result::Result<
        Box<dyn mimir_distributor::distributor_search::SearchResultSet>,
        mimir_distributor::query::QueryError,
    >,
) -> Box<dyn SearchResultSet> {
    use mimir_distributor::distributor_search::SearchResultSet as _;
    let mut set = match set {
        Ok(set) => set,
        Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err.to_string()),
    };
    let mut results = Vec::new();
    while set.next().await {
        let item = set.at();
        results.push(mimir_storage::lazyquery::SearchResult {
            value: item.value,
            score: item.score,
            metadata: None,
        });
    }
    let warnings: Annotations = set.warnings().into_iter().collect();
    let err = set.err().map(|e| e.to_string());
    let _ = set.close();
    Box::new(mimir_storage::lazyquery::VecSearchResultSet::new(results, warnings, err))
}

/// Resolves the single tenant a querier read runs for, like dskit `tenant.TenantID`
/// (TrimMetadata + ValidTenantID, rejecting differing tenants). Multi-tenant org IDs are split
/// by the tenant federation merge queryable before they reach this querier.
pub(crate) fn query_tenant_id(ctx: &LazyContext) -> Result<String, String> {
    let Some(org_id) = ctx.tenant_id.as_deref() else {
        return Err(tenant::TenantError::NoOrgID.to_string());
    };
    tenant::parse_single_tenant_id(org_id).map_err(|err| err.to_string())
}

/// The querier queryable chain: initTenantFederation (`tenantfederation.NewQueryable` with
/// bypassForSingleQuerier=true), initQuerier (`querier_labelaccess.WrapQueryable`) and
/// NewQuerierHandler / NewDispatcher (`NewErrorTranslateSampleAndChunkQueryable`).
#[cfg(test)]
pub(crate) fn querier_queryable(
    queryable: Arc<dyn Queryable>,
    tenant_federation_enabled: bool,
    label_access_control_enabled: bool,
    registry: Option<&Registry>,
) -> std::result::Result<Arc<dyn Queryable>, prometheus::Error> {
    let queryable = querier_search_queryable(
        queryable,
        tenant_federation_enabled,
        label_access_control_enabled,
        registry,
    )?;
    Ok(Arc::new(mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(queryable)))
}

/// t.QuerierQueryable before NewQuerierHandler's error translation: the queryable the search
/// handlers type-assert for mimirSearcher.
#[cfg(test)]
pub(crate) fn querier_search_queryable(
    queryable: Arc<dyn Queryable>,
    tenant_federation_enabled: bool,
    label_access_control_enabled: bool,
    registry: Option<&Registry>,
) -> std::result::Result<Arc<dyn Queryable>, prometheus::Error> {
    querier_search_queryable_with_concurrency(
        queryable,
        tenant_federation_enabled,
        label_access_control_enabled,
        registry,
        TENANT_FEDERATION_DEFAULT_CONCURRENCY,
    )
}

/// tenantfederation.defaultConcurrency.
pub(crate) const TENANT_FEDERATION_DEFAULT_CONCURRENCY: usize = 16;

/// `-tenant-federation.max-concurrent`.
pub(crate) fn tenant_federation_max_concurrent(cfg: &MimirConfig) -> usize {
    extra_i64(
        cfg,
        &["tenant_federation", "max_concurrent"],
        "tenant-federation.max-concurrent",
        TENANT_FEDERATION_DEFAULT_CONCURRENCY as i64,
    )
    .max(0) as usize
}

pub(crate) fn querier_search_queryable_with_concurrency(
    queryable: Arc<dyn Queryable>,
    tenant_federation_enabled: bool,
    label_access_control_enabled: bool,
    registry: Option<&Registry>,
    tenant_federation_max_concurrent: usize,
) -> std::result::Result<Arc<dyn Queryable>, prometheus::Error> {
    let mut queryable = queryable;
    if tenant_federation_enabled {
        let mut federated =
            mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable::new(
                queryable,
                mimir_querier::tenantfederation::DEFAULT_TENANT_LABEL,
                0,
            )
            .with_max_concurrency(tenant_federation_max_concurrent);
        if let Some(registry) = registry {
            federated = federated.with_registry(registry, querier_engine_labels())?;
        }
        queryable = Arc::new(federated);
    }
    if label_access_control_enabled {
        queryable = mimir_querier::labelaccess::wrap_queryable(queryable);
    }
    Ok(queryable)
}

/// modules.go `querierEngine`: prometheus.Labels{"engine": "querier"}.
fn querier_engine_labels() -> std::collections::HashMap<String, String> {
    std::collections::HashMap::from([("engine".to_string(), "querier".to_string())])
}

fn with_limiter_sync<R>(
    limiter: Arc<mimir_proto::client::streaming::QueryLimiter>,
    f: impl FnOnce() -> R,
) -> R {
    use futures::FutureExt;
    mimir_proto::client::streaming::with_query_limiter(limiter, async move { f() })
        .now_or_never()
        .expect("synchronous future completes on first poll")
}

trait FanOutTask: Send + 'static {
    fn is_alive(&self) -> bool;
    fn run(self: Box<Self>);
}

struct WeakFanOutTask<T, F>(std::sync::Weak<FanOutBatch<T, F>>);

impl<T, F> FanOutTask for WeakFanOutTask<T, F>
where
    T: Send + 'static,
    F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
{
    fn is_alive(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|b| !b.closed.load(std::sync::atomic::Ordering::Acquire))
    }

    fn run(self: Box<Self>) {
        if let Some(b) = self.0.upgrade() {
            b.tickets_popped
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            b.run_worker();
        }
    }
}

struct ClearClassificationOnDrop;

impl Drop for ClearClassificationOnDrop {
    fn drop(&mut self) {
        mimir_querier::error_translate_queryable::clear_last_error_classification();
    }
}

struct QuerierFanOutPoolState {
    queue: std::collections::VecDeque<Box<dyn FanOutTask>>,
    idle_workers: usize,
    spawned_workers: usize,
    shutdown: bool,
}

struct QuerierFanOutPool {
    state: Arc<(parking_lot::Mutex<QuerierFanOutPoolState>, parking_lot::Condvar)>,
    max_workers: usize,
    #[cfg(test)]
    fail_spawns: std::sync::atomic::AtomicBool,
}

impl Drop for QuerierFanOutPool {
    fn drop(&mut self) {
        let (mu, cv) = &*self.state;
        let mut st = mu.lock();
        st.shutdown = true;
        st.queue.clear();
        cv.notify_all();
    }
}

impl QuerierFanOutPool {
    fn new(max_workers: usize) -> Self {
        Self {
            state: Arc::new((
                parking_lot::Mutex::new(QuerierFanOutPoolState {
                    queue: std::collections::VecDeque::new(),
                    idle_workers: 0,
                    spawned_workers: 0,
                    shutdown: false,
                }),
                parking_lot::Condvar::new(),
            )),
            max_workers,
            #[cfg(test)]
            fail_spawns: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn global() -> &'static Self {
        static POOL: std::sync::OnceLock<QuerierFanOutPool> = std::sync::OnceLock::new();
        POOL.get_or_init(|| {
            let cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(8);
            let max_workers = (cpus * 4).clamp(32, 128);
            Self::new(max_workers)
        })
    }

    #[cfg(test)]
    fn spawned_workers(&self) -> usize {
        self.state.0.lock().spawned_workers
    }

    #[cfg(test)]
    fn queue_len(&self) -> usize {
        self.state.0.lock().queue.len()
    }

    fn prune_closed(&self) {
        let (mu, _) = &*self.state;
        let mut st = mu.lock();
        st.queue.retain(|t| t.is_alive());
    }

    fn submit_batch(
        &self,
        max_helpers: usize,
        mut make_task: impl FnMut() -> Box<dyn FanOutTask>,
    ) -> usize {
        if max_helpers == 0 || self.max_workers == 0 {
            return 0;
        }
        let (mu, cv) = &*self.state;
        let (admit, to_spawn) = {
            let mut st = mu.lock();
            if !st.queue.is_empty() {
                st.queue.retain(|t| t.is_alive());
            }
            let queue_room = self.max_workers.saturating_sub(st.queue.len());
            let admit = max_helpers.min(queue_room);
            if admit == 0 {
                return 0;
            }
            for _ in 0..admit {
                st.queue.push_back(make_task());
            }
            let wake = admit.min(st.idle_workers);
            for _ in 0..wake {
                cv.notify_one();
            }
            let deficit = st.queue.len().saturating_sub(st.idle_workers);
            let avail = self.max_workers.saturating_sub(st.spawned_workers);
            let spawn_n = deficit.min(avail);
            st.spawned_workers += spawn_n;
            (admit, spawn_n)
        };
        for i in 0..to_spawn {
            let shared = Arc::clone(&self.state);
            #[cfg(test)]
            let injected_fail = self.fail_spawns.load(std::sync::atomic::Ordering::Acquire);
            #[cfg(not(test))]
            let injected_fail = false;
            let res = if injected_fail {
                Err(std::io::Error::other("injected spawn failure"))
            } else {
                std::thread::Builder::new()
                    .name("mimir-querier-fanout".to_string())
                    .spawn(move || {
                        let (mu, cv) = &*shared;
                        loop {
                            let job = {
                                let mut st = mu.lock();
                                loop {
                                    if let Some(job) = st.queue.pop_front() {
                                        break job;
                                    }
                                    if st.shutdown {
                                        st.spawned_workers = st.spawned_workers.saturating_sub(1);
                                        return;
                                    }
                                    st.idle_workers += 1;
                                    cv.wait(&mut st);
                                    st.idle_workers -= 1;
                                }
                            };
                            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                                move || job.run(),
                            ));
                        }
                    })
            };
            if res.is_err() {
                let unspawned = to_spawn - i;
                let mut st = mu.lock();
                st.spawned_workers = st.spawned_workers.saturating_sub(unspawned);
                break;
            }
        }
        admit
    }
}

type FanOutOutputItem<T> = (
    Box<dyn Querier>,
    T,
    Option<mimir_querier::error_translate_queryable::ErrorClassification>,
);

struct FanOutBatch<T, F> {
    inputs: Vec<parking_lot::Mutex<Option<Box<dyn Querier>>>>,
    outputs: Vec<parking_lot::Mutex<Option<FanOutOutputItem<T>>>>,
    call: F,
    snapshot: mimir_proto::client::streaming::QueryContextSnapshot,
    trace_ctx: Option<mimir_common::tracing::TraceContext>,
    rt_handle: Option<tokio::runtime::Handle>,
    next_task: std::sync::atomic::AtomicUsize,
    in_flight: std::sync::atomic::AtomicUsize,
    tickets_admitted: std::sync::atomic::AtomicUsize,
    tickets_popped: std::sync::atomic::AtomicUsize,
    closed: std::sync::atomic::AtomicBool,
    done_mu: parking_lot::Mutex<()>,
    done_cv: parking_lot::Condvar,
    first_panic: parking_lot::Mutex<Option<Box<dyn std::any::Any + Send>>>,
}

impl<T, F> FanOutBatch<T, F>
where
    T: Send + 'static,
    F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
{
    fn finish_in_flight(&self) {
        if self.in_flight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) == 1 {
            let _g = self.done_mu.lock();
            self.done_cv.notify_all();
        }
    }

    fn try_claim(&self) -> Option<usize> {
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        self.in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            self.finish_in_flight();
            return None;
        }
        let idx = self.next_task.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if idx < self.inputs.len() {
            Some(idx)
        } else {
            self.finish_in_flight();
            None
        }
    }

    fn run_one(&self, idx: usize) {
        let Some(q) = self.inputs[idx].lock().take() else {
            return;
        };
        mimir_querier::error_translate_queryable::clear_last_error_classification();
        let _clear_guard = ClearClassificationOnDrop;
        let out = (self.call)(q.as_ref());
        let cls = mimir_querier::error_translate_queryable::take_last_error_classification();
        *self.outputs[idx].lock() = Some((q, out, cls));
    }

    fn run_worker(&self) {
        let _entered = self.rt_handle.as_ref().map(|h| h.enter());
        let run_tasks = || {
            self.snapshot.sync_scope(|| {
                while let Some(idx) = self.try_claim() {
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        self.run_one(idx);
                    }));
                    if let Err(panic) = res {
                        let mut guard = self.first_panic.lock();
                        if guard.is_none() {
                            *guard = Some(panic);
                        }
                        self.finish_in_flight();
                        break;
                    }
                    self.finish_in_flight();
                }
            });
        };
        match self.trace_ctx.clone() {
            Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, run_tasks),
            None => run_tasks(),
        }
    }

    fn wait_in_flight(&self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        if self.in_flight.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            return;
        }
        let mut guard = self.done_mu.lock();
        while self.in_flight.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            self.done_cv.wait(&mut guard);
        }
    }
}

/// Port of the goroutine fan-out in `multiQuerier.Select`/`LabelValues`/`LabelNames`: the first
/// querier runs on the calling thread, the rest on a bounded reusable worker pool with caller
/// fallback so nested calls can never deadlock, returning results and queriers in original order.
/// Must run inside `with_limiter_sync` so the snapshot carries the scoped `QueryLimiter`.
fn fan_out_queriers<T, F>(
    queriers: Vec<Box<dyn Querier>>,
    call: F,
) -> (Vec<T>, Vec<Box<dyn Querier>>)
where
    T: Send + 'static,
    F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
{
    fan_out_queriers_on_pool(QuerierFanOutPool::global(), queriers, call)
}

fn fan_out_queriers_on_pool<T, F>(
    pool: &QuerierFanOutPool,
    mut queriers: Vec<Box<dyn Querier>>,
    call: F,
) -> (Vec<T>, Vec<Box<dyn Querier>>)
where
    T: Send + 'static,
    F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
{
    if queriers.len() <= 1 {
        let out: Vec<T> = queriers.iter().map(|q| call(q.as_ref())).collect();
        return (out, queriers);
    }
    let total = queriers.len();
    let first_q = queriers.remove(0);
    let inputs: Vec<parking_lot::Mutex<Option<Box<dyn Querier>>>> = queriers
        .into_iter()
        .map(|q| parking_lot::Mutex::new(Some(q)))
        .collect();
    let rest_len = inputs.len();
    let outputs = (0..rest_len).map(|_| parking_lot::Mutex::new(None)).collect();
    let batch = Arc::new(FanOutBatch {
        inputs,
        outputs,
        call,
        snapshot: mimir_proto::client::streaming::QueryContextSnapshot::capture(),
        trace_ctx: mimir_common::tracing::current_propagation_context(),
        rt_handle: tokio::runtime::Handle::try_current().ok(),
        next_task: std::sync::atomic::AtomicUsize::new(0),
        in_flight: std::sync::atomic::AtomicUsize::new(0),
        tickets_admitted: std::sync::atomic::AtomicUsize::new(0),
        tickets_popped: std::sync::atomic::AtomicUsize::new(0),
        closed: std::sync::atomic::AtomicBool::new(false),
        done_mu: parking_lot::Mutex::new(()),
        done_cv: parking_lot::Condvar::new(),
        first_panic: parking_lot::Mutex::new(None),
    });

    let admitted = pool.submit_batch(rest_len, || {
        Box::new(WeakFanOutTask(Arc::downgrade(&batch))) as Box<dyn FanOutTask>
    });
    batch
        .tickets_admitted
        .store(admitted, std::sync::atomic::Ordering::Release);

    struct FanOutWaitGuard<'a, T, F>
    where
        T: Send + 'static,
        F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
    {
        pool: &'a QuerierFanOutPool,
        batch: &'a FanOutBatch<T, F>,
    }

    impl<T, F> Drop for FanOutWaitGuard<'_, T, F>
    where
        T: Send + 'static,
        F: Fn(&dyn Querier) -> T + Send + Sync + 'static,
    {
        fn drop(&mut self) {
            self.batch.wait_in_flight();
            if self
                .batch
                .tickets_popped
                .load(std::sync::atomic::Ordering::Acquire)
                < self
                    .batch
                    .tickets_admitted
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                self.pool.prune_closed();
            }
        }
    }

    let (first_out, mut classification) = {
        let _guard = FanOutWaitGuard {
            pool,
            batch: &batch,
        };
        let (first_out, first_cls) = {
            let _clear_first = ClearClassificationOnDrop;
            let out = (batch.call)(first_q.as_ref());
            let cls = mimir_querier::error_translate_queryable::take_last_error_classification();
            (out, cls)
        };
        while let Some(idx) = batch.try_claim() {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                batch.run_one(idx);
            }));
            batch.finish_in_flight();
            if let Err(panic) = res {
                std::panic::resume_unwind(panic);
            }
        }
        (first_out, first_cls)
    };

    if let Some(panic) = batch.first_panic.lock().take() {
        std::panic::resume_unwind(panic);
    }

    let mut outs = Vec::with_capacity(total);
    let mut restored_queriers = Vec::with_capacity(total);
    outs.push(first_out);
    restored_queriers.push(first_q);
    for slot in &batch.outputs {
        let (q, val, cls) = slot
            .lock()
            .take()
            .expect("every querier task must complete");
        if classification.is_none() {
            classification = cls;
        }
        outs.push(val);
        restored_queriers.push(q);
    }
    mimir_querier::error_translate_queryable::restore_last_error_classification(classification);
    (outs, restored_queriers)
}

struct ErrSeriesSet(String);

impl SeriesSet for ErrSeriesSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
        None
    }
    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

fn empty_series_set() -> Box<dyn SeriesSet> {
    Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
}

struct MultiQueryable {
    distributor: Option<Arc<dyn Queryable>>,
    store: Arc<dyn Queryable>,
    query_metrics: Arc<mimir_proto::client::streaming::QueryMetrics>,
    overrides: Overrides,
    query_store_after: Duration,
}

impl Queryable for MultiQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn Querier>, String> {
        Ok(Box::new(MultiQuerier {
            distributor: self.distributor.clone(),
            store: Arc::clone(&self.store),
            query_metrics: Arc::clone(&self.query_metrics),
            overrides: self.overrides.clone(),
            query_store_after: self.query_store_after,
            min_t: mint,
            max_t: maxt,
            queriers: std::sync::Mutex::new(Vec::new()),
        }))
    }
}

/// Ported from pkg/querier/querier.go multiQuerier.
struct MultiQuerier {
    distributor: Option<Arc<dyn Queryable>>,
    store: Arc<dyn Queryable>,
    query_metrics: Arc<mimir_proto::client::streaming::QueryMetrics>,
    overrides: Overrides,
    query_store_after: Duration,
    min_t: i64,
    max_t: i64,
    queriers: std::sync::Mutex<Vec<Box<dyn Querier>>>,
}

struct ResolvedQueriers {
    ctx: LazyContext,
    tenant: String,
    limiter: Arc<mimir_proto::client::streaming::QueryLimiter>,
    queriers: Vec<Box<dyn Querier>>,
    min_t: i64,
    max_t: i64,
}

fn duration_ms(d: mimir_config::ModelDuration) -> i64 {
    d.as_std().map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

impl MultiQuerier {
    /// Port of `multiQuerier.getQueriers`; `Ok(None)` is `errEmptyTimeRange`.
    fn get_queriers(&self, ctx: &LazyContext) -> Result<Option<ResolvedQueriers>, String> {
        let now_ms = now_ms();
        let tenant = query_tenant_id(ctx)?;
        let limits = self.overrides.for_tenant(&tenant);
        let max_chunks = limits.max_fetched_chunks_per_query;
        let limiter = Arc::new(mimir_proto::client::streaming::QueryLimiter::with_metrics(
            limits.max_fetched_series_per_query.max(0) as usize,
            limits.max_fetched_chunk_bytes_per_query.max(0) as usize,
            max_chunks.max(0) as usize,
            (limits.max_estimated_fetched_chunks_per_query_multiplier * max_chunks as f64).max(0.0)
                as usize,
            Some(Arc::clone(&self.query_metrics)),
        ));
        let Ok((min_t, max_t)) = mimir_querier::querier::validate_query_time_range(
            self.min_t,
            self.max_t,
            now_ms,
            duration_ms(limits.max_query_lookback),
        ) else {
            return Ok(None);
        };
        let mut queriers = Vec::new();
        if let Some(distributor) = &self.distributor {
            let within = limits.query_ingesters_within.as_std().unwrap_or(Duration::ZERO);
            if mimir_querier::querier::should_query_ingesters(within, now_ms, max_t) {
                queriers.push(distributor.querier(min_t, max_t)?);
                self.query_metrics
                    .queries_executed_total
                    .with_label_values(&["ingester"])
                    .inc();
            }
        }
        if mimir_querier::querier::should_query_block_store(self.query_store_after, now_ms, min_t) {
            queriers.push(self.store.querier(min_t, max_t)?);
            self.query_metrics
                .queries_executed_total
                .with_label_values(&["store-gateway"])
                .inc();
        }
        Ok(Some(ResolvedQueriers {
            ctx: LazyContext {
                tenant_id: Some(tenant.clone()),
                propagation: ctx.propagation.clone(),
            },
            tenant,
            limiter,
            queriers,
            min_t,
            max_t,
        }))
    }

    fn cleanup_later(&self, queriers: Vec<Box<dyn Querier>>) {
        if let Ok(mut held) = self.queriers.lock() {
            held.extend(queriers);
        }
    }

    fn select_inner(
        &self,
        ctx: &LazyContext,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let resolved = match self.get_queriers(ctx) {
            Ok(Some(resolved)) => resolved,
            Ok(None) => return empty_series_set(),
            Err(err) => return Box::new(ErrSeriesSet(err)),
        };
        let mut sp = hints.cloned().unwrap_or_else(|| SelectHints {
            start: resolved.min_t,
            end: resolved.max_t,
            ..SelectHints::default()
        });
        let now_ms = now_ms();
        let limits = self.overrides.for_tenant(&resolved.tenant);
        let limit = sp.limit;
        let Ok((mut start_ms, end_ms)) = mimir_querier::querier::validate_query_time_range(
            sp.start,
            sp.end,
            now_ms,
            duration_ms(limits.max_query_lookback),
        ) else {
            self.cleanup_later(resolved.queriers);
            return empty_series_set();
        };
        let mut new_limit = limit;
        if sp.func == "series" {
            start_ms = mimir_querier::querier::clamp_to_max_label_query_length(
                start_ms,
                end_ms,
                now_ms,
                duration_ms(limits.max_labels_query_length),
            );
            new_limit = mimir_querier::querier::clamp_to_max_limit(
                limit as i64,
                limits.max_series_query_limit,
            ) as _;
        }
        sp.start = start_ms;
        sp.end = end_ms;
        let max_query_length = duration_ms(limits.max_partial_query_length);
        if max_query_length > 0 && end_ms.saturating_sub(start_ms) > max_query_length {
            self.cleanup_later(resolved.queriers);
            return Box::new(ErrSeriesSet(mimir_querier::querier::new_max_query_length_error(
                end_ms.saturating_sub(start_ms),
                max_query_length,
            )));
        }
        sp.limit = new_limit;
        let ResolvedQueriers { ctx, limiter, queriers, .. } = resolved;
        let matchers_owned = matchers.to_vec();
        let (set, queriers) = with_limiter_sync(limiter, || {
            let (mut sets, queriers): (Vec<Box<dyn SeriesSet>>, _) =
                fan_out_queriers(queriers, move |querier| {
                    querier.select(&ctx, true, Some(&sp), &matchers_owned)
                });
            let set = match sets.len() {
                0 => empty_series_set(),
                1 => sets.pop().unwrap_or_else(empty_series_set),
                _ => Box::new(MergedSeriesSet::new(sets, Annotations::new())) as Box<dyn SeriesSet>,
            };
            (set, queriers)
        });
        self.cleanup_later(queriers);
        if new_limit > 0 && new_limit != limit {
            let mut warning = Annotations::new();
            warning.add(mimir_querier::querier::new_max_limit_error(
                limit as i64,
                new_limit as i64,
                "querier.max-series-query-limit",
            ));
            return mimir_storage::series::new_series_set_with_warnings(set, warning);
        }
        set
    }

    fn label_query(
        &self,
        ctx: &LazyContext,
        hints: Option<&LabelHints>,
        max_limit: impl Fn(&mimir_config::LimitsConfig) -> i64,
        flag: &str,
        call: impl Fn(&dyn Querier, &LazyContext, &LabelHints) -> Result<(Vec<String>, Annotations), String>
            + Send
            + Sync
            + 'static,
    ) -> Result<(Vec<String>, Annotations), String> {
        let Some(resolved) = self.get_queriers(ctx)? else {
            return Ok((Vec::new(), Annotations::new()));
        };
        let mut hints = hints.cloned().unwrap_or_default();
        let limits = self.overrides.for_tenant(&resolved.tenant);
        let mut warnings = Annotations::new();
        let limit = mimir_querier::querier::clamp_to_max_limit(hints.limit as i64, max_limit(&limits));
        if limit > 0 && hints.limit as i64 != limit {
            warnings.add(mimir_querier::querier::new_max_limit_error(hints.limit as i64, limit, flag));
        }
        hints.limit = limit as _;
        let ResolvedQueriers { ctx, limiter, queriers, .. } = resolved;
        let (results, queriers) = with_limiter_sync(limiter, || {
            fan_out_queriers(queriers, move |querier| call(querier, &ctx, &hints))
        });
        self.cleanup_later(queriers);
        let mut sets = Vec::with_capacity(results.len());
        for result in results {
            let (values, w) = result?;
            warnings.merge(&w);
            sets.push(values);
        }
        let values = if sets.len() == 1 {
            sets.pop().unwrap_or_default()
        } else {
            let refs: Vec<&[String]> = sets.iter().map(Vec::as_slice).collect();
            mimir_common::slice_ops::merge_slices(&refs).unwrap_or_default()
        };
        Ok((values, warnings))
    }
}

impl MultiQuerier {
    /// The shared body of multiQuerier.SearchLabelNames/SearchLabelValues.
    fn search(
        &self,
        ctx: &LazyContext,
        hints: Option<&SearchHints>,
        max_limit: impl Fn(&mimir_config::LimitsConfig) -> i64,
        flag: &str,
        call: impl Fn(&dyn SearchQuerier, &LazyContext, &SearchHints) -> Box<dyn SearchResultSet>,
    ) -> Box<dyn SearchResultSet> {
        let resolved = match self.get_queriers(ctx) {
            Ok(Some(resolved)) => resolved,
            Ok(None) => return mimir_storage::lazyquery::new_empty_search_result_set(),
            Err(err) => return mimir_storage::lazyquery::new_err_search_result_set(err),
        };
        let limits = self.overrides.for_tenant(&resolved.tenant);
        let (hints, clamp_warn) =
            mimir_querier::multi_searcher::clamp_search_hints_limit(hints, max_limit(&limits), flag);
        let ResolvedQueriers { ctx, limiter, queriers, .. } = resolved;
        let sets = with_limiter_sync(limiter, || {
            mimir_querier::multi_searcher::fan_out_search(&queriers, clamp_warn, |s| {
                call(s, &ctx, &hints)
            })
        });
        self.cleanup_later(queriers);
        mimir_storage::lazyquery::merge_search_result_sets(sets, Some(&hints))
    }
}

impl SearchQuerier for MultiQuerier {
    fn search_label_names(
        &self,
        ctx: &LazyContext,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search(
            ctx,
            hints,
            |l| l.max_label_names_limit,
            mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG,
            |s, ctx, hints| s.search_label_names(ctx, params, Some(hints), matchers),
        )
    }

    fn search_label_values(
        &self,
        ctx: &LazyContext,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search(
            ctx,
            hints,
            |l| l.max_label_values_limit,
            mimir_querier::querier::MAX_LABEL_VALUES_LIMIT_FLAG,
            |s, ctx, hints| s.search_label_values(ctx, name, params, Some(hints), matchers),
        )
    }
}

impl MetricMetadataFetcher for MultiQuerier {
    /// multiQuerier.FetchMetricMetadata: metadata lives in the ingesters, so it comes from the
    /// distributor querier directly, reusing the one the in-flight search opened.
    fn fetch_metric_metadata(
        &self,
        ctx: &LazyContext,
        names: &[String],
        matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<std::collections::BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String>
    {
        let Some(distributor) = &self.distributor else {
            return Ok(std::collections::BTreeMap::new());
        };
        {
            let held = self.queriers.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(fetcher) = mimir_querier::multi_searcher::find_metadata_fetcher(&held) {
                return fetcher.fetch_metric_metadata(ctx, names, matcher_sets);
            }
        }
        let querier = distributor.querier(self.min_t, self.max_t)?;
        let result = match querier.as_metadata_fetcher() {
            Some(fetcher) => fetcher.fetch_metric_metadata(ctx, names, matcher_sets),
            None => Ok(std::collections::BTreeMap::new()),
        };
        self.cleanup_later(vec![querier]);
        result
    }
}

impl Querier for MultiQuerier {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &LazyContext,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.select_inner(ctx, hints, matchers)
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        let name = name.to_string();
        let matchers = matchers.to_vec();
        self.label_query(
            ctx,
            hints,
            |l| l.max_label_values_limit,
            "querier.max-label-values-limit",
            move |querier, ctx, hints| querier.label_values(ctx, &name, Some(hints), &matchers),
        )
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), String> {
        let matchers = matchers.to_vec();
        self.label_query(
            ctx,
            hints,
            |l| l.max_label_names_limit,
            "querier.max-label-names-limit",
            move |querier, ctx, hints| querier.label_names(ctx, Some(hints), &matchers),
        )
    }

    fn close(&self) -> Result<(), String> {
        let queriers = match self.queriers.lock() {
            Ok(mut held) => std::mem::take(&mut *held),
            Err(_) => return Ok(()),
        };
        let mut first_err = None;
        for querier in queriers {
            if let Err(err) = querier.close() {
                first_err.get_or_insert(err);
            }
        }
        first_err.map_or(Ok(()), Err)
    }
}

impl Drop for MultiQuerier {
    fn drop(&mut self) {
        let _ = Querier::close(self);
    }
}

struct StoreLimits {
    overrides: Overrides,
}

impl mimir_storegateway::sharding_strategy::ShardingLimits for StoreLimits {
    fn store_gateway_tenant_shard_size(&self, user_id: &str) -> i64 {
        self.overrides.for_tenant(user_id).store_gateway_tenant_shard_size
    }
    fn store_gateway_tenant_shard_size_per_zone(&self, user_id: &str) -> i64 {
        self.overrides
            .for_tenant(user_id)
            .store_gateway_tenant_shard_size_per_zone
    }
}

impl BlocksStoreLimits for StoreLimits {
    fn max_blocks_per_store_request(&self, user_id: &str) -> usize {
        self.overrides
            .for_tenant(user_id)
            .max_blocks_per_store_request
            .max(0) as usize
    }
}

impl mimir_querier::blocks_store_queryable::BlocksStoreLimitsProvider for StoreLimits {
    fn max_labels_query_length(&self, user_id: &str) -> Duration {
        self.overrides
            .for_tenant(user_id)
            .max_labels_query_length
            .as_std()
            .unwrap_or(Duration::ZERO)
    }
}

fn build_store_queryable(
    cfg: &MimirConfig,
    overrides: &Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<(Arc<BlocksStoreQueryable>, Arc<dyn Service>)> {
    let bucket = BucketClient::new_client(&cfg.blocks_storage.bucket, "querier", Some(registry))
        .context("creating querier bucket client")?;
    let loader_cfg = mimir_storage::tsdb_blocks::bucketindex::LoaderConfig {
        check_interval: Duration::from_secs(60),
        update_on_stale_interval: cfg
            .blocks_storage
            .bucket_store
            .sync_interval
            .as_std()
            .unwrap_or(Duration::from_secs(15 * 60)),
        update_on_error_interval: cfg
            .blocks_storage
            .bucket_store
            .bucket_index
            .update_on_error_interval
            .as_std()
            .unwrap_or(Duration::from_secs(60)),
        idle_timeout: cfg
            .blocks_storage
            .bucket_store
            .bucket_index
            .idle_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(3600)),
    };
    let finder_cfg = BucketIndexBlocksFinderConfig {
        index_loader: loader_cfg,
        max_stale_period: cfg
            .blocks_storage
            .bucket_store
            .bucket_index
            .max_stale_period
            .as_std()
            .unwrap_or(Duration::from_secs(3600)),
        ignore_deletion_marks_delay: cfg
            .blocks_storage
            .bucket_store
            .ignore_deletion_mark_while_querying_delay
            .as_std()
            .unwrap_or(Duration::from_secs(50 * 60)),
    };
    let metadata_cache = &cfg.blocks_storage.bucket_store.metadata_cache;
    let finder = if metadata_cache.backend.is_empty() {
        let finder = BucketIndexBlocksFinder::new_with_component(
            finder_cfg,
            bucket,
            cfg.blocks_storage.bucket.bucket_name(),
            "querier",
            None,
            Some(registry),
        )
        .map_err(|e| anyhow!("creating bucket index blocks finder: {e}"))?;
        finder.start();
        FinderKind::Plain(finder)
    } else {
        let cache_bucket_id = if cfg.compartments.enabled {
            mimir_common::compartments::with_read_compartment_suffix("blocks", 0)
        } else {
            String::new()
        };
        let caching_bucket = mimir_storegateway::caches::new_metadata_caching_bucket(
            &bucket,
            &cache_bucket_id,
            "querier",
            metadata_cache,
            Some(registry),
        )
        .map_err(|e| anyhow!("creating querier metadata caching bucket: {e}"))?
        .ok_or_else(|| anyhow!("metadata cache backend configured but no caching bucket created"))?;
        let child = Registry::new();
        let loader = mimir_storage::tsdb_blocks::bucketindex::Loader::new(
            finder_cfg.index_loader,
            caching_bucket,
            Some(&child),
        )
        .map_err(|e| anyhow!("creating bucket index loader: {e}"))?;
        registry
            .register(Box::new(BucketIndexLabeledCollector::new(
                child,
                vec![
                    ("bucket".to_string(), cfg.blocks_storage.bucket.bucket_name().to_string()),
                    ("component".to_string(), "querier".to_string()),
                ],
            )))
            .map_err(|e| anyhow!("registering bucket index loader metrics: {e}"))?;
        let finder = CachedBucketIndexBlocksFinder {
            cfg: finder_cfg,
            loader: Arc::new(loader),
            running: std::sync::atomic::AtomicBool::new(false),
        };
        finder.start();
        FinderKind::Cached(finder)
    };

    let rc = crate::targets_storegateway::config(cfg, overrides)?.sharding_ring;
    let kv_cfg: mimir_config::ingester::KVStoreConfig = (&rc.kvstore).into();
    let kv = build_kv_client_with_multi_config_provider(
        &kv_cfg,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(
            Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
            "querier-store-gateway",
        )
        .as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating querier store-gateway ring KV client")?;
    let stores_ring = rc
        .build_ring_with_name(
            kv,
            Some(registry),
            mimir_storegateway::gateway_ring::RING_NAME_FOR_CLIENT,
            mimir_storegateway::gateway_ring::RING_KEY,
        )
        .map_err(|e| anyhow!("creating querier store-gateway ring: {e}"))?;
    let stores_ring_service: Arc<dyn Service> = Arc::clone(&stores_ring).into_service();
    let pool = Arc::new(new_store_gateway_client_pool(
        new_ring_service_discovery(Arc::clone(&stores_ring)),
        querier_config::store_gateway_client_config(cfg)?,
        None,
        Some(registry),
    ));
    let sync_interval = cfg
        .blocks_storage
        .bucket_store
        .sync_interval
        .as_std()
        .unwrap_or(Duration::from_secs(15 * 60));
    let dynamic = querier_config::dynamic_replication_config(cfg);
    dynamic
        .validate()
        .map_err(|e| anyhow!("invalid store-gateway dynamic replication config: {e}"))?;
    let replication: Arc<dyn mimir_storegateway::dynamic_replication::DynamicReplication> =
        if dynamic.enabled {
            Arc::new(mimir_storegateway::dynamic_replication::MaxTimeDynamicReplication::new(
                dynamic.max_time_threshold,
                dynamic.multiple * rc.replication_factor,
                sync_interval * 3,
            ))
        } else {
            Arc::new(NopDynamicReplication::new(rc.replication_factor))
        };
    let set = BlocksStoreReplicationSet::new(
        stores_ring,
        pool,
        RANDOM_LOAD_BALANCING,
        Arc::clone(&replication),
        querier_config::extra_csv(
            cfg,
            &["querier", "prefer_availability_zones"],
            "querier.prefer-availability-zones",
        ),
        Arc::new(StoreLimits {
            overrides: overrides.clone(),
        }),
    );
    let compartment = BlocksStoreCompartment::from_arcs(Arc::new(FinderAdapter(finder)), Arc::new(StoreSetAdapter(set)));
    let query_store_after = query_store_after(cfg);
    let streaming_chunks = extra_i64(
        cfg,
        &["querier", "streaming_chunks_per_store_gateway_series_buffer_size"],
        "querier.streaming-chunks-per-store-gateway-buffer-size",
        256,
    )
    .max(1) as u64;
    let consistency = Arc::new(BlocksConsistency::new(
        cfg.blocks_storage
            .bucket_store
            .sync_interval
            .as_std()
            .unwrap_or(Duration::from_secs(15 * 60))
            * 3,
        Some(registry),
    ));
    let limits = Arc::new(StoreLimits {
        overrides: overrides.clone(),
    });
    let queryable = BlocksStoreQueryable::new(
        vec![compartment],
        cfg.compartments.clone(),
        replication,
        consistency,
        limits,
        query_store_after,
        streaming_chunks,
        Some(registry),
    )
    .map_err(|e| anyhow!("creating blocks store queryable: {e}"))?;
    Ok((Arc::new(queryable), stores_ring_service))
}
/// Go `BlocksStoreQueryable.starting/stopping`: the store-gateway ring client runs as a
/// subservice of the store queryable.
fn store_queryable_service(stores_ring: Arc<dyn Service>) -> Arc<dyn Service> {
    let starting_ring = Arc::clone(&stores_ring);
    basic_service(
        Some(Box::new(move |ctx: ServiceContext| {
            let ring = Arc::clone(&starting_ring);
            Box::pin(async move {
                mimir_common::services::start_and_await_running(ctx, ring.as_ref())
                    .await
                    .map_err(|e| {
                        mimir_common::services::ServiceError::failure(format!(
                            "failed to start blocks storage queryable subservices: {e}"
                        ))
                    })
            })
        })),
        Some(Box::new(move |ctx: ServiceContext| {
            Box::pin(async move {
                ctx.canceled().await;
                Ok(())
            })
        })),
        Some(Box::new(move |_| {
            let ring = Arc::clone(&stores_ring);
            Box::pin(async move {
                let _ = mimir_common::services::stop_and_await_terminated(
                    ServiceContext::background(),
                    ring.as_ref(),
                )
                .await;
                Ok(())
            })
        })),
    )
}

fn query_store_after(cfg: &MimirConfig) -> Duration {
    cfg.querier_query_store_after()
        .as_std()
        .unwrap_or(Duration::from_secs(12 * 3600))
}

struct ClassicQueryable {
    inner: Arc<dyn Queryable>,
    tenant_id: String,
    propagation: mimir_common::propagation::Context,
}

impl classic::storage::Queryable for ClassicQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> std::result::Result<Box<dyn classic::storage::Querier>, String> {
        let inner = self.inner.querier(mint, maxt)?;
        Ok(Box::new(ClassicQuerier {
            inner,
            tenant_id: self.tenant_id.clone(),
            propagation: self.propagation.clone(),
        }))
    }
}

struct ClassicQuerier {
    inner: Box<dyn Querier>,
    tenant_id: String,
    propagation: mimir_common::propagation::Context,
}

impl classic::storage::Querier for ClassicQuerier {
    fn select(
        &self,
        sort_series: bool,
        matchers: &[LabelMatcher],
    ) -> Box<dyn classic::storage::SeriesSet> {
        self.select_with_hints(
            sort_series,
            &classic::storage::SelectHints::default(),
            matchers,
        )
    }

    fn select_with_hints(
        &self,
        sort_series: bool,
        hints: &classic::storage::SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn classic::storage::SeriesSet> {
        let lazy_hints = SelectHints {
            start: hints.start,
            end: hints.end,
            step: hints.step,
            range: hints.range,
            func: hints.func.clone(),
            grouping: hints.grouping.clone(),
            by: hints.by,
            ..SelectHints::default()
        };
        let ctx = LazyContext {
            tenant_id: Some(self.tenant_id.clone()),
            propagation: self.propagation.clone()
        };
        let set = self.inner.select(&ctx, sort_series, Some(&lazy_hints), matchers);
        Box::new(ClassicSetAdapter {
            inner: std::sync::Mutex::new(set),
            error: std::sync::Mutex::new(None),
        })
    }

    fn label_values(
        &self,
        name: &str,
        matchers: &[LabelMatcher],
    ) -> std::result::Result<Vec<String>, String> {
        let ctx = LazyContext {
            tenant_id: Some(self.tenant_id.clone()),
            propagation: self.propagation.clone()
        };
        self.inner
            .label_values(&ctx, name, None, matchers)
            .map(|(values, _)| values)
    }

    fn label_names(
        &self,
        matchers: &[LabelMatcher],
    ) -> std::result::Result<Vec<String>, String> {
        let ctx = LazyContext {
            tenant_id: Some(self.tenant_id.clone()),
            propagation: self.propagation.clone()
        };
        self.inner
            .label_names(&ctx, None, matchers)
            .map(|(values, _)| values)
    }

    fn close(&self) {
        let _ = self.inner.close();
    }
}

impl Drop for ClassicQuerier {
    fn drop(&mut self) {
        let _ = self.inner.close();
    }
}

struct ClassicSetAdapter {
    inner: std::sync::Mutex<Box<dyn SeriesSet>>,
    error: std::sync::Mutex<Option<String>>,
}

impl classic::storage::SeriesSet for ClassicSetAdapter {
    fn next(&mut self) -> bool {
        if self.error.get_mut().map(|err| err.is_some()).unwrap_or(true) {
            return false;
        }
        self.inner
            .get_mut()
            .map(|inner| inner.next())
            .unwrap_or(false)
    }

    fn at(&self) -> &dyn classic::storage::Series {
        panic!("ClassicSetAdapter::at called")
    }

    fn at_arc(&self) -> Option<Arc<dyn classic::storage::Series>> {
        let mut guard = self.inner.lock().ok()?;
        let series = guard.at()?;
        let mut samples = Vec::new();
        let mut iterator = series.iterator();
        loop {
            match iterator.next() {
                ValueType::None => break,
                ValueType::Float => {
                    let (t, f) = iterator.at();
                    samples.push(classic::storage::Sample {
                        t,
                        f,
                        ..classic::storage::Sample::default()
                    });
                }
                ValueType::Histogram | ValueType::FloatHistogram => {
                    let (t, h) = iterator.at_float_histogram();
                    let h = prom_float_histogram_to_tsdb(&h);
                    samples.push(classic::storage::Sample {
                        t,
                        fh: Some(h),
                        ..classic::storage::Sample::default()
                    });
                }
            }
        }
        if let Some(err) = iterator.err() {
            if let Ok(mut slot) = self.error.lock() {
                slot.get_or_insert(err);
            }
            return None;
        }
        Some(Arc::new(ClassicSeriesAdapter {
            labels: series.labels(),
            samples,
        }))
    }

    fn err(&self) -> Option<String> {
        self.error
            .lock()
            .ok()
            .and_then(|err| err.clone())
            .or_else(|| self.inner.lock().ok().and_then(|set| set.err()))
    }

    fn warnings(&self) -> Vec<String> {
        self.inner
            .lock()
            .ok()
            .map(|set| set.warnings().as_strings())
            .unwrap_or_default()
    }
}

struct ClassicSeriesAdapter {
    labels: Labels,
    samples: Vec<classic::storage::Sample>,
}

impl classic::storage::Series for ClassicSeriesAdapter {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn classic::storage::ChunkIterator + '_> {
        Box::new(ClassicSampleIterator {
            samples: self.samples.clone(),
            index: -1,
            current: None,
        })
    }
}

struct ClassicSampleIterator {
    samples: Vec<classic::storage::Sample>,
    index: isize,
    current: Option<classic::storage::Sample>,
}

impl classic::storage::ChunkIterator for ClassicSampleIterator {
    fn next(&mut self) -> classic::storage::SampleValueKind {
        self.index += 1;
        let Some(sample) = self.samples.get(self.index as usize) else {
            self.current = None;
            return classic::storage::SampleValueKind::None;
        };
        let kind = sample.kind();
        self.current = Some(sample.clone());
        kind
    }

    fn seek(&mut self, t: i64) -> classic::storage::SampleValueKind {
        self.index = self
            .samples
            .iter()
            .position(|sample| sample.t >= t)
            .map(|index| index as isize)
            .unwrap_or(self.samples.len() as isize);
        let Some(sample) = self.samples.get(self.index as usize) else {
            self.current = None;
            return classic::storage::SampleValueKind::None;
        };
        let kind = sample.kind();
        self.current = Some(sample.clone());
        kind
    }

    fn at(&self) -> classic::storage::Sample {
        self.current.clone().unwrap_or_default()
    }
}

struct StreamingStorage {
    inner: Arc<dyn Queryable>,
    tenant_id: String,
    propagation: mimir_common::propagation::Context,
}

impl Storage for StreamingStorage {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> std::result::Result<Box<dyn StorageQuerier>, mimir_streamingpromql::types::Error> {
        let inner = self
            .inner
            .querier(mint, maxt)
            .map_err(mimir_streamingpromql::types::Error::Message)?;
        Ok(Box::new(StreamingQuerier {
            inner,
            tenant_id: self.tenant_id.clone(),
            propagation: self.propagation.clone(),
        }))
    }
}

struct StreamingQuerier {
    inner: Box<dyn Querier>,
    tenant_id: String,
    propagation: mimir_common::propagation::Context,
}

impl StorageQuerier for StreamingQuerier {
    fn select(
        &mut self,
        hints: &StorageSelectHints,
        matchers: &[LabelMatcher],
    ) -> std::result::Result<Box<dyn StorageSeriesSet>, mimir_streamingpromql::types::Error> {
        let lazy_hints = SelectHints {
            start: hints.start,
            end: hints.end,
            step: hints.step,
            range: hints.range,
            ..SelectHints::default()
        };
        let ctx = LazyContext {
            tenant_id: Some(self.tenant_id.clone()),
            propagation: self.propagation.clone()
        };
        let set = self
            .inner
            .select(&ctx, false, Some(&lazy_hints), matchers);
        Ok(Box::new(LazyStorageSeriesSet {
            inner: set,
            current: None,
        }))
    }

    fn close(&mut self) -> std::result::Result<(), mimir_streamingpromql::types::Error> {
        self.inner
            .close()
            .map_err(mimir_streamingpromql::types::Error::Message)
    }
}

impl Drop for StreamingQuerier {
    fn drop(&mut self) {
        let _ = self.inner.close();
    }
}

struct LazyStorageSeries {
    series: Arc<dyn mimir_storage::series::Series>,
    cached_labels: Option<Labels>,
}

impl StorageSeries for LazyStorageSeries {
    fn labels(&self) -> &Labels {
        self.series
            .labels_ref()
            .unwrap_or_else(|| self.cached_labels.as_ref().expect("labels cached"))
    }

    fn samples(&self) -> &[StorageSample] {
        &[]
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(LazyStorageSeriesIterator {
            inner: self.series.iterator(),
            current_type: mimir_streamingpromql::operators::selectors::iterator::ValueType::None,
        }))
    }
}

struct LazyStorageSeriesIterator {
    inner: Box<dyn mimir_storage::series::SeriesIterator>,
    current_type: mimir_streamingpromql::operators::selectors::iterator::ValueType,
}

impl LazyStorageSeriesIterator {
    fn map_value_type(
        vt: ValueType,
    ) -> mimir_streamingpromql::operators::selectors::iterator::ValueType {
        match vt {
            ValueType::None => {
                mimir_streamingpromql::operators::selectors::iterator::ValueType::None
            }
            ValueType::Float => {
                mimir_streamingpromql::operators::selectors::iterator::ValueType::Float
            }
            ValueType::Histogram | ValueType::FloatHistogram => {
                mimir_streamingpromql::operators::selectors::iterator::ValueType::FloatHistogram
            }
        }
    }
}

impl StorageSeriesIterator for LazyStorageSeriesIterator {
    fn next(&mut self) -> mimir_streamingpromql::operators::selectors::iterator::ValueType {
        self.current_type = Self::map_value_type(self.inner.next());
        self.current_type
    }

    fn seek(
        &mut self,
        timestamp: i64,
    ) -> mimir_streamingpromql::operators::selectors::iterator::ValueType {
        self.current_type = Self::map_value_type(self.inner.seek(timestamp));
        self.current_type
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (
        usize,
        mimir_streamingpromql::operators::selectors::iterator::ValueType,
    ) {
        let (n, vt) = self.inner.next_float_batch(dst, stop_after_t);
        self.current_type = Self::map_value_type(vt);
        (n, self.current_type)
    }

    fn at_t(&self) -> i64 {
        if self.current_type
            == mimir_streamingpromql::operators::selectors::iterator::ValueType::None
        {
            i64::MIN
        } else {
            self.inner.at_t()
        }
    }

    fn at_st(&self) -> i64 {
        let st = self.inner.at_st();
        if st == 0 {
            self.at_t()
        } else {
            st
        }
    }

    fn at(&self) -> (i64, f64) {
        self.inner.at()
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>) {
        if self.current_type
            != mimir_streamingpromql::operators::selectors::iterator::ValueType::FloatHistogram
        {
            return (self.at_t(), None);
        }
        let (t, h) = self.inner.at_tsdb_float_histogram();
        (t, Some(Arc::new(h)))
    }

    fn current_type(&self) -> mimir_streamingpromql::operators::selectors::iterator::ValueType {
        self.current_type
    }

    fn err(&self) -> Option<mimir_streamingpromql::types::Error> {
        self.inner
            .err()
            .map(mimir_streamingpromql::types::Error::Message)
    }
}

struct LazyStorageSeriesSet {
    inner: Box<dyn SeriesSet>,
    current: Option<Arc<dyn StorageSeries>>,
}

impl StorageSeriesSet for LazyStorageSeriesSet {
    fn next(&mut self) -> bool {
        if self.inner.next() {
            self.current = self.inner.at().map(|series| {
                let cached_labels = if series.labels_ref().is_none() {
                    Some(series.labels())
                } else {
                    None
                };
                Arc::new(LazyStorageSeries {
                    series,
                    cached_labels,
                }) as Arc<dyn StorageSeries>
            });
            true
        } else {
            self.current = None;
            false
        }
    }

    fn at(&self) -> Option<Arc<dyn StorageSeries>> {
        self.current.clone()
    }

    fn err(&self) -> Option<mimir_streamingpromql::types::Error> {
        self.inner
            .err()
            .map(mimir_streamingpromql::types::Error::Message)
    }
}
struct WorkerHttpHandler {
    module: Arc<QuerierModule>,
    no_auth_tenant: Option<String>,
}

/// Go serves httpgrpc requests through the HTTP server handler, so the request gets what the
/// HTTP middleware applies: with multitenancy disabled, noauth.SetupAuthMiddleware's tenant
/// replaces any client value. Go's unbounded URLs that do not fit in `http::Uri` move into a
/// form body, which the query API reads alike.
fn worker_http_request(request: &HttpRequest, no_auth_tenant: Option<&str>) -> HttpRequest {
    let mut request = request.clone();
    if let Some(tenant) = no_auth_tenant {
        request
            .headers
            .retain(|header| !header.key.eq_ignore_ascii_case(tenant::ORG_ID_HEADER_NAME));
        request.headers.push(mimir_proto::httpgrpcpb::Header {
            key: mimir_proto::httpgrpcpb::canonical_header_key(tenant::ORG_ID_HEADER_NAME),
            values: vec![tenant.to_string()],
        });
    }
    let is_get = request.method.is_empty() || request.method.eq_ignore_ascii_case("GET");
    if is_get
        && request.body.is_empty()
        && request.url.len() > mimir_frontend::querymiddleware::codec::MAX_URI_LEN
    {
        if let Some((path, query)) = request.url.split_once('?') {
            request.body = query.as_bytes().to_vec().into();
            request.url = path.to_string();
            request.method = "POST".to_string();
            request
                .headers
                .retain(|header| !header.key.eq_ignore_ascii_case("Content-Type"));
            request.headers.push(mimir_proto::httpgrpcpb::Header {
                key: "Content-Type".to_string(),
                values: vec!["application/x-www-form-urlencoded".to_string()],
            });
        }
    }
    request
}

#[async_trait::async_trait]
impl RequestHandler for WorkerHttpHandler {
    async fn handle(
        &self,
        ctx: &mimir_querier::worker::context::WorkerContext,
        request: &HttpRequest,
    ) -> std::result::Result<HttpResponse, Box<dyn std::error::Error + Send + Sync>> {
        let request = worker_http_request(request, self.no_auth_tenant.as_deref());
        let fut = querier_api::serve_query_http_with_context(
            self.module.clone(),
            &request,
            Some(ctx.clone()),
        );
        let response = if mimir_common::tracing::current_propagation_context().is_none() {
            if let Some(tc) = ctx.trace_context().cloned() {
                mimir_common::tracing::with_trace_context(tc, fut).await
            } else {
                fut.await
            }
        } else {
            fut.await
        };
        Ok(response)
    }
}

struct WorkerProtobufHandler {
    dispatcher: Arc<Dispatcher>,
}

#[async_trait::async_trait]
impl ProtobufRequestHandler for WorkerProtobufHandler {
    async fn handle_protobuf(
        &self,
        ctx: &mimir_querier::worker::context::WorkerContext,
        payload: Option<&mimir_proto::prost_types::Any>,
        metadata: mimir_common::propagation::MapCarrier,
        stream: Arc<dyn mimir_querier::worker::stream_writer::QueryResultWriter>,
    ) {
        // Go scheduler_processor.go: the stream to the query-frontend carries the request's
        // org ID. The dispatcher evaluates synchronously, so it runs on a blocking thread.
        let dispatcher = Arc::clone(&self.dispatcher);
        let ctx = ctx.clone();
        let payload = payload.cloned();
        let writer = Arc::new(WriterStream(stream, ctx.clone()));
        let trace_ctx = mimir_common::tracing::current_propagation_context()
            .or_else(|| ctx.trace_context().cloned());
        let evaluation = tokio::task::spawn_blocking(move || {
            let run = || {
                dispatcher.handle_protobuf(&ctx, payload.as_ref(), Some(&metadata), writer);
            };
            match trace_ctx {
                Some(tc) => mimir_common::tracing::with_sync_trace_context(tc, run),
                None => run(),
            }
        });
        let _ = evaluation.await;
    }
}

fn querier_ring_config(
    cfg: &MimirConfig,
    grpc_port: u16,
) -> Result<mimir_config::ingester::RingConfig> {
    let mut rc = mimir_config::ingester::RingConfig::default();
    rc.kvstore = crate::targets_storegateway::kv_store_config_csv(cfg, "querier", &["ring"])?;
    rc.instance_interface_names = crate::targets_storegateway::effective_string_list(
        cfg,
        &["querier", "ring", "instance_interface_names"],
    )
    .map_err(|e| anyhow!("querier init: {e}"))?;
    rc.heartbeat_period = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["querier", "ring", "heartbeat_period"],
            "querier.ring.heartbeat-period",
            Duration::from_secs(15),
        )
        .as_nanos() as i64,
    );
    rc.heartbeat_timeout = mimir_config::GoDuration::from_nanos(
        extra_duration(
            cfg,
            &["querier", "ring", "heartbeat_timeout"],
            "querier.ring.heartbeat-timeout",
            Duration::from_secs(60),
        )
        .as_nanos() as i64,
    );
    rc.instance_id = extra_str(
        cfg,
        &["querier", "ring", "instance_id"],
        "querier.ring.instance-id",
        &mimir_config::ingester::default_hostname(),
    );
    rc.instance_addr = extra_str(
        cfg,
        &["querier", "ring", "instance_addr"],
        "querier.ring.instance-addr",
        "",
    );
    rc.instance_enable_ipv6 = extra_bool(
        cfg,
        &["querier", "ring", "instance_enable_ipv6"],
        "querier.ring.instance-enable-ipv6",
        false,
    );
    rc.instance_port = extra_i64(
        cfg,
        &["querier", "ring", "instance_port"],
        "querier.ring.instance-port",
        i64::from(grpc_port),
    );
    Ok(rc)
}

fn build_querier_lifecycler(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
    grpc_port: u16,
) -> Result<Arc<BasicLifecycler>> {
    let version = prometheus::Gauge::with_opts(prometheus::Opts::new(
        "cortex_querier_maximum_supported_query_plan_version",
        "The maximum supported query plan version this process was compiled to support.",
    ))
    .map_err(|e| anyhow!("creating query plan version metric: {e}"))?;
    version.set(crate::targets_frontend_rings::MAX_SUPPORTED_QUERY_PLAN_VERSION as f64);
    let _ = registry.register(Box::new(version));
    let rc = querier_ring_config(cfg, grpc_port)?;
    let kv = build_kv_client_with_multi_config_provider(
        &rc.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(
            Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
            "querier-lifecycler",
        )
        .as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating querier lifecycler KV client")?;
    let addr = if rc.instance_addr.is_empty() {
        let host = get_instance_addr("", &rc.instance_interface_names, rc.instance_enable_ipv6)
            .map_err(|e| anyhow!("failed to get querier instance address: {e}"))?;
        join_host_port(
            &host,
            &get_instance_port(rc.instance_port, i64::from(grpc_port)).to_string(),
        )
    } else {
        join_host_port(
            &rc.instance_addr,
            &get_instance_port(rc.instance_port, i64::from(grpc_port)).to_string(),
        )
    };
    let lifecycler_cfg = BasicLifecyclerConfig {
        id: rc.instance_id.clone(),
        addr,
        zone: String::new(),
        heartbeat_period: rc.heartbeat_period.as_std().unwrap_or(Duration::from_secs(15)),
        heartbeat_timeout: rc
            .heartbeat_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(60)),
        tokens_observe_period: Duration::ZERO,
        num_tokens: 1,
        keep_instance_in_the_ring_on_shutdown: false,
        token_generator: None,
        // Go querier_ring.go: {MaximumSupportedQueryPlanVersion: planning.MaximumSupportedQueryPlanVersion}.
        versions: std::collections::HashMap::from([(
            mimir_querier::querier_ring::MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION,
            mimir_streamingpromql::planning::MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION.0,
        )]),
    };
    let mut delegate: Arc<dyn BasicLifecyclerDelegate> =
        Arc::new(InstanceRegisterDelegate::new(
            mimir_proto::ringpb::InstanceState::Active,
            lifecycler_cfg.num_tokens,
        ));
    delegate = Arc::new(LeaveOnStoppingDelegate::new(delegate));
    let auto_forget = extra_i64(
        cfg,
        &["querier", "ring", "auto_forget_unhealthy_periods"],
        "querier.ring.auto-forget-unhealthy-periods",
        10,
    );
    if auto_forget > 0 {
        delegate = Arc::new(AutoForgetDelegate::new(
            Duration::from_secs(
                auto_forget.max(0) as u64
                    * lifecycler_cfg.heartbeat_timeout.as_secs(),
            ),
            delegate,
        ));
    }
    let reg = Registerer::new(registry).wrap_with_prefix("cortex_");
    Ok(BasicLifecycler::new(
        lifecycler_cfg,
        "querier",
        QUERIER_RING_KEY,
        kv,
        delegate,
        Some(&reg as &dyn mimir_ring::kv::AsRegisterer),
    ))
}

fn build_querier_ring(
    cfg: &MimirConfig,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    registry: &Registry,
) -> Result<Arc<Ring>> {
    let rc = querier_ring_config(cfg, 0)?;
    let kv = build_kv_client_with_multi_config_provider(
        &rc.kvstore,
        ring_desc_codec(),
        memberlist,
        registerer_with_kv_name(
            Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
            "querier-ring",
        )
        .as_ref(),
        runtime_config.as_ref().map(runtime_config_provider),
    )
    .context("creating querier ring KV client")?;
    let settings = RingSettings {
        heartbeat_timeout: rc
            .heartbeat_timeout
            .as_std()
            .unwrap_or(Duration::from_secs(60)),
        replication_factor: 1,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: false,
    };
    Ring::with_store_and_strategy(
        settings,
        "querier",
        QUERIER_RING_KEY,
        kv,
        Arc::new(DefaultReplicationStrategy),
        Some(&Registerer::new(registry).wrap_with_prefix("cortex_")),
    )
    .map_err(|e| anyhow!("creating querier ring: {e}"))
}

fn query_limits(overrides: &Overrides) -> (QueryLimits, Duration, i64, i64) {
    let l = overrides.defaults();
    let limits = QueryLimits {
        enable_delayed_name_removal: l.enable_delayed_name_removal,
        max_estimated_memory_consumption_per_query: l
            .max_estimated_memory_consumption_per_query,
        max_fetched_series_per_query: l.max_fetched_series_per_query.max(0) as u64,
    };
    (
        limits,
        l.max_query_lookback.as_std().unwrap_or(Duration::ZERO),
        l.max_series_query_limit,
        l.max_partial_query_length.as_nanos(),
    )
}

/// Port of the worker half of `initQuerier`: the worker runs whenever
/// `Worker.IsSchedulerConfigured()`; only a co-located query-frontend or query-scheduler gets
/// the automatic localhost scheduler address.
pub(crate) fn effective_worker_config(cfg: &MimirConfig, grpc_port: u16) -> Result<WorkerConfig> {
    let mut worker_cfg = querier_config::worker_config(cfg)?;
    if (cfg.is_query_scheduler_enabled() || cfg.is_query_frontend_enabled())
        && !worker_cfg.is_scheduler_configured()
    {
        worker_cfg.scheduler_address = format!("127.0.0.1:{grpc_port}");
    }
    Ok(worker_cfg)
}

/// `querier.timeout`.
fn querier_timeout(cfg: &MimirConfig) -> Duration {
    extra_duration(
        cfg,
        &["querier", "timeout"],
        "querier.timeout",
        Duration::from_secs(120),
    )
}

pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    distributor: Option<Arc<Distributor>>,
    store_gateway_ring: Option<Arc<Ring>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    grpc_port: u16,
    owns_ring: bool,
    existing_ring: Option<Arc<Ring>>,
    engine_registries: &EngineRegistries,
) -> Result<(QuerierModule, SharedQueryDeps)> {
    let (tenant_federation_enabled, tenant_federation_max_tenants) = {
        let (enabled, max) = cfg.tenant_federation_config();
        (enabled, max.max(0) as usize)
    };
    let config = Arc::new(cfg.clone());
    let (store_queryable, stores_ring_service) =
        build_store_queryable(cfg, &overrides, memberlist.clone(), runtime_config.clone(), registry)?;
    let store: Arc<dyn Queryable> = store_queryable;
    let _ = store_gateway_ring;
    let planner = querier_query_planner(cfg, &engine_registries.querier)?;
    let intermediate_cache = querier_intermediate_cache_client(cfg, registry)?;
    let engine_registry = if owns_ring {
        &engine_registries.querier
    } else {
        &engine_registries.ruler
    };
    let module_ops = if owns_ring {
        let op_metrics = register_querier_operational_metrics(
            registry,
            distributor.as_ref(),
            !cfg.is_distributor_enabled(),
        )?;
        let wire_pool: Arc<dyn mimir_distributor::query::IngesterClientPool> = Arc::new(
            WireInstrumentedIngesterQueryPool::new(
                &cfg.ingester_client,
                Arc::clone(&op_metrics.ingester_client),
            )?,
        );
        Some(QuerierModuleOps {
            metrics: op_metrics,
            ingester_pool: Some(wire_pool),
        })
    } else {
        None
    };
    let plane = new_query_plane_with_ops(
        cfg,
        &overrides,
        distributor.as_ref(),
        Arc::clone(&store),
        planner.clone(),
        intermediate_cache.clone(),
        engine_registry,
        module_ops.clone(),
    )?;
    let queryable = Arc::clone(&plane.queryable);
    let ruler_queryable = wrap_ruler_queryable_with_concurrency(
        Arc::clone(&queryable),
        tenant_federation_max_concurrent(cfg),
    );
    let label_access_control_enabled = cfg.label_access_control_enabled;
    // Only the querier module depends on TenantFederation; the ruler-only query path
    // (owns_ring=false) builds no federation metrics, like initRuler's querier.New.
    let federation_registry = owns_ring.then_some(registry);
    let search_queryable = querier_search_queryable_with_concurrency(
        queryable,
        tenant_federation_enabled,
        label_access_control_enabled,
        federation_registry,
        tenant_federation_max_concurrent(cfg),
    )
    .map_err(|e| anyhow!("failed to register tenant federation metrics: {e}"))?;
    let queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::clone(
            &search_queryable,
        )),
    );
    let exemplar_tenants_queried = match federation_registry {
        Some(registry) if tenant_federation_enabled => Some(
            mimir_querier::tenantfederation::new_exemplar_tenants_queried_histogram(
                registry,
                querier_engine_labels(),
            )
            .map_err(|e| anyhow!("failed to register tenant federation metrics: {e}"))?,
        ),
        _ => None,
    };
    let classic_engine = Arc::clone(&plane.classic_engine);
    let streaming_engine = Arc::clone(&plane.streaming_engine);
    let shared = SharedQueryDeps {
        store,
        planner,
        intermediate_cache,
    };

    let mut services: Vec<(String, Arc<dyn Service>)> = vec![(
        "store-queryable".to_string(),
        store_queryable_service(stores_ring_service),
    )];
    let memberlist_kv = memberlist.clone();
    let mut lifecycler = None;
    if owns_ring {
        let lc = build_querier_lifecycler(
            cfg,
            memberlist.clone(),
            runtime_config.clone(),
            registry,
            grpc_port,
        )?;
        let lifecycler_service = lc.clone().into_service();
        services.push(("querier-lifecycler".to_string(), lifecycler_service));
        lifecycler = Some(lc);
    }
    // In Go the querier ring client is owned by the query-frontend's tripperware
    // (QueryFrontendTripperware depends on QuerierRing). A standalone querier only
    // exposes its lifecycler's ring on /querier/ring and never registers a
    // "querier-ring" module/service.
    let ring = match existing_ring {
        Some(ring) => Some(ring),
        None if owns_ring && !cfg.is_query_frontend_enabled() => {
            Some(build_querier_ring(cfg, memberlist, runtime_config, registry)?)
        }
        None => None,
    };
    let register_worker_module =
        cfg.is_query_frontend_enabled() || cfg.is_query_scheduler_enabled();
    let register_query_api =
        !cfg.is_query_frontend_enabled() && !cfg.is_query_scheduler_enabled();
    let register_querier_ring = ring.is_some() && !cfg.is_query_frontend_enabled();

    let engine = query_engine(cfg);
    let fallback = fallback_enabled(cfg);
    let request_metrics = Arc::new(RequestMetrics::new(Some(registry)));
    if let Some(ops) = module_ops {
        bind_module_ops(&request_metrics, ops);
    }
    // Go hands the dispatcher the dskit server's own metrics (t.ServerMetrics).
    let server_metrics = Arc::new(match crate::server::metrics::process_server_metrics() {
        Some(server) => ServerMetrics {
            request_duration: Some(server.request_duration),
            per_tenant_request_duration: Some(server.per_tenant_request_duration),
            per_tenant_request_total: Some(server.per_tenant_request_total),
            received_message_size: Some(server.received_message_size),
            sent_message_size: Some(server.sent_message_size),
            inflight_requests: Some(server.inflight_requests),
        },
        None => ServerMetrics::new(Some(registry), "cortex"),
    });
    let dispatcher = Arc::new(Dispatcher::new(
        Some(Arc::clone(&streaming_engine)),
        Some(Arc::clone(&queryable)),
        Arc::clone(&request_metrics),
        server_metrics,
        Arc::new(query_extractor(label_access_control_enabled)),
        Arc::clone(&logger),
    ).with_query_timeout(querier_timeout(cfg)));

    let worker_cfg = effective_worker_config(cfg, grpc_port)?;
    let worker = if owns_ring && worker_cfg.is_scheduler_configured() {
        let http_handler: Arc<dyn RequestHandler> = Arc::new(WorkerHttpHandler {
            module: Arc::new(QuerierModule {
                queryable: Arc::clone(&queryable),
                search_queryable: Arc::clone(&search_queryable),
                ruler_queryable: Arc::clone(&ruler_queryable),
                request_metrics: Arc::clone(&request_metrics),
                classic_engine: Arc::clone(&classic_engine),
                streaming_engine: Arc::clone(&streaming_engine),
                service: lifecycler
                    .as_ref()
                    .map(|lc| lc.clone().into_service())
                    .unwrap_or_else(|| basic_service(None, None, None)),
                ring: ring.clone(),
                extra_services: Vec::new(),
                engine: engine.clone(),
                fallback,
                overrides: overrides.clone(),
                distributor: distributor.clone(),
                register_query_api: false,
                register_worker_module: false,
                register_querier_ring: false,
                tenant_federation_enabled,
                tenant_federation_max_tenants,
                label_access_control_enabled,
                exemplar_tenants_queried: exemplar_tenants_queried.clone(),
                query_timeout: querier_timeout(cfg),
                config: Arc::clone(&config),
            }),
            no_auth_tenant: (!cfg.multitenancy_enabled).then(|| cfg.no_auth_tenant.clone()),
        });
        let protobuf_handler: Arc<dyn ProtobufRequestHandler> = Arc::new(WorkerProtobufHandler {
            dispatcher: Arc::clone(&dispatcher),
        });
        Some(build_querier_worker(
            worker_cfg,
            http_handler,
            protobuf_handler,
            Arc::clone(&logger),
            registry,
            memberlist_kv,
        )?)
    } else {
        None
    };
    if let Some(worker) = worker {
        services.push((MODULE_NAME.to_string(), worker));
    }

    let service = services
        .first()
        .map(|(_, svc)| Arc::clone(svc))
        .or_else(|| {
            lifecycler
                .as_ref()
                .map(|lc| lc.clone().into_service() as Arc<dyn Service>)
        })
        .unwrap_or_else(|| basic_service(None, None, None));
    Ok((QuerierModule {
        queryable,
        search_queryable,
        ruler_queryable,
        request_metrics: Arc::clone(&request_metrics),
        classic_engine,
        streaming_engine,
        service,
        ring,
        extra_services: services,
        engine,
        fallback,
        overrides: overrides.clone(),
        distributor: distributor.clone(),
        register_query_api,
        register_worker_module,
        register_querier_ring,
        tenant_federation_enabled,
        tenant_federation_max_tenants,
        label_access_control_enabled,
        exemplar_tenants_queried,
        config,
        query_timeout: querier_timeout(cfg),
    }, shared))
}

pub(crate) const QUERIER_ENGINE: &str = "querier";
pub(crate) const RULER_ENGINE: &str = "ruler";
pub(crate) const QUERY_FRONTEND_ENGINE: &str = "query-frontend";

/// The registerers Go wraps with `prometheus.WrapRegistererWith(prometheus.Labels{"engine": ...},
/// t.Registerer)` (pkg/mimir/modules.go `querierEngine`, `rulerEngine`,
/// `createQueryFrontendPromQLEngineOptions`). Components register into these children; [`Self::register`]
/// exposes them through the process registry with the engine label once every target is built.
pub(crate) struct EngineRegistries {
    pub querier: Registry,
    pub ruler: Registry,
    pub query_frontend: Registry,
}

impl EngineRegistries {
    pub(crate) fn new() -> Self {
        Self {
            querier: Registry::new(),
            ruler: Registry::new(),
            query_frontend: Registry::new(),
        }
    }

    pub(crate) fn register(self, parent: &Registry) -> Result<()> {
        for (engine, child) in [
            (QUERIER_ENGINE, self.querier),
            (RULER_ENGINE, self.ruler),
            (QUERY_FRONTEND_ENGINE, self.query_frontend),
        ] {
            if child.gather().is_empty() {
                continue;
            }
            mimir_storage::ingest::labeled_registry::register_labeled_child(
                parent,
                child,
                &[("engine", engine)],
            )
            .map_err(|e| anyhow!("registering {engine} engine metrics: {e}"))?;
        }
        Ok(())
    }
}

/// What the ruler's own `querier.New` shares with the querier's: the store queryable
/// (`t.StoreQueryable`) and the query planner (`t.QuerierQueryPlanner`).
pub(crate) struct SharedQueryDeps {
    pub store: Arc<dyn Queryable>,
    pub planner: mimir_streamingpromql::engine::QueryPlanner,
    pub intermediate_cache: Option<Arc<dyn mimir_frontend::mimir_cache::Cache>>,
}

/// The outputs of Go `querier.New`.
pub(crate) struct QueryPlane {
    pub queryable: Arc<dyn Queryable>,
    pub classic_engine: Arc<classic::Engine>,
    pub streaming_engine: Arc<StreamingEngine>,
}

/// Go `initQuerierQueryPlanner`: the planner registers its metrics with engine="querier".
pub(crate) fn querier_query_planner(
    cfg: &MimirConfig,
    querier_registry: &Registry,
) -> Result<mimir_streamingpromql::engine::QueryPlanner> {
    let mut opts = streaming_engine_options(cfg)?;
    opts.metrics_registry = Some(querier_registry.clone());
    mimir_streamingpromql::engine::QueryPlanner::try_new(opts).map_err(|e| anyhow!(e))
}

/// Go `engine.NewPromQLEngineOptions(t.Cfg.Querier.EngineConfig, ...)` for the querier's and
/// ruler's MQE engines and planner.
fn streaming_engine_options(cfg: &MimirConfig) -> Result<EngineOptions> {
    let mut opts = EngineOptions::default();
    crate::targets::apply_mimir_query_engine_config(
        &mut opts,
        &crate::targets::mimir_query_engine_config(cfg),
    )?;
    opts.lookback_delta_ms = extra_duration(
        cfg,
        &["querier", "lookback_delta"],
        "querier.lookback-delta",
        Duration::from_secs(5 * 60),
    )
    .as_millis() as i64;
    Ok(opts)
}

/// Go `initQuerierIntermediateCacheClient` and `intermediatecache.NewCacheClient(cfg, "querier",
/// logger, reg)`: the client shared by the querier's and the ruler's engines.
pub(crate) fn querier_intermediate_cache_client(
    cfg: &MimirConfig,
    registry: &Registry,
) -> Result<Option<Arc<dyn mimir_frontend::mimir_cache::Cache>>> {
    if !crate::targets::mimir_query_engine_config(cfg).range_vector_splitting.enabled {
        return Ok(None);
    }
    let section = cfg
        .effective_section_value_unmasked("querier")
        .map_err(|e| anyhow!("querier init: {e}"))?;
    let splitting = section
        .get("mimir_query_engine")
        .and_then(|v| v.get("range_vector_splitting"))
        .cloned()
        .unwrap_or_default();
    let (backend, compression) =
        crate::targets_frontend::cache_backend_config(&splitting, "intermediate_results_cache")?;
    let thanos = crate::targets_frontend::new_thanos_cache_registry("querier")?;
    let client = mimir_frontend::mimir_cache::cache::create_client(
        "intermediate-result-cache",
        &backend,
        mimir_frontend::mimir_cache::CreateClientOptions {
            logger: None,
            registry: Some(thanos.clone()),
        },
    )
    .map_err(|err| anyhow!("intermediate results cache: {err}"))?
    .ok_or_else(|| {
        anyhow!(
            "unsupported cache backend: {:?}, supported values: [memcached]",
            backend.backend
        )
    })?;
    crate::targets_frontend::register_thanos_cache_registry(registry, thanos)?;
    let client: Arc<dyn mimir_frontend::mimir_cache::Cache> =
        Arc::new(mimir_frontend::mimir_cache::SpanlessTracingCache::new(
            client,
            None,
            Arc::new(mimir_frontend::mimir_cache::tracing::NoopTenantResolver),
        ));
    Ok(Some(mimir_frontend::mimir_cache::compression::new_compression(
        &mimir_frontend::mimir_cache::CompressionConfig { compression },
        client,
        None,
    )))
}

/// Go `TenantQueryLimitsProvider`'s `GetMaxOutOfOrderTimeWindow` and `GetMinResultsCacheTTL`.
struct RangeVectorSplittingLimits {
    overrides: Overrides,
}

fn query_context_tenant_ids(
    ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
) -> Result<Vec<String>, String> {
    let org_id = ctx
        .and_then(|ctx| ctx.org_id())
        .ok_or_else(|| "no org id".to_string())?;
    tenant::parse_tenant_ids_bytes(org_id.as_bytes()).map_err(|err| err.to_string())
}

impl mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::LimitsProvider
    for RangeVectorSplittingLimits
{
    fn get_max_out_of_order_time_window(
        &self,
        ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
    ) -> Result<Duration, String> {
        Ok(query_context_tenant_ids(ctx)?
            .iter()
            .map(|t| {
                self.overrides
                    .for_tenant(t)
                    .out_of_order_time_window
                    .as_std()
                    .unwrap_or(Duration::ZERO)
            })
            .max()
            .unwrap_or(Duration::ZERO))
    }

    fn get_min_results_cache_ttl(
        &self,
        ctx: Option<&mimir_streamingpromql::planning::QueryContext>,
    ) -> Result<Duration, String> {
        // Go `validation.SmallestPositiveNonZeroDurationPerTenant`.
        Ok(query_context_tenant_ids(ctx)?
            .iter()
            .filter_map(|t| {
                self.overrides
                    .for_tenant(t)
                    .results_cache_ttl
                    .as_std()
                    .filter(|ttl| !ttl.is_zero())
            })
            .min()
            .unwrap_or(Duration::ZERO))
    }
}

/// Go `caching.TenantPrefixGenerator`, wrapped by `labelaccess.CachePrefixGenerator` when label
/// access control is enabled.
fn querier_cache_prefix_generator(
    label_access_control_enabled: bool,
) -> mimir_streamingpromql::optimize::plan::splitandcache::planning::CachePrefixGenerator {
    use mimir_streamingpromql::caching::PrefixGenerator;
    Arc::new(move |ctx| {
        let org_id = ctx
            .and_then(|ctx| ctx.org_id())
            .ok_or_else(|| "no org id".to_string())?;
        let inner = mimir_streamingpromql::caching::TenantPrefixGenerator.generate(Some(org_id))?;
        if !label_access_control_enabled {
            return Ok(inner);
        }
        let hash = mimir_querier::query_context::TenantQueryContext::from_query_context(ctx)
            .map(|ctx| ctx.label_policy_hash().to_string())
            .unwrap_or_default();
        if hash.is_empty() {
            return Ok(inner);
        }
        Ok(format!(
            "{hash}{}{inner}",
            mimir_frontend::labelaccess::LABEL_POLICY_SEPARATOR
        ))
    })
}

/// Go `NewEngine` with range vector splitting enabled: the engine's own cache factory (its metrics
/// carry the engine label) over the shared intermediate results cache client.
fn configure_range_vector_splitting(
    cfg: &MimirConfig,
    engine: &StreamingEngine,
    overrides: &Overrides,
    intermediate_cache: Option<Arc<dyn mimir_frontend::mimir_cache::Cache>>,
    registry: Option<&Registry>,
) -> Result<()> {
    if !engine.options().range_vector_splitting.enabled {
        return Ok(());
    }
    let backend = intermediate_cache.map(|cache| {
        Arc::new(mimir_frontend::querymiddleware::mqe_splitandcache::ResultsCacheBackend::new(cache))
            as Arc<dyn mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheBackend>
    });
    let factory = mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::CacheFactory::new(
        backend,
        Arc::new(RangeVectorSplittingLimits {
            overrides: overrides.clone(),
        }),
        querier_cache_prefix_generator(cfg.label_access_control_enabled),
        registry,
        &engine.options().metrics_const_labels,
    )
    .map_err(|e| anyhow!("failed to init range vector splitting cache, err: {e}"))?;
    tracing::info!(
        backend = %range_vector_splitting_backend(cfg),
        "intermediate results cache enabled"
    );
    engine
        .set_range_vector_splitting_cache(factory, None)
        .map_err(|e| anyhow!("failed to init range vector splitting cache, err: {e}"))
}

fn range_vector_splitting_backend(cfg: &MimirConfig) -> String {
    extra_str(
        cfg,
        &[
            "querier",
            "mimir_query_engine",
            "range_vector_splitting",
            "intermediate_results_cache",
            "backend",
        ],
        "querier.mimir-query-engine.range-vector-splitting.backend",
        "",
    )
}

/// Go `querier.New(cfg.Querier, limits, distributor, storeQueryable, reg, ...)`.
pub(crate) fn new_query_plane(
    cfg: &MimirConfig,
    overrides: &Overrides,
    distributor: Option<&Arc<Distributor>>,
    store: Arc<dyn Queryable>,
    planner: mimir_streamingpromql::engine::QueryPlanner,
    intermediate_cache: Option<Arc<dyn mimir_frontend::mimir_cache::Cache>>,
    registry: &Registry,
) -> Result<QueryPlane> {
    new_query_plane_with_ops(
        cfg,
        overrides,
        distributor,
        store,
        planner,
        intermediate_cache,
        registry,
        None,
    )
}

fn new_query_plane_with_ops(
    cfg: &MimirConfig,
    overrides: &Overrides,
    distributor: Option<&Arc<Distributor>>,
    store: Arc<dyn Queryable>,
    planner: mimir_streamingpromql::engine::QueryPlanner,
    intermediate_cache: Option<Arc<dyn mimir_frontend::mimir_cache::Cache>>,
    registry: &Registry,
    ops: Option<QuerierModuleOps>,
) -> Result<QueryPlane> {
    let query_metrics = Arc::new(mimir_proto::client::streaming::QueryMetrics::new(Some(
        registry,
    )));
    let distributor_queryable = distributor.map(|distributor| {
        let adapter = DistributorAdapter::with_ops(Arc::clone(distributor), String::new(), ops);
        let config_provider = {
            let overrides = overrides.clone();
            Arc::new(move |user: &str| {
                overrides
                    .for_tenant(user)
                    .query_ingesters_within
                    .as_std()
                    .unwrap_or(Duration::ZERO)
            }) as Arc<dyn DistributorConfigProvider>
        };
        let query_stats = Arc::new(mimir_querier::stats::SafeStats::default());
        Arc::new(DistributorQueryable::new(
            adapter,
            config_provider,
            Arc::clone(&query_metrics),
            query_stats,
        )) as Arc<dyn Queryable>
    });
    let queryable: Arc<dyn Queryable> = Arc::new(MultiQueryable {
        distributor: distributor_queryable,
        store,
        query_metrics: Arc::clone(&query_metrics),
        overrides: overrides.clone(),
        query_store_after: query_store_after(cfg),
    });

    let mimir_engine = query_engine(cfg) != "prometheus";
    let fallback = fallback_enabled(cfg);
    let mut engine_opts = classic::engine::EngineOpts::default();
    engine_opts.lookback_delta = extra_duration(
        cfg,
        &["querier", "lookback_delta"],
        "querier.lookback-delta",
        Duration::from_secs(5 * 60),
    );
    engine_opts.max_samples = extra_i64(
        cfg,
        &["querier", "max_samples"],
        "querier.max-samples",
        50_000_000,
    )
    .max(1) as usize;
    engine_opts.timeout = querier_timeout(cfg);
    engine_opts.enable_delayed_name_removal = extra_bool(
        cfg,
        &["querier", "enable_delayed_name_removal_prometheus_engine"],
        "querier.enable-delayed-name-removal-prometheus-engine",
        false,
    );
    engine_opts.enable_experimental_functions = true;
    engine_opts.enable_binop_fill_modifiers = true;
    if !mimir_engine || fallback {
        engine_opts.registry = Some(registry.clone());
    }
    let classic_engine = Arc::new(classic::Engine::new(engine_opts));

    let (limits, _, _, _) = query_limits(overrides);
    let mut streaming_opts = streaming_engine_options(cfg)?;
    if mimir_engine {
        streaming_opts.metrics_registry = Some(registry.clone());
    }
    let inflight_memory_tracker =
        mimir_proto::client::streaming::InflightMemoryConsumptionTracker::new(
            mimir_engine.then_some(registry),
            Some(
                query_metrics
                    .queries_rejected_total
                    .with_label_values(&[
                        mimir_proto::client::streaming::REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION,
                    ])
                    .clone(),
            ),
        );
    let mut streaming_engine = StreamingEngine::new_with_planner(streaming_opts, limits, planner)
        .map_err(|e| anyhow!("failed to create streaming query engine: {e}"))?
        .with_timeout(querier_timeout(cfg))
        .with_query_metrics(Arc::clone(&query_metrics))
        .with_memory_tracker_factory(inflight_memory_tracker);
    if mimir_engine && fallback {
        streaming_engine = streaming_engine
            .with_fallback_metrics(registry)
            .map_err(|e| anyhow!("failed to register query engine fallback metrics: {e}"))?;
    }
    configure_range_vector_splitting(
        cfg,
        &streaming_engine,
        overrides,
        intermediate_cache,
        mimir_engine.then_some(registry),
    )?;

    let queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::memory_tracking_queryable::MemoryTrackingQueryable::new(
            queryable,
            Some(registry),
        ),
    );
    Ok(QueryPlane {
        queryable,
        classic_engine,
        streaming_engine: Arc::new(streaming_engine),
    })
}

/// Go `initRuler`'s own `querier.New` with `rulerRegisterer` when the querier also runs in this
/// process: it shares the store queryable and the querier's planner.
pub(crate) fn ruler_query_plane(
    cfg: &MimirConfig,
    overrides: &Overrides,
    distributor: Option<&Arc<Distributor>>,
    shared: &SharedQueryDeps,
    engine_registries: &EngineRegistries,
) -> Result<QueryPlane> {
    let plane = new_query_plane(
        cfg,
        overrides,
        distributor,
        Arc::clone(&shared.store),
        shared.planner.clone(),
        shared.intermediate_cache.clone(),
        &engine_registries.ruler,
    )?;
    Ok(QueryPlane {
        queryable: wrap_ruler_queryable_with_concurrency(
            plane.queryable,
            tenant_federation_max_concurrent(cfg),
        ),
        classic_engine: plane.classic_engine,
        streaming_engine: plane.streaming_engine,
    })
}

#[cfg(test)]
fn wrap_ruler_queryable(queryable: Arc<dyn Queryable>) -> Arc<dyn Queryable> {
    wrap_ruler_queryable_with_concurrency(queryable, TENANT_FEDERATION_DEFAULT_CONCURRENCY)
}

fn wrap_ruler_queryable_with_concurrency(
    queryable: Arc<dyn Queryable>,
    max_concurrency: usize,
) -> Arc<dyn Queryable> {
    let federated: Arc<dyn Queryable> = Arc::new(
        mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable::new(
            queryable,
            mimir_querier::tenantfederation::DEFAULT_TENANT_LABEL,
            0,
        )
        .with_max_concurrency(max_concurrency),
    );
    Arc::new(mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(federated))
}

pub(crate) fn register_modules(module: &QuerierModule, modules: &Arc<ModuleStates>) {
    for (name, service) in &module.extra_services {
        if name == "querier-ring" {
            continue;
        }
        let service = Arc::clone(service);
        modules.add(name, Arc::new(move || service.state()));
    }
}

pub(crate) async fn start(
    module: &QuerierModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    for (name, service) in &module.extra_services {
        if name != "querier-ring" {
            modules.add(name, {
                let service = Arc::clone(service);
                Arc::new(move || service.state())
            });
        }
        start_service(logger, name, service).await?;
        module_failure_listener(service, name.clone(), module_failed_tx.clone());
    }
    Ok(())
}

pub(crate) async fn stop(module: &QuerierModule, logger: &dyn Logger) {
    for (name, service) in module.extra_services.iter().rev() {
        stop_service(logger, name, service).await;
    }
}

pub(crate) fn router(module: &QuerierModule) -> Router {
    let mut router = Router::new();
    if let Some(ring) = module.ring.as_ref().filter(|_| module.register_querier_ring) {
        let ring_get = Arc::clone(ring);
        let ring_post = Arc::clone(ring);
        let heartbeat = Duration::from_secs(60);
        router = router.route(
            "/querier/ring",
            get(move |headers: HeaderMap, RawQuery(query): RawQuery| {
                let ring = Arc::clone(&ring_get);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
                    RingPageHandler::new(
                        access,
                        heartbeat,
                        StatusPageConfig {
                            hide_tokens_ui_elements: true,
                            show_versions: true,
                            component_names: std::collections::HashMap::from([(
                                1,
                                "maximum supported query plan version".to_string(),
                            )]),
                            instance_link: None,
                        },
                    )
                    .handle_get(&headers, query.as_deref())
                    .await
                }
            })
            .post(move |req: Request| {
                let ring = Arc::clone(&ring_post);
                async move {
                    let access: Arc<dyn mimir_ring::ring::http::RingAccess> = ring;
                    RingPageHandler::new(
                        access,
                        heartbeat,
                        StatusPageConfig {
                            hide_tokens_ui_elements: true,
                            show_versions: true,
                            component_names: std::collections::HashMap::from([(
                                1,
                                "maximum supported query plan version".to_string(),
                            )]),
                            instance_link: None,
                        },
                    )
                    .handle_post(req)
                    .await
                }
            }),
        );
    }
    querier_api::register_routes(router, Arc::new(module.clone()))
}

enum FinderKind {
    Plain(BucketIndexBlocksFinder),
    Cached(CachedBucketIndexBlocksFinder),
}

struct FinderAdapter(FinderKind);

/// Bucket index finder reading through the metadata caching bucket; behaves like
/// `BucketIndexBlocksFinder`.
struct CachedBucketIndexBlocksFinder {
    cfg: BucketIndexBlocksFinderConfig,
    loader: Arc<mimir_storage::tsdb_blocks::bucketindex::Loader>,
    running: std::sync::atomic::AtomicBool,
}

impl CachedBucketIndexBlocksFinder {
    fn start(&self) {
        if self.running.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.loader.start();
    }

    #[allow(dead_code)]
    async fn stop(&self) {
        if !self.running.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.loader.stop().await;
    }

    async fn get_blocks(
        &self,
        user_id: &str,
        min_t: i64,
        max_t: i64,
    ) -> Result<
        (
            mimir_storage::tsdb_blocks::bucketindex::Blocks,
            Option<mimir_storage::tsdb_blocks::bucketindex::Metadata>,
        ),
        mimir_querier::blocks_finder_bucket_index::BlocksFinderError,
    > {
        use mimir_querier::blocks_finder_bucket_index as bf;
        if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(bf::BlocksFinderError::NotRunning(
                bf::ERR_BUCKET_INDEX_BLOCKS_FINDER_NOT_RUNNING,
            ));
        }
        if max_t < min_t {
            return Err(bf::BlocksFinderError::InvalidRange(bf::ERR_INVALID_BLOCKS_RANGE));
        }
        let idx = match self.loader.get_index(user_id).await {
            Ok(idx) => idx,
            Err(err) if err.is_index_not_found() => {
                return Ok((mimir_storage::tsdb_blocks::bucketindex::Blocks::default(), None))
            }
            Err(err) => return Err(err.into()),
        };
        let unix_time = |secs: i64| {
            if secs >= 0 {
                UNIX_EPOCH + Duration::from_secs(secs as u64)
            } else {
                UNIX_EPOCH - Duration::from_secs(secs.unsigned_abs())
            }
        };
        let updated_at = unix_time(idx.get_updated_at());
        if SystemTime::now()
            .duration_since(updated_at)
            .map(|elapsed| elapsed > self.cfg.max_stale_period)
            .unwrap_or(false)
        {
            return Err(bf::BlocksFinderError::TooOld(bf::new_bucket_index_too_old_error(
                idx.get_updated_at(),
                self.cfg.max_stale_period,
            )));
        }
        let mut matching: std::collections::HashMap<ulid::Ulid, mimir_storage::tsdb_blocks::bucketindex::Block> =
            std::collections::HashMap::new();
        for block in idx.blocks.iter() {
            if block.within(min_t, max_t) {
                matching.insert(block.id, block.clone());
            }
        }
        let now = SystemTime::now();
        for mark in idx.block_deletion_marks.iter() {
            let marked_at = unix_time(mark.get_deletion_time());
            if now
                .duration_since(marked_at)
                .map(|elapsed| elapsed > self.cfg.ignore_deletion_marks_delay)
                .unwrap_or(false)
            {
                matching.remove(&mark.id);
            }
        }
        let mut blocks = mimir_storage::tsdb_blocks::bucketindex::Blocks::default();
        blocks.0.reserve(matching.len());
        for (_, block) in matching {
            blocks.0.push(block);
        }
        Ok((blocks, Some(idx.metadata())))
    }
}

struct BucketIndexLabeledCollector {
    child: Registry,
    labels: Vec<(String, String)>,
    descs: Vec<prometheus::core::Desc>,
}

impl BucketIndexLabeledCollector {
    fn new(child: Registry, labels: Vec<(String, String)>) -> Self {
        let const_labels: std::collections::HashMap<String, String> = labels.iter().cloned().collect();
        let mut descs = Vec::new();
        for family in child.gather() {
            let variable: Vec<String> = family
                .get_metric()
                .first()
                .map(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .map(|label| label.get_name().to_string())
                        .filter(|name| !const_labels.contains_key(name))
                        .collect()
                })
                .unwrap_or_default();
            if let Ok(desc) = prometheus::core::Desc::new(
                family.get_name().to_string(),
                family.get_help().to_string(),
                variable,
                const_labels.clone(),
            ) {
                descs.push(desc);
            }
        }
        Self { child, labels, descs }
    }
}

impl prometheus::core::Collector for BucketIndexLabeledCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut families = self.child.gather();
        for family in &mut families {
            for metric in family.mut_metric() {
                let existing: Vec<String> = metric
                    .get_label()
                    .iter()
                    .map(|label| label.get_name().to_string())
                    .collect();
                for (name, value) in &self.labels {
                    if existing.iter().any(|existing| existing == name) {
                        continue;
                    }
                    let mut pair = prometheus::proto::LabelPair::default();
                    pair.set_name(name.clone());
                    pair.set_value(value.clone());
                    metric.mut_label().push(pair);
                }
                metric.mut_label().sort_by(|a, b| a.get_name().cmp(b.get_name()));
            }
        }
        families
    }
}

impl BlocksFinder for FinderAdapter {
    fn get_blocks(
        &self,
        _ctx: &BlocksStoreQueryContext,
        user_id: &str,
        min_t: i64,
        max_t: i64,
    ) -> Result<(mimir_storage::tsdb_blocks::bucketindex::Blocks, Option<mimir_storage::tsdb_blocks::bucketindex::Metadata>), QueryError> {
        let result = match &self.0 {
            FinderKind::Plain(finder) => block_on(finder.get_blocks(user_id, min_t, max_t)),
            FinderKind::Cached(finder) => block_on(finder.get_blocks(user_id, min_t, max_t)),
        };
        match result {
            Ok(result) => Ok(result),
            Err(err) => Err(QueryError::new(err.to_string())),
        }
    }
}

struct StoreSetAdapter(BlocksStoreReplicationSet);

impl BlocksStoreSet for StoreSetAdapter {
    fn get_clients_for(
        &self,
        user_id: &str,
        blocks: &mimir_storage::tsdb_blocks::bucketindex::Blocks,
        exclude: &std::collections::HashMap<ulid::Ulid, Vec<String>>,
    ) -> Result<Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<ulid::Ulid>>)>, QueryError> {
        let clients = self
            .0
            .get_clients_for(user_id, blocks, Some(exclude))
            .map_err(QueryError::new)?;
        Ok(clients
            .into_iter()
            .map(|(client, partitions)| {
                let remote_address = client.remote_address();
                let remote_zone = client.remote_zone();
                (
                    Arc::new(RemoteStoreClient {
                        inner: client,
                        remote_address,
                        remote_zone,
                    }) as Arc<dyn BlocksStoreClient>,
                    partitions,
                )
            })
            .collect())
    }
}

struct RemoteStoreClient {
    inner: Arc<dyn mimir_querier::store_gateway_client::BlocksStoreClient>,
    remote_address: String,
    remote_zone: String,
}

struct RemoteSeriesStream {
    stream: Option<tonic::codec::Streaming<mimir_proto::storepb::SeriesResponse>>,
    metrics: Option<mimir_querier::store_gateway_client::StreamMetricsGuard>,
    cancel: Option<mimir_querier::block_streaming::StreamContext>,
}

impl SeriesStream for RemoteSeriesStream {
    fn recv(&mut self) -> Result<Option<mimir_proto::storepb::SeriesResponse>, QueryError> {
        recv_remote(&mut self.stream, &mut self.metrics, self.cancel.as_ref(), None)
    }

    fn recv_with_cancel(
        &mut self,
        ctx: &mimir_querier::block_streaming::StreamContext,
    ) -> Result<Option<mimir_proto::storepb::SeriesResponse>, QueryError> {
        recv_remote(&mut self.stream, &mut self.metrics, self.cancel.as_ref(), Some(ctx))
    }

    fn close(&mut self) -> Result<(), QueryError> {
        self.stream = None;
        Ok(())
    }
}

struct RemoteSearchStream {
    stream: Option<tonic::codec::Streaming<mimir_proto::storepb::SearchResultBatch>>,
    metrics: Option<mimir_querier::store_gateway_client::StreamMetricsGuard>,
    cancel: Option<mimir_querier::block_streaming::StreamContext>,
}

impl SearchStream for RemoteSearchStream {
    fn recv(&mut self) -> Result<Option<mimir_proto::storepb::SearchResultBatch>, QueryError> {
        recv_remote(&mut self.stream, &mut self.metrics, self.cancel.as_ref(), None)
    }

    fn recv_with_cancel(
        &mut self,
        ctx: &mimir_querier::block_streaming::StreamContext,
    ) -> Result<Option<mimir_proto::storepb::SearchResultBatch>, QueryError> {
        recv_remote(&mut self.stream, &mut self.metrics, self.cancel.as_ref(), Some(ctx))
    }

    fn close(&mut self) -> Result<(), QueryError> {
        self.stream = None;
        Ok(())
    }
}

fn canceled_query_error(cause: String) -> QueryError {
    QueryError::from_context_cause(
        cause,
        mimir_querier::blocks_store_queryable::QueryErrorKind::Canceled,
    )
}

fn status_query_error(status: &tonic::Status) -> QueryError {
    if status.code() == tonic::Code::Cancelled {
        canceled_query_error(status.to_string())
    } else {
        QueryError::from_status(status.clone())
    }
}

/// Resolves with the cause once either context is cancelled; pends forever when neither is set.
async fn either_cancelled(
    a: Option<&mimir_querier::block_streaming::StreamContext>,
    b: Option<&mimir_querier::block_streaming::StreamContext>,
) -> String {
    async fn one(ctx: Option<&mimir_querier::block_streaming::StreamContext>) -> String {
        match ctx {
            Some(ctx) => {
                ctx.cancelled().await;
                ctx.cause().unwrap_or_else(|| "context canceled".to_string())
            }
            None => std::future::pending().await,
        }
    }
    tokio::select! {
        biased;
        cause = one(a) => cause,
        cause = one(b) => cause,
    }
}

/// Reads the next message of a store-gateway stream. A cancelled context, a stream error or EOF
/// drops the underlying HTTP/2 stream at once, so the store-gateway sees the RST_STREAM, and
/// records the stream's request duration.
fn recv_remote<T: Send + 'static>(
    stream: &mut Option<tonic::codec::Streaming<T>>,
    metrics: &mut Option<mimir_querier::store_gateway_client::StreamMetricsGuard>,
    own_cancel: Option<&mimir_querier::block_streaming::StreamContext>,
    ctx: Option<&mimir_querier::block_streaming::StreamContext>,
) -> Result<Option<T>, QueryError> {
    let Some(inner) = stream.as_mut() else {
        return Ok(None);
    };
    let outcome = block_on(async {
        tokio::select! {
            biased;
            cause = either_cancelled(own_cancel, ctx) => Err(Ok(cause)),
            res = inner.message() => res.map_err(Err),
        }
    });
    match outcome {
        Ok(Some(message)) => Ok(Some(message)),
        Ok(None) => {
            *stream = None;
            if let Some(guard) = metrics.as_ref() {
                guard.finish_ok();
            }
            Ok(None)
        }
        Err(Ok(cause)) => {
            *stream = None;
            if let Some(guard) = metrics.as_ref() {
                guard.finish_canceled();
            }
            Err(canceled_query_error(cause))
        }
        Err(Err(status)) => {
            *stream = None;
            if let Some(guard) = metrics.as_ref() {
                guard.finish_err(&status);
            }
            Err(status_query_error(&status))
        }
    }
}

/// Opens a store-gateway call, abandoning it (and so dropping its metrics guard, which records
/// `cancel`) as soon as `cancel` fires.
fn open_remote<T: Send>(
    cancel: Option<&mimir_querier::block_streaming::StreamContext>,
    open: impl std::future::Future<Output = Result<T, tonic::Status>> + Send,
) -> Result<T, QueryError> {
    block_on(async {
        tokio::select! {
            biased;
            cause = either_cancelled(cancel, None) => Err(canceled_query_error(cause)),
            res = open => res.map_err(|status| status_query_error(&status)),
        }
    })
}

impl BlocksStoreClient for RemoteStoreClient {
    fn series(
        &self,
        request: mimir_proto::storepb::SeriesRequest,
        context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SeriesStream>, QueryError> {
        let cancel = context.cancellation.clone();
        let (response, metrics) =
            open_remote(cancel.as_ref(), self.inner.series_with_metrics(request, context))?;
        Ok(Box::new(RemoteSeriesStream {
            stream: Some(response.into_inner()),
            metrics,
            cancel,
        }))
    }

    fn label_names(
        &self,
        request: mimir_proto::storepb::LabelNamesRequest,
        context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<mimir_proto::storepb::LabelNamesResponse, QueryError> {
        let cancel = context.cancellation.clone();
        open_remote(cancel.as_ref(), self.inner.label_names(request, context))
    }

    fn label_values(
        &self,
        request: mimir_proto::storepb::LabelValuesRequest,
        context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<mimir_proto::storepb::LabelValuesResponse, QueryError> {
        let cancel = context.cancellation.clone();
        open_remote(cancel.as_ref(), self.inner.label_values(request, context))
    }

    fn search_label_names(
        &self,
        request: mimir_proto::storepb::SearchLabelNamesRequest,
        context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        let cancel = context.cancellation.clone();
        let (response, metrics) = open_remote(
            cancel.as_ref(),
            self.inner.search_label_names_with_metrics(request, context),
        )?;
        Ok(Box::new(RemoteSearchStream {
            stream: Some(response.into_inner()),
            metrics,
            cancel,
        }))
    }

    fn search_label_values(
        &self,
        request: mimir_proto::storepb::SearchLabelValuesRequest,
        context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        let cancel = context.cancellation.clone();
        let (response, metrics) = open_remote(
            cancel.as_ref(),
            self.inner.search_label_values_with_metrics(request, context),
        )?;
        Ok(Box::new(RemoteSearchStream {
            stream: Some(response.into_inner()),
            metrics,
            cancel,
        }))
    }

    fn remote_address(&self) -> String {
        self.remote_address.clone()
    }

    fn remote_zone(&self) -> String {
        self.remote_zone.clone()
    }
}

struct WriterStream(
    Arc<dyn mimir_querier::worker::stream_writer::QueryResultWriter>,
    mimir_querier::worker::context::WorkerContext,
);

impl mimir_frontend::v2::frontendv2pb::QueryResultStream for WriterStream {
    fn write(
        &self,
        ctx: &mimir_common::propagation::Context,
        request: &mimir_proto::frontendv2pb::QueryResultStreamRequest,
    ) -> std::result::Result<(), mimir_frontend::v2::frontendv2pb::QueryResultStreamError> {
        let worker_ctx = self.1.clone();
        let _ = ctx;
        let writer = Arc::clone(&self.0);
        block_on(async move { writer.write(&worker_ctx, request.clone()).await })
            .map_err(|err| {
                mimir_frontend::v2::frontendv2pb::QueryResultStreamError::transport(
                    err.to_string(),
                )
            })
    }

    fn context(&self) -> mimir_common::propagation::Context {
        mimir_common::propagation::Context::background()
    }

    fn send_and_close(&self) -> std::result::Result<(), mimir_frontend::v2::frontendv2pb::QueryResultStreamError> {
        let worker_ctx = self.1.clone();
        let writer = Arc::clone(&self.0);
        block_on(async move { writer.close(&worker_ctx).await });
        Ok(())
    }
}

fn prom_float_histogram_to_tsdb(
    h: &mimir_proto::compat::PromFloatHistogram,
) -> mimir_tsdb::chunkenc::FloatHistogram {
    use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
    FloatHistogram {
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
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

tokio::task_local! {
    static RULE_TENANT: String;
}

pub(crate) async fn in_rule_tenant<F>(tenant: String, future: F) -> F::Output
where
    F: std::future::Future,
{
    RULE_TENANT.scope(tenant, future).await
}

pub(crate) fn current_rule_tenant() -> String {
    RULE_TENANT
        .try_with(|tenant| tenant.clone())
        .unwrap_or_default()
}

pub(crate) fn rule_queryable(
    engine_name: &str,
    classic_engine: Arc<classic::Engine>,
    streaming_engine: Arc<StreamingEngine>,
    queryable: Arc<dyn Queryable>,
    fallback: bool,
    tenant_federation_max_concurrent: usize,
) -> Arc<dyn mimir_ruler::query::RuleQueryable> {
    // bypassForSingleQuerier=false (pkg/mimir/modules.go): a rule with a single source tenant must
    // still get the `__tenant_id__` label and synthetic `__tenant_id__` matcher handling.
    let federated_queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable::new(
            Arc::clone(&queryable),
            mimir_querier::tenantfederation::DEFAULT_TENANT_LABEL,
            0,
        )
        .with_max_concurrency(tenant_federation_max_concurrent)
        .with_bypass_single_tenant(false),
    );
    Arc::new(TenantRuleQueryable {
        engine_name: engine_name.to_string(),
        classic_engine,
        streaming_engine,
        queryable,
        federated_queryable,
        fallback,
    })
}

pub(crate) fn normalize_rule_query_tenant(tenant: &str, source_tenants: &[String]) -> String {
    if source_tenants.is_empty() {
        tenant.to_string()
    } else {
        tenant::join_tenant_ids(&tenant::normalize_tenant_ids(source_tenants.to_vec()))
    }
}

struct TenantRuleQueryable {
    engine_name: String,
    classic_engine: Arc<classic::Engine>,
    streaming_engine: Arc<StreamingEngine>,
    queryable: Arc<dyn Queryable>,
    federated_queryable: Arc<dyn Queryable>,
    fallback: bool,
}

impl TenantRuleQueryable {
    async fn eval_instant(
        &self,
        queryable: Arc<dyn Queryable>,
        tenant_id: String,
        propagation: mimir_common::propagation::Context,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        use mimir_ruler::query::RuleQueryable as _;
        let classic_instant = |queryable: Arc<dyn Queryable>, tenant_id: String| {
            let storage: Arc<dyn classic::storage::Queryable> = Arc::new(ClassicQueryable {
                inner: queryable,
                tenant_id,
                propagation: propagation.clone(),
            });
            mimir_ruler::query::ClassicRuleQueryable::new(Arc::clone(&self.classic_engine), storage)
        };
        if self.engine_name == "prometheus" {
            return classic_instant(queryable, tenant_id)
                .instant_query(query, timestamp_ms)
                .await;
        }
        let storage: Arc<dyn Storage> = Arc::new(StreamingStorage {
            inner: Arc::clone(&queryable),
            tenant_id: tenant_id.clone(),
            propagation: propagation.clone(),
        });
        let streaming =
            mimir_ruler::query::StreamingRuleQueryable::new(Arc::clone(&self.streaming_engine), storage);
        match streaming.instant_query(query, timestamp_ms).await {
            Err(err) if self.fallback => match querier_api::query::not_supported_reason(&err) {
                Some(reason) => {
                    querier_api::query::record_unsupported_query(&self.streaming_engine, &reason);
                    classic_instant(queryable, tenant_id)
                        .instant_query(query, timestamp_ms)
                        .await
                }
                None => Err(err),
            },
            res => res,
        }
    }
}

#[async_trait::async_trait]
impl mimir_ruler::query::RuleQueryable for TenantRuleQueryable {
    async fn instant_query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.instant_query_with_context(
            &mimir_ruler::query_utils::QueryContext::default(),
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let tenant_id = current_rule_tenant();
        let queryable = if tenant_id.contains(tenant::TENANT_IDS_SEPARATOR) {
            Arc::clone(&self.federated_queryable)
        } else {
            Arc::clone(&self.queryable)
        };
        self.eval_instant(
            queryable,
            tenant_id,
            propagation_with_rule_query_context(ctx),
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        self.instant_query_for_tenant_with_context(
            &mimir_ruler::query_utils::QueryContext::default(),
            tenant,
            source_tenants,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_for_tenant_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<mimir_ruler::query::QueryResult, String> {
        let query_tenant = normalize_rule_query_tenant(tenant, source_tenants);
        let queryable = if !source_tenants.is_empty()
            || query_tenant.contains(tenant::TENANT_IDS_SEPARATOR)
        {
            Arc::clone(&self.federated_queryable)
        } else {
            Arc::clone(&self.queryable)
        };
        self.eval_instant(
            queryable,
            query_tenant,
            propagation_with_rule_query_context(ctx),
            query,
            timestamp_ms,
        )
        .await
    }

    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        matches!(
            mimir_querier::error_translate_queryable::classify_error_string(err),
            mimir_querier::error_translate_queryable::PromqlApiError::Storage(_)
        )
        .then_some(mimir_ruler::query::FAILURE_REASON_SERVER_ERROR)
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        self.select_series_for_tenant(&current_rule_tenant(), query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        self.select_series_for_tenant_with_context(
            &mimir_ruler::query_utils::QueryContext::default(),
            tenant,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn select_series_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        self.select_series_for_tenant_with_context(ctx, &current_rule_tenant(), query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        ctx: &mimir_ruler::query_utils::QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<mimir_ruler::query::RuleSeries>, String> {
        let tenant_id = tenant.to_string();
        let propagation = propagation_with_rule_query_context(ctx);
        if self.engine_name == "prometheus" {
            let storage: Arc<dyn classic::storage::Queryable> = Arc::new(ClassicQueryable {
                inner: Arc::clone(&self.queryable),
                tenant_id,
                propagation,
            });
            return mimir_ruler::query::ClassicRuleQueryable::new(
                Arc::clone(&self.classic_engine),
                storage,
            )
            .select_series(query, timestamp_ms)
            .await;
        }
        let storage: Arc<dyn Storage> = Arc::new(StreamingStorage {
            inner: Arc::clone(&self.queryable),
            tenant_id,
            propagation,
        });
        mimir_ruler::query::StreamingRuleQueryable::new(Arc::clone(&self.streaming_engine), storage)
            .select_series(query, timestamp_ms)
            .await
    }
}

pub(crate) fn query_engine_name(cfg: &MimirConfig) -> String {
    query_engine(cfg)
}

#[cfg(test)]
#[path = "targets_querier_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "querier_stream_leak_tests.rs"]
mod querier_stream_leak_tests;

#[cfg(test)]
#[path = "querier_wedge_tests.rs"]
mod querier_wedge_tests;

#[cfg(test)]
mod fan_out_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use mimir_config::{LimitsConfig, Overrides};
    use mimir_storage::lazyquery::{
        Annotations, Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
    };
    use mimir_storage::series::{ConcreteSeriesSet, SeriesSet};
    use mimir_tsdb::matcher::LabelMatcher;

    use super::*;

    /// Two-party rendezvous with a deadline: a serial fan-out times out instead of deadlocking.
    struct Rendezvous {
        arrived: AtomicUsize,
        met: AtomicBool,
        timed_out: AtomicBool,
    }

    impl Rendezvous {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                arrived: AtomicUsize::new(0),
                met: AtomicBool::new(false),
                timed_out: AtomicBool::new(false),
            })
        }

        fn meet(&self) {
            self.arrived.fetch_add(1, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if self.arrived.load(Ordering::SeqCst) >= 2 {
                    self.met.store(true, Ordering::SeqCst);
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            self.timed_out.store(true, Ordering::SeqCst);
        }

        fn assert_concurrent(&self) {
            assert!(!self.timed_out.load(Ordering::SeqCst), "a querier timed out at the rendezvous");
            assert!(self.met.load(Ordering::SeqCst), "queriers did not run concurrently");
        }
    }

    #[derive(Default)]
    struct Observed {
        limiters: std::sync::Mutex<Vec<usize>>,
        trackers: std::sync::Mutex<Vec<usize>>,
    }

    struct RvQueryable {
        rendezvous: Arc<Rendezvous>,
        observed: Arc<Observed>,
    }

    struct RvQuerier {
        rendezvous: Arc<Rendezvous>,
        observed: Arc<Observed>,
    }

    impl Queryable for RvQueryable {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn Querier>, String> {
            Ok(Box::new(RvQuerier {
                rendezvous: Arc::clone(&self.rendezvous),
                observed: Arc::clone(&self.observed),
            }))
        }
    }

    impl RvQuerier {
        fn visit(&self) {
            let limiter = mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
            self.observed.limiters.lock().unwrap().push(Arc::as_ptr(&limiter) as usize);
            if let Ok(tracker) = mimir_proto::client::streaming::memory_consumption_tracker_from_context() {
                self.observed.trackers.lock().unwrap().push(Arc::as_ptr(&tracker) as usize);
            }
            self.rendezvous.meet();
        }
    }

    impl Querier for RvQuerier {
        fn select(
            &self,
            _ctx: &LazyContext,
            _sort_series: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            self.visit();
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }

        fn label_values(
            &self,
            _ctx: &LazyContext,
            _name: &str,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), String> {
            self.visit();
            Ok((Vec::new(), Annotations::new()))
        }

        fn label_names(
            &self,
            _ctx: &LazyContext,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), String> {
            self.visit();
            Ok((Vec::new(), Annotations::new()))
        }

        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    fn multi(rendezvous: &Arc<Rendezvous>, observed: &Arc<Observed>) -> Box<dyn Querier> {
        let make = || -> Arc<dyn Queryable> {
            Arc::new(RvQueryable {
                rendezvous: Arc::clone(rendezvous),
                observed: Arc::clone(observed),
            })
        };
        let queryable = MultiQueryable {
            distributor: Some(make()),
            store: make(),
            query_metrics: Arc::new(mimir_proto::client::streaming::QueryMetrics::new(None)),
            overrides: Overrides::new(LimitsConfig::default()),
            query_store_after: Duration::ZERO,
        };
        let now = now_ms();
        queryable.querier(now - 3_600_000, now).unwrap()
    }

    fn ctx() -> LazyContext {
        LazyContext { tenant_id: Some("user".to_string()), ..LazyContext::default() }
    }

    fn with_tracker<R>(
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        f: impl FnOnce() -> R,
    ) -> R {
        use futures::FutureExt;
        mimir_proto::client::streaming::with_memory_tracker(tracker, async move { f() })
            .now_or_never()
            .expect("synchronous future completes on first poll")
    }

    #[test]
    fn select_runs_queriers_concurrently_with_query_context() {
        let rendezvous = Rendezvous::new();
        let observed = Arc::new(Observed::default());
        let querier = multi(&rendezvous, &observed);
        let tracker = Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
        let tracker_ptr = Arc::as_ptr(&tracker) as usize;
        let mut set = with_tracker(tracker, || querier.select(&ctx(), true, None, &[]));
        while set.next() {}
        rendezvous.assert_concurrent();
        let limiters = observed.limiters.lock().unwrap().clone();
        assert_eq!(limiters.len(), 2);
        assert_eq!(limiters[0], limiters[1], "spawned thread must see the same QueryLimiter");
        let trackers = observed.trackers.lock().unwrap().clone();
        assert_eq!(trackers, vec![tracker_ptr, tracker_ptr]);
    }

    #[test]
    fn label_queries_run_queriers_concurrently() {
        for names in [true, false] {
            let rendezvous = Rendezvous::new();
            let observed = Arc::new(Observed::default());
            let querier = multi(&rendezvous, &observed);
            if names {
                querier.label_names(&ctx(), None, &[]).unwrap();
            } else {
                querier.label_values(&ctx(), "job", None, &[]).unwrap();
            }
            rendezvous.assert_concurrent();
            let limiters = observed.limiters.lock().unwrap().clone();
            assert_eq!(limiters.len(), 2);
            assert_eq!(limiters[0], limiters[1]);
        }
    }

    #[test]
    fn fan_out_queriers_nested_ordering_and_panic_recovery() {
        struct IdQuerier(usize);
        impl Querier for IdQuerier {
            fn select(
                &self,
                _ctx: &LazyContext,
                _sort_series: bool,
                _hints: Option<&SelectHints>,
                _matchers: &[LabelMatcher],
            ) -> Box<dyn SeriesSet> {
                empty_series_set()
            }
            fn label_values(
                &self,
                _ctx: &LazyContext,
                _name: &str,
                _hints: Option<&LabelHints>,
                _matchers: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), String> {
                Ok((vec![self.0.to_string()], Annotations::new()))
            }
            fn label_names(
                &self,
                _ctx: &LazyContext,
                _hints: Option<&LabelHints>,
                _matchers: &[LabelMatcher],
            ) -> Result<(Vec<String>, Annotations), String> {
                Ok((vec![self.0.to_string()], Annotations::new()))
            }
            fn close(&self) -> Result<(), String> {
                Ok(())
            }
        }

        fn make_qs(n: usize) -> Vec<Box<dyn Querier>> {
            (0..n).map(|i| Box::new(IdQuerier(i)) as Box<dyn Querier>).collect()
        }

        // F2: Isolated 1-worker pool, synchronized so the sole worker is inside the outer call
        // when it runs a nested fan-out, bounded by a channel deadline.
        {
            let pool = Arc::new(QuerierFanOutPool::new(1));
            let pool_outer = Arc::clone(&pool);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let outer_handle = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let barrier = Arc::new(std::sync::Barrier::new(2));
                let worker_entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let pool_in = Arc::clone(&pool_outer);
                let b_in = Arc::clone(&barrier);
                let we_in = Arc::clone(&worker_entered);
                let (outs, restored) = fan_out_queriers_on_pool(&pool_outer, make_qs(2), move |q| {
                    let id = q.label_names(&ctx(), None, &[]).unwrap().0[0].clone();
                    if id == "1" {
                        assert_ne!(
                            std::thread::current().id(),
                            caller_tid,
                            "sole pool worker must execute outer task 1"
                        );
                        we_in.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    b_in.wait();
                    let (inner, _) = fan_out_queriers_on_pool(&pool_in, make_qs(4), |iq| {
                        iq.label_names(&ctx(), None, &[]).unwrap().0[0].clone()
                    });
                    format!("{id}:{}", inner.join(","))
                });
                assert!(worker_entered.load(std::sync::atomic::Ordering::SeqCst));
                assert_eq!(restored.len(), 2);
                assert_eq!(outs, vec!["0:0,1,2,3", "1:0,1,2,3"]);
                assert_eq!(pool_outer.spawned_workers(), 1);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("nested fan-out on saturated 1-worker pool deadlocked");
            outer_handle.join().unwrap();
        }

        // F3 + F11/F12/F13: Confirmed helper thread panic with exact payload, no leaked
        // error classification across worker reuse, and confirmed helper execution on follow-up.
        {
            let pool = Arc::new(QuerierFanOutPool::new(1));
            let caller_tid = std::thread::current().id();
            let (panic_started_tx, panic_started_rx) =
                std::sync::mpsc::sync_channel::<std::thread::ThreadId>(1);
            let panic_started_rx = std::sync::Mutex::new(panic_started_rx);
            let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let tx = panic_started_tx.clone();
                let _ = fan_out_queriers_on_pool(&pool, make_qs(2), move |q| {
                    let id = q.label_names(&ctx(), None, &[]).unwrap().0[0].clone();
                    if id == "0" {
                        assert_eq!(std::thread::current().id(), caller_tid);
                        // Hold task 0 until confirmed helper thread is about to panic on task 1.
                        let _ = panic_started_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .expect("helper thread never started panicking task");
                        id
                    } else {
                        let wt = std::thread::current().id();
                        assert_ne!(wt, caller_tid, "task 1 must execute on pooled helper");
                        // Record a thread-local classification before unwinding (F11/F12).
                        mimir_querier::error_translate_queryable::restore_last_error_classification(
                            Some(mimir_querier::error_translate_queryable::ErrorClassification {
                                status: 504,
                                error_type: "timeout",
                            }),
                        );
                        tx.send(wt).unwrap();
                        panic!("simulated helper fanout panic payload");
                    }
                });
            }));
            let payload = panic_res.expect_err("worker panic must propagate");
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("<non-string panic>");
            assert_eq!(msg, "simulated helper fanout panic payload");

            // Follow-up batch must be serviced by the reused helper thread with clean TLS classification.
            mimir_querier::error_translate_queryable::clear_last_error_classification();
            let (helper_tx, helper_rx) = std::sync::mpsc::sync_channel::<std::thread::ThreadId>(1);
            let helper_rx = std::sync::Mutex::new(helper_rx);
            let (after, _) = fan_out_queriers_on_pool(&pool, make_qs(2), move |q| {
                let id = q.label_names(&ctx(), None, &[]).unwrap().0[0].clone();
                if id == "0" {
                    let wt = helper_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .expect("follow-up task 1 must run on pooled helper");
                    assert_ne!(wt, caller_tid);
                } else {
                    let wt = std::thread::current().id();
                    assert_ne!(wt, caller_tid);
                    assert!(
                        mimir_querier::error_translate_queryable::take_last_error_classification()
                            .is_none(),
                        "panicking helper must not leak error classification to next query"
                    );
                    helper_tx.send(wt).unwrap();
                }
                id
            });
            assert_eq!(after, vec!["0", "1"]);
            assert!(
                mimir_querier::error_translate_queryable::take_last_error_classification().is_none(),
                "caller must not inherit leaked classification from prior panicking query"
            );
            assert_eq!(pool.spawned_workers(), 1);
        }

        // F1: Saturated pool must not retain completed query snapshots/batches in its queue.
        {
            let pool = Arc::new(QuerierFanOutPool::new(1));
            let (worker_busy_tx, worker_busy_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (task0_release_tx, task0_release_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (worker_release_tx, worker_release_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let pool_blocker = Arc::clone(&pool);
            let blocker = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let task0_release_rx = Arc::new(std::sync::Mutex::new(task0_release_rx));
                let worker_release_rx = Arc::new(std::sync::Mutex::new(worker_release_rx));
                let _ = fan_out_queriers_on_pool(&pool_blocker, make_qs(2), move |q| {
                    let id = q.label_names(&ctx(), None, &[]).unwrap().0[0].clone();
                    if id == "0" {
                        assert_eq!(std::thread::current().id(), caller_tid);
                        task0_release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .expect("blocker task 0 must stay parked until explicitly released");
                    } else {
                        assert_ne!(
                            std::thread::current().id(),
                            caller_tid,
                            "blocker task 1 must run on sole pool worker, not caller"
                        );
                        worker_busy_tx
                            .send(())
                            .expect("signal sole worker busy");
                        worker_release_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .expect("sole worker must stay parked until explicitly released");
                    }
                    id
                });
            });
            worker_busy_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("sole worker must enter blocking task 1");

            // While the sole worker is blocked, run completed queries with tracked memory trackers.
            let tracked = Arc::new(mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited());
            let (outs, _) = with_tracker(Arc::clone(&tracked), || {
                fan_out_queriers_on_pool(&pool, make_qs(4), |q| {
                    q.label_names(&ctx(), None, &[]).unwrap().0[0].clone()
                })
            });
            assert_eq!(outs, vec!["0", "1", "2", "3"]);
            assert_eq!(pool.queue_len(), 0, "closed query must not remain queued while pool is saturated");
            assert_eq!(
                Arc::strong_count(&tracked),
                1,
                "completed query context snapshot must be dropped immediately under saturation"
            );

            worker_release_tx
                .send(())
                .expect("release sole worker");
            task0_release_tx
                .send(())
                .expect("release blocker task 0");
            blocker.join().unwrap();
        }

        // F10: Spawn failure must roll back all unattempted worker reservations so capacity recovers.
        {
            let pool = Arc::new(QuerierFanOutPool::new(4));
            pool.fail_spawns.store(true, std::sync::atomic::Ordering::Release);
            let (outs, _) = fan_out_queriers_on_pool(&pool, make_qs(5), |q| {
                q.label_names(&ctx(), None, &[]).unwrap().0[0].clone()
            });
            assert_eq!(outs, vec!["0", "1", "2", "3", "4"]);
            assert_eq!(
                pool.spawned_workers(),
                0,
                "failed spawn must release all unattempted reservations"
            );

            // Clear failure and prove all 4 workers can now spawn and run concurrently.
            pool.fail_spawns.store(false, std::sync::atomic::Ordering::Release);
            let barrier = Arc::new(std::sync::Barrier::new(5));
            let b_clone = Arc::clone(&barrier);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let pool_rec = Arc::clone(&pool);
            let h = std::thread::spawn(move || {
                let (outs, _) = fan_out_queriers_on_pool(&pool_rec, make_qs(5), move |q| {
                    b_clone.wait();
                    q.label_names(&ctx(), None, &[]).unwrap().0[0].clone()
                });
                assert_eq!(outs, vec!["0", "1", "2", "3", "4"]);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("pool failed to recover full 4-worker capacity after spawn failure");
            h.join().unwrap();
            assert_eq!(pool.spawned_workers(), 4);
        }
    }

    #[test]
    fn bench_fan_out_queriers_scoped_spawn_vs_pool() {
        struct NoopQuerier;
        impl Querier for NoopQuerier {
            fn select(&self, _: &LazyContext, _: bool, _: Option<&SelectHints>, _: &[LabelMatcher]) -> Box<dyn SeriesSet> {
                empty_series_set()
            }
            fn label_values(&self, _: &LazyContext, _: &str, _: Option<&LabelHints>, _: &[LabelMatcher]) -> Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn label_names(&self, _: &LazyContext, _: Option<&LabelHints>, _: &[LabelMatcher]) -> Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn close(&self) -> Result<(), String> {
                Ok(())
            }
        }
        let iters = 300usize;
        let qs_ref: Vec<Box<dyn Querier>> = (0..3).map(|_| Box::new(NoopQuerier) as Box<dyn Querier>).collect();
        let t0 = std::time::Instant::now();
        for _ in 0..iters {
            std::thread::scope(|scope| {
                let handles: Vec<_> = qs_ref[1..].iter().map(|q| scope.spawn(move || q.label_names(&ctx(), None, &[]).is_ok())).collect();
                let _ = qs_ref[0].label_names(&ctx(), None, &[]).is_ok();
                for h in handles {
                    assert!(h.join().unwrap());
                }
            });
        }
        let old_dur = t0.elapsed();

        let mut qs_pool: Vec<Box<dyn Querier>> = (0..3).map(|_| Box::new(NoopQuerier) as Box<dyn Querier>).collect();
        // Warm up pool workers once before timing.
        let (_, warmed) = fan_out_queriers(qs_pool, |q| q.label_names(&ctx(), None, &[]).is_ok());
        qs_pool = warmed;
        let t1 = std::time::Instant::now();
        for _ in 0..iters {
            let (outs, back) = fan_out_queriers(qs_pool, |q| q.label_names(&ctx(), None, &[]).is_ok());
            assert_eq!(outs, vec![true, true, true]);
            qs_pool = back;
        }
        let new_dur = t1.elapsed();
        eprintln!(
            "BENCH fan_out_queriers (3 queriers x {iters}): scoped_spawn={:?} pooled={:?} speedup={:.2}x",
            old_dur,
            new_dur,
            old_dur.as_secs_f64() / new_dur.as_secs_f64().max(1e-9)
        );
    }

    #[test]
    fn classic_promql_engine_in_querier_enables_experimental_functions_and_fill_modifiers() {
        let args: Vec<String> = ["-target=querier", "-querier.query-engine=prometheus"]
            .into_iter()
            .map(String::from)
            .collect();
        let cfg = crate::cli::parse_cli_for_run("mimir", &args)
            .config
            .expect("parse querier config");
        let overrides = Overrides::new(cfg.limits.clone());
        let registry = Registry::new();
        struct TestEmptyQueryable;
        struct TestEmptyQuerier;
        impl Queryable for TestEmptyQueryable {
            fn querier(&self, _: i64, _: i64) -> std::result::Result<Box<dyn Querier>, String> {
                Ok(Box::new(TestEmptyQuerier))
            }
        }
        impl Querier for TestEmptyQuerier {
            fn select(&self, _: &LazyContext, _: bool, _: Option<&SelectHints>, _: &[mimir_tsdb::matcher::LabelMatcher]) -> Box<dyn SeriesSet> {
                Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()))
            }
            fn label_values(&self, _: &LazyContext, _: &str, _: Option<&LabelHints>, _: &[mimir_tsdb::matcher::LabelMatcher]) -> std::result::Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn label_names(&self, _: &LazyContext, _: Option<&LabelHints>, _: &[mimir_tsdb::matcher::LabelMatcher]) -> std::result::Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn close(&self) -> std::result::Result<(), String> {
                Ok(())
            }
        }
        let store: Arc<dyn Queryable> = Arc::new(TestEmptyQueryable);
        let planner = mimir_streamingpromql::engine::QueryPlanner::new(
            mimir_streamingpromql::EngineOptions::default(),
        );
        let plane = new_query_plane(&cfg, &overrides, None, store, planner, None, &registry)
            .expect("new_query_plane");

        let storage: Arc<dyn classic::storage::Queryable> = Arc::new(ClassicQueryable {
            inner: Arc::clone(&plane.queryable),
            tenant_id: "tenant-a".to_string(),
            propagation: mimir_common::propagation::Context::background(),
        });
        for query in [
            "limitk(2, wt_gauge)",
            "limit_ratio(0.5, wt_gauge)",
            "double_exponential_smoothing(wt_gauge[3m], 0.3, 0.5)",
            "mad_over_time(wt_gauge[3m])",
            "info(wt_counter_total)",
            "sort_by_label(wt_gauge, \"job\")",
            "wt_gauge + on(job) group_left(tier) fill(0) wt_gauge_right",
            "wt_gauge + on(job) group_left() fill_left(1) fill_right(2) wt_gauge_single",
        ] {
            let res = plane.classic_engine.new_instant_query(
                Arc::clone(&storage),
                None,
                query,
                1_000_000,
            );
            assert!(
                res.is_ok(),
                "classic engine rejected experimental query {query:?}: {:?}",
                res.err()
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn querier_operational_metrics_observe_real_wire_ingester_and_native_histogram_cardinality()
    {
        use futures::future::BoxFuture;
        use futures::FutureExt;
        use mimir_distributor::distributor::{
            Config as DistributorConfig, Distributor, IngesterPushClient, IngesterPushPool,
        };
        use mimir_distributor::query::MimirQueryRing;
        use mimir_proto::ingesterpb;
        use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
        use mimir_proto::ringpb::{Desc as RingDesc, InstanceDesc, InstanceState};
        use mimir_ring::kv::inmemory::InMemoryKv;
        use mimir_ring::kv::KvClient;
        use mimir_ring::ring::model::ring_desc_codec;
        use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
        use mimir_ring::ring::{Ring, RingSettings};
        use prost::Message as _;
        use tokio::net::TcpListener;
        use tokio_stream::wrappers::TcpListenerStream;

        type BoxStream<T> = std::pin::Pin<
            Box<dyn tokio_stream::Stream<Item = std::result::Result<T, tonic::Status>> + Send>,
        >;

        struct NoopPushPool;
        impl IngesterPushPool for NoopPushPool {
            fn get_client_for_instance<'a>(
                &'a self,
                _: &'a InstanceDesc,
            ) -> BoxFuture<
                'a,
                std::result::Result<
                    Arc<dyn IngesterPushClient>,
                    Arc<dyn std::error::Error + Send + Sync>,
                >,
            > {
                async {
                    Err(Arc::new(std::io::Error::other("unused"))
                        as Arc<dyn std::error::Error + Send + Sync>)
                }
                .boxed()
            }
        }

        #[derive(Clone)]
        struct WireTestIngester {
            mode: Arc<parking_lot::Mutex<String>>,
        }

        #[tonic::async_trait]
        impl Ingester for WireTestIngester {
            async fn push(
                &self,
                _: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
            ) -> std::result::Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }

            type QueryStreamStream = BoxStream<ingesterpb::QueryStreamResponse>;

            async fn query_stream(
                &self,
                req: tonic::Request<ingesterpb::QueryRequest>,
            ) -> std::result::Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
                let metric = req
                    .into_inner()
                    .matchers
                    .into_iter()
                    .find(|m| m.name == "__name__")
                    .map(|m| m.value)
                    .unwrap_or_default();
                let frames: Vec<std::result::Result<ingesterpb::QueryStreamResponse, tonic::Status>> =
                    match metric.as_str() {
                        "empty_eos" => vec![Ok(ingesterpb::QueryStreamResponse {
                            is_end_of_series_stream: true,
                            ..Default::default()
                        })],
                        "midstream_fail" => vec![
                            Ok(ingesterpb::QueryStreamResponse {
                                streaming_series: vec![ingesterpb::QueryStreamSeries {
                                    labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                                        "__name__",
                                        "midstream_fail",
                                    )],
                                    chunk_count: 1,
                                }],
                                ..Default::default()
                            }),
                            Err(tonic::Status::unavailable("mid-stream trailer unavailable")),
                        ],
                        _ => vec![
                            Ok(ingesterpb::QueryStreamResponse {
                                streaming_series: vec![ingesterpb::QueryStreamSeries {
                                    labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                                        "__name__",
                                        "up",
                                    )],
                                    chunk_count: 0,
                                }],
                                ..Default::default()
                            }),
                            Ok(ingesterpb::QueryStreamResponse {
                                is_end_of_series_stream: true,
                                ..Default::default()
                            }),
                        ],
                    };
                Ok(tonic::Response::new(Box::pin(tokio_stream::iter(frames))))
            }

            async fn query_exemplars(
                &self,
                _: tonic::Request<ingesterpb::ExemplarQueryRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::ExemplarQueryResponse>, tonic::Status>
            {
                Ok(tonic::Response::new(ingesterpb::ExemplarQueryResponse::default()))
            }

            async fn label_values(
                &self,
                _: tonic::Request<ingesterpb::LabelValuesRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::LabelValuesResponse>, tonic::Status>
            {
                let mode = self.mode.lock().clone();
                match mode.as_str() {
                    "http_429" => Err(crate::grpc::httpgrpc_error(429, "rate limited")),
                    "unavailable" => Err(tonic::Status::unavailable("ingester unavailable")),
                    _ => Ok(tonic::Response::new(ingesterpb::LabelValuesResponse {
                        label_values: vec!["val-a".to_string()],
                    })),
                }
            }

            async fn label_names(
                &self,
                _: tonic::Request<ingesterpb::LabelNamesRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::LabelNamesResponse>, tonic::Status>
            {
                // Repetitive payload that compresses well under gzip.
                let label_names = (0..128)
                    .map(|i| format!("highly_compressible_repeated_label_name_{i:04}"))
                    .collect();
                Ok(tonic::Response::new(ingesterpb::LabelNamesResponse {
                    label_names,
                }))
            }

            async fn user_stats(
                &self,
                _: tonic::Request<ingesterpb::UserStatsRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::UserStatsResponse>, tonic::Status>
            {
                // Empty protobuf message (encoded_len == 0, wire frame == 5 bytes).
                Ok(tonic::Response::new(ingesterpb::UserStatsResponse::default()))
            }

            async fn all_user_stats(
                &self,
                _: tonic::Request<ingesterpb::UserStatsRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::UsersStatsResponse>, tonic::Status>
            {
                Ok(tonic::Response::new(ingesterpb::UsersStatsResponse::default()))
            }

            async fn metrics_for_label_matchers(
                &self,
                _: tonic::Request<ingesterpb::MetricsForLabelMatchersRequest>,
            ) -> std::result::Result<
                tonic::Response<ingesterpb::MetricsForLabelMatchersResponse>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(
                    ingesterpb::MetricsForLabelMatchersResponse::default(),
                ))
            }

            async fn metrics_metadata(
                &self,
                _: tonic::Request<ingesterpb::MetricsMetadataRequest>,
            ) -> std::result::Result<tonic::Response<ingesterpb::MetricsMetadataResponse>, tonic::Status>
            {
                Ok(tonic::Response::new(
                    ingesterpb::MetricsMetadataResponse::default(),
                ))
            }

            type LabelNamesAndValuesStream = BoxStream<ingesterpb::LabelNamesAndValuesResponse>;
            async fn label_names_and_values(
                &self,
                _: tonic::Request<ingesterpb::LabelNamesAndValuesRequest>,
            ) -> std::result::Result<
                tonic::Response<Self::LabelNamesAndValuesStream>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(Box::pin(tokio_stream::iter(vec![Ok(
                    ingesterpb::LabelNamesAndValuesResponse::default(),
                )]))))
            }

            type LabelValuesCardinalityStream =
                BoxStream<ingesterpb::LabelValuesCardinalityResponse>;
            async fn label_values_cardinality(
                &self,
                _: tonic::Request<ingesterpb::LabelValuesCardinalityRequest>,
            ) -> std::result::Result<
                tonic::Response<Self::LabelValuesCardinalityStream>,
                tonic::Status,
            > {
                Ok(tonic::Response::new(Box::pin(tokio_stream::iter(vec![Ok(
                    ingesterpb::LabelValuesCardinalityResponse::default(),
                )]))))
            }

            type ActiveSeriesStream = BoxStream<ingesterpb::ActiveSeriesResponse>;
            async fn active_series(
                &self,
                _: tonic::Request<ingesterpb::ActiveSeriesRequest>,
            ) -> std::result::Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
                let frame1 = ingesterpb::ActiveSeriesResponse {
                    metric: vec![mimir_proto::cortexpb::Metric {
                        labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                            "__name__",
                            "nh_metric",
                        )],
                    }],
                    bucket_count: vec![8],
                };
                let frame2 = ingesterpb::ActiveSeriesResponse {
                    metric: vec![mimir_proto::cortexpb::Metric {
                        labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                            "__name__",
                            "nh_metric_2",
                        )],
                    }],
                    bucket_count: vec![16],
                };
                Ok(tonic::Response::new(Box::pin(tokio_stream::iter(vec![
                    Ok(frame1),
                    Ok(frame2),
                ]))))
            }

            type SearchLabelNamesStream = BoxStream<ingesterpb::SearchResultBatch>;
            async fn search_label_names(
                &self,
                _: tonic::Request<ingesterpb::SearchLabelNamesRequest>,
            ) -> std::result::Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }

            type SearchLabelValuesStream = BoxStream<ingesterpb::SearchResultBatch>;
            async fn search_label_values(
                &self,
                _: tonic::Request<ingesterpb::SearchLabelValuesRequest>,
            ) -> std::result::Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
        }

        async fn start_ingester(
            svc: WireTestIngester,
            gzip: bool,
        ) -> (String, tokio::sync::oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let mut server = IngesterServer::new(svc)
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX);
            if gzip {
                server = server.send_compressed(tonic::codec::CompressionEncoding::Gzip);
            }
            let handle = tokio::spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(server)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                        let _ = rx.await;
                    })
                    .await;
            });
            (addr, tx, handle)
        }

        let mode_a = Arc::new(parking_lot::Mutex::new("ok".to_string()));
        let mode_b = Arc::new(parking_lot::Mutex::new("ok".to_string()));
        let (addr_a, stop_a, srv_a) = start_ingester(
            WireTestIngester {
                mode: Arc::clone(&mode_a),
            },
            true,
        )
        .await;
        let (addr_b, stop_b, srv_b) = start_ingester(
            WireTestIngester {
                mode: Arc::clone(&mode_b),
            },
            false,
        )
        .await;

        let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
        let mut desc = RingDesc::default();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        desc.ingesters.insert(
            "ing-a".to_string(),
            InstanceDesc {
                addr: addr_a.clone(),
                timestamp: now,
                state: InstanceState::Active as i32,
                tokens: vec![100],
                zone: "zone-a".to_string(),
                ..Default::default()
            },
        );
        desc.ingesters.insert(
            "ing-b".to_string(),
            InstanceDesc {
                addr: addr_b.clone(),
                timestamp: now,
                state: InstanceState::Active as i32,
                tokens: vec![200],
                zone: "zone-b".to_string(),
                ..Default::default()
            },
        );
        kv.cas(
            "ring",
            Box::new(move |_| Ok(mimir_ring::kv::CasOutcome::Update(Box::new(desc.clone())))),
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
        ring_svc
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        ring_svc.await_running().await.unwrap();

        let mut limits_cfg = mimir_config::LimitsConfig::default();
        limits_cfg.cardinality_analysis_enabled = true;
        let overrides = Arc::new(Overrides::new(limits_cfg.clone()));

        let dist_reg = Registry::new();
        let push_ring: Arc<dyn mimir_distributor::distributor::PushRing> = ring.clone();
        let mut builder = Distributor::builder(
            DistributorConfig::default(),
            Arc::clone(&overrides),
            push_ring,
            Arc::new(NoopPushPool),
        );
        builder.reg = Some(dist_reg.clone());
        builder.query_ring = Some(Arc::new(MimirQueryRing::new(Arc::clone(&ring))));
        let shared_dist = Arc::new(builder.try_build().unwrap());

        // Two distinct querier registries sharing the EXACT SAME Arc<Distributor> (proving F31/F32).
        let reg_a = Registry::new();
        let reg_b = Registry::new();
        let ops_a_metrics = register_querier_operational_metrics(&reg_a, Some(&shared_dist), true)
            .expect("register ops A");
        let ops_b_metrics = register_querier_operational_metrics(&reg_b, Some(&shared_dist), true)
            .expect("register ops B");

        let mut icfg_gzip = mimir_config::IngesterClientConfig::default();
        icfg_gzip.grpc_client_config.grpc_compression = "gzip".to_string();
        let wire_pool_a: Arc<dyn mimir_distributor::query::IngesterClientPool> = Arc::new(
            WireInstrumentedIngesterQueryPool::new(
                &icfg_gzip,
                Arc::clone(&ops_a_metrics.ingester_client),
            )
            .unwrap(),
        );
        let wire_pool_b: Arc<dyn mimir_distributor::query::IngesterClientPool> = Arc::new(
            WireInstrumentedIngesterQueryPool::new(
                &mimir_config::IngesterClientConfig::default(),
                Arc::clone(&ops_b_metrics.ingester_client),
            )
            .unwrap(),
        );
        let ops_a = QuerierModuleOps {
            metrics: Arc::clone(&ops_a_metrics),
            ingester_pool: Some(Arc::clone(&wire_pool_a)),
        };
        let ops_b = QuerierModuleOps {
            metrics: Arc::clone(&ops_b_metrics),
            ingester_pool: Some(wire_pool_b),
        };
        let _ = &ops_b;

        let scrape_bytes = |reg: &Registry, zone: &str| -> u64 {
            reg.gather()
                .iter()
                .find(|mf| mf.get_name() == "cortex_ingester_client_transferred_bytes_total")
                .and_then(|mf| {
                    mf.get_metric().iter().find(|m| {
                        m.get_label()
                            .iter()
                            .any(|l| l.get_name() == "ingester_zone" && l.get_value() == zone)
                    })
                })
                .map(|m| m.get_counter().get_value() as u64)
                .unwrap_or(0)
        };
        let scrape_rpc = |reg: &Registry, op: &str, code: &str| -> u64 {
            reg.gather()
                .iter()
                .find(|mf| mf.get_name() == "cortex_ingester_client_request_duration_seconds")
                .and_then(|mf| {
                    mf.get_metric().iter().find(|m| {
                        let labels: std::collections::HashMap<&str, &str> = m
                            .get_label()
                            .iter()
                            .map(|l| (l.get_name(), l.get_value()))
                            .collect();
                        labels.get("operation") == Some(&op)
                            && labels.get("status_code") == Some(&code)
                    })
                })
                .map(|m| m.get_histogram().get_sample_count())
                .unwrap_or(0)
        };

        // 1. Empty protobuf message (UserStats default -> encoded_len() == 0) STILL charges
        // >= 10 wire bytes (5B outbound gRPC frame + 5B inbound gRPC frame + response headers/trailers).
        let inst_b = InstanceDesc {
            addr: addr_b.clone(),
            zone: "zone-b".to_string(),
            ..Default::default()
        };
        let client_b = wire_pool_a.get_client_for_instance(&inst_b).await.unwrap();
        let rctx = mimir_ring::ring::replication_set_tracker::RingContext::background();
        let before_empty = scrape_bytes(&reg_a, "zone-b");
        let empty_req = ingesterpb::UserStatsRequest::default();
        assert_eq!(empty_req.encoded_len(), 0);
        let empty_resp = client_b
            .user_stats(&rctx, "tenant-a", &empty_req)
            .await
            .unwrap();
        assert_eq!(empty_resp.encoded_len(), 0);
        let empty_delta = scrape_bytes(&reg_a, "zone-b") - before_empty;
        assert!(
            empty_delta >= 10,
            "empty protobuf RPC must charge 5B out + 5B in gRPC frames + headers/trailers, got {empty_delta}"
        );
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/UserStats", "OK"), 1);

        // 2. Pre-send local validation failure (invalid metadata newline) charges ZERO wire bytes.
        let before_invalid = scrape_bytes(&reg_a, "zone-b");
        let invalid_res = client_b
            .user_stats(&rctx, "bad
tenant", &empty_req)
            .await;
        assert!(invalid_res.is_err());
        assert_eq!(
            scrape_bytes(&reg_a, "zone-b"),
            before_invalid,
            "pre-send local validation failure must not charge wire bytes"
        );

        // 3. Compressed response (gzip on zone-a): wire bytes charged MUST be strictly less than
        // the uncompressed protobuf encoded_len() (proving post-compression wire length, not encoded_len).
        let inst_a = InstanceDesc {
            addr: addr_a.clone(),
            zone: "zone-a".to_string(),
            ..Default::default()
        };
        let client_a = wire_pool_a.get_client_for_instance(&inst_a).await.unwrap();
        let before_comp = scrape_bytes(&reg_a, "zone-a");
        let ln_resp = client_a
            .label_names(&rctx, "tenant-a", &ingesterpb::LabelNamesRequest::default())
            .await
            .unwrap();
        let uncompressed_len = ln_resp.encoded_len() as u64;
        let comp_delta = scrape_bytes(&reg_a, "zone-a") - before_comp;
        assert!(uncompressed_len > 5_000, "sanity: large response ({uncompressed_len})");
        assert!(
            comp_delta > 10 && comp_delta < uncompressed_len / 2,
            "gzip response must charge compressed wire length + framing + headers/trailers ({comp_delta}), not uncompressed encoded_len ({uncompressed_len})"
        );
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/LabelNames", "OK"), 1);

        // 4. Deterministic RPC error classification:
        // - httpgrpc 429 -> masked "4xx" (NOT "429")
        // - native gRPC Unavailable -> "Unavailable"
        *mode_b.lock() = "http_429".to_string();
        assert!(client_b
            .label_values(&rctx, "tenant-a", &ingesterpb::LabelValuesRequest::default())
            .await
            .is_err());
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/LabelValues", "4xx"), 1);
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/LabelValues", "429"), 0);

        *mode_b.lock() = "unavailable".to_string();
        assert!(client_b
            .label_values(&rctx, "tenant-a", &ingesterpb::LabelValuesRequest::default())
            .await
            .is_err());
        assert_eq!(
            scrape_rpc(&reg_a, "/cortex.Ingester/LabelValues", "Unavailable"),
            1
        );
        *mode_b.lock() = "ok".to_string();

        // 5. QueryStream streaming cases via DistributorAdapter:
        // (a) Multi-frame OK QueryStream across both ingesters.
        let adapter_a = DistributorAdapter::with_ops(
            Arc::clone(&shared_dist),
            "tenant-a".to_string(),
            Some(ops_a.clone()),
        );
        let lazy_ctx = LazyContext {
            tenant_id: Some("tenant-a".to_string()),
            propagation: mimir_common::propagation::Context::background(),
        };
        let qm = mimir_proto::client::streaming::QueryMetrics::new(None);
        let up_matcher = mimir_proto::client::compat::PromLabelMatcher {
            match_type: mimir_proto::client::compat::PromMatchType::MatchEqual,
            name: "__name__".to_string(),
            value: "up".to_string(),
        };
        let qs_ok = with_query_context(async {
            let resp = adapter_a
                .query_stream(&lazy_ctx, &qm, 0, 2000, std::slice::from_ref(&up_matcher))
                .expect("QueryStream OK");
            for reader in &resp.stream_readers {
                let _ = reader.lock().await.get_chunks(0).await;
            }
            resp
        })
        .await;
        drop(qs_ok);
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/QueryStream", "OK"), 2);

        // (b) Empty end-of-series QueryStream dropped by distributor without polling EOF -> "OK",
        // NOT "Canceled" (F37).
        let empty_matcher = mimir_proto::client::compat::PromLabelMatcher {
            match_type: mimir_proto::client::compat::PromMatchType::MatchEqual,
            name: "__name__".to_string(),
            value: "empty_eos".to_string(),
        };
        let qs_empty = with_query_context(async {
            adapter_a
                .query_stream(&lazy_ctx, &qm, 0, 2000, std::slice::from_ref(&empty_matcher))
                .expect("empty EOS QueryStream must succeed")
        })
        .await;
        drop(qs_empty);
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/QueryStream", "OK"), 4);
        assert_eq!(
            scrape_rpc(&reg_a, "/cortex.Ingester/QueryStream", "Canceled"),
            0
        );

        // (c) Mid-stream Unavailable trailer on QueryStream -> "Unavailable", NOT "Unknown" (F34/F35).
        let fail_matcher = mimir_proto::client::compat::PromLabelMatcher {
            match_type: mimir_proto::client::compat::PromMatchType::MatchEqual,
            name: "__name__".to_string(),
            value: "midstream_fail".to_string(),
        };
        let _ = with_query_context(async {
            adapter_a.query_stream(&lazy_ctx, &qm, 0, 2000, std::slice::from_ref(&fail_matcher))
        })
        .await;
        assert!(
            scrape_rpc(&reg_a, "/cortex.Ingester/QueryStream", "Unavailable") >= 1,
            "mid-stream QueryStream Unavailable trailer must record Unavailable, not Unknown"
        );
        assert_eq!(
            scrape_rpc(&reg_a, "/cortex.Ingester/QueryStream", "Unknown"),
            0
        );

        // 6. Native-histogram cardinality route (/cardinality/active_native_histogram_metrics)
        // MUST record ActiveSeries RPCs and wire bytes via per-module instrumentation (F1/F22/F41).
        let req_metrics_a = Arc::new(RequestMetrics::new(Some(&reg_a)));
        bind_module_ops(&req_metrics_a, ops_a.clone());
        struct TestNoopQ;
        struct TestNoopQuerier;
        struct TestEmptySet;
        impl mimir_storage::series::SeriesSet for TestEmptySet {
            fn next(&mut self) -> bool { false }
            fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> { None }
            fn err(&self) -> Option<String> { None }
            fn warnings(&self) -> mimir_storage::series::Annotations {
                mimir_storage::series::Annotations::new()
            }
        }
        impl mimir_storage::lazyquery::Querier for TestNoopQuerier {
            fn select(
                &self,
                _: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> Box<dyn mimir_storage::series::SeriesSet> {
                Box::new(TestEmptySet)
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                Ok((Vec::new(), mimir_storage::series::Annotations::new()))
            }
            fn label_names(
                &self,
                _: &LazyContext,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                Ok((Vec::new(), mimir_storage::series::Annotations::new()))
            }
            fn close(&self) -> std::result::Result<(), String> { Ok(()) }
        }
        impl Queryable for TestNoopQ {
            fn querier(
                &self,
                _: i64,
                _: i64,
            ) -> std::result::Result<Box<dyn mimir_storage::lazyquery::Querier>, String> {
                Ok(Box::new(TestNoopQuerier))
            }
        }
        let noop_q: Arc<dyn Queryable> = Arc::new(TestNoopQ);
        let module_a = Arc::new(QuerierModule {
            queryable: Arc::clone(&noop_q),
            search_queryable: Arc::clone(&noop_q),
            ruler_queryable: Arc::clone(&noop_q),
            request_metrics: Arc::clone(&req_metrics_a),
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
            overrides: Overrides::new(limits_cfg),
            distributor: Some(Arc::clone(&shared_dist)),
            register_query_api: true,
            register_worker_module: false,
            register_querier_ring: false,
            tenant_federation_enabled: false,
            tenant_federation_max_tenants: 0,
            label_access_control_enabled: false,
            exemplar_tenants_queried: None,
            config: Arc::new(MimirConfig::default()),
            query_timeout: Duration::from_secs(120),
        });
        let before_nh_bytes_a = scrape_bytes(&reg_a, "zone-a");
        let before_nh_bytes_b = scrape_bytes(&reg_a, "zone-b");
        let nh_http_resp = super::querier_api::serve_query_http(
            Arc::clone(&module_a),
            &mimir_proto::httpgrpcpb::HttpRequest {
                method: "GET".to_string(),
                url: "/prometheus/api/v1/cardinality/active_native_histogram_metrics?selector=%7B__name__%3D%22nh_metric%22%7D".to_string(),
                headers: vec![mimir_proto::httpgrpcpb::Header {
                    key: "X-Scope-OrgID".to_string(),
                    values: vec!["tenant-a".to_string()],
                }],
                body: bytes::Bytes::new(),
            },
        )
        .await;
        assert_eq!(
            nh_http_resp.code,
            200,
            "active_native_histogram_metrics failed: {}",
            String::from_utf8_lossy(&nh_http_resp.body)
        );
        assert_eq!(scrape_rpc(&reg_a, "/cortex.Ingester/ActiveSeries", "OK"), 2);
        assert!(scrape_bytes(&reg_a, "zone-a") > before_nh_bytes_a);
        assert!(scrape_bytes(&reg_a, "zone-b") > before_nh_bytes_b);

        // 7. Independent literal Go bucket bounds on distributor_query_duration_seconds (checking
        // exact method/status series) and cortex_labels_per_sample (F43).
        let families_a = reg_a.gather();
        let dist_qd_mf = families_a
            .iter()
            .find(|mf| mf.get_name() == "cortex_distributor_query_duration_seconds")
            .unwrap();
        let ok_qd = dist_qd_mf
            .get_metric()
            .iter()
            .find(|m| {
                let labels: std::collections::HashMap<&str, &str> = m
                    .get_label()
                    .iter()
                    .map(|l| (l.get_name(), l.get_value()))
                    .collect();
                labels.get("method") == Some(&"Distributor.QueryStream")
                    && labels.get("status_code") == Some(&"200")
            })
            .expect("expected Distributor.QueryStream 200 series");
        assert_eq!(ok_qd.get_histogram().get_sample_count(), 2);
        let qd_bounds: Vec<f64> = ok_qd
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect();
        assert_eq!(
            qd_bounds,
            vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0]
        );

        let labels_mf = families_a
            .iter()
            .find(|mf| mf.get_name() == "cortex_labels_per_sample")
            .unwrap();
        let labels_bounds: Vec<f64> = labels_mf.get_metric()[0]
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect();
        assert_eq!(labels_bounds, vec![5.0, 10.0, 15.0, 20.0, 25.0]);

        // 8. Native histogram fields on prometheus_remote_read_handler_gate_wait_duration_seconds (F26/F29/F30).
        let rr_gate_mf = families_a
            .iter()
            .find(|mf| mf.get_name() == "prometheus_remote_read_handler_gate_wait_duration_seconds")
            .unwrap();
        let rr_hist = rr_gate_mf.get_metric()[0].get_histogram();
        assert_eq!(rr_hist.get_sample_count(), 0);
        assert!(rr_hist.get_bucket().is_empty());
        assert_eq!(
            rr_hist.unknown_fields.get(5).and_then(|v| v.varint.first().copied()),
            Some(6),
            "native histogram schema=3 (zigzag 6) required"
        );

        // 9. Registry isolation with a SHARED Arc<Distributor>: Querier B saw ZERO observations (F31/F32).
        let families_b = reg_b.gather();
        assert!(
            families_b.iter().all(|mf| {
                mf.get_name() != "cortex_ingester_client_request_duration_seconds"
                    || mf.get_metric().is_empty()
            }),
            "Querier B sharing the same Arc<Distributor> must not observe Querier A's traffic"
        );

        // 10. Ruler-only path (ops=None) falls back to distributor.metrics.query_duration (F33).
        let ruler_adapter = DistributorAdapter::with_tenant(
            Arc::clone(&shared_dist),
            "tenant-a".to_string(),
        );
        observe_distributor_query_duration_direct(
            ruler_adapter.ops.as_ref().map(|o| &o.metrics),
            &shared_dist,
            "Distributor.QueryStream",
            true,
            Duration::from_millis(5),
        );
        let dist_qd_count = dist_reg
            .gather()
            .iter()
            .find(|mf| mf.get_name() == "cortex_distributor_query_duration_seconds")
            .and_then(|mf| mf.get_metric().first())
            .map(|m| m.get_histogram().get_sample_count())
            .unwrap_or(0);
        assert_eq!(
            dist_qd_count, 1,
            "ruler-only path (no querier operational metrics) must still observe distributor.metrics.query_duration"
        );

        let _ = stop_a.send(());
        let _ = stop_b.send(());
        let _ = srv_a.await;
        let _ = srv_b.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn querier_worker_frontend_pool_tracks_real_health_eviction_and_resolves_hostname() {
        use mimir_querier::worker::stream_writer::FrontendClientPool;
        use tokio::net::TcpListener;
        use tokio_stream::wrappers::TcpListenerStream;

        async fn start_health_frontend() -> (
            String,
            Arc<std::sync::atomic::AtomicBool>,
            tokio::sync::oneshot::Sender<()>,
            tokio::task::JoinHandle<()>,
        ) {
            let shutdown_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let modules = crate::modules::ModuleStates::new();
            modules.add("query-frontend", Arc::new(|| mimir_common::services::State::Running));
            let health = crate::grpc::HealthService::new(Arc::clone(&shutdown_flag), modules);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let handle = tokio::spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(health)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                        let _ = rx.await;
                    })
                    .await;
            });
            (addr, shutdown_flag, tx, handle)
        }

        let (fe1_addr, fe1_unhealthy, fe1_stop, fe1_srv) = start_health_frontend().await;
        let (fe2_addr, _fe2_unhealthy, fe2_stop, fe2_srv) = start_health_frontend().await;

        struct RecordingLogger(Arc<parking_lot::Mutex<Vec<String>>>);
        impl Logger for RecordingLogger {
            fn log(&self, _level: mimir_common::logging::LogLevel, kvs: &[(&str, &str)]) {
                let line = kvs
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ");
                self.0.lock().push(line);
            }
        }
        struct NoopHttp;
        #[async_trait::async_trait]
        impl RequestHandler for NoopHttp {
            async fn handle(
                &self,
                _: &mimir_querier::worker::context::WorkerContext,
                _: &mimir_proto::httpgrpcpb::HttpRequest,
            ) -> std::result::Result<
                mimir_proto::httpgrpcpb::HttpResponse,
                mimir_querier::worker::processor::BoxError,
            > {
                Ok(mimir_proto::httpgrpcpb::HttpResponse::default())
            }
        }
        struct NoopPb;
        #[async_trait::async_trait]
        impl ProtobufRequestHandler for NoopPb {
            async fn handle_protobuf(
                &self,
                _: &mimir_querier::worker::context::WorkerContext,
                _: Option<&mimir_proto::prost_types::Any>,
                _: mimir_common::propagation::MapCarrier,
                _: Arc<dyn mimir_querier::worker::stream_writer::QueryResultWriter>,
            ) {
            }
        }

        let logs = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let worker_reg = Registry::new();
        let mut wcfg = WorkerConfig::default();
        wcfg.scheduler_address = "127.0.0.1:1".to_string();
        // Default querier_id is empty -> must resolve real OS hostname (NOT literal "querier").
        wcfg.querier_id.clear();
        wcfg.query_frontend_grpc_client_config.health_check_grace_period = Duration::ZERO;

        let (_worker, pool, resolved_id) = build_querier_worker_with_check_interval(
            wcfg,
            Arc::new(NoopHttp),
            Arc::new(NoopPb),
            Arc::new(RecordingLogger(Arc::clone(&logs))),
            &worker_reg,
            None,
            Duration::from_millis(50),
            Duration::from_secs(2),
        )
        .expect("build_querier_worker_with_check_interval");

        assert!(
            !resolved_id.is_empty() && resolved_id != "querier",
            "default querier_id must resolve OS hostname, not literal 'querier', got {resolved_id:?}"
        );
        assert!(
            logs.lock()
                .iter()
                .any(|l| l.contains("Starting querier worker connected to query-scheduler")
                    && l.contains("127.0.0.1:1")),
            "worker startup log missing: {:?}",
            *logs.lock()
        );

        let scrape_clients = || -> f64 {
            worker_reg
                .gather()
                .into_iter()
                .find(|mf| mf.get_name() == "cortex_querier_query_frontend_clients")
                .expect("worker registry must contain cortex_querier_query_frontend_clients")
                .get_metric()[0]
                .get_gauge()
                .get_value()
        };

        // Drive real production pool lifecycle (Service start -> connect -> reuse -> health eviction -> stop).
        let pool_svc = pool.into_service();
        pool_svc
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        pool_svc.await_running().await.unwrap();

        assert_eq!(scrape_clients(), 0.0);
        let _ = pool.get_client_for(&fe1_addr).await.unwrap();
        assert_eq!(scrape_clients(), 1.0);
        // Re-fetching same address reuses cached client.
        let _ = pool.get_client_for(&fe1_addr).await.unwrap();
        assert_eq!(scrape_clients(), 1.0);
        let _ = pool.get_client_for(&fe2_addr).await.unwrap();
        assert_eq!(scrape_clients(), 2.0);

        // Mark fe1 unhealthy (Health/Check returns NOT_SERVING) -> background pool health check
        // evicts fe1 automatically and decrements gauge in worker_reg to 1.0.
        fe1_unhealthy.store(true, std::sync::atomic::Ordering::Release);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while scrape_clients() != 1.0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for production health check to evict unhealthy frontend (gauge={})",
                scrape_clients()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(scrape_clients(), 1.0);

        // Stopping the pool service closes all remaining clients and resets gauge to 0.0.
        pool_svc.stop_async();
        pool_svc.await_terminated().await.unwrap();
        assert_eq!(scrape_clients(), 0.0);

        let _ = fe1_stop.send(());
        let _ = fe2_stop.send(());
        let _ = fe1_srv.await;
        let _ = fe2_srv.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_and_mqe_querier_extract_utf8_microsecond_max_delay_and_reject_i64_overflow() {
        use mimir_common::propagation::{Carrier, Extractor};

        struct MapCarrier(std::collections::HashMap<String, String>);
        impl Carrier for MapCarrier {
            fn get(&self, key: &str) -> String {
                self.0.get(key).cloned().unwrap_or_default()
            }
            fn get_all(&self, key: &str) -> Vec<String> {
                self.0.get(key).cloned().into_iter().collect()
            }
            fn add(&mut self, _: &str, _: &str) {}
            fn set_all(&mut self, _: &str, _: Vec<String>) {}
        }

        let cases: &[(&str, Option<Duration>)] = &[
            ("10us", Some(Duration::from_micros(10))),
            ("10µs", Some(Duration::from_micros(10))),
            ("10μs", Some(Duration::from_micros(10))),
            ("1.001s", Some(Duration::from_nanos(1_001_000_000))),
            ("9223372036854775807ns", Some(Duration::from_nanos(i64::MAX as u64))),
            ("9223372036854775808ns", None),
            ("3000000h", None),
            ("-5s", None),
            ("0s", None),
        ];

        // 1. Direct HTTP HeaderMap extraction (UTF-8 carrier) + MQE ConsistencyExtractor.
        for &(raw, expected) in cases {
            let mut headers = HeaderMap::new();
            headers.insert(
                axum::http::HeaderName::from_static("x-read-consistency"),
                axum::http::HeaderValue::from_static("eventual"),
            );
            headers.insert(
                axum::http::HeaderName::from_static("x-read-consistency-max-delay"),
                axum::http::HeaderValue::from_bytes(raw.as_bytes()).unwrap(),
            );
            let http_prop = query_propagation_with(&headers, false);
            let http_cons = read_consistency(&http_prop).expect("consistency context");
            assert_eq!(http_cons.level.as_deref(), Some("eventual"));
            assert_eq!(
                http_cons.max_delay, expected,
                "HTTP query_propagation_with mismatch for {raw:?}"
            );

            let mut map = std::collections::HashMap::new();
            map.insert(
                mimir_querier::api::READ_CONSISTENCY_HEADER.to_string(),
                "eventual".to_string(),
            );
            map.insert(
                mimir_querier::api::READ_CONSISTENCY_MAX_DELAY_HEADER.to_string(),
                raw.to_string(),
            );
            let mqe_prop = ConsistencyExtractor
                .extract_from_carrier(&mimir_common::propagation::Context::background(), &MapCarrier(map))
                .unwrap();
            let mqe_cons = read_consistency(&mqe_prop).expect("MQE consistency context");
            assert_eq!(mqe_cons.level.as_deref(), Some("eventual"));
            assert_eq!(
                mqe_cons.max_delay, expected,
                "MQE ConsistencyExtractor mismatch for {raw:?}"
            );
        }

        // 2. Full httpgrpc -> querier_api::serve_query_http -> Queryable::select end-to-end check
        // proving UTF-8 "10µs" survives HttpRequest header reconstruction into the querier context.
        let captured_delay: Arc<parking_lot::Mutex<Option<Duration>>> =
            Arc::new(parking_lot::Mutex::new(None));
        struct CaptureDelayQueryable(Arc<parking_lot::Mutex<Option<Duration>>>);
        struct CaptureDelayQuerier(Arc<parking_lot::Mutex<Option<Duration>>>);
        struct EmptySet;
        impl mimir_storage::series::SeriesSet for EmptySet {
            fn next(&mut self) -> bool {
                false
            }
            fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
                None
            }
            fn err(&self) -> Option<String> {
                None
            }
            fn warnings(&self) -> mimir_storage::series::Annotations {
                mimir_storage::series::Annotations::new()
            }
        }
        impl Queryable for CaptureDelayQueryable {
            fn querier(
                &self,
                _: i64,
                _: i64,
            ) -> std::result::Result<Box<dyn mimir_storage::lazyquery::Querier>, String> {
                Ok(Box::new(CaptureDelayQuerier(Arc::clone(&self.0))))
            }
        }
        impl mimir_storage::lazyquery::Querier for CaptureDelayQuerier {
            fn select(
                &self,
                ctx: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> Box<dyn mimir_storage::series::SeriesSet> {
                *self.0.lock() = read_consistency(&ctx.propagation).and_then(|c| c.max_delay);
                Box::new(EmptySet)
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                Ok((Vec::new(), mimir_storage::series::Annotations::new()))
            }
            fn label_names(
                &self,
                _: &LazyContext,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                Ok((Vec::new(), mimir_storage::series::Annotations::new()))
            }
            fn close(&self) -> std::result::Result<(), String> {
                Ok(())
            }
        }

        let q: Arc<dyn Queryable> = Arc::new(CaptureDelayQueryable(Arc::clone(&captured_delay)));
        let module = Arc::new(QuerierModule {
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
            overrides: Overrides::new(mimir_config::LimitsConfig::default()),
            distributor: None,
            register_query_api: true,
            register_worker_module: false,
            register_querier_ring: false,
            tenant_federation_enabled: false,
            tenant_federation_max_tenants: 0,
            label_access_control_enabled: false,
            exemplar_tenants_queried: None,
            config: Arc::new(MimirConfig::default()),
            query_timeout: Duration::from_secs(120),
        });
        let http_resp = super::querier_api::serve_query_http(
            module,
            &mimir_proto::httpgrpcpb::HttpRequest {
                method: "GET".to_string(),
                url: "/prometheus/api/v1/query?query=up&time=1000".to_string(),
                headers: vec![
                    mimir_proto::httpgrpcpb::Header {
                        key: "X-Scope-OrgID".to_string(),
                        values: vec!["tenant-a".to_string()],
                    },
                    mimir_proto::httpgrpcpb::Header {
                        key: "X-Read-Consistency".to_string(),
                        values: vec!["eventual".to_string()],
                    },
                    mimir_proto::httpgrpcpb::Header {
                        key: "X-Read-Consistency-Max-Delay".to_string(),
                        values: vec!["10µs".to_string()],
                    },
                ],
                body: bytes::Bytes::new(),
            },
        )
        .await;
        assert_eq!(http_resp.code, 200);
        assert_eq!(
            *captured_delay.lock(),
            Some(Duration::from_micros(10)),
            "UTF-8 10µs header must survive httpgrpc -> serve_query_http -> Queryable::select"
        );
    }

    #[tokio::test]
    async fn ring_context_cancelled_by_forwards_tightest_deadline_to_ring_context() {
        let base_unbounded = mimir_ring::ring::replication_set_tracker::RingContext::background();
        let cancel_unbounded = mimir_querier::block_streaming::StreamContext::background();
        let derived_unbounded = ring_context_cancelled_by(&base_unbounded, cancel_unbounded);
        assert!(derived_unbounded.deadline().is_none());

        let cancel_bounded = mimir_querier::block_streaming::StreamContext::background()
            .with_timeout(Duration::from_secs(5));
        let derived_bounded = ring_context_cancelled_by(&base_unbounded, cancel_bounded);
        let dl = derived_bounded
            .deadline()
            .expect("StreamContext deadline must be forwarded to RingContext");
        let rem = dl.saturating_duration_since(tokio::time::Instant::now());
        assert!(rem > Duration::from_secs(3) && rem <= Duration::from_secs(5));

        let (base_shorter, _cancel) = base_unbounded.with_timeout(Duration::from_secs(2));
        let cancel_longer = mimir_querier::block_streaming::StreamContext::background()
            .with_timeout(Duration::from_secs(20));
        let derived_min = ring_context_cancelled_by(&base_shorter, cancel_longer);
        let min_dl = derived_min.deadline().expect("tightest deadline retained");
        assert_eq!(min_dl, base_shorter.deadline().unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn bounded_http_query_and_remote_read_propagate_deadline_and_trace_context() {
        use mimir_common::tracing::TraceContext;
        use mimir_promql::engine as classic;
        use mimir_querier::dispatcher::RequestMetrics;
        use mimir_storage::lazyquery::{Context as LazyContext, LabelHints, Querier, Queryable, SelectHints};
        use mimir_storage::series::{Series, SeriesIterator, SeriesSet, ValueType};
        use mimir_streamingpromql::Engine as StreamingEngine;
        use prost::Message as _;

        #[derive(Default)]
        struct CaptureState {
            select_trace: Option<TraceContext>,
            select_stream_dl: Option<std::time::Instant>,
            select_ring_dl: Option<tokio::time::Instant>,
            labels_trace: Option<TraceContext>,
            labels_ring_dl: Option<tokio::time::Instant>,
            stream_next_trace: Option<TraceContext>,
        }

        struct SingleSampleIter(bool);
        impl SeriesIterator for SingleSampleIter {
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
            fn err(&self) -> Option<String> {
                None
            }
        }

        struct OneSeries;
        impl Series for OneSeries {
            fn labels(&self) -> mimir_tsdb::labels::Labels {
                mimir_tsdb::labels::Labels::from_pairs(vec![("__name__", "up"), ("job", "demo")])
            }
            fn iterator(&self) -> Box<dyn SeriesIterator> {
                Box::new(SingleSampleIter(true))
            }
        }

        struct TraceCapturingSeriesSet {
            emitted: bool,
            state: Arc<parking_lot::Mutex<CaptureState>>,
        }
        impl SeriesSet for TraceCapturingSeriesSet {
            fn next(&mut self) -> bool {
                self.state.lock().stream_next_trace = mimir_common::tracing::current_trace_context();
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
            fn err(&self) -> Option<String> {
                None
            }
            fn warnings(&self) -> mimir_storage::series::Annotations {
                mimir_storage::series::Annotations::new()
            }
        }

        struct CaptureQueryable(Arc<parking_lot::Mutex<CaptureState>>);
        impl Queryable for CaptureQueryable {
            fn querier(&self, _: i64, _: i64) -> std::result::Result<Box<dyn Querier>, String> {
                Ok(Box::new(CaptureQuerier(Arc::clone(&self.0))))
            }
        }
        struct CaptureQuerier(Arc<parking_lot::Mutex<CaptureState>>);
        impl Querier for CaptureQuerier {
            fn select(
                &self,
                ctx: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> Box<dyn SeriesSet> {
                let mut st = self.0.lock();
                st.select_trace = mimir_common::tracing::current_trace_context();
                st.select_stream_dl =
                    mimir_querier::query_context::query_cancellation(&ctx.propagation)
                        .and_then(|c| c.deadline());
                st.select_ring_dl =
                    query_context_with_propagation("tenant-a".to_string(), &ctx.propagation)
                        .ring
                        .deadline();
                drop(st);
                Box::new(TraceCapturingSeriesSet {
                    emitted: false,
                    state: Arc::clone(&self.0),
                })
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                Ok((Vec::new(), mimir_storage::series::Annotations::new()))
            }
            fn label_names(
                &self,
                ctx: &LazyContext,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, mimir_storage::series::Annotations), String> {
                let mut st = self.0.lock();
                st.labels_trace = mimir_common::tracing::current_trace_context();
                st.labels_ring_dl =
                    query_context_with_propagation("tenant-a".to_string(), &ctx.propagation)
                        .ring
                        .deadline();
                Ok((vec!["__name__".to_string()], mimir_storage::series::Annotations::new()))
            }
            fn close(&self) -> std::result::Result<(), String> {
                Ok(())
            }
        }

        let state = Arc::new(parking_lot::Mutex::new(CaptureState::default()));
        let q: Arc<dyn Queryable> = Arc::new(CaptureQueryable(Arc::clone(&state)));
        let module = Arc::new(QuerierModule {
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
            overrides: Overrides::new(mimir_config::LimitsConfig::default()),
            distributor: None,
            register_query_api: true,
            register_worker_module: false,
            register_querier_ring: false,
            tenant_federation_enabled: false,
            tenant_federation_max_tenants: 0,
            label_access_control_enabled: false,
            exemplar_tenants_queried: None,
            config: Arc::new(MimirConfig::default()),
            query_timeout: Duration::from_secs(30),
        });

        let expected_tc = TraceContext {
            trace_id: [0xab; 16],
            span_id: [0xcd; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("k=v".to_string()),
            baggage: Some("env=staging".to_string()),
        };

        // 1. Bounded HTTP /api/v1/query with timeout=4s propagates deadline + trace across spawn_blocking.
        let query_resp = mimir_common::tracing::with_trace_context(
            expected_tc.clone(),
            super::querier_api::serve_query_http(
                Arc::clone(&module),
                &mimir_proto::httpgrpcpb::HttpRequest {
                    method: "GET".to_string(),
                    url: "/prometheus/api/v1/query?query=up&time=1&timeout=4s".to_string(),
                    headers: vec![mimir_proto::httpgrpcpb::Header {
                        key: "X-Scope-OrgID".to_string(),
                        values: vec!["tenant-a".to_string()],
                    }],
                    body: bytes::Bytes::new(),
                },
            ),
        )
        .await;
        assert_eq!(query_resp.code, 200);
        {
            let st = state.lock();
            assert_eq!(st.select_trace.as_ref(), Some(&expected_tc));
            let stream_dl = st
                .select_stream_dl
                .expect("bounded HTTP query must seed StreamContext deadline");
            assert!(stream_dl <= std::time::Instant::now() + Duration::from_secs(5));
            let ring_dl = st
                .select_ring_dl
                .expect("bounded HTTP query must propagate deadline onto RingContext");
            assert!(ring_dl <= tokio::time::Instant::now() + Duration::from_secs(5));
        }

        // 2. Bounded scheduler HTTP /api/v1/labels propagates WorkerContext deadline + trace via blocking().
        let worker_ctx = mimir_querier::worker::context::WorkerContext::background()
            .with_timeout(Duration::from_secs(6));
        let labels_resp = mimir_common::tracing::with_trace_context(
            expected_tc.clone(),
            super::querier_api::serve_query_http_with_context(
                Arc::clone(&module),
                &mimir_proto::httpgrpcpb::HttpRequest {
                    method: "GET".to_string(),
                    url: "/prometheus/api/v1/labels".to_string(),
                    headers: vec![mimir_proto::httpgrpcpb::Header {
                        key: "X-Scope-OrgID".to_string(),
                        values: vec!["tenant-a".to_string()],
                    }],
                    body: bytes::Bytes::new(),
                },
                Some(worker_ctx),
            ),
        )
        .await;
        assert_eq!(labels_resp.code, 200);
        {
            let st = state.lock();
            assert_eq!(st.labels_trace.as_ref(), Some(&expected_tc));
            let ring_dl = st
                .labels_ring_dl
                .expect("WorkerContext deadline must propagate onto RingContext for HTTP labels");
            assert!(ring_dl <= tokio::time::Instant::now() + Duration::from_secs(7));
        }

        // 3. Streamed remote_read keeps trace context even when body chunks are polled after dispatch returns.
        state.lock().stream_next_trace = None;
        let rr_body = {
            use mimir_querier::remote_read::{Query, ReadRequest, RemoteLabelMatcher};
            let req = ReadRequest {
                queries: vec![Query {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 10_000,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "job".to_string(),
                        value: "demo".to_string(),
                    }],
                    hints: None,
                }],
                accepted_response_types: vec![1],
            };
            snap::raw::Encoder::new()
                .compress_vec(&req.encode_to_vec())
                .unwrap()
        };
        let rr_req = axum::http::Request::builder()
            .method("POST")
            .uri("/prometheus/api/v1/read")
            .header("X-Scope-OrgID", "tenant-a")
            .header("Content-Type", "application/x-protobuf")
            .body(axum::body::Body::from(rr_body))
            .unwrap();
        let rr_resp = mimir_common::tracing::with_trace_context(
            expected_tc.clone(),
            super::querier_api::route_query_request(Arc::clone(&module), rr_req),
        )
        .await;
        assert_eq!(rr_resp.status(), 200);
        // Poll the response body OUTSIDE with_trace_context; remote_read's captured trace must survive.
        let bytes = axum::body::to_bytes(rr_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(state.lock().stream_next_trace.as_ref(), Some(&expected_tc));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn worker_protobuf_handler_propagates_trace_context_and_deadline_across_spawn_blocking() {
        use mimir_common::propagation::NoopExtractor;
        use mimir_common::tracing::TraceContext;
        use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics};
        use mimir_querier::worker::context::WorkerContext;
        use mimir_querier::worker::stream_writer::QueryResultWriter;
        use mimir_storage::lazyquery::{Context as LazyContext, LabelHints, Querier, Queryable, SelectHints};
        use mimir_storage::series::{Annotations, Series, SeriesSet};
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

        #[derive(Default)]
        struct Captured {
            trace: Option<TraceContext>,
            stream_dl: Option<std::time::Instant>,
            ring_dl: Option<tokio::time::Instant>,
            called: bool,
        }

        struct EmptySeriesSet;
        impl SeriesSet for EmptySeriesSet {
            fn next(&mut self) -> bool {
                false
            }
            fn at(&mut self) -> Option<Arc<dyn Series>> {
                None
            }
            fn err(&self) -> Option<String> {
                None
            }
            fn warnings(&self) -> Annotations {
                Annotations::new()
            }
        }

        struct CaptureQueryable(Arc<parking_lot::Mutex<Captured>>);
        impl Queryable for CaptureQueryable {
            fn querier(&self, _: i64, _: i64) -> std::result::Result<Box<dyn Querier>, String> {
                Ok(Box::new(CaptureQuerier(Arc::clone(&self.0))))
            }
        }
        struct CaptureQuerier(Arc<parking_lot::Mutex<Captured>>);
        impl Querier for CaptureQuerier {
            fn select(
                &self,
                ctx: &LazyContext,
                _: bool,
                _: Option<&SelectHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> Box<dyn SeriesSet> {
                let mut guard = self.0.lock();
                guard.called = true;
                guard.trace = mimir_common::tracing::current_trace_context();
                guard.stream_dl =
                    mimir_querier::query_context::query_cancellation(&ctx.propagation)
                        .and_then(|c| c.deadline());
                guard.ring_dl =
                    query_context_with_propagation("tenant-a".to_string(), &ctx.propagation)
                        .ring
                        .deadline();
                Box::new(EmptySeriesSet)
            }
            fn label_values(
                &self,
                _: &LazyContext,
                _: &str,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn label_names(
                &self,
                _: &LazyContext,
                _: Option<&LabelHints>,
                _: &[mimir_tsdb::matcher::LabelMatcher],
            ) -> std::result::Result<(Vec<String>, Annotations), String> {
                Ok((Vec::new(), Annotations::new()))
            }
            fn close(&self) -> std::result::Result<(), String> {
                Ok(())
            }
        }

        struct NoopWriter;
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

        let engine = Arc::new(
            StreamingEngine::new(EngineOptions::default(), QueryLimits::default()).unwrap(),
        );
        let plan = engine
            .planner()
            .new_query_plan(
                "up",
                QueryTimeRange::new_instant(1000),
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
        let payload = mimir_proto::prost_types::Any {
            type_url: "type.googleapis.com/querierpb.EvaluateQueryRequest".to_string(),
            value: eval_req.encode_to_vec(),
        };

        struct NopLogger;
        impl mimir_common::logging::Logger for NopLogger {
            fn log(&self, _: mimir_common::logging::LogLevel, _: &[(&str, &str)]) {}
        }

        let captured = Arc::new(parking_lot::Mutex::new(Captured::default()));
        let dispatcher = Arc::new(
            Dispatcher::new(
                Some(engine),
                Some(Arc::new(CaptureQueryable(Arc::clone(&captured)))),
                Arc::new(RequestMetrics::new(None)),
                Arc::new(ServerMetrics::new(None, "cortex")),
                Arc::new(NoopExtractor),
                Arc::new(NopLogger),
            )
            .with_query_timeout(Duration::from_secs(5)),
        );
        let handler = WorkerProtobufHandler { dispatcher };
        let expected_tc = TraceContext {
            trace_id: [0x55; 16],
            span_id: [0x66; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("mqe=1".to_string()),
            baggage: Some("caller=scheduler".to_string()),
        };

        // Case A: task-local trace context + worker deadline > dispatcher query_timeout -> bounded by 5s.
        let worker_ctx = WorkerContext::background()
            .with_org_id("tenant-a")
            .with_timeout(Duration::from_secs(20));
        mimir_common::tracing::with_trace_context(
            expected_tc.clone(),
            handler.handle_protobuf(
                &worker_ctx,
                Some(&payload),
                mimir_common::propagation::MapCarrier::new(),
                Arc::new(NoopWriter),
            ),
        )
        .await;
        {
            let guard = captured.lock();
            assert!(guard.called, "MQE dispatcher must evaluate selector");
            assert_eq!(guard.trace.as_ref(), Some(&expected_tc));
            let stream_dl = guard
                .stream_dl
                .expect("MQE QueryCancelGuard must seed StreamContext deadline");
            assert!(stream_dl <= std::time::Instant::now() + Duration::from_secs(6));
            let ring_dl = guard
                .ring_dl
                .expect("MQE query must propagate StreamContext deadline onto RingContext");
            assert!(ring_dl <= tokio::time::Instant::now() + Duration::from_secs(6));
        }

        // Case B: trace context carried on WorkerContext (no task-local) + tighter 2s worker deadline.
        *captured.lock() = Captured::default();
        let tight_dl = std::time::Instant::now() + Duration::from_secs(2);
        let worker_ctx_fallback = WorkerContext::background()
            .with_org_id("tenant-a")
            .with_trace_context(expected_tc.clone())
            .with_deadline(tight_dl);
        handler
            .handle_protobuf(
                &worker_ctx_fallback,
                Some(&payload),
                mimir_common::propagation::MapCarrier::new(),
                Arc::new(NoopWriter),
            )
            .await;
        {
            let guard = captured.lock();
            assert!(guard.called);
            assert_eq!(guard.trace.as_ref(), Some(&expected_tc));
            assert_eq!(guard.stream_dl, Some(tight_dl));
            let ring_dl = guard.ring_dl.expect("tighter worker deadline propagated");
            assert!(ring_dl <= tokio::time::Instant::now() + Duration::from_secs(3));
        }
    }
}
