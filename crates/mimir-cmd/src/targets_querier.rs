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

/// Exports `prometheus_remote_read_handler_gate_wait_duration_seconds` as a native-only histogram
/// with zero classic buckets and zero observations, matching Go Prometheus `v1.NewAPI` registering
/// `remote.NewReadHandler` while Mimir routes `/read` to its own `querier.RemoteReadHandler`.
struct RemoteReadGateWaitCollector {
    desc: prometheus::core::Desc,
}

impl RemoteReadGateWaitCollector {
    fn new() -> Result<Self> {
        let desc = prometheus::core::Desc::new(
            "prometheus_remote_read_handler_gate_wait_duration_seconds".to_string(),
            "How long a remote read request spent waiting for the concurrency gate, including requests canceled while waiting.".to_string(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .map_err(|e| anyhow!("creating remote read gate wait desc: {e}"))?;
        Ok(Self { desc })
    }
}

impl prometheus::core::Collector for RemoteReadGateWaitCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut h = prometheus::proto::Histogram::default();
        h.set_sample_count(0);
        h.set_sample_sum(0.0);
        let mut m = prometheus::proto::Metric::default();
        m.set_histogram(h);
        let mut mf = prometheus::proto::MetricFamily::default();
        mf.set_name(self.desc.fq_name.clone());
        mf.set_help(self.desc.help.clone());
        mf.set_field_type(prometheus::proto::MetricType::HISTOGRAM);
        mf.set_metric(vec![m].into());
        vec![mf]
    }
}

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

type DistributorMetricsRegistry = std::collections::HashMap<
    usize,
    (std::sync::Weak<Distributor>, Arc<QuerierOperationalMetrics>),
>;

static DISTRIBUTOR_METRICS: std::sync::LazyLock<parking_lot::Mutex<DistributorMetricsRegistry>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(std::collections::HashMap::new()));

pub(crate) fn bind_distributor_metrics(
    distributor: &Arc<Distributor>,
    metrics: Arc<QuerierOperationalMetrics>,
) {
    let mut map = DISTRIBUTOR_METRICS.lock();
    map.retain(|_, (weak, _)| weak.strong_count() > 0);
    map.insert(
        Arc::as_ptr(distributor) as usize,
        (Arc::downgrade(distributor), metrics),
    );
}

fn metrics_for_distributor(distributor: &Arc<Distributor>) -> Option<Arc<QuerierOperationalMetrics>> {
    let key = Arc::as_ptr(distributor) as usize;
    let mut map = DISTRIBUTOR_METRICS.lock();
    if let Some((weak, metrics)) = map.get(&key) {
        if weak.upgrade().is_some() {
            return Some(Arc::clone(metrics));
        }
        map.remove(&key);
    }
    None
}

pub(crate) fn observe_distributor_query_duration(
    distributor: &Arc<Distributor>,
    method: &str,
    ok: bool,
    elapsed: Duration,
) {
    let status = if ok { "200" } else { "500" };
    if let Some(metrics) = metrics_for_distributor(distributor) {
        metrics
            .distributor_query_duration
            .with_label_values(&[method, status])
            .observe(elapsed.as_secs_f64());
    }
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

fn grpc_status_label_from_query_error(err: &mimir_distributor::query::QueryError) -> String {
    if let Some(http_resp) =
        mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error(err)
    {
        return http_resp.code.to_string();
    }
    if let Some(status) = mimir_common::errors::extract_status_from_error_chain(err) {
        return grpc_code_to_go_string(status.code()).to_string();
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
        return grpc_code_to_go_string(status.code()).to_string();
    }
    "Unknown".to_string()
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
        started: std::time::Instant,
        res: &std::result::Result<T, mimir_distributor::query::QueryError>,
    ) {
        let elapsed = started.elapsed().as_secs_f64();
        let status = match res {
            Ok(resp) => {
                self.add_bytes(resp.encoded_len());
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
        self.finish("Canceled");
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
                let len = msg.encoded_len();
                if len > 0 {
                    self.metrics
                        .transferred_bytes
                        .with_label_values(&[self.zone.as_str()])
                        .inc_by(len as f64);
                }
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
                    let len = msg.encoded_len();
                    if len > 0 {
                        self.metrics
                            .transferred_bytes
                            .with_label_values(&[self.zone.as_str()])
                            .inc_by(len as f64);
                    }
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.query_stream(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedQueryStreamClient {
                    inner: stream,
                    operation: "/cortex.Ingester/QueryStream",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_proto::client::streaming::QueryStreamClient>),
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.query_exemplars(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/QueryExemplars", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.label_values(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelValues", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.label_names(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/LabelNames", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.metrics_for_label_matchers(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/MetricsForLabelMatchers", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.metrics_metadata(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/MetricsMetadata", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.label_names_and_values(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    operation: "/cortex.Ingester/LabelNamesAndValues",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_distributor::query::ResponseStream<_>>),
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.label_values_cardinality(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    operation: "/cortex.Ingester/LabelValuesCardinality",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_distributor::query::ResponseStream<_>>),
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.active_series(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    operation: "/cortex.Ingester/ActiveSeries",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_distributor::query::ResponseStream<_>>),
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.search_label_names(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    operation: "/cortex.Ingester/SearchLabelNames",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_distributor::query::ResponseStream<_>>),
                Err(err) => {
                    let status = grpc_status_label_from_query_error(&err);
                    self.metrics
                        .request_duration
                        .with_label_values(&[
                            "/cortex.Ingester/SearchLabelNames",
                            status.as_str(),
                        ])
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            match self.inner.search_label_values(ctx, user_id, req).await {
                Ok(stream) => Ok(Box::new(InstrumentedResponseStream {
                    inner: stream,
                    operation: "/cortex.Ingester/SearchLabelValues",
                    zone: self.zone.clone(),
                    metrics: Arc::clone(&self.metrics),
                    started,
                    finished: false,
                }) as Box<dyn mimir_distributor::query::ResponseStream<_>>),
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/UserStats", started, &res);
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
        self.add_bytes(req.encoded_len());
        Box::pin(async move {
            let res = self.inner.all_user_stats(ctx, user_id, req).await;
            self.observe_unary("/cortex.Ingester/AllUserStats", started, &res);
            res
        })
    }
}

pub(crate) fn instrumented_distributor_query(
    distributor: &Arc<Distributor>,
) -> mimir_distributor::query::DistributorQuery {
    let base = &distributor.query;
    let client_pool: Arc<dyn mimir_distributor::query::IngesterClientPool> =
        match metrics_for_distributor(distributor) {
            Some(metrics) => Arc::new(InstrumentedIngesterClientPool {
                inner: Arc::clone(&base.client_pool),
                metrics: Arc::clone(&metrics.ingester_client),
            }),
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

/// Wraps the worker's `FrontendClientPool` to maintain `cortex_querier_query_frontend_clients`
/// matching Go `pkg/querier/worker/scheduler_processor.go:96-108`.
struct InstrumentedFrontendClientPool {
    inner: Arc<dyn mimir_querier::worker::stream_writer::FrontendClientPool>,
    connected: parking_lot::Mutex<std::collections::HashSet<String>>,
    clients_gauge: prometheus::Gauge,
}

impl InstrumentedFrontendClientPool {
    fn new(
        inner: Arc<dyn mimir_querier::worker::stream_writer::FrontendClientPool>,
        clients_gauge: prometheus::Gauge,
    ) -> Self {
        clients_gauge.set(0.0);
        Self {
            inner,
            connected: parking_lot::Mutex::new(std::collections::HashSet::new()),
            clients_gauge,
        }
    }

    #[cfg(test)]
    fn remove_client(&self, address: &str) {
        let mut connected = self.connected.lock();
        if connected.remove(address) {
            self.clients_gauge.set(connected.len() as f64);
        }
    }
}

impl Drop for InstrumentedFrontendClientPool {
    fn drop(&mut self) {
        self.connected.lock().clear();
        self.clients_gauge.set(0.0);
    }
}

#[async_trait::async_trait]
impl mimir_querier::worker::stream_writer::FrontendClientPool for InstrumentedFrontendClientPool {
    async fn get_client_for(
        &self,
        address: &str,
    ) -> std::result::Result<
        Arc<dyn mimir_querier::worker::FrontendClient>,
        mimir_querier::worker::processor::BoxError,
    > {
        let client = self.inner.get_client_for(address).await?;
        let mut connected = self.connected.lock();
        if connected.insert(address.to_string()) {
            self.clients_gauge.set(connected.len() as f64);
        }
        Ok(client)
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

fn build_querier_worker(
    mut cfg: WorkerConfig,
    http_handler: Arc<dyn RequestHandler>,
    protobuf_handler: Arc<dyn ProtobufRequestHandler>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    memberlist_kv: Option<Arc<MemberlistKv>>,
) -> Result<Arc<mimir_querier::worker::worker::QuerierWorker>> {
    if cfg.querier_id.is_empty() {
        cfg.querier_id = std::env::var("HOSTNAME")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "querier".to_string());
    }
    if !cfg.is_scheduler_configured() {
        return Err(anyhow!("no query-scheduler address"));
    }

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
    processor.frontend_pool = Arc::new(InstrumentedFrontendClientPool::new(
        Arc::clone(&processor.frontend_pool),
        frontend_clients_gauge,
    ));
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

    mimir_querier::worker::worker::new_querier_worker_with_processor(
        cfg.query_scheduler_grpc_client_config.clone(),
        cfg.max_concurrent_requests,
        logger,
        processor,
        Some(factory),
        Vec::new(),
        None,
    )
    .map_err(|e| anyhow!("failed to create querier worker: {e}"))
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

    registry
        .register(Box::new(RemoteReadGateWaitCollector::new()?))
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

    let op_metrics = Arc::new(QuerierOperationalMetrics {
        ingester_client: Arc::new(IngesterClientMetrics {
            request_duration,
            transferred_bytes,
        }),
        distributor_query_duration,
    });
    if let Some(distributor) = distributor {
        bind_distributor_metrics(distributor, Arc::clone(&op_metrics));
    }
    Ok(op_metrics)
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
            let task = scope.spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| {
                        let value = runtime.block_on(future);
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
            if let Ok(delay) = qapi::parse_go_duration(&delay) {
                consistency.max_delay = Some(delay);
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
    let (ring_ctx, ring_cancel) = base.with_cancel_cause();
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

pub(crate) fn query_propagation_with(
    headers: &HeaderMap,
    label_access_control_enabled: bool,
) -> mimir_common::propagation::Context {
    use mimir_common::propagation::Extractor;
    let carrier = mimir_common::propagation::HttpHeaderCarrier::from(headers.clone());
    let background = mimir_common::propagation::Context::background();
    query_extractor(label_access_control_enabled)
        .extract_from_carrier(&background, &carrier)
        .unwrap_or(background)
}

impl DistributorAdapter {
    pub(crate) fn with_tenant(distributor: Arc<Distributor>, tenant: String) -> Self {
        Self { distributor, tenant }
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
        instrumented_distributor_query(&self.distributor)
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
        observe_distributor_query_duration(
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
        observe_distributor_query_duration(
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
        let response =
            querier_api::serve_query_http_with_context(self.module.clone(), &request, Some(ctx.clone()))
                .await;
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
        let evaluation = tokio::task::spawn_blocking(move || {
            dispatcher.handle_protobuf(&ctx, payload.as_ref(), Some(&metadata), writer);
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
    let plane = new_query_plane(
        cfg,
        &overrides,
        distributor.as_ref(),
        Arc::clone(&store),
        planner.clone(),
        intermediate_cache.clone(),
        engine_registry,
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
    if owns_ring {
        register_querier_operational_metrics(
            registry,
            distributor.as_ref(),
            !cfg.is_distributor_enabled(),
        )?;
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
    let query_metrics = Arc::new(mimir_proto::client::streaming::QueryMetrics::new(Some(
        registry,
    )));
    let distributor_queryable = distributor.map(|distributor| {
        let adapter = DistributorAdapter::with_tenant(Arc::clone(distributor), String::new());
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
    async fn querier_operational_metrics_observe_real_per_rpc_ingester_and_frontend_pool_traffic() {
        use futures::future::BoxFuture;
        use futures::FutureExt;
        use mimir_distributor::distributor::{
            Config as DistributorConfig, Distributor, IngesterPushClient, IngesterPushPool, PushRing,
        };
        use mimir_distributor::query::{
            IngesterClientPool, IngesterQueryClient, MimirQueryRing, QueryError, ResponseStream,
        };
        use mimir_proto::client::streaming::{QueryStreamClient, StreamError};
        use mimir_proto::ingesterpb;
        use mimir_proto::ringpb::{Desc as RingDesc, InstanceDesc, InstanceState};
        use mimir_ring::kv::inmemory::InMemoryKv;
        use mimir_ring::kv::KvClient;
        use mimir_ring::ring::model::ring_desc_codec;
        use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
        use mimir_ring::ring::{Ring, RingSettings};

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

        struct FakeStream {
            items: std::collections::VecDeque<ingesterpb::QueryStreamResponse>,
        }
        #[tonic::async_trait]
        impl QueryStreamClient for FakeStream {
            async fn recv(
                &mut self,
            ) -> std::result::Result<Option<ingesterpb::QueryStreamResponse>, StreamError> {
                Ok(self.items.pop_front())
            }
            fn close_send(&mut self) {}
        }

        struct FakeIngester {
            fail_label_values: bool,
        }
        impl IngesterQueryClient for FakeIngester {
            fn query_stream<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::QueryRequest,
            ) -> BoxFuture<'a, std::result::Result<Box<dyn QueryStreamClient>, QueryError>>
            {
                let mut items = std::collections::VecDeque::new();
                items.push_back(ingesterpb::QueryStreamResponse {
                    streaming_series: vec![ingesterpb::QueryStreamSeries {
                        labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                            "__name__",
                            "up",
                        )],
                        ..Default::default()
                    }],
                    is_end_of_series_stream: true,
                    ..Default::default()
                });
                async move { Ok(Box::new(FakeStream { items }) as Box<dyn QueryStreamClient>) }
                    .boxed()
            }
            fn query_exemplars<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::ExemplarQueryRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::ExemplarQueryResponse, QueryError>>
            {
                async { Ok(ingesterpb::ExemplarQueryResponse::default()) }.boxed()
            }
            fn label_values<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::LabelValuesRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::LabelValuesResponse, QueryError>>
            {
                let fail = self.fail_label_values;
                async move {
                    if fail {
                        Err(QueryError::from(tonic::Status::unavailable("ingester down")))
                    } else {
                        Ok(ingesterpb::LabelValuesResponse {
                            label_values: vec!["val-a".to_string()],
                        })
                    }
                }
                .boxed()
            }
            fn label_names<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::LabelNamesRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::LabelNamesResponse, QueryError>>
            {
                async {
                    Ok(ingesterpb::LabelNamesResponse {
                        label_names: vec!["__name__".to_string(), "job".to_string()],
                    })
                }
                .boxed()
            }
            fn metrics_for_label_matchers<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::MetricsForLabelMatchersRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<ingesterpb::MetricsForLabelMatchersResponse, QueryError>,
            > {
                async { Ok(ingesterpb::MetricsForLabelMatchersResponse::default()) }.boxed()
            }
            fn metrics_metadata<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::MetricsMetadataRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::MetricsMetadataResponse, QueryError>>
            {
                async {
                    Ok(ingesterpb::MetricsMetadataResponse {
                        metadata: vec![mimir_proto::cortexpb::MetricMetadata {
                            r#type: 1,
                            metric_family_name: "up".to_string(),
                            help: "target up".to_string(),
                            unit: String::new(),
                        }],
                    })
                }
                .boxed()
            }
            fn label_names_and_values<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::LabelNamesAndValuesRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<
                    Box<dyn ResponseStream<ingesterpb::LabelNamesAndValuesResponse>>,
                    QueryError,
                >,
            > {
                async { Err(QueryError::message("unused")) }.boxed()
            }
            fn label_values_cardinality<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::LabelValuesCardinalityRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<
                    Box<dyn ResponseStream<ingesterpb::LabelValuesCardinalityResponse>>,
                    QueryError,
                >,
            > {
                async { Err(QueryError::message("unused")) }.boxed()
            }
            fn active_series<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::ActiveSeriesRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<
                    Box<dyn ResponseStream<ingesterpb::ActiveSeriesResponse>>,
                    QueryError,
                >,
            > {
                async { Err(QueryError::message("unused")) }.boxed()
            }
            fn search_label_names<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::SearchLabelNamesRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>,
            > {
                async { Err(QueryError::message("unused")) }.boxed()
            }
            fn search_label_values<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::SearchLabelValuesRequest,
            ) -> BoxFuture<
                'a,
                std::result::Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>,
            > {
                async { Err(QueryError::message("unused")) }.boxed()
            }
            fn user_stats<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::UserStatsRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::UserStatsResponse, QueryError>>
            {
                async { Ok(ingesterpb::UserStatsResponse::default()) }.boxed()
            }
            fn all_user_stats<'a>(
                &'a self,
                _: &'a mimir_ring::ring::replication_set_tracker::RingContext,
                _: &'a str,
                _: &'a ingesterpb::UserStatsRequest,
            ) -> BoxFuture<'a, std::result::Result<ingesterpb::UsersStatsResponse, QueryError>>
            {
                async { Ok(ingesterpb::UsersStatsResponse::default()) }.boxed()
            }
        }

        struct FakePool {
            fail_zone_b_lv: bool,
        }
        impl IngesterClientPool for FakePool {
            fn get_client_for_instance<'a>(
                &'a self,
                inst: &'a InstanceDesc,
            ) -> BoxFuture<'a, std::result::Result<Arc<dyn IngesterQueryClient>, QueryError>>
            {
                let fail = self.fail_zone_b_lv && inst.zone == "zone-b";
                async move { Ok(Arc::new(FakeIngester { fail_label_values: fail }) as Arc<dyn IngesterQueryClient>) }
                    .boxed()
            }
        }

        async fn make_two_zone_distributor(
            reg: &Registry,
            fail_zone_b_lv: bool,
        ) -> Arc<Distributor> {
            let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64;
            let mut desc = RingDesc::default();
            desc.ingesters.insert(
                "ing-a".to_string(),
                InstanceDesc {
                    addr: "127.0.0.1:9001".to_string(),
                    timestamp: now_secs,
                    state: InstanceState::Active as i32,
                    tokens: vec![100],
                    zone: "zone-a".to_string(),
                    registered_timestamp: now_secs,
                    ..Default::default()
                },
            );
            desc.ingesters.insert(
                "ing-b".to_string(),
                InstanceDesc {
                    addr: "127.0.0.1:9002".to_string(),
                    timestamp: now_secs,
                    state: InstanceState::Active as i32,
                    tokens: vec![200],
                    zone: "zone-b".to_string(),
                    registered_timestamp: now_secs,
                    ..Default::default()
                },
            );
            kv.cas(
                "ring",
                Box::new(move |_| {
                    Ok(mimir_ring::kv::CasOutcome::Update(Box::new(desc.clone())))
                }),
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
            let overrides = Arc::new(Overrides::new(mimir_config::LimitsConfig::default()));
            let push_ring: Arc<dyn PushRing> = ring.clone();
            let mut builder = Distributor::builder(
                DistributorConfig::default(),
                overrides,
                push_ring,
                Arc::new(NoopPushPool),
            );
            builder.reg = Some(reg.clone());
            builder.query_ring = Some(Arc::new(MimirQueryRing::new(ring)));
            builder.query_client_pool = Some(Arc::new(FakePool { fail_zone_b_lv }));
            Arc::new(builder.build())
        }

        // Querier A (isolated registry A) + Querier B (isolated registry B).
        let reg_a = Registry::new();
        let reg_b = Registry::new();
        let dist_a = make_two_zone_distributor(&reg_a, true).await;
        let dist_b = make_two_zone_distributor(&reg_b, false).await;

        let args: Vec<String> = [
            "-target=querier",
            "-querier.ring.store=inmemory",
            "-querier.ring.instance-addr=127.0.0.1",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let cfg = crate::cli::parse_cli_for_run("mimir", &args)
            .config
            .expect("parse querier lifecycler config");
        let _lc = build_querier_lifecycler(&cfg, None, None, &reg_a, 9095)
            .expect("build_querier_lifecycler");
        let _ops_a = register_querier_operational_metrics(&reg_a, Some(&dist_a), true)
            .expect("register_querier_operational_metrics A");
        let _ops_b = register_querier_operational_metrics(&reg_b, Some(&dist_b), true)
            .expect("register_querier_operational_metrics B");

        // Drive real DistributorAdapter requests through Querier A only.
        let adapter_a = DistributorAdapter::with_tenant(Arc::clone(&dist_a), "tenant-a".to_string());
        let lazy_ctx = LazyContext {
            tenant_id: Some("tenant-a".to_string()),
            propagation: mimir_common::propagation::Context::background(),
        };
        let qm = mimir_proto::client::streaming::QueryMetrics::new(None);
        let matcher = PromLabelMatcher {
            match_type: mimir_proto::client::compat::PromMatchType::MatchEqual,
            name: "__name__".to_string(),
            value: "up".to_string(),
        };
        let qs_resp = with_query_context(async {
            let resp = adapter_a
                .query_stream(&lazy_ctx, &qm, 0, 2000, std::slice::from_ref(&matcher))
                .expect("QueryStream across 2 ingesters");
            for reader in &resp.stream_readers {
                let _ = reader.lock().await.get_chunks(0).await;
            }
            resp
        })
        .await;
        drop(qs_resp);
        adapter_a
            .label_names(&lazy_ctx, 0, 2000, None, &[])
            .expect("LabelNames across 2 ingesters");
        QuerierDistributor::metrics_metadata(
            &adapter_a,
            &lazy_ctx,
            &MetricsMetadataRequest {
                limit: 10,
                limit_per_metric: 0,
                metric: "up".to_string(),
                metric_names: Vec::new(),
            },
        )
        .expect("MetricsMetadata across 2 ingesters");
        // Zone B returns tonic::Status::unavailable -> should record status_code="Unavailable".
        let _ = adapter_a.label_values(&lazy_ctx, 0, 2000, "job", None, &[]);

        let families_a = reg_a.gather();
        fn find_mf<'a>(
            fams: &'a [prometheus::proto::MetricFamily],
            name: &str,
        ) -> &'a prometheus::proto::MetricFamily {
            fams.iter()
                .find(|mf| mf.get_name() == name)
                .unwrap_or_else(|| panic!("missing metric {name}"))
        }

        // 1. Per-RPC ingester duration: 2 OK calls for QueryStream (one per ingester), 2 OK for
        // LabelNames, 2 OK for MetricsMetadata, and 1 OK + 1 Unavailable for LabelValues.
        let rpc_mf = find_mf(&families_a, "cortex_ingester_client_request_duration_seconds");
        let rpc_count = |op: &str, code: &str| -> u64 {
            rpc_mf
                .get_metric()
                .iter()
                .find(|m| {
                    let labels: std::collections::HashMap<&str, &str> = m
                        .get_label()
                        .iter()
                        .map(|l| (l.get_name(), l.get_value()))
                        .collect();
                    labels.get("operation") == Some(&op) && labels.get("status_code") == Some(&code)
                })
                .map(|m| m.get_histogram().get_sample_count())
                .unwrap_or(0)
        };
        assert_eq!(rpc_count("/cortex.Ingester/QueryStream", "OK"), 2);
        assert_eq!(rpc_count("/cortex.Ingester/LabelNames", "OK"), 2);
        assert_eq!(rpc_count("/cortex.Ingester/MetricsMetadata", "OK"), 2);
        assert_eq!(rpc_count("/cortex.Ingester/LabelValues", "OK"), 1);
        assert_eq!(rpc_count("/cortex.Ingester/LabelValues", "Unavailable"), 1);

        // 2. Transferred bytes recorded per real ingester zone (zone-a and zone-b) with >0 wire bytes.
        let bytes_mf = find_mf(&families_a, "cortex_ingester_client_transferred_bytes_total");
        let zone_bytes = |zone: &str| -> f64 {
            bytes_mf
                .get_metric()
                .iter()
                .find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.get_name() == "ingester_zone" && l.get_value() == zone)
                })
                .map(|m| m.get_counter().get_value())
                .unwrap_or(0.0)
        };
        assert!(zone_bytes("zone-a") > 0.0, "expected >0 bytes for zone-a");
        assert!(zone_bytes("zone-b") > 0.0, "expected >0 bytes for zone-b");

        // 3. Distributor query duration has exact Go buckets including 20s and 30s.
        let dist_qd_mf = find_mf(&families_a, "cortex_distributor_query_duration_seconds");
        let dist_qd_metric = &dist_qd_mf.get_metric()[0];
        assert_eq!(dist_qd_metric.get_histogram().get_sample_count(), 1);
        let bounds: Vec<f64> = dist_qd_metric
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect();
        assert_eq!(bounds, DISTRIBUTOR_QUERY_DURATION_BUCKETS);

        // 4. Standalone cortex_labels_per_sample has exact Go buckets [5, 10, 15, 20, 25].
        let labels_mf = find_mf(&families_a, "cortex_labels_per_sample");
        let labels_bounds: Vec<f64> = labels_mf.get_metric()[0]
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.get_upper_bound())
            .collect();
        assert_eq!(labels_bounds, LABELS_PER_SAMPLE_BUCKETS);

        // 5. Remote read gate wait histogram has 0 classic buckets and count 0.
        let rr_gate_mf = find_mf(
            &families_a,
            "prometheus_remote_read_handler_gate_wait_duration_seconds",
        );
        assert_eq!(rr_gate_mf.get_metric()[0].get_histogram().get_sample_count(), 0);
        assert!(rr_gate_mf.get_metric()[0].get_histogram().get_bucket().is_empty());

        // 6. Registry isolation: Querier B saw ZERO observations from Querier A's traffic.
        let families_b = reg_b.gather();
        assert!(
            families_b
                .iter()
                .all(|mf| mf.get_name() != "cortex_ingester_client_request_duration_seconds"
                    || mf.get_metric().is_empty()),
            "Querier B's registry must not be charged for Querier A's traffic"
        );

        // 7. Lifecycler metrics registered.
        let names_a: std::collections::HashSet<&str> =
            families_a.iter().map(|mf| mf.get_name()).collect();
        for expected in [
            "cortex_lifecycler_read_only",
            "cortex_ring_member_heartbeats_total",
            "cortex_ring_member_tokens_owned",
            "cortex_ring_member_tokens_to_own",
            "prometheus_remote_read_handler_queries",
        ] {
            assert!(names_a.contains(expected), "missing {expected}");
        }

        // 8. Frontend client pool gauge tracks real connect / idempotent reuse / remove / drop.
        struct DummyFrontendClient;
        #[async_trait::async_trait]
        impl mimir_querier::worker::FrontendClient for DummyFrontendClient {
            async fn query_result(
                &self,
                _: mimir_proto::frontendv2pb::QueryResultRequest,
            ) -> std::result::Result<
                mimir_proto::frontendv2pb::QueryResultResponse,
                mimir_querier::worker::processor::BoxError,
            > {
                Ok(mimir_proto::frontendv2pb::QueryResultResponse {})
            }
            async fn query_result_stream(
                &self,
                _: &mimir_querier::worker::context::WorkerContext,
            ) -> std::result::Result<
                Arc<dyn mimir_querier::worker::stream_writer::FrontendResultStream>,
                mimir_querier::worker::processor::BoxError,
            > {
                Err(Box::new(std::io::Error::other("unused")))
            }
            fn close(&self) {}
        }
        struct DummyFrontendPool;
        #[async_trait::async_trait]
        impl mimir_querier::worker::stream_writer::FrontendClientPool for DummyFrontendPool {
            async fn get_client_for(
                &self,
                _: &str,
            ) -> std::result::Result<
                Arc<dyn mimir_querier::worker::FrontendClient>,
                mimir_querier::worker::processor::BoxError,
            > {
                Ok(Arc::new(DummyFrontendClient))
            }
        }
        let pool_reg = Registry::new();
        let clients_gauge = prometheus::Gauge::with_opts(prometheus::Opts::new(
            "cortex_querier_query_frontend_clients",
            "The current number of clients connected to query-frontend.",
        ))
        .unwrap();
        pool_reg.register(Box::new(clients_gauge.clone())).unwrap();
        let scrape_clients = || -> f64 {
            pool_reg
                .gather()
                .into_iter()
                .find(|mf| mf.get_name() == "cortex_querier_query_frontend_clients")
                .unwrap()
                .get_metric()[0]
                .get_gauge()
                .get_value()
        };
        {
            use mimir_querier::worker::stream_writer::FrontendClientPool;
            let pool = InstrumentedFrontendClientPool::new(Arc::new(DummyFrontendPool), clients_gauge);
            assert_eq!(scrape_clients(), 0.0);
            let _ = pool.get_client_for("fe-1:9095").await.unwrap();
            assert_eq!(scrape_clients(), 1.0);
            // Re-fetching same address keeps count at 1.
            let _ = pool.get_client_for("fe-1:9095").await.unwrap();
            assert_eq!(scrape_clients(), 1.0);
            let _ = pool.get_client_for("fe-2:9095").await.unwrap();
            assert_eq!(scrape_clients(), 2.0);
            pool.remove_client("fe-1:9095");
            assert_eq!(scrape_clients(), 1.0);
        }
        assert_eq!(scrape_clients(), 0.0);
    }
}
