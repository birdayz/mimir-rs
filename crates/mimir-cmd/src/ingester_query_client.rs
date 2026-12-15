//! gRPC implementation of the distributor's ingester query client pool.
//!
//! Ported from pkg/ingester/client/ingester.go and the ingester client pool used by
//! pkg/distributor/query.go. One client per ingester address is cached and shared by
//! the read path.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use mimir_common::grpc::GrpcClientSettings;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_common::tracing::{
    current_propagation_context, export_span_with_runtime, global_tracing, grpc_span_attributes,
    now_unix_nanos, start_client_span_context_with_runtime, ExportedSpan, TraceContext,
    TracingRuntime,
};
use mimir_distributor::query::{
    IngesterClientPool, IngesterQueryClient, QueryError, ResponseStream,
};
use mimir_proto::client::streaming::QueryStreamClient;
use mimir_proto::ingesterpb::{
    self, ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryRequest, ExemplarQueryResponse,
    LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest, LabelNamesResponse,
    LabelValuesCardinalityRequest, LabelValuesCardinalityResponse, LabelValuesRequest,
    LabelValuesResponse, MetricsForLabelMatchersRequest, MetricsForLabelMatchersResponse,
    MetricsMetadataRequest, MetricsMetadataResponse, QueryRequest, SearchResultBatch,
    UserStatsRequest, UserStatsResponse, UsersStatsResponse,
};
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::ring::replication_set_tracker::RingContext;
use mimir_querier::api::ReadConsistencyContext;
use tonic::transport::Channel;

pub(crate) const CLUSTER_VALIDATION_LABEL_MD_KEY: &str = "x-cluster";
const DEFAULT_INGESTER_QUERY_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_CONCURRENT_HEALTH_CHECKS: usize = 16;

struct IngesterClientSpan {
    service_name: String,
    span_ctx: TraceContext,
    parent_span_id: Option<[u8; 8]>,
    full_method: &'static str,
    server_addr: String,
    start_ns: u64,
}

impl IngesterClientSpan {
    fn finish(self, code: i32) {
        if let Some(rt) = global_tracing() {
            let mut exported = ExportedSpan {
                service_name: self.service_name,
                trace_id: self.span_ctx.trace_id,
                span_id: self.span_ctx.span_id,
                parent_span_id: self.parent_span_id,
                name: self.full_method.trim_start_matches('/').to_string(),
                kind: 3, // OTLP SPAN_KIND_CLIENT
                start_time_unix_nano: self.start_ns,
                end_time_unix_nano: now_unix_nanos(),
                attributes: grpc_span_attributes(
                    self.full_method,
                    code,
                    (!self.server_addr.is_empty()).then_some(self.server_addr.as_str()),
                ),
                status_error: code != 0,
            };
            if let Some(ref ts) = self.span_ctx.tracestate {
                exported.set_trace_state(ts.clone());
            }
            export_span_with_runtime(rt, exported);
        }
    }
}

fn finish_client_span<T>(span: Option<IngesterClientSpan>, res: &Result<T, QueryError>) {
    if let Some(span) = span {
        let code = match res {
            Ok(_) => 0,
            Err(err) => (err as &(dyn std::error::Error + 'static))
                .source()
                .and_then(|s| s.downcast_ref::<tonic::Status>())
                .map(|s| s.code() as i32)
                .unwrap_or(2),
        };
        span.finish(code);
    }
}

#[allow(clippy::too_many_arguments)]
fn request_with_user_and_tracing<T>(
    message: T,
    user: &str,
    ctx: &RingContext,
    cluster_label: &str,
    default_timeout: Option<Duration>,
    full_method: &'static str,
    server_addr: &str,
    runtime: Option<&TracingRuntime>,
) -> Result<(tonic::Request<T>, Option<IngesterClientSpan>), QueryError> {
    let mut request = tonic::Request::new(message);
    if let Some(deadline) = ctx.deadline() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        request.set_timeout(remaining.max(Duration::from_millis(1)));
    } else if let Some(timeout) = default_timeout.filter(|d| !d.is_zero()) {
        request.set_timeout(timeout);
    }
    let md = request.metadata_mut();
    // Match Go dskit/user/grpc.go:46: unconditionally set x-scope-orgid even when user == ""
    // so federated empty tenant segments ("tenant-a|") return empty 200 instead of "no org id".
    let user_value = user
        .parse()
        .map_err(|e| QueryError::message(format!("invalid tenant metadata: {e}")))?;
    md.insert(LOWER_ORG_ID_HEADER_NAME, user_value);
    if !cluster_label.is_empty() {
        let value = cluster_label
            .parse()
            .map_err(|e| QueryError::message(format!("invalid cluster validation label: {e}")))?;
        md.insert(CLUSTER_VALIDATION_LABEL_MD_KEY, value);
    }
    // Match Go pkg/ingester/client/only_replica.go:22-48: inject __only_replica__: true
    // whenever available replicas == 1.
    if mimir_ring::ring::replication_set::get_available_replicas(ctx) == Some(1)
        || mimir_proto::client::only_replica::get_available_replicas() == Some(1)
    {
        md.insert(
            mimir_proto::client::only_replica::ONLY_REPLICA_GRPC_MD_KEY,
            tonic::metadata::MetadataValue::from_static("true"),
        );
    }
    if let Some(consistency) = ctx.value::<ReadConsistencyContext, ReadConsistencyContext>() {
        let mut entries: Vec<_> = mimir_querier::api::client_metadata(&consistency).into_iter().collect();
        entries.sort();
        for (key, value) in entries {
            let key = tonic::metadata::MetadataKey::from_bytes(key.as_bytes())
                .map_err(|e| QueryError::message(format!("invalid read consistency metadata key: {e}")))?;
            let value = value
                .parse()
                .map_err(|e| QueryError::message(format!("invalid read consistency metadata: {e}")))?;
            md.append(key, value);
        }
    }
    let span = if let Some(rt) = runtime.filter(|t| t.enabled) {
        let parent = current_propagation_context().unwrap_or_default();
        let (span_ctx, parent_span_id) = start_client_span_context_with_runtime(rt, &parent);
        for (key, value) in span_ctx.inject_headers(&rt.propagators) {
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
                md.insert(key, val);
            }
        }
        (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| IngesterClientSpan {
            service_name: rt.service_name.clone(),
            span_ctx,
            parent_span_id,
            full_method,
            server_addr: server_addr.to_string(),
            start_ns: now_unix_nanos(),
        })
    } else {
        None
    };
    Ok((request, span))
}

#[cfg(test)]
fn request_with_user<T>(
    message: T,
    user: &str,
    ctx: &RingContext,
    cluster_label: &str,
) -> Result<tonic::Request<T>, QueryError> {
    request_with_user_and_tracing(
        message,
        user,
        ctx,
        cluster_label,
        Some(DEFAULT_INGESTER_QUERY_TIMEOUT),
        "/cortex.Ingester/UserStats",
        "",
        global_tracing(),
    )
    .map(|(req, _)| req)
}

fn grpc_error(error: tonic::Status) -> QueryError {
    QueryError::from(error)
}

/// Awaits an RPC, dropping it (which cancels the HTTP/2 stream) as soon as `ctx` is done.
async fn until_done<T>(
    ctx: &RingContext,
    rpc: impl std::future::Future<Output = Result<T, tonic::Status>>,
) -> Result<T, QueryError> {
    tokio::select! {
        biased;
        _ = ctx.done() => Err(QueryError::canceled()),
        res = rpc => res.map_err(grpc_error),
    }
}

pub(crate) struct GrpcResponseStream<T> {
    inner: tonic::codec::Streaming<T>,
    ctx: RingContext,
}

impl<T: Send + 'static> ResponseStream<T> for GrpcResponseStream<T> {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>> {
        Box::pin(async move { until_done(&self.ctx, self.inner.message()).await })
    }
}

pub(crate) struct GrpcIngesterQueryClient {
    client: mimir_proto::ingesterpb::ingester_client::IngesterClient<
        crate::grpc::CustomCompressionChannel,
    >,
    cluster_label: String,
    addr: String,
    default_timeout: Option<Duration>,
}

impl GrpcIngesterQueryClient {
    fn new(
        channel: Channel,
        settings: &GrpcClientSettings,
        cluster_label: String,
        addr: String,
        default_timeout: Option<Duration>,
    ) -> Self {
        let channel = crate::grpc::CustomCompressionChannel::new(
            channel,
            &settings.grpc_compression,
            settings.max_recv_msg_size,
            settings.max_send_msg_size,
        );
        let client = mimir_proto::ingesterpb::ingester_client::IngesterClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Self {
            client,
            cluster_label,
            addr,
            default_timeout,
        }
    }

    fn build_request<T>(
        &self,
        message: T,
        user: &str,
        ctx: &RingContext,
        full_method: &'static str,
    ) -> Result<(tonic::Request<T>, Option<IngesterClientSpan>), QueryError> {
        request_with_user_and_tracing(
            message,
            user,
            ctx,
            &self.cluster_label,
            self.default_timeout,
            full_method,
            &self.addr,
            global_tracing(),
        )
    }
}

impl IngesterQueryClient for GrpcIngesterQueryClient {
    fn query_stream<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/QueryStream",
            )?;
            let res = until_done(ctx, client.query_stream(request))
                .await
                .map(|r| Box::new(r.into_inner()) as Box<dyn QueryStreamClient>);
            finish_client_span(span, &res);
            res
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/QueryExemplars",
            )?;
            let res = until_done(ctx, client.query_exemplars(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/LabelValues",
            )?;
            let res = until_done(ctx, client.label_values(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/LabelNames",
            )?;
            let res = until_done(ctx, client.label_names(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<'a, Result<MetricsForLabelMatchersResponse, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/MetricsForLabelMatchers",
            )?;
            let res = until_done(ctx, client.metrics_for_label_matchers(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/MetricsMetadata",
            )?;
            let res = until_done(ctx, client.metrics_metadata(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/LabelNamesAndValues",
            )?;
            let res = until_done(ctx, client.label_names_and_values(request))
                .await
                .map(|r| {
                    Box::new(GrpcResponseStream {
                        inner: r.into_inner(),
                        ctx: ctx.clone(),
                    }) as Box<dyn ResponseStream<_>>
                });
            finish_client_span(span, &res);
            res
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/LabelValuesCardinality",
            )?;
            let res = until_done(ctx, client.label_values_cardinality(request))
                .await
                .map(|r| {
                    Box::new(GrpcResponseStream {
                        inner: r.into_inner(),
                        ctx: ctx.clone(),
                    }) as Box<dyn ResponseStream<_>>
                });
            finish_client_span(span, &res);
            res
        })
    }

    fn active_series<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/ActiveSeries",
            )?;
            let res = until_done(ctx, client.active_series(request))
                .await
                .map(|r| {
                    Box::new(GrpcResponseStream {
                        inner: r.into_inner(),
                        ctx: ctx.clone(),
                    }) as Box<dyn ResponseStream<_>>
                });
            finish_client_span(span, &res);
            res
        })
    }

    fn search_label_names<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/SearchLabelNames",
            )?;
            let res = until_done(ctx, client.search_label_names(request))
                .await
                .map(|r| {
                    Box::new(GrpcResponseStream {
                        inner: r.into_inner(),
                        ctx: ctx.clone(),
                    }) as Box<dyn ResponseStream<_>>
                });
            finish_client_span(span, &res);
            res
        })
    }

    fn search_label_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/SearchLabelValues",
            )?;
            let res = until_done(ctx, client.search_label_values(request))
                .await
                .map(|r| {
                    Box::new(GrpcResponseStream {
                        inner: r.into_inner(),
                        ctx: ctx.clone(),
                    }) as Box<dyn ResponseStream<_>>
                });
            finish_client_span(span, &res);
            res
        })
    }

    fn user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, QueryError>> {
        let req = *req;
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/UserStats",
            )?;
            let res = until_done(ctx, client.user_stats(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, QueryError>> {
        let req = *req;
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) = self.build_request(
                req,
                user_id,
                ctx,
                "/cortex.Ingester/AllUserStats",
            )?;
            let res = until_done(ctx, client.all_user_stats(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res);
            res
        })
    }
}

/// Executes a `/grpc.health.v1.Health/Check` probe with org `"0"` and `timeout`,
/// matching Go `dskit/ring/client/pool.go:305-318`.
pub(crate) async fn grpc_health_check(channel: Channel, timeout: Duration) -> Result<(), String> {
    let mut client = tonic::client::Grpc::new(channel);
    client
        .ready()
        .await
        .map_err(|e| format!("health check client not ready: {e}"))?;
    let mut req = tonic::Request::new(crate::grpc::HealthCheckRequest {
        service: String::new(),
    });
    if !timeout.is_zero() {
        req.set_timeout(timeout);
    }
    req.metadata_mut().insert(
        LOWER_ORG_ID_HEADER_NAME,
        tonic::metadata::MetadataValue::from_static("0"),
    );
    let codec = tonic::codec::ProstCodec::<
        crate::grpc::HealthCheckRequest,
        crate::grpc::HealthCheckResponse,
    >::default();
    let resp = client
        .unary(
            req,
            http::uri::PathAndQuery::from_static("/grpc.health.v1.Health/Check"),
            codec,
        )
        .await
        .map_err(|e| e.to_string())?
        .into_inner();
    if resp.status != 1 {
        return Err(format!("failing healthcheck status: {}", resp.status));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub(crate) struct IngesterPoolHealthConfig {
    pub check_interval: Duration,
    pub health_check_enabled: bool,
    pub health_check_timeout: Duration,
    pub health_check_grace_period: Duration,
}

impl Default for IngesterPoolHealthConfig {
    fn default() -> Self {
        Self {
            check_interval: Duration::from_secs(15),
            health_check_enabled: true,
            health_check_timeout: Duration::from_secs(2),
            health_check_grace_period: Duration::ZERO,
        }
    }
}

struct PooledQueryClient {
    client: Arc<dyn IngesterQueryClient>,
    channel: Channel,
    first_failed_health_check: Option<Instant>,
}

pub(crate) struct GrpcIngesterQueryPool {
    settings: GrpcClientSettings,
    cluster_label: String,
    default_timeout: Option<Duration>,
    clients: Arc<parking_lot::Mutex<HashMap<String, PooledQueryClient>>>,
}

/// `-ingester.client.*` (pkg/ingester/client/client.go `MakeIngesterClient`).
pub(crate) fn ingester_client_settings(
    cfg: &mimir_config::IngesterClientConfig,
) -> Result<(GrpcClientSettings, String), String> {
    let g = &cfg.grpc_client_config;
    g.validate().map_err(|e| e.to_string())?;
    let d = GrpcClientSettings::default();
    let settings = GrpcClientSettings {
        max_recv_msg_size: g.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: g.max_send_msg_size.max(0) as usize,
        grpc_compression: g.grpc_compression.clone(),
        initial_stream_window_size: g.initial_stream_window_size.0.min(u32::MAX as u64) as u32,
        initial_connection_window_size: g.initial_connection_window_size.0.min(u32::MAX as u64) as u32,
        tls_enabled: g.tls_enabled,
        tls_cert_path: g.tls_cert_path.clone(),
        tls_key_path: g.tls_key_path.clone(),
        tls_ca_path: g.tls_ca_path.clone(),
        tls_server_name: g.tls_server_name.clone(),
        tls_insecure_skip_verify: g.tls_insecure_skip_verify,
        tls_cipher_suites: g.tls_cipher_suites.clone(),
        tls_min_version: g.tls_min_version.clone(),
        connect_timeout: g.connect_timeout.as_std().unwrap_or(d.connect_timeout),
        keepalive_time: g.keepalive_time.as_std().unwrap_or(d.keepalive_time),
        keepalive_timeout: g.keepalive_timeout.as_std().unwrap_or(d.keepalive_timeout),
    };
    if settings.tls_enabled {
        settings.connector()?;
    }
    Ok((settings, g.cluster_validation.label.clone()))
}

impl GrpcIngesterQueryPool {
    pub(crate) fn new(cfg: &mimir_config::IngesterClientConfig) -> Result<Self, String> {
        let (settings, cluster_label) = ingester_client_settings(cfg)?;
        Ok(Self {
            settings,
            cluster_label,
            default_timeout: Some(DEFAULT_INGESTER_QUERY_TIMEOUT),
            clients: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        })
    }

    pub(crate) fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = (!timeout.is_zero()).then_some(timeout);
        self
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.clients.lock().len()
    }

    async fn run_cleanup_iteration(
        clients: &Arc<parking_lot::Mutex<HashMap<String, PooledQueryClient>>>,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        cfg: &IngesterPoolHealthConfig,
        logger: &dyn Logger,
    ) {
        if let Ok(active_addrs) = discovery() {
            let mut guard = clients.lock();
            guard.retain(|addr, _| {
                if active_addrs.iter().any(|a| a == addr) {
                    true
                } else {
                    logger.log(
                        LogLevel::Info,
                        &[("msg", "removing stale client"), ("addr", addr.as_str())],
                    );
                    false
                }
            });
        }
        if !cfg.health_check_enabled {
            return;
        }
        let snapshot: Vec<(String, Channel)> = clients
            .lock()
            .iter()
            .map(|(addr, entry)| (addr.clone(), entry.channel.clone()))
            .collect();
        if snapshot.is_empty() {
            return;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_HEALTH_CHECKS));
        let mut futs = futures::stream::FuturesUnordered::new();
        for (addr, channel) in snapshot {
            let sem = Arc::clone(&sem);
            let timeout = cfg.health_check_timeout;
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = grpc_health_check(channel, timeout).await;
                (addr, res)
            });
        }
        use futures::StreamExt as _;
        while let Some((addr, res)) = futs.next().await {
            let mut guard = clients.lock();
            let Some(entry) = guard.get_mut(&addr) else {
                continue;
            };
            match res {
                Ok(()) => {
                    entry.first_failed_health_check = None;
                }
                Err(err) => {
                    let first_failed = *entry
                        .first_failed_health_check
                        .get_or_insert_with(Instant::now);
                    if first_failed.elapsed() >= cfg.health_check_grace_period {
                        logger.log(
                            LogLevel::Warn,
                            &[
                                ("msg", "removing ingester failing healthcheck"),
                                ("addr", addr.as_str()),
                                ("reason", err.as_str()),
                            ],
                        );
                        guard.remove(&addr);
                    }
                }
            }
        }
    }

    pub(crate) async fn run_cleanup_once(
        &self,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        cfg: &IngesterPoolHealthConfig,
        logger: &dyn Logger,
    ) {
        Self::run_cleanup_iteration(&self.clients, discovery, cfg, logger).await;
    }


}

impl IngesterClientPool for GrpcIngesterQueryPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let addr = instance.addr.clone();
        let existing = self.clients.lock().get(&addr).map(|e| Arc::clone(&e.client));
        Box::pin(async move {
            if let Some(client) = existing {
                return Ok(client);
            }
            let channel = self
                .settings
                .connect(&addr)
                .map_err(QueryError::message)?
                .connect()
                .await
                .map_err(|e| QueryError::message(e.to_string()))?;
            let client: Arc<dyn IngesterQueryClient> = Arc::new(GrpcIngesterQueryClient::new(
                channel.clone(),
                &self.settings,
                self.cluster_label.clone(),
                addr.clone(),
                self.default_timeout,
            ));
            self.clients.lock().insert(
                addr,
                PooledQueryClient {
                    client: Arc::clone(&client),
                    channel,
                    first_failed_health_check: None,
                },
            );
            Ok(client)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_metadata_carries_tenant_cluster_label_and_read_consistency() {
        let consistency = ReadConsistencyContext {
            level: Some("strong".to_string()),
            offsets: Some(mimir_querier::api::EncodedOffsets("0:12".to_string())),
            max_delay: None,
        };
        let ctx = RingContext::background().with_value::<ReadConsistencyContext, _>(consistency);
        let request = request_with_user(UserStatsRequest::default(), "team", &ctx, "prod").unwrap();
        let md = request.metadata();
        assert_eq!(md.get("x-scope-orgid").unwrap(), "team");
        assert_eq!(md.get("x-cluster").unwrap(), "prod");
        assert_eq!(md.get("__consistency_level__").unwrap(), "strong");
        assert_eq!(md.get("__consistency_offsets__").unwrap(), "0:12");

        let bare = request_with_user(UserStatsRequest::default(), "team", &RingContext::background(), "").unwrap();
        assert!(bare.metadata().get("x-cluster").is_none());
        assert!(bare.metadata().get("__consistency_level__").is_none());
    }

    #[test]
    fn grpc_errors_keep_their_status() {
        let err = grpc_error(tonic::Status::resource_exhausted("too busy"));
        let status = (&err as &(dyn std::error::Error + 'static))
            .source()
            .and_then(|s| s.downcast_ref::<tonic::Status>())
            .expect("status kept");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert_eq!(err.to_string(), "too busy");
    }

    #[test]
    fn ingester_client_settings_follow_ingester_client_config() {
        let mut cfg = mimir_config::IngesterClientConfig::default();
        cfg.grpc_client_config.tls_enabled = true;
        cfg.grpc_client_config.max_recv_msg_size = 777;
        cfg.grpc_client_config.grpc_compression = "gzip".to_string();
        cfg.grpc_client_config.cluster_validation.label = "prod".to_string();
        let (settings, label) = ingester_client_settings(&cfg).unwrap();
        assert!(settings.tls_enabled);
        assert_eq!(settings.max_recv_msg_size, 777);
        assert_eq!(settings.grpc_compression, "gzip");
        assert_eq!(label, "prod");
        assert!(settings.connect("ingester:9095").unwrap().tls_enabled());

        for codec in ["snappy", "s2"] {
            cfg.grpc_client_config.grpc_compression = codec.to_string();
            let (settings, _) = ingester_client_settings(&cfg).unwrap();
            assert_eq!(settings.grpc_compression, codec);
        }
    }

    #[tokio::test]
    async fn request_injects_empty_org_only_replica_timeout_and_trace_headers() {
        // 1. Empty tenant ("tenant-a|" federated segment) MUST still emit x-scope-orgid: ""
        let ctx_single =
            mimir_ring::ring::replication_set::context_with_available_replicas(&RingContext::background(), 1);
        let (ctx_dl, _cancel) = ctx_single.with_timeout(Duration::from_secs(42));
        let rt = TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: mimir_common::tracing::PropagatorSet::default(),
            sampler: mimir_common::tracing::SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: None,
        };
        let parent_tc = TraceContext {
            trace_id: [0x42; 16],
            span_id: [0x24; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=ing".to_string()),
            baggage: Some("region=west".to_string()),
        };

        let (req, _) = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            request_with_user_and_tracing(
                QueryRequest::default(),
                "",
                &ctx_dl,
                "prod",
                Some(Duration::from_secs(120)),
                "/cortex.Ingester/QueryStream",
                "127.0.0.1:9095",
                Some(&rt),
            )
            .unwrap()
        })
        .await;

        let md = req.metadata();
        assert_eq!(
            md.get("x-scope-orgid").and_then(|v| v.to_str().ok()),
            Some(""),
            "empty tenant must still inject x-scope-orgid header"
        );
        assert_eq!(
            md.get("__only_replica__").and_then(|v| v.to_str().ok()),
            Some("true"),
            "single available replica must emit __only_replica__: true"
        );
        assert!(
            md.get("grpc-timeout").is_some(),
            "RingContext deadline must set grpc-timeout header"
        );
        let tp = md.get("traceparent").and_then(|v| v.to_str().ok()).unwrap();
        assert!(tp.starts_with(&format!("00-{}-", parent_tc.trace_id_hex())));
        assert!(tp.ends_with("-01"));
        assert_eq!(
            md.get("tracestate").and_then(|v| v.to_str().ok()),
            Some("vendor=ing")
        );
        assert_eq!(
            md.get("baggage").and_then(|v| v.to_str().ok()),
            Some("region=west")
        );
        let utid = md
            .get("uber-trace-id")
            .and_then(|v| v.to_str().ok())
            .unwrap();
        assert!(utid.starts_with(&format!("{}:", parent_tc.trace_id_hex())));
        assert!(utid.ends_with(":0:1"));

        // 2. Multi-replica context must NOT emit __only_replica__, and fallback timeout sets grpc-timeout.
        let ctx_multi =
            mimir_ring::ring::replication_set::context_with_available_replicas(&RingContext::background(), 3);
        let (req_multi, _) = request_with_user_and_tracing(
            QueryRequest::default(),
            "tenant-a",
            &ctx_multi,
            "",
            Some(Duration::from_secs(120)),
            "/cortex.Ingester/QueryStream",
            "127.0.0.1:9095",
            None,
        )
        .unwrap();
        assert!(req_multi.metadata().get("__only_replica__").is_none());
        assert!(req_multi.metadata().get("grpc-timeout").is_some());
    }

    #[tokio::test]
    async fn ingester_query_pool_health_checks_and_evicts_unhealthy_and_stale_clients() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let serving_srv = Arc::clone(&serving);
        let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let checks_srv = Arc::clone(&checks);

        let states = crate::modules::ModuleStates::new();
        let flag = Arc::clone(&serving_srv);
        states.add("ingester", Arc::new(move || {
            checks_srv.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if flag.load(std::sync::atomic::Ordering::Acquire) {
                mimir_common::services::State::Running
            } else {
                mimir_common::services::State::Failed
            }
        }));
        let health_svc = crate::grpc::HealthService::new(
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
            states,
        );
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(health_svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let pool = GrpcIngesterQueryPool::new(&mimir_config::IngesterClientConfig::default()).unwrap();
        let inst = InstanceDesc {
            addr: addr.to_string(),
            id: "ing-health-1".to_string(),
            ..Default::default()
        };
        let _client = pool.get_client_for_instance(&inst).await.unwrap();
        assert_eq!(pool.len(), 1);

        let logger = mimir_common::logging::LogSink::new(
            mimir_common::logging::LogFormat::Logfmt,
            mimir_common::logging::LogLevel::Error,
            Box::new(std::io::sink()),
        );
        let cfg = IngesterPoolHealthConfig {
            check_interval: Duration::from_millis(50),
            health_check_enabled: true,
            health_check_timeout: Duration::from_secs(2),
            health_check_grace_period: Duration::ZERO,
        };
        let addr_str = addr.to_string();
        let disc_active = move || Ok(vec![addr_str.clone()]);

        // Healthy server: probe runs and client remains pooled.
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert!(checks.load(std::sync::atomic::Ordering::Acquire) >= 1);
        assert_eq!(pool.len(), 1);

        // Unhealthy server (NOT_SERVING): probe fails and client is evicted immediately (grace=0).
        serving.store(false, std::sync::atomic::Ordering::Release);
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert_eq!(pool.len(), 0);

        // Reconnect, then disappear from discovery -> stale eviction even if health check disabled.
        let _client = pool.get_client_for_instance(&inst).await.unwrap();
        assert_eq!(pool.len(), 1);
        let cfg_no_hc = IngesterPoolHealthConfig {
            health_check_enabled: false,
            ..cfg
        };
        let disc_empty = || Ok(Vec::new());
        pool.run_cleanup_once(&disc_empty, &cfg_no_hc, &logger).await;
        assert_eq!(pool.len(), 0);

        srv.abort();
    }
}
