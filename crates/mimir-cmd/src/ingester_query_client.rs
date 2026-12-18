//! gRPC implementation of the distributor's ingester query client pool.
//!
//! Ported from pkg/ingester/client/ingester.go and the ingester client pool used by
//! pkg/distributor/query.go. One client per ingester address is cached and shared by
//! the read path.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use hyper::body::Body as _;
use mimir_common::grpc::GrpcClientSettings;
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::tenant::LOWER_ORG_ID_HEADER_NAME;
use mimir_common::tracing::{
    current_propagation_context, export_span_with_runtime, global_tracing, grpc_span_attributes,
    now_unix_nanos, start_client_span_context_with_runtime, ExportedSpan, TraceContext,
    TracingRuntime,
};
use mimir_distributor::distributor::IngesterClientMetrics;
use mimir_distributor::query::{
    grpc_code_name, IngesterClientPool, IngesterQueryClient, QueryError, ResponseStream,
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
use mimir_proto::query_stream_dec::RawQueryStreamFrame;
use mimir_proto::ringpb::InstanceDesc;
use mimir_querier::api::ReadConsistencyContext;
use mimir_ring::ring::replication_set_tracker::RingContext;
use prometheus::{Counter, HistogramVec};
use tonic::transport::Channel;

pub(crate) const CLUSTER_VALIDATION_LABEL_MD_KEY: &str = "x-cluster";
const MAX_CONCURRENT_HEALTH_CHECKS: usize = 16;

struct IngesterClientSpanInner {
    service_name: String,
    span_ctx: TraceContext,
    parent_span_id: Option<[u8; 8]>,
    full_method: &'static str,
    server_addr: String,
    start_ns: u64,
    #[cfg(test)]
    runtime_override: Option<Arc<TracingRuntime>>,
}

pub(crate) struct IngesterClientSpan {
    inner: Option<IngesterClientSpanInner>,
}

impl IngesterClientSpan {
    fn new(inner: IngesterClientSpanInner) -> Self {
        Self { inner: Some(inner) }
    }

    fn export_inner(inner: IngesterClientSpanInner, code: i32) {
        let exported = ExportedSpan::from_context(
            inner.service_name,
            &inner.span_ctx,
            inner.parent_span_id,
            inner.full_method.trim_start_matches('/').to_string(),
            3, // OTLP SPAN_KIND_CLIENT
            inner.start_ns,
            now_unix_nanos(),
            grpc_span_attributes(
                inner.full_method,
                code,
                (!inner.server_addr.is_empty()).then_some(inner.server_addr.as_str()),
            ),
            code != 0,
        );
        #[cfg(test)]
        if let Some(rt) = inner.runtime_override {
            export_span_with_runtime(&rt, exported);
            return;
        }
        if let Some(rt) = global_tracing() {
            export_span_with_runtime(rt, exported);
        }
    }

    pub(crate) fn finish(mut self, code: i32) {
        if let Some(inner) = self.inner.take() {
            Self::export_inner(inner, code);
        }
    }
}

impl Drop for IngesterClientSpan {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            Self::export_inner(inner, tonic::Code::Cancelled as i32);
        }
    }
}

fn ring_context_grpc_code(ctx: &RingContext) -> i32 {
    match ctx.err() {
        Some(mimir_ring::ring::replication_set_tracker::ContextError::DeadlineExceeded) => {
            tonic::Code::DeadlineExceeded as i32
        }
        _ => tonic::Code::Cancelled as i32,
    }
}

fn tonic_status_grpc_code(status: &tonic::Status) -> i32 {
    if status.code() == tonic::Code::Cancelled && status.message().contains("Timeout expired") {
        tonic::Code::DeadlineExceeded as i32
    } else {
        status.code() as i32
    }
}

pub(crate) fn query_error_grpc_code(err: &QueryError, ctx: &RingContext) -> i32 {
    if let Some(status) = (err as &(dyn std::error::Error + 'static))
        .source()
        .and_then(|s| s.downcast_ref::<tonic::Status>())
    {
        return tonic_status_grpc_code(status);
    }
    if let Some(ctx_err) = ctx.err() {
        return match ctx_err {
            mimir_ring::ring::replication_set_tracker::ContextError::DeadlineExceeded => {
                tonic::Code::DeadlineExceeded as i32
            }
            mimir_ring::ring::replication_set_tracker::ContextError::Canceled => {
                tonic::Code::Cancelled as i32
            }
        };
    }
    if err.is_canceled() {
        return tonic::Code::Cancelled as i32;
    }
    tonic::Code::Unknown as i32
}

pub(crate) fn finish_client_span<T>(
    span: Option<IngesterClientSpan>,
    res: &Result<T, QueryError>,
    ctx: &RingContext,
) {
    if let Some(span) = span {
        let code = match res {
            Ok(_) => 0,
            Err(err) => query_error_grpc_code(err, ctx),
        };
        span.finish(code);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn request_with_user_and_tracing<T>(
    message: T,
    user: &str,
    ctx: &RingContext,
    cluster_label: &str,
    default_timeout: Option<Duration>,
    full_method: &'static str,
    server_addr: &str,
    runtime: Option<&TracingRuntime>,
    #[cfg(test)] runtime_override: Option<Arc<TracingRuntime>>,
) -> Result<(tonic::Request<T>, Option<IngesterClientSpan>), QueryError> {
    let mut request = tonic::Request::new(message);
    if let Some(deadline) = ctx.deadline() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let budget = match default_timeout.filter(|d| !d.is_zero()) {
            Some(cap) => remaining.min(cap),
            None => remaining,
        };
        request.set_timeout(budget.max(Duration::from_millis(1)));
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
    let span = if let Some(rt) = runtime.filter(|t| t.enabled) {
        let parent = current_propagation_context().unwrap_or_default();
        let (span_ctx, parent_span_id) = start_client_span_context_with_runtime(rt, &parent);
        for (key, value) in span_ctx.inject_headers(&rt.propagators) {
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
                md.insert(key, val);
            }
        }
        (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| {
            IngesterClientSpan::new(IngesterClientSpanInner {
                service_name: rt.service_name.clone(),
                span_ctx,
                parent_span_id,
                full_method,
                server_addr: server_addr.to_string(),
                start_ns: now_unix_nanos(),
                #[cfg(test)]
                runtime_override,
            })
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
        None,
        "/cortex.Ingester/UserStats",
        "",
        global_tracing(),
        None,
    )
    .map(|(req, _)| req)
}

fn grpc_error(error: tonic::Status) -> QueryError {
    QueryError::from(error)
}

/// Awaits an RPC, dropping it (which cancels the HTTP/2 stream) as soon as `ctx` is done.
pub(crate) async fn until_done<T>(
    ctx: &RingContext,
    rpc: impl std::future::Future<Output = Result<T, tonic::Status>>,
) -> Result<T, QueryError> {
    tokio::select! {
        biased;
        _ = ctx.done() => Err(QueryError::canceled()),
        res = rpc => res.map_err(grpc_error),
    }
}

pub(crate) struct TracedQueryStreamClient {
    inner: tonic::codec::Streaming<RawQueryStreamFrame>,
    ctx: RingContext,
    span: Option<IngesterClientSpan>,
    saw_any_series: bool,
}

impl TracedQueryStreamClient {
    pub(crate) fn new(
        inner: tonic::codec::Streaming<RawQueryStreamFrame>,
        ctx: RingContext,
        span: Option<IngesterClientSpan>,
    ) -> Self {
        Self {
            inner,
            ctx,
            span,
            saw_any_series: false,
        }
    }

    pub(crate) fn finish_ok(&mut self) {
        if let Some(span) = self.span.take() {
            span.finish(0);
        }
    }
}

#[tonic::async_trait]
impl QueryStreamClient for TracedQueryStreamClient {
    async fn recv(
        &mut self,
    ) -> Result<Option<ingesterpb::QueryStreamResponse>, mimir_proto::client::streaming::StreamError>
    {
        Ok(self.recv_raw().await?.map(RawQueryStreamFrame::into_owned))
    }

    async fn recv_raw(
        &mut self,
    ) -> Result<Option<RawQueryStreamFrame>, mimir_proto::client::streaming::StreamError> {
        use mimir_proto::client::streaming::StreamError;
        let next = tokio::select! {
            biased;
            _ = self.ctx.done() => {
                if let Some(span) = self.span.take() {
                    span.finish(ring_context_grpc_code(&self.ctx));
                }
                return Err(StreamError::Canceled("context canceled".to_string()));
            }
            res = self.inner.message() => res,
        };
        match next {
            Ok(Some(msg)) => {
                {
                    let parsed = msg.parsed();
                    if !parsed.streaming_series.is_empty()
                        || !parsed.streaming_series_chunks.is_empty()
                    {
                        self.saw_any_series = true;
                    }
                    if parsed.is_end_of_series_stream && !self.saw_any_series {
                        self.finish_ok();
                    }
                }
                Ok(Some(msg))
            }
            Ok(None) => {
                if let Some(span) = self.span.take() {
                    span.finish(0);
                }
                Ok(None)
            }
            Err(status) => {
                if let Some(span) = self.span.take() {
                    span.finish(tonic_status_grpc_code(&status));
                }
                if status.code() == tonic::Code::Cancelled {
                    Err(StreamError::Canceled(status.message().to_string()))
                } else {
                    Err(StreamError::Other(status.to_string()))
                }
            }
        }
    }

    fn close_send(&mut self) {}
}

impl Drop for TracedQueryStreamClient {
    fn drop(&mut self) {
        if let Some(span) = self.span.take() {
            span.finish(ring_context_grpc_code(&self.ctx));
        }
    }
}

pub(crate) struct GrpcResponseStream<T> {
    inner: tonic::codec::Streaming<T>,
    ctx: RingContext,
    span: Option<IngesterClientSpan>,
}

impl<T> GrpcResponseStream<T> {
    pub(crate) fn new(
        inner: tonic::codec::Streaming<T>,
        ctx: RingContext,
        span: Option<IngesterClientSpan>,
    ) -> Self {
        Self { inner, ctx, span }
    }
}

impl<T: Send + 'static> ResponseStream<T> for GrpcResponseStream<T> {
    fn recv<'a>(&'a mut self) -> BoxFuture<'a, Result<Option<T>, QueryError>> {
        Box::pin(async move {
            let res = until_done(&self.ctx, self.inner.message()).await;
            match &res {
                Ok(Some(_)) => {}
                Ok(None) => {
                    if let Some(span) = self.span.take() {
                        span.finish(0);
                    }
                }
                Err(err) => {
                    if let Some(span) = self.span.take() {
                        span.finish(query_error_grpc_code(err, &self.ctx));
                    }
                }
            }
            res
        })
    }
}

impl<T> Drop for GrpcResponseStream<T> {
    fn drop(&mut self) {
        if let Some(span) = self.span.take() {
            span.finish(ring_context_grpc_code(&self.ctx));
        }
    }
}

fn format_transport_error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut cur = err.source();
    while let Some(src) = cur {
        let s = src.to_string();
        if !s.is_empty() && parts.last().map(String::as_str) != Some(s.as_str()) {
            parts.push(s);
        }
        cur = src.source();
    }
    parts.join(": ")
}

#[cfg(test)]
pub(crate) fn uninstrumented_ingester_channel(
    channel: Channel,
    settings: &GrpcClientSettings,
) -> InstrumentedIngesterChannel {
    let transfer = GrpcTransferBytesChannel::new(channel, None);
    let compressed = GrpcCompressionChannel::new(
        transfer,
        &settings.grpc_compression,
        settings.max_recv_msg_size,
        settings.max_send_msg_size,
    );
    GrpcDurationChannel::new(compressed, None)
}

/// Stateful HTTP/2 incoming frame-header parser matching Go
/// `google.golang.org/grpc/internal/transport/http2_client.go:1679-1694`: counts the 24-bit wire
/// `Length` of every incoming `HEADERS` frame (type `0x01`, covering both initial response
/// headers and trailers) directly on the decrypted HTTP/2 byte stream before HPACK decoding.
struct H2IncomingHeaderParser {
    hdr: [u8; 9],
    hdr_filled: usize,
    remaining_payload: usize,
    counter: Option<Counter>,
}

impl H2IncomingHeaderParser {
    fn new(counter: Option<Counter>) -> Self {
        Self {
            hdr: [0u8; 9],
            hdr_filled: 0,
            remaining_payload: 0,
            counter,
        }
    }

    fn feed(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.remaining_payload > 0 {
                let skip = self.remaining_payload.min(data.len());
                self.remaining_payload -= skip;
                data = &data[skip..];
                continue;
            }
            let need = 9 - self.hdr_filled;
            let take = need.min(data.len());
            self.hdr[self.hdr_filled..self.hdr_filled + take].copy_from_slice(&data[..take]);
            self.hdr_filled += take;
            data = &data[take..];
            if self.hdr_filled == 9 {
                let frame_len = ((self.hdr[0] as usize) << 16)
                    | ((self.hdr[1] as usize) << 8)
                    | (self.hdr[2] as usize);
                let frame_type = self.hdr[3];
                // HTTP/2 HEADERS frame (0x01): covers both InHeader and InTrailer WireLength.
                if frame_type == 0x01 && frame_len > 0 {
                    if let Some(ref c) = self.counter {
                        c.inc_by(frame_len as f64);
                    }
                }
                self.hdr_filled = 0;
                self.remaining_payload = frame_len;
            }
        }
    }
}

struct H2HeaderCountingIo<T> {
    inner: T,
    parser: H2IncomingHeaderParser,
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for H2HeaderCountingIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let prev_len = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let filled = buf.filled();
            if filled.len() > prev_len {
                self.parser.feed(&filled[prev_len..]);
            }
        }
        poll
    }
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for H2HeaderCountingIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[derive(Clone)]
struct H2HeaderCountingConnector {
    inner: mimir_common::grpc_connector::GrpcConnector,
    counter: Option<Counter>,
}

impl tower::Service<tonic::transport::Uri> for H2HeaderCountingConnector {
    type Response =
        hyper_util::rt::TokioIo<H2HeaderCountingIo<mimir_common::grpc_connector::BoxedStream>>;
    type Error = std::io::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, uri: tonic::transport::Uri) -> Self::Future {
        let fut = self.inner.call(uri);
        let counter = self.counter.clone();
        Box::pin(async move {
            let io = fut.await?;
            let stream = io.into_inner();
            Ok(hyper_util::rt::TokioIo::new(H2HeaderCountingIo {
                inner: stream,
                parser: H2IncomingHeaderParser::new(counter),
            }))
        })
    }
}

fn grpc_status_label_from_headers(headers: &http::HeaderMap) -> Option<String> {
    if headers.contains_key("grpc-status-details-bin") {
        let md = tonic::metadata::MetadataMap::from_headers(headers.clone());
        let details = md
            .get_bin("grpc-status-details-bin")
            .and_then(|v| v.to_bytes().ok())
            .unwrap_or_default();
        let status =
            tonic::Status::with_details_and_metadata(tonic::Code::Unknown, "", details, md);
        if let Some(resp) = mimir_proto::grpcutilpb::extract_http_response(&status) {
            if (100..600).contains(&resp.code) {
                return Some(format!("{}xx", resp.code / 100));
            }
        }
    }
    let raw = headers
        .get("grpc-status")?
        .to_str()
        .ok()?
        .parse::<i32>()
        .ok()?;
    if raw == 0 {
        return Some("OK".to_string());
    }
    if (100..600).contains(&raw) {
        return Some(format!("{}xx", raw / 100));
    }
    Some(grpc_code_name(tonic::Code::from_i32(raw)).to_string())
}

/// Maps an HTTP/2 response lacking `grpc-status` to its gRPC status label per the gRPC-over-HTTP2
/// specification (never falsely recording `OK` when `grpc-status` is missing).
fn missing_grpc_status_label(http_status: http::StatusCode) -> String {
    match http_status.as_u16() {
        400 => "Internal".to_string(),
        401 => "Unauthenticated".to_string(),
        403 => "PermissionDenied".to_string(),
        404 => "Unimplemented".to_string(),
        429 | 502 | 503 | 504 => "Unavailable".to_string(),
        _ => "Unknown".to_string(),
    }
}

struct CountingOutBody {
    inner: tonic::body::BoxBody,
    counter: Option<Counter>,
}

impl hyper::body::Body for CountingOutBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = poll {
            if let Some(data) = frame.data_ref() {
                if let Some(ref c) = self.counter {
                    if !data.is_empty() {
                        c.inc_by(data.len() as f64);
                    }
                }
            }
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

struct CountingInBody<B> {
    inner: Pin<Box<B>>,
    counter: Option<Counter>,
}

impl<B> hyper::body::Body for CountingInBody<B>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let poll = self.inner.as_mut().poll_frame(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = poll {
            if let Some(ref c) = self.counter {
                if let Some(data) = frame.data_ref() {
                    if !data.is_empty() {
                        c.inc_by(data.len() as f64);
                    }
                }
                // Incoming HEADERS/trailer wire lengths are counted directly at the HTTP/2
                // transport layer by H2HeaderCountingIo (matching Go frame.Header().Length).
            }
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// Transport-layer gRPC payload wire-byte stats handler sitting below `GrpcCompressionChannel`,
/// paired with `H2HeaderCountingConnector` to match upstream `pkg/util/grpcstats/bytes_tracker.go`
/// (`InHeader`, `InPayload`, `InTrailer`, and `OutPayload` wire lengths; zero bytes charged on
/// pre-send failures).
#[derive(Clone)]
pub(crate) struct GrpcTransferBytesChannel<S = Channel> {
    inner: S,
    transferred_bytes: Option<Counter>,
}

impl<S> GrpcTransferBytesChannel<S> {
    pub(crate) fn new(inner: S, transferred_bytes: Option<Counter>) -> Self {
        Self {
            inner,
            transferred_bytes,
        }
    }
}

impl<S, B> tower::Service<http::Request<tonic::body::BoxBody>> for GrpcTransferBytesChannel<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>, Response = http::Response<B>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let (parts, body) = req.into_parts();
        let out_body = tonic::body::BoxBody::new(CountingOutBody {
            inner: body,
            counter: self.transferred_bytes.clone(),
        });
        let req = http::Request::from_parts(parts, out_body);
        let fut = self.inner.call(req);
        let counter = self.transferred_bytes.clone();
        Box::pin(async move {
            let resp = fut.await?;
            let (parts, body) = resp.into_parts();
            let in_body = tonic::body::boxed(CountingInBody {
                inner: Box::pin(body),
                counter,
            });
            Ok(http::Response::from_parts(parts, in_body))
        })
    }
}

/// Exactly-once RAII guard ensuring every started gRPC call observes
/// `cortex_ingester_client_request_duration_seconds` even when canceled before response headers.
struct DurationGuard {
    histogram: Option<HistogramVec>,
    operation: String,
    started: Instant,
    finished: bool,
}

impl DurationGuard {
    fn new(histogram: Option<HistogramVec>, operation: String) -> Self {
        Self {
            histogram,
            operation,
            started: Instant::now(),
            finished: false,
        }
    }

    fn observe(&mut self, status: &str) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(ref h) = self.histogram {
            h.with_label_values(&[self.operation.as_str(), status])
                .observe(self.started.elapsed().as_secs_f64());
        }
    }
}

impl Drop for DurationGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.observe("Canceled");
        }
    }
}

struct DurationResponseBody {
    inner: tonic::body::BoxBody,
    guard: DurationGuard,
    header_status: Option<String>,
    http_status: http::StatusCode,
}

impl Drop for DurationResponseBody {
    fn drop(&mut self) {
        if !self.guard.finished {
            let status = self
                .header_status
                .clone()
                .unwrap_or_else(|| "Canceled".to_string());
            self.guard.observe(&status);
        }
    }
}

impl hyper::body::Body for DurationResponseBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        match &poll {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
                    let status = grpc_status_label_from_headers(trailers)
                        .or_else(|| self.header_status.clone())
                        .unwrap_or_else(|| missing_grpc_status_label(self.http_status));
                    self.guard.observe(&status);
                }
            }
            Poll::Ready(Some(Err(status))) => {
                let label =
                    mimir_distributor::distributor::ingester_client_status_label(Some(status));
                self.guard.observe(&label);
            }
            Poll::Ready(None) => {
                if !self.guard.finished {
                    let status = self
                        .header_status
                        .clone()
                        .unwrap_or_else(|| missing_grpc_status_label(self.http_status));
                    self.guard.observe(&status);
                }
            }
            Poll::Pending => {}
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// Client-side gRPC unary & streaming duration interceptor sitting above `GrpcCompressionChannel`,
/// matching upstream `dskit/middleware/grpc_instrumentation.go` (`ReportGRPCStatusOption`).
#[derive(Clone)]
pub(crate) struct GrpcDurationChannel<S> {
    inner: S,
    request_duration: Option<HistogramVec>,
}

impl<S> GrpcDurationChannel<S> {
    pub(crate) fn new(inner: S, request_duration: Option<HistogramVec>) -> Self {
        Self {
            inner,
            request_duration,
        }
    }
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for GrpcDurationChannel<S>
where
    S: tower::Service<
        http::Request<tonic::body::BoxBody>,
        Response = http::Response<tonic::body::BoxBody>,
    >,
    S::Future: Send + 'static,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let operation = req.uri().path().to_string();
        let mut guard = DurationGuard::new(self.request_duration.clone(), operation);
        let fut = self.inner.call(req);
        Box::pin(async move {
            match fut.await {
                Ok(resp) => {
                    let http_status = resp.status();
                    let header_status = grpc_status_label_from_headers(resp.headers());
                    let (parts, body) = resp.into_parts();
                    if let Some(ref st) = header_status {
                        if body.is_end_stream() {
                            guard.observe(st);
                            return Ok(http::Response::from_parts(parts, body));
                        }
                    }
                    let wrapped = tonic::body::BoxBody::new(DurationResponseBody {
                        inner: body,
                        guard,
                        header_status,
                        http_status,
                    });
                    Ok(http::Response::from_parts(parts, wrapped))
                }
                Err(err) => {
                    let status =
                        mimir_distributor::distributor::ingester_client_status_label(Some(&err));
                    let label = if status == "Unknown" {
                        "Unavailable"
                    } else {
                        status.as_str()
                    };
                    guard.observe(label);
                    Err(err)
                }
            }
        })
    }
}

pub(crate) type InstrumentedIngesterChannel =
    GrpcDurationChannel<GrpcCompressionChannel<GrpcTransferBytesChannel<Channel>>>;

pub(crate) async fn connect_instrumented_ingester_channel(
    settings: &GrpcClientSettings,
    address: &str,
    zone: &str,
    metrics: Option<&IngesterClientMetrics>,
) -> Result<InstrumentedIngesterChannel, String> {
    if address.starts_with("https://") && !settings.tls_enabled {
        return Err(format!(
            "invalid TLS configuration for {address}: https target requires TLS to be enabled; refusing plaintext connection"
        ));
    }
    let clean_addr = address
        .strip_prefix("http://")
        .or_else(|| address.strip_prefix("https://"))
        .unwrap_or(address);
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{clean_addr}"))
        .map_err(|e| format!("invalid gRPC endpoint {address}: {e}"))?;
    let endpoint = settings.apply_to_endpoint(endpoint);
    let base_connector = settings
        .connector()
        .map_err(|e| format!("invalid TLS configuration for {address}: {e}"))?;
    let transferred = metrics
        .and_then(|m| m.transferred_bytes.as_ref())
        .map(|cv| cv.with_label_values(&[zone]));
    let counting_connector = H2HeaderCountingConnector {
        inner: base_connector,
        counter: transferred.clone(),
    };
    let channel = endpoint
        .connect_with_connector(counting_connector)
        .await
        .map_err(|e| format_transport_error_chain(&e))?;
    let request_duration = metrics.and_then(|m| m.request_duration.clone());
    let transfer = GrpcTransferBytesChannel::new(channel, transferred);
    let compressed = GrpcCompressionChannel::new(
        transfer,
        &settings.grpc_compression,
        settings.max_recv_msg_size,
        settings.max_send_msg_size,
    );
    Ok(GrpcDurationChannel::new(compressed, request_duration))
}
pub(crate) struct GrpcIngesterQueryClient {
    client: mimir_proto::ingesterpb::ingester_client::IngesterClient<InstrumentedIngesterChannel>,
    cluster_label: String,
    addr: String,
    default_timeout: Option<Duration>,
    #[cfg(test)]
    tracing_override: Option<Arc<TracingRuntime>>,
}

impl GrpcIngesterQueryClient {
    fn from_instrumented_channel(
        channel: InstrumentedIngesterChannel,
        cluster_label: String,
        addr: String,
        default_timeout: Option<Duration>,
    ) -> Self {
        let client = mimir_proto::ingesterpb::ingester_client::IngesterClient::new(channel)
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Self {
            client,
            cluster_label,
            addr,
            default_timeout,
            #[cfg(test)]
            tracing_override: None,
        }
    }

    #[cfg(test)]
    fn new(
        channel: Channel,
        settings: &GrpcClientSettings,
        cluster_label: String,
        addr: String,
        default_timeout: Option<Duration>,
    ) -> Self {
        Self::from_instrumented_channel(
            uninstrumented_ingester_channel(channel, settings),
            cluster_label,
            addr,
            default_timeout,
        )
    }

    fn build_request<T>(
        &self,
        message: T,
        user: &str,
        ctx: &RingContext,
        full_method: &'static str,
    ) -> Result<(tonic::Request<T>, Option<IngesterClientSpan>), QueryError> {
        #[cfg(test)]
        let rt_ref = self
            .tracing_override
            .as_deref()
            .or_else(|| global_tracing());
        #[cfg(not(test))]
        let rt_ref = global_tracing();
        request_with_user_and_tracing(
            message,
            user,
            ctx,
            &self.cluster_label,
            self.default_timeout,
            full_method,
            &self.addr,
            rt_ref,
            #[cfg(test)]
            self.tracing_override.clone(),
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/QueryStream")?;
            match until_done(ctx, client.query_stream_raw(request)).await {
                Ok(r) => Ok(Box::new(TracedQueryStreamClient::new(
                    r.into_inner(),
                    ctx.clone(),
                    span,
                )) as Box<dyn QueryStreamClient>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/QueryExemplars")?;
            let res = until_done(ctx, client.query_exemplars(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/LabelValues")?;
            let res = until_done(ctx, client.label_values(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/LabelNames")?;
            let res = until_done(ctx, client.label_names(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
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
            finish_client_span(span, &res, ctx);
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/MetricsMetadata")?;
            let res = until_done(ctx, client.metrics_metadata(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
            res
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>>
    {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/LabelNamesAndValues")?;
            match until_done(ctx, client.label_names_and_values(request)).await {
                Ok(r) => Ok(Box::new(GrpcResponseStream {
                    inner: r.into_inner(),
                    ctx: ctx.clone(),
                    span,
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>>
    {
        let req = req.clone();
        Box::pin(async move {
            let mut client = self.client.clone();
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/LabelValuesCardinality")?;
            match until_done(ctx, client.label_values_cardinality(request)).await {
                Ok(r) => Ok(Box::new(GrpcResponseStream {
                    inner: r.into_inner(),
                    ctx: ctx.clone(),
                    span,
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/ActiveSeries")?;
            match until_done(ctx, client.active_series(request)).await {
                Ok(r) => Ok(Box::new(GrpcResponseStream {
                    inner: r.into_inner(),
                    ctx: ctx.clone(),
                    span,
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/SearchLabelNames")?;
            match until_done(ctx, client.search_label_names(request)).await {
                Ok(r) => Ok(Box::new(GrpcResponseStream {
                    inner: r.into_inner(),
                    ctx: ctx.clone(),
                    span,
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/SearchLabelValues")?;
            match until_done(ctx, client.search_label_values(request)).await {
                Ok(r) => Ok(Box::new(GrpcResponseStream {
                    inner: r.into_inner(),
                    ctx: ctx.clone(),
                    span,
                }) as Box<dyn ResponseStream<_>>),
                Err(err) => {
                    if let Some(span) = span {
                        span.finish(query_error_grpc_code(&err, ctx));
                    }
                    Err(err)
                }
            }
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/UserStats")?;
            let res = until_done(ctx, client.user_stats(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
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
            let (request, span) =
                self.build_request(req, user_id, ctx, "/cortex.Ingester/AllUserStats")?;
            let res = until_done(ctx, client.all_user_stats(request))
                .await
                .map(|r| r.into_inner());
            finish_client_span(span, &res, ctx);
            res
        })
    }
}

/// Executes a `/grpc.health.v1.Health/Check` probe with org `"0"`, configured cluster label,
/// client tracing, and a local + wire `timeout` bounding readiness, send, and response decode,
/// matching Go `dskit/ring/client/pool.go:305-318` + `pkg/ingester/client/client.go:45-66`.
pub(crate) async fn grpc_health_check<S>(
    channel: S,
    timeout: Duration,
    cluster_label: &str,
    server_addr: &str,
) -> Result<(), String>
where
    S: tonic::client::GrpcService<tonic::body::BoxBody> + Send + 'static,
    S::Error: Into<tonic::codegen::StdError> + std::fmt::Display,
    S::ResponseBody: hyper::body::Body<Data = Bytes> + Send + 'static,
    <S::ResponseBody as hyper::body::Body>::Error: Into<tonic::codegen::StdError> + Send,
    S::Future: Send,
{
    grpc_health_check_with_runtime(
        channel,
        timeout,
        cluster_label,
        server_addr,
        global_tracing(),
        #[cfg(test)]
        None,
    )
    .await
}

async fn grpc_health_check_with_runtime<S>(
    channel: S,
    timeout: Duration,
    cluster_label: &str,
    server_addr: &str,
    runtime: Option<&TracingRuntime>,
    #[cfg(test)] runtime_override: Option<Arc<TracingRuntime>>,
) -> Result<(), String>
where
    S: tonic::client::GrpcService<tonic::body::BoxBody> + Send + 'static,
    S::Error: Into<tonic::codegen::StdError> + std::fmt::Display,
    S::ResponseBody: hyper::body::Body<Data = Bytes> + Send + 'static,
    <S::ResponseBody as hyper::body::Body>::Error: Into<tonic::codegen::StdError> + Send,
    S::Future: Send,
{
    const METHOD: &str = "/grpc.health.v1.Health/Check";
    let mut req = tonic::Request::new(crate::grpc::HealthCheckRequest {
        service: String::new(),
    });
    req.metadata_mut().insert(
        LOWER_ORG_ID_HEADER_NAME,
        tonic::metadata::MetadataValue::from_static("0"),
    );
    if !cluster_label.is_empty() {
        if let Ok(v) = tonic::metadata::MetadataValue::try_from(cluster_label) {
            req.metadata_mut()
                .insert(CLUSTER_VALIDATION_LABEL_MD_KEY, v);
        }
    }
    let span = if let Some(rt) = runtime.filter(|t| t.enabled) {
        let parent = current_propagation_context().unwrap_or_default();
        let (span_ctx, parent_span_id) = start_client_span_context_with_runtime(rt, &parent);
        for (key, value) in span_ctx.inject_headers(&rt.propagators) {
            if let Ok(val) = tonic::metadata::MetadataValue::try_from(value.as_str()) {
                req.metadata_mut().insert(key, val);
            }
        }
        (span_ctx.is_sampled() && rt.exporter.is_some()).then(|| {
            IngesterClientSpan::new(IngesterClientSpanInner {
                service_name: rt.service_name.clone(),
                span_ctx,
                parent_span_id,
                full_method: METHOD,
                server_addr: server_addr.to_string(),
                start_ns: now_unix_nanos(),
                #[cfg(test)]
                runtime_override,
            })
        })
    } else {
        None
    };

    if timeout.is_zero() {
        if let Some(span) = span {
            span.finish(tonic::Code::DeadlineExceeded as i32);
        }
        return Err("health check timed out: context deadline exceeded".to_string());
    }

    let deadline = Instant::now() + timeout;
    let outcome = tokio::time::timeout(timeout, async move {
        let mut client = tonic::client::Grpc::new(channel);
        client.ready().await.map_err(|e| {
            tonic::Status::unavailable(format!("health check client not ready: {e}"))
        })?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(tonic::Status::deadline_exceeded(
                "context deadline exceeded",
            ));
        }
        req.set_timeout(remaining);
        let codec = tonic::codec::ProstCodec::<
            crate::grpc::HealthCheckRequest,
            crate::grpc::HealthCheckResponse,
        >::default();
        let resp = client
            .unary(req, http::uri::PathAndQuery::from_static(METHOD), codec)
            .await?
            .into_inner();
        Ok(resp)
    })
    .await;

    match outcome {
        Ok(Ok(resp)) => {
            if let Some(span) = span {
                span.finish(0);
            }
            if resp.status != 1 {
                return Err(format!("failing healthcheck status: {}", resp.status));
            }
            Ok(())
        }
        Ok(Err(status)) => {
            let code = tonic_status_grpc_code(&status);
            if let Some(span) = span {
                span.finish(code);
            }
            if code == tonic::Code::DeadlineExceeded as i32 {
                Err("health check timed out: context deadline exceeded".to_string())
            } else {
                Err(status.to_string())
            }
        }
        Err(_) => {
            if let Some(span) = span {
                span.finish(tonic::Code::DeadlineExceeded as i32);
            }
            Err("health check timed out: context deadline exceeded".to_string())
        }
    }
}

#[derive(Clone, Debug)]
pub struct IngesterPoolHealthConfig {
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
    generation: u64,
    client: Arc<dyn IngesterQueryClient>,
    channel: InstrumentedIngesterChannel,
    first_failed_health_check: Option<Instant>,
}

pub(crate) struct GrpcIngesterQueryPool {
    settings: GrpcClientSettings,
    cluster_label: String,
    default_timeout: Option<Duration>,
    next_generation: std::sync::atomic::AtomicU64,
    metrics: parking_lot::Mutex<Option<IngesterClientMetrics>>,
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
        initial_connection_window_size: g.initial_connection_window_size.0.min(u32::MAX as u64)
            as u32,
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
            default_timeout: None,
            next_generation: std::sync::atomic::AtomicU64::new(1),
            metrics: parking_lot::Mutex::new(None),
            clients: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn with_default_timeout(mut self, timeout: Duration) -> Self {
        self.default_timeout = (!timeout.is_zero()).then_some(timeout);
        self
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.clients.lock().len()
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_cleanup_iteration(
        clients: &Arc<parking_lot::Mutex<HashMap<String, PooledQueryClient>>>,
        cluster_label: &str,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        cfg: &IngesterPoolHealthConfig,
        logger: &dyn Logger,
        client_metrics: Option<&IngesterClientMetrics>,
    ) {
        if let Ok(active_addrs) = discovery() {
            let mut removed_stale = Vec::new();
            {
                let mut guard = clients.lock();
                guard.retain(|addr, _| {
                    if active_addrs.iter().any(|a| a == addr) {
                        true
                    } else {
                        removed_stale.push(addr.clone());
                        false
                    }
                });
            }
            for addr in removed_stale {
                if let Some(metrics) = client_metrics {
                    metrics.tracker().unregister(&addr);
                }
                logger.log(
                    LogLevel::Info,
                    &[("msg", "removing stale client"), ("addr", addr.as_str())],
                );
            }
        }
        if !cfg.health_check_enabled {
            return;
        }
        let snapshot: Vec<(String, u64, InstrumentedIngesterChannel)> = clients
            .lock()
            .iter()
            .map(|(addr, entry)| (addr.clone(), entry.generation, entry.channel.clone()))
            .collect();
        if snapshot.is_empty() {
            return;
        }
        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_HEALTH_CHECKS));
        let mut futs = futures::stream::FuturesUnordered::new();
        for (addr, generation, channel) in snapshot {
            let sem = Arc::clone(&sem);
            let timeout = cfg.health_check_timeout;
            let label = cluster_label.to_string();
            futs.push(async move {
                let _permit = sem.acquire_owned().await.ok();
                let res = grpc_health_check(channel, timeout, &label, &addr).await;
                (addr, generation, res)
            });
        }
        use futures::StreamExt as _;
        while let Some((addr, generation, res)) = futs.next().await {
            let evicted_reason = {
                let mut guard = clients.lock();
                let Some(entry) = guard.get_mut(&addr) else {
                    continue;
                };
                if entry.generation != generation {
                    continue;
                }
                match res {
                    Ok(()) => {
                        entry.first_failed_health_check = None;
                        None
                    }
                    Err(err) => {
                        let first_failed = *entry
                            .first_failed_health_check
                            .get_or_insert_with(Instant::now);
                        if first_failed.elapsed() >= cfg.health_check_grace_period {
                            guard.remove(&addr);
                            if let Some(metrics) = client_metrics {
                                metrics.tracker().unregister(&addr);
                            }
                            Some(err)
                        } else {
                            None
                        }
                    }
                }
            };
            if let Some(reason) = evicted_reason {
                logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "removing ingester failing healthcheck"),
                        ("addr", addr.as_str()),
                        ("reason", reason.as_str()),
                    ],
                );
            }
        }
    }

    pub(crate) async fn run_cleanup_once(
        &self,
        discovery: &(dyn Fn() -> Result<Vec<String>, String> + Send + Sync),
        cfg: &IngesterPoolHealthConfig,
        logger: &dyn Logger,
    ) {
        let metrics = self.metrics.lock().clone();
        Self::run_cleanup_iteration(
            &self.clients,
            &self.cluster_label,
            discovery,
            cfg,
            logger,
            metrics.as_ref(),
        )
        .await;
    }
}

impl IngesterClientPool for GrpcIngesterQueryPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let addr = instance.addr.clone();
        let zone = instance.zone.clone();
        let existing = self
            .clients
            .lock()
            .get(&addr)
            .map(|e| Arc::clone(&e.client));
        Box::pin(async move {
            if let Some(client) = existing {
                return Ok(client);
            }
            let metrics = self.metrics.lock().clone();
            let channel = connect_instrumented_ingester_channel(
                &self.settings,
                &addr,
                &zone,
                metrics.as_ref(),
            )
            .await
            .map_err(QueryError::message)?;
            let client: Arc<dyn IngesterQueryClient> =
                Arc::new(GrpcIngesterQueryClient::from_instrumented_channel(
                    channel.clone(),
                    self.cluster_label.clone(),
                    addr.clone(),
                    self.default_timeout,
                ));
            let mut guard = self.clients.lock();
            if let Some(existing) = guard.get(&addr) {
                return Ok(Arc::clone(&existing.client));
            }
            let generation = self
                .next_generation
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            guard.insert(
                addr.clone(),
                PooledQueryClient {
                    generation,
                    client: Arc::clone(&client),
                    channel,
                    first_failed_health_check: None,
                },
            );
            drop(guard);
            if let Some(metrics) = self.metrics.lock().as_ref() {
                metrics.tracker().register(&addr);
            }
            Ok(client)
        })
    }

    fn attach_client_metrics(&self, metrics: IngesterClientMetrics) -> bool {
        let previous = self.metrics.lock().replace(metrics);
        if let Some(previous) = previous {
            for addr in self.clients.lock().keys() {
                previous.tracker().unregister(addr);
            }
        }
        self.clients.lock().clear();
        true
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

        let bare = request_with_user(
            UserStatsRequest::default(),
            "team",
            &RingContext::background(),
            "",
        )
        .unwrap();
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
        assert_eq!(
            err.to_string(),
            "rpc error: code = ResourceExhausted desc = too busy"
        );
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

    #[tokio::test]
    async fn ingester_rpc_propagates_deadline_client_span_stream_trailers_and_cancel_codes() {
        use mimir_common::tracing::{PropagatorSet, SamplerKind, SpanAttrValue};
        use mimir_proto::ingesterpb::ingester_server::{Ingester, IngesterServer};
        use tokio_stream::wrappers::ReceiverStream;

        // 0 = EOF after 1 batch, 1 = INTERNAL trailer after 1 batch, 2 = stall after 1 batch
        struct CaptureIngester {
            last_md: Arc<parking_lot::Mutex<HashMap<String, String>>>,
            stall_user_stats: Arc<std::sync::atomic::AtomicBool>,
            search_mode: Arc<std::sync::atomic::AtomicU8>,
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

        #[tonic::async_trait]
        impl Ingester for CaptureIngester {
            type QueryStreamStream =
                ReceiverStream<Result<ingesterpb::QueryStreamResponse, tonic::Status>>;
            type LabelNamesAndValuesStream =
                ReceiverStream<Result<LabelNamesAndValuesResponse, tonic::Status>>;
            type LabelValuesCardinalityStream =
                ReceiverStream<Result<LabelValuesCardinalityResponse, tonic::Status>>;
            type ActiveSeriesStream = ReceiverStream<Result<ActiveSeriesResponse, tonic::Status>>;
            type SearchLabelNamesStream = ReceiverStream<Result<SearchResultBatch, tonic::Status>>;
            type SearchLabelValuesStream = ReceiverStream<Result<SearchResultBatch, tonic::Status>>;

            async fn push(
                &self,
                _r: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
            ) -> Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn query_stream(
                &self,
                r: tonic::Request<QueryRequest>,
            ) -> Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
                *self.last_md.lock() = md_to_map(r.metadata());
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                tokio::spawn(async move {
                    let _ = tx
                        .send(Ok(ingesterpb::QueryStreamResponse::default()))
                        .await;
                    let _ = tx.send(Err(tonic::Status::internal("trailer boom"))).await;
                });
                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }
            async fn query_exemplars(
                &self,
                _r: tonic::Request<ExemplarQueryRequest>,
            ) -> Result<tonic::Response<ExemplarQueryResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_values(
                &self,
                _r: tonic::Request<LabelValuesRequest>,
            ) -> Result<tonic::Response<LabelValuesResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_names(
                &self,
                _r: tonic::Request<LabelNamesRequest>,
            ) -> Result<tonic::Response<LabelNamesResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn user_stats(
                &self,
                r: tonic::Request<UserStatsRequest>,
            ) -> Result<tonic::Response<UserStatsResponse>, tonic::Status> {
                *self.last_md.lock() = md_to_map(r.metadata());
                if self
                    .stall_user_stats
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                Ok(tonic::Response::new(UserStatsResponse::default()))
            }
            async fn all_user_stats(
                &self,
                _r: tonic::Request<UserStatsRequest>,
            ) -> Result<tonic::Response<UsersStatsResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn metrics_for_label_matchers(
                &self,
                _r: tonic::Request<MetricsForLabelMatchersRequest>,
            ) -> Result<tonic::Response<MetricsForLabelMatchersResponse>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn metrics_metadata(
                &self,
                _r: tonic::Request<MetricsMetadataRequest>,
            ) -> Result<tonic::Response<MetricsMetadataResponse>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_names_and_values(
                &self,
                _r: tonic::Request<LabelNamesAndValuesRequest>,
            ) -> Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn label_values_cardinality(
                &self,
                _r: tonic::Request<LabelValuesCardinalityRequest>,
            ) -> Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status>
            {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn active_series(
                &self,
                _r: tonic::Request<ActiveSeriesRequest>,
            ) -> Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
            async fn search_label_names(
                &self,
                r: tonic::Request<ingesterpb::SearchLabelNamesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
                *self.last_md.lock() = md_to_map(r.metadata());
                let mode = self.search_mode.load(std::sync::atomic::Ordering::Acquire);
                let (tx, rx) = tokio::sync::mpsc::channel(4);
                tokio::spawn(async move {
                    let _ = tx.send(Ok(SearchResultBatch::default())).await;
                    match mode {
                        0 => {}
                        1 => {
                            let _ = tx
                                .send(Err(tonic::Status::internal("meta stream boom")))
                                .await;
                        }
                        _ => {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                    }
                });
                Ok(tonic::Response::new(ReceiverStream::new(rx)))
            }
            async fn search_label_values(
                &self,
                _r: tonic::Request<ingesterpb::SearchLabelValuesRequest>,
            ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
                Err(tonic::Status::unimplemented("unused"))
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let last_md = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let stall = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let search_mode = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let svc = IngesterServer::new(CaptureIngester {
            last_md: Arc::clone(&last_md),
            stall_user_stats: Arc::clone(&stall),
            search_mode: Arc::clone(&search_mode),
        });
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });

        let settings = GrpcClientSettings::default();
        let ch = settings
            .connect(&addr.to_string())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = GrpcIngesterQueryClient::new(
            ch.clone(),
            &settings,
            "prod".to_string(),
            addr.to_string(),
            None,
        );
        client.tracing_override = Some(Arc::clone(&rt));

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

        // 1. Unary UserStats with explicit 42s deadline, empty tenant "", single replica:
        let ctx_single = mimir_ring::ring::replication_set::context_with_available_replicas(
            &RingContext::background(),
            1,
        );
        let (ctx_dl, _cancel) = ctx_single.with_timeout(Duration::from_secs(42));
        mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .user_stats(&ctx_dl, "", &UserStatsRequest::default())
                .await
                .unwrap();
        })
        .await;
        let md1 = last_md.lock().clone();
        assert_eq!(md1.get("x-scope-orgid").map(String::as_str), Some(""));
        assert_eq!(
            md1.get("__only_replica__").map(String::as_str),
            Some("true")
        );
        assert_eq!(md1.get("x-cluster").map(String::as_str), Some("prod"));
        let to1 = parse_grpc_timeout(md1.get("grpc-timeout").expect("explicit deadline"));
        assert!(
            to1 >= Duration::from_secs(35) && to1 <= Duration::from_secs(43),
            "expected ~42s deadline, got {to1:?}"
        );
        let wire_tp1 =
            mimir_common::tracing::parse_traceparent(md1.get("traceparent").unwrap()).unwrap();
        assert_eq!(wire_tp1.trace_id, parent_tc.trace_id);
        assert_ne!(wire_tp1.span_id, parent_tc.span_id);
        let wire_utid1 = mimir_common::tracing::parse_uber_trace_id(
            md1.get("uber-trace-id")
                .expect("Jaeger uber-trace-id must be forwarded"),
        )
        .unwrap();
        assert_eq!(wire_utid1.trace_id, parent_tc.trace_id);
        assert_eq!(wire_utid1.span_id, wire_tp1.span_id);
        assert!(wire_utid1.sampled);
        assert_eq!(
            md1.get("tracestate").map(String::as_str),
            Some("vendor=ing")
        );
        assert_eq!(md1.get("baggage").map(String::as_str), Some("region=west"));
        let s1 = spans.lock()[0].clone();
        assert_eq!(s1.span_id, wire_tp1.span_id);
        assert_eq!(s1.parent_span_id, Some(parent_tc.span_id));
        assert_eq!(s1.name, "cortex.Ingester/UserStats");
        assert_eq!(s1.trace_state(), Some("vendor=ing"));
        assert!(!s1.status_error);

        // 1b. Timeout precedence (F15): cap < ctx, ctx < cap, and cap alone.
        let mut capped_client = GrpcIngesterQueryClient::new(
            ch.clone(),
            &settings,
            "prod".to_string(),
            addr.to_string(),
            Some(Duration::from_secs(12)),
        );
        capped_client.tracing_override = Some(Arc::clone(&rt));
        let (ctx_50s, _c1) = RingContext::background().with_timeout(Duration::from_secs(50));
        capped_client
            .user_stats(&ctx_50s, "t", &UserStatsRequest::default())
            .await
            .unwrap();
        let to_cap_wins = parse_grpc_timeout(last_md.lock().get("grpc-timeout").unwrap());
        assert!(
            to_cap_wins >= Duration::from_secs(9) && to_cap_wins <= Duration::from_secs(13),
            "cap (12s) must beat longer ctx (50s), got {to_cap_wins:?}"
        );
        let (ctx_4s, _c2) = RingContext::background().with_timeout(Duration::from_secs(4));
        capped_client
            .user_stats(&ctx_4s, "t", &UserStatsRequest::default())
            .await
            .unwrap();
        let to_ctx_wins = parse_grpc_timeout(last_md.lock().get("grpc-timeout").unwrap());
        assert!(
            to_ctx_wins >= Duration::from_secs(2) && to_ctx_wins <= Duration::from_secs(5),
            "shorter ctx (4s) must beat cap (12s), got {to_ctx_wins:?}"
        );
        capped_client
            .user_stats(
                &RingContext::background(),
                "t",
                &UserStatsRequest::default(),
            )
            .await
            .unwrap();
        let to_cap_only = parse_grpc_timeout(last_md.lock().get("grpc-timeout").unwrap());
        assert!(
            to_cap_only >= Duration::from_secs(9) && to_cap_only <= Duration::from_secs(13),
            "cap alone (12s) must apply when ctx is unbounded, got {to_cap_only:?}"
        );
        spans.lock().clear();
        spans.lock().push(s1);

        // 2. Streaming QueryStream (unbounded -> no grpc-timeout) sends 1 batch then INTERNAL trailer:
        let mut qstream = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .query_stream(
                    &RingContext::background(),
                    "tenant-a",
                    &QueryRequest::default(),
                )
                .await
                .unwrap()
        })
        .await;
        assert_eq!(
            spans.lock().len(),
            1,
            "QueryStream CLIENT span must NOT end when headers arrive"
        );
        let md2 = last_md.lock().clone();
        assert!(
            !md2.contains_key("grpc-timeout"),
            "unbounded call must not invent grpc-timeout"
        );
        assert!(!md2.contains_key("__only_replica__"));
        let wire_tp2 =
            mimir_common::tracing::parse_traceparent(md2.get("traceparent").unwrap()).unwrap();
        assert!(
            qstream.recv().await.unwrap().is_some(),
            "first batch arrives"
        );
        assert_eq!(spans.lock().len(), 1, "span stays open after first batch");
        assert!(
            qstream.recv().await.is_err(),
            "trailer INTERNAL error arrives"
        );
        let s2 = spans.lock()[1].clone();
        assert_eq!(s2.span_id, wire_tp2.span_id);
        assert_eq!(s2.name, "cortex.Ingester/QueryStream");
        assert!(s2.status_error);
        assert!(s2.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("INTERNAL".to_string())
        }));

        // 3. Local RingContext cancellation exports CANCELLED (not UNKNOWN), and expiry exports DEADLINE_EXCEEDED!
        stall.store(true, std::sync::atomic::Ordering::Release);
        let (ctx_cancel, cancel_fn) = RingContext::background().with_cancel();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            cancel_fn.cancel(None);
        });
        let err_cancel = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .user_stats(&ctx_cancel, "t", &UserStatsRequest::default())
                .await
                .unwrap_err()
        })
        .await;
        cancel_task.await.unwrap();
        assert!(err_cancel.is_canceled());
        let s3 = spans.lock()[2].clone();
        assert!(s3.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));

        let (ctx_exp, _cancel_exp) =
            RingContext::background().with_timeout(Duration::from_millis(30));
        let err_exp = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .user_stats(&ctx_exp, "t", &UserStatsRequest::default())
                .await
                .unwrap_err()
        })
        .await;
        assert!(err_exp.is_canceled());
        let s4 = spans.lock()[3].clone();
        assert!(s4.attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("DEADLINE_EXCEEDED".to_string())
        }));

        // 4. F17: Exercise GrpcResponseStream (SearchLabelNames metadata stream) across
        // EOF (OK), trailer error (INTERNAL), canceled read (CANCELLED), and early drop (CANCELLED)!
        spans.lock().clear();
        // 4a. Normal EOF -> OK
        search_mode.store(0, std::sync::atomic::Ordering::Release);
        let mut ms_ok = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .search_label_names(
                    &RingContext::background(),
                    "t",
                    &ingesterpb::SearchLabelNamesRequest::default(),
                )
                .await
                .unwrap()
        })
        .await;
        assert_eq!(
            spans.lock().len(),
            0,
            "GrpcResponseStream span must stay open at headers"
        );
        assert!(ms_ok.recv().await.unwrap().is_some());
        assert_eq!(spans.lock().len(), 0);
        assert!(ms_ok.recv().await.unwrap().is_none());
        assert_eq!(spans.lock().len(), 1);
        assert_eq!(spans.lock()[0].name, "cortex.Ingester/SearchLabelNames");
        assert!(!spans.lock()[0].status_error);

        // 4b. Trailer INTERNAL error -> INTERNAL
        search_mode.store(1, std::sync::atomic::Ordering::Release);
        let mut ms_err = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .search_label_names(
                    &RingContext::background(),
                    "t",
                    &ingesterpb::SearchLabelNamesRequest::default(),
                )
                .await
                .unwrap()
        })
        .await;
        assert!(ms_err.recv().await.unwrap().is_some());
        assert!(ms_err.recv().await.is_err());
        assert_eq!(spans.lock().len(), 2);
        assert!(spans.lock()[1].status_error);
        assert!(spans.lock()[1].attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("INTERNAL".to_string())
        }));

        // 4c. Canceled read -> CANCELLED
        search_mode.store(2, std::sync::atomic::Ordering::Release);
        let (ms_ctx, ms_cancel) = RingContext::background().with_cancel();
        let mut ms_canceled = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .search_label_names(
                    &ms_ctx,
                    "t",
                    &ingesterpb::SearchLabelNamesRequest::default(),
                )
                .await
                .unwrap()
        })
        .await;
        assert!(ms_canceled.recv().await.unwrap().is_some());
        let cancel_bg = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            ms_cancel.cancel(None);
        });
        assert!(ms_canceled.recv().await.unwrap_err().is_canceled());
        cancel_bg.await.unwrap();
        assert_eq!(spans.lock().len(), 3);
        assert!(spans.lock()[2].attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));

        // 4d. Early drop -> CANCELLED
        let mut ms_drop = mimir_common::tracing::with_trace_context(parent_tc.clone(), async {
            client
                .search_label_names(
                    &RingContext::background(),
                    "t",
                    &ingesterpb::SearchLabelNamesRequest::default(),
                )
                .await
                .unwrap()
        })
        .await;
        assert!(ms_drop.recv().await.unwrap().is_some());
        assert_eq!(spans.lock().len(), 3);
        drop(ms_drop);
        assert_eq!(spans.lock().len(), 4);
        assert!(spans.lock()[3].attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));

        srv.abort();
    }

    #[tokio::test]
    async fn ingester_query_pool_health_checks_metadata_grace_replacement_and_stale_eviction() {
        use http_body_util::BodyExt as _;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        type CapturedHealthReq = Arc<parking_lot::Mutex<Option<(String, HashMap<String, String>)>>>;
        type ProbeBarrier =
            Arc<parking_lot::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>>;

        #[derive(Clone)]
        struct CaptureHealthSvc {
            serving: Arc<AtomicBool>,
            calls: Arc<AtomicUsize>,
            last_req: CapturedHealthReq,
            barrier: ProbeBarrier,
        }

        impl tower::Service<http::Request<tonic::body::BoxBody>> for CaptureHealthSvc {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
            >;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
                let serving = Arc::clone(&self.serving);
                let calls = Arc::clone(&self.calls);
                let last_req = Arc::clone(&self.last_req);
                let barrier = self.barrier.lock().take();
                Box::pin(async move {
                    assert_eq!(
                        req.uri().path(),
                        "/grpc.health.v1.Health/Check",
                        "health check must target exact /grpc.health.v1.Health/Check path"
                    );
                    let mut md = HashMap::new();
                    for (k, v) in req.headers() {
                        if let Ok(s) = v.to_str() {
                            md.insert(k.as_str().to_string(), s.to_string());
                        }
                    }
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    assert!(body.len() >= 5, "missing gRPC frame header");
                    let compressed = body[0];
                    let frame_len =
                        u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
                    assert_eq!(body.len(), 5 + frame_len, "gRPC frame length mismatch");
                    let raw_payload: Vec<u8> = if compressed == 1
                        && md.get("grpc-encoding").map(String::as_str) == Some("gzip")
                    {
                        use std::io::Read as _;
                        let mut dec = flate2::read::GzDecoder::new(&body[5..]);
                        let mut out = Vec::new();
                        dec.read_to_end(&mut out).expect("valid gzip health frame");
                        out
                    } else {
                        assert_eq!(compressed, 0, "unexpected compressed flag without gzip");
                        body[5..].to_vec()
                    };
                    let decoded: crate::grpc::HealthCheckRequest =
                        prost::Message::decode(raw_payload.as_slice())
                            .expect("valid HealthCheckRequest protobuf");
                    *last_req.lock() = Some((decoded.service, md));
                    calls.fetch_add(1, Ordering::AcqRel);
                    if let Some((started, release)) = barrier {
                        started.notify_one();
                        release.notified().await;
                    }
                    let status_val = if serving.load(Ordering::Acquire) {
                        1
                    } else {
                        2
                    };
                    let resp_msg = crate::grpc::HealthCheckResponse { status: status_val };
                    let mut payload = Vec::new();
                    prost::Message::encode(&resp_msg, &mut payload).unwrap();
                    let mut framed = Vec::with_capacity(5 + payload.len());
                    framed.push(0);
                    framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                    framed.extend_from_slice(&payload);
                    Ok(http::Response::builder()
                        .status(200)
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "0")
                        .body(tonic::body::boxed(http_body_util::Full::new(
                            bytes::Bytes::from(framed),
                        )))
                        .unwrap())
                })
            }
        }

        impl tonic::server::NamedService for CaptureHealthSvc {
            const NAME: &'static str = "grpc.health.v1.Health";
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let serving = Arc::new(AtomicBool::new(true));
        let calls = Arc::new(AtomicUsize::new(0));
        let last_req = Arc::new(parking_lot::Mutex::new(None));
        let barrier = Arc::new(parking_lot::Mutex::new(None));
        let svc = CaptureHealthSvc {
            serving: Arc::clone(&serving),
            calls: Arc::clone(&calls),
            last_req: Arc::clone(&last_req),
            barrier: Arc::clone(&barrier),
        };
        let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
        let srv = tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        // Verify grpc_health_check_with_runtime sends org=0, x-cluster, grpc-timeout, traceparent, and exports span.
        let spans = Arc::new(parking_lot::Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&spans);
        let rt = Arc::new(TracingRuntime {
            enabled: true,
            service_name: "mimir-querier".to_string(),
            propagators: mimir_common::tracing::PropagatorSet::default(),
            sampler: mimir_common::tracing::SamplerKind::AlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().push(s))),
        });
        use mimir_common::tracing::SpanAttrValue;
        let settings = GrpcClientSettings {
            grpc_compression: "gzip".to_string(),
            ..Default::default()
        };
        let raw_ch = settings
            .connect(&addr.to_string())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let ch = crate::grpc::CustomCompressionChannel::new(
            raw_ch,
            &settings.grpc_compression,
            settings.max_recv_msg_size,
            settings.max_send_msg_size,
        );
        // Zero timeout fails locally with ZERO peer calls and records DEADLINE_EXCEEDED span (F18).
        assert!(grpc_health_check_with_runtime(
            ch.clone(),
            Duration::ZERO,
            "prod",
            &addr.to_string(),
            Some(&rt),
            Some(Arc::clone(&rt)),
        )
        .await
        .is_err());
        assert_eq!(
            calls.load(Ordering::Acquire),
            0,
            "zero-budget health check must not hit peer"
        );
        assert!(spans.lock()[0].attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("DEADLINE_EXCEEDED".to_string())
        }));

        // Positive timeout bounds a stalled peer and exports DEADLINE_EXCEEDED (F18).
        let to_started = Arc::new(tokio::sync::Notify::new());
        let to_release = Arc::new(tokio::sync::Notify::new());
        *barrier.lock() = Some((Arc::clone(&to_started), Arc::clone(&to_release)));
        let err_to = grpc_health_check_with_runtime(
            ch.clone(),
            Duration::from_millis(80),
            "prod",
            &addr.to_string(),
            Some(&rt),
            Some(Arc::clone(&rt)),
        )
        .await
        .expect_err("stalled health check must expire at positive budget");
        assert!(err_to.contains("deadline exceeded"), "{err_to}");
        assert!(spans.lock().last().unwrap().attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("DEADLINE_EXCEEDED".to_string())
        }));
        to_release.notify_one();

        // Aborted health check future exports CANCELLED span (F12).
        let cancel_started = Arc::new(tokio::sync::Notify::new());
        let cancel_release = Arc::new(tokio::sync::Notify::new());
        *barrier.lock() = Some((Arc::clone(&cancel_started), Arc::clone(&cancel_release)));
        let spans_before = spans.lock().len();
        let ch_c = ch.clone();
        let rt_c = Arc::clone(&rt);
        let addr_s = addr.to_string();
        let abort_task = tokio::spawn(async move {
            let _ = grpc_health_check_with_runtime(
                ch_c,
                Duration::from_secs(10),
                "prod",
                &addr_s,
                Some(&rt_c),
                Some(Arc::clone(&rt_c)),
            )
            .await;
        });
        tokio::time::timeout(Duration::from_secs(2), cancel_started.notified())
            .await
            .expect("aborted health probe must reach peer");
        abort_task.abort();
        let _ = abort_task.await;
        assert_eq!(spans.lock().len(), spans_before + 1);
        assert!(spans.lock().last().unwrap().attributes.iter().any(|a| {
            a.key == "rpc.response.status_code"
                && a.value == SpanAttrValue::String("CANCELLED".to_string())
        }));
        cancel_release.notify_one();

        // Successful probe runs over configured gzip transport, emits bounded timeout + matching span.
        grpc_health_check_with_runtime(
            ch.clone(),
            Duration::from_secs(2),
            "prod",
            &addr.to_string(),
            Some(&rt),
            Some(Arc::clone(&rt)),
        )
        .await
        .unwrap();
        let (service_name, md) = last_req.lock().clone().expect("captured Health/Check");
        assert_eq!(service_name, "");
        assert_eq!(md.get("x-scope-orgid").map(String::as_str), Some("0"));
        assert_eq!(md.get("x-cluster").map(String::as_str), Some("prod"));
        assert_eq!(md.get("grpc-encoding").map(String::as_str), Some("gzip"));
        let wire_to = parse_grpc_timeout(md.get("grpc-timeout").expect("grpc-timeout"));
        assert!(wire_to <= Duration::from_secs(2) && wire_to >= Duration::from_millis(500));
        let wire_tp =
            mimir_common::tracing::parse_traceparent(md.get("traceparent").unwrap()).unwrap();
        let ok_span = spans.lock().last().unwrap().clone();
        assert_eq!(ok_span.name, "grpc.health.v1.Health/Check");
        assert_eq!(ok_span.span_id, wire_tp.span_id);
        assert!(!ok_span.status_error);

        // Pool grace period test: fail -> recover resets clock -> sustained failure past grace evicts!
        let mut ing_cfg = mimir_config::IngesterClientConfig::default();
        ing_cfg.grpc_client_config.cluster_validation.label = "prod".to_string();
        let pool = Arc::new(GrpcIngesterQueryPool::new(&ing_cfg).unwrap());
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
            health_check_grace_period: Duration::from_millis(120),
        };
        let addr_str = addr.to_string();
        let disc_active = move || Ok(vec![addr_str.clone()]);

        // First failure inside grace period must NOT evict.
        serving.store(false, Ordering::Release);
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        assert!(pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .first_failed_health_check
            .is_some());

        // Recovery clears failure timer.
        serving.store(true, Ordering::Release);
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        assert!(pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .first_failed_health_check
            .is_none());

        // Sustained failure past grace evicts.
        serving.store(false, Ordering::Release);
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert_eq!(pool.len(), 1);
        tokio::time::sleep(Duration::from_millis(140)).await;
        pool.run_cleanup_once(&disc_active, &cfg, &logger).await;
        assert_eq!(pool.len(), 0);

        // Stale probe behind barrier must NOT evict a replacement client at the same address!
        let _old = pool.get_client_for_instance(&inst).await.unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        *barrier.lock() = Some((Arc::clone(&started), Arc::clone(&release)));
        serving.store(false, Ordering::Release);
        let cfg_zero = IngesterPoolHealthConfig {
            health_check_grace_period: Duration::ZERO,
            ..cfg.clone()
        };
        let pool_c = Arc::clone(&pool);
        let addr_c = addr.to_string();
        let clean_task = tokio::spawn(async move {
            let logger = mimir_common::logging::LogSink::new(
                mimir_common::logging::LogFormat::Logfmt,
                mimir_common::logging::LogLevel::Error,
                Box::new(std::io::sink()),
            );
            let disc = move || Ok(vec![addr_c.clone()]);
            pool_c.run_cleanup_once(&disc, &cfg_zero, &logger).await;
        });
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .expect("stale probe must reach barrier");
        let old_gen = pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .generation;
        // Evict old entry via real discovery removal, then reacquire through normal pool API (F19)!
        let cfg_evict = IngesterPoolHealthConfig {
            health_check_enabled: false,
            ..cfg.clone()
        };
        let disc_empty_evict = || Ok(Vec::new());
        pool.run_cleanup_once(&disc_empty_evict, &cfg_evict, &logger)
            .await;
        assert_eq!(pool.len(), 0);
        let _reacquired = pool.get_client_for_instance(&inst).await.unwrap();
        let replacement_gen = pool
            .clients
            .lock()
            .get(&addr.to_string())
            .unwrap()
            .generation;
        assert_ne!(
            replacement_gen, old_gen,
            "reacquisition must allocate fresh generation"
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), clean_task)
            .await
            .expect("stale cleanup task must complete")
            .unwrap();
        {
            let guard = pool.clients.lock();
            let entry = guard
                .get(&addr.to_string())
                .expect("reacquired client must survive stale probe failure");
            assert_eq!(entry.generation, replacement_gen);
            assert!(entry.first_failed_health_check.is_none());
        }

        // Disappear from discovery -> stale eviction even with health checks disabled.
        let cfg_no_hc = IngesterPoolHealthConfig {
            health_check_enabled: false,
            ..cfg
        };
        let disc_empty = || Ok(Vec::new());
        pool.run_cleanup_once(&disc_empty, &cfg_no_hc, &logger)
            .await;
        assert_eq!(pool.len(), 0);

        srv.abort();
    }

    struct StubIngesterServer {
        stream_gate: tokio::sync::watch::Receiver<bool>,
        pre_header_reached: Arc<tokio::sync::Notify>,
        pre_header_gate: tokio::sync::watch::Receiver<bool>,
    }

    #[tonic::async_trait]
    impl mimir_proto::ingesterpb::ingester_server::Ingester for StubIngesterServer {
        type QueryStreamStream = tokio_stream::wrappers::ReceiverStream<
            Result<ingesterpb::QueryStreamResponse, tonic::Status>,
        >;
        type LabelNamesAndValuesStream = tokio_stream::wrappers::ReceiverStream<
            Result<LabelNamesAndValuesResponse, tonic::Status>,
        >;
        type LabelValuesCardinalityStream = tokio_stream::wrappers::ReceiverStream<
            Result<LabelValuesCardinalityResponse, tonic::Status>,
        >;
        type ActiveSeriesStream =
            tokio_stream::wrappers::ReceiverStream<Result<ActiveSeriesResponse, tonic::Status>>;
        type SearchLabelNamesStream =
            tokio_stream::wrappers::ReceiverStream<Result<SearchResultBatch, tonic::Status>>;
        type SearchLabelValuesStream =
            tokio_stream::wrappers::ReceiverStream<Result<SearchResultBatch, tonic::Status>>;

        async fn push(
            &self,
            _req: tonic::Request<mimir_proto::cortexpb::WriteRequest>,
        ) -> Result<tonic::Response<mimir_proto::cortexpb::WriteResponse>, tonic::Status> {
            Ok(tonic::Response::new(
                mimir_proto::cortexpb::WriteResponse::default(),
            ))
        }

        async fn query_stream(
            &self,
            _req: tonic::Request<QueryRequest>,
        ) -> Result<tonic::Response<Self::QueryStreamStream>, tonic::Status> {
            let mut gate = self.stream_gate.clone();
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(ingesterpb::QueryStreamResponse::default()))
                    .await;
                let _ = gate.wait_for(|v| *v).await;
            });
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }

        async fn query_exemplars(
            &self,
            _req: tonic::Request<ExemplarQueryRequest>,
        ) -> Result<tonic::Response<ExemplarQueryResponse>, tonic::Status> {
            Ok(tonic::Response::new(ExemplarQueryResponse::default()))
        }

        async fn label_values(
            &self,
            _req: tonic::Request<LabelValuesRequest>,
        ) -> Result<tonic::Response<LabelValuesResponse>, tonic::Status> {
            Err(tonic::Status::unavailable("ingester unavailable"))
        }

        async fn label_names(
            &self,
            _req: tonic::Request<LabelNamesRequest>,
        ) -> Result<tonic::Response<LabelNamesResponse>, tonic::Status> {
            Ok(tonic::Response::new(LabelNamesResponse {
                label_names: vec!["__name__".to_string(), "job".to_string()],
            }))
        }

        async fn user_stats(
            &self,
            _req: tonic::Request<UserStatsRequest>,
        ) -> Result<tonic::Response<UserStatsResponse>, tonic::Status> {
            // Withhold response headers until the test releases pre_header_gate so cancellation
            // happens strictly BEFORE response headers are sent.
            self.pre_header_reached.notify_waiters();
            let mut gate = self.pre_header_gate.clone();
            let _ = gate.wait_for(|v| *v).await;
            Ok(tonic::Response::new(UserStatsResponse::default()))
        }

        async fn all_user_stats(
            &self,
            _req: tonic::Request<UserStatsRequest>,
        ) -> Result<tonic::Response<UsersStatsResponse>, tonic::Status> {
            Ok(tonic::Response::new(UsersStatsResponse::default()))
        }

        async fn metrics_for_label_matchers(
            &self,
            _req: tonic::Request<MetricsForLabelMatchersRequest>,
        ) -> Result<tonic::Response<MetricsForLabelMatchersResponse>, tonic::Status> {
            Ok(tonic::Response::new(
                MetricsForLabelMatchersResponse::default(),
            ))
        }

        async fn metrics_metadata(
            &self,
            _req: tonic::Request<MetricsMetadataRequest>,
        ) -> Result<tonic::Response<MetricsMetadataResponse>, tonic::Status> {
            Ok(tonic::Response::new(MetricsMetadataResponse::default()))
        }

        async fn label_names_and_values(
            &self,
            _req: tonic::Request<LabelNamesAndValuesRequest>,
        ) -> Result<tonic::Response<Self::LabelNamesAndValuesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }

        async fn label_values_cardinality(
            &self,
            _req: tonic::Request<LabelValuesCardinalityRequest>,
        ) -> Result<tonic::Response<Self::LabelValuesCardinalityStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }

        async fn active_series(
            &self,
            _req: tonic::Request<ActiveSeriesRequest>,
        ) -> Result<tonic::Response<Self::ActiveSeriesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }

        async fn search_label_names(
            &self,
            _req: tonic::Request<ingesterpb::SearchLabelNamesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }

        async fn search_label_values(
            &self,
            _req: tonic::Request<ingesterpb::SearchLabelValuesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
    }

    #[derive(Default)]
    struct WireOracleStats {
        out_data_bytes: std::sync::atomic::AtomicUsize,
        in_header_bytes: std::sync::atomic::AtomicUsize,
        in_data_bytes: std::sync::atomic::AtomicUsize,
        in_header_frames: parking_lot::Mutex<Vec<usize>>,
    }

    impl WireOracleStats {
        fn total_go_wire_bytes(&self) -> usize {
            self.out_data_bytes
                .load(std::sync::atomic::Ordering::SeqCst)
                + self
                    .in_header_bytes
                    .load(std::sync::atomic::Ordering::SeqCst)
                + self.in_data_bytes.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// Transparent raw-TCP HTTP/2 proxy that independently parses HTTP/2 frames on the wire in
    /// both directions to compute the exact Go `grpcstats/bytes_tracker.go` oracle:
    /// `OutPayload (c2s DATA) + InHeader (s2c HEADERS) + InPayload (s2c DATA) + InTrailer (s2c HEADERS)`.
    async fn spawn_h2_wire_oracle_proxy(
        upstream: std::net::SocketAddr,
    ) -> (
        std::net::SocketAddr,
        Arc<WireOracleStats>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        let stats = Arc::new(WireOracleStats::default());
        let stats_c = Arc::clone(&stats);

        let handle = tokio::spawn(async move {
            loop {
                let Ok((client_sock, _)) = listener.accept().await else {
                    break;
                };
                let stats_conn = Arc::clone(&stats_c);
                tokio::spawn(async move {
                    let Ok(server_sock) = tokio::net::TcpStream::connect(upstream).await else {
                        return;
                    };
                    let (mut cr, mut cw) = client_sock.into_split();
                    let (mut sr, mut sw) = server_sock.into_split();

                    let stats_c2s = Arc::clone(&stats_conn);
                    let c2s = tokio::spawn(async move {
                        // Skip 24-byte HTTP/2 client connection preface.
                        let mut preface = [0u8; 24];
                        if cr.read_exact(&mut preface).await.is_err() {
                            return;
                        }
                        if sw.write_all(&preface).await.is_err() {
                            return;
                        }
                        let mut hdr = [0u8; 9];
                        while cr.read_exact(&mut hdr).await.is_ok() {
                            let len = ((hdr[0] as usize) << 16)
                                | ((hdr[1] as usize) << 8)
                                | (hdr[2] as usize);
                            let ftype = hdr[3];
                            let mut payload = vec![0u8; len];
                            if cr.read_exact(&mut payload).await.is_err() {
                                break;
                            }
                            if ftype == 0x00 && len > 0 {
                                stats_c2s
                                    .out_data_bytes
                                    .fetch_add(len, std::sync::atomic::Ordering::SeqCst);
                            }
                            if sw.write_all(&hdr).await.is_err()
                                || sw.write_all(&payload).await.is_err()
                            {
                                break;
                            }
                        }
                    });

                    let stats_s2c = Arc::clone(&stats_conn);
                    let s2c = tokio::spawn(async move {
                        let mut hdr = [0u8; 9];
                        while sr.read_exact(&mut hdr).await.is_ok() {
                            let len = ((hdr[0] as usize) << 16)
                                | ((hdr[1] as usize) << 8)
                                | (hdr[2] as usize);
                            let ftype = hdr[3];
                            let mut payload = vec![0u8; len];
                            if sr.read_exact(&mut payload).await.is_err() {
                                break;
                            }
                            if ftype == 0x01 && len > 0 {
                                stats_s2c
                                    .in_header_bytes
                                    .fetch_add(len, std::sync::atomic::Ordering::SeqCst);
                                stats_s2c.in_header_frames.lock().push(len);
                            } else if ftype == 0x00 && len > 0 {
                                stats_s2c
                                    .in_data_bytes
                                    .fetch_add(len, std::sync::atomic::Ordering::SeqCst);
                            }
                            if cw.write_all(&hdr).await.is_err()
                                || cw.write_all(&payload).await.is_err()
                            {
                                break;
                            }
                        }
                    });

                    let _ = tokio::join!(c2s, s2c);
                });
            }
        });

        (proxy_addr, stats, handle)
    }

    /// Minimal test push pool wired directly to `connect_instrumented_ingester_channel` (mirroring
    /// the production push pool contract) so compressed Push, pre-send failure, and single duration
    /// observation are verified end-to-end through `Distributor`.
    struct TestInstrumentedPushPool {
        settings: GrpcClientSettings,
        metrics: parking_lot::Mutex<Option<IngesterClientMetrics>>,
        clients: parking_lot::Mutex<
            HashMap<String, Arc<dyn mimir_distributor::distributor::IngesterPushClient>>,
        >,
    }

    struct TestInstrumentedPushClient {
        client:
            mimir_proto::ingesterpb::ingester_client::IngesterClient<InstrumentedIngesterChannel>,
    }

    impl mimir_distributor::distributor::IngesterPushClient for TestInstrumentedPushClient {
        fn push<'a>(
            &'a self,
            _ctx: &'a RingContext,
            user_id: &'a str,
            req: &'a mimir_proto::cortexpb::WriteRequest,
            _metadata: &'a tonic::metadata::MetadataMap,
        ) -> BoxFuture<
            'a,
            Result<
                mimir_proto::cortexpb::WriteResponse,
                mimir_ring::ring::replication_set_tracker::BoxDynError,
            >,
        > {
            let mut client = self.client.clone();
            let mut grpc_req = tonic::Request::new(req.clone());
            if let Ok(val) = user_id.parse() {
                grpc_req
                    .metadata_mut()
                    .insert(LOWER_ORG_ID_HEADER_NAME, val);
            }
            Box::pin(async move {
                client
                    .push(grpc_req)
                    .await
                    .map(|r| r.into_inner())
                    .map_err(|status| {
                        Arc::new(status) as mimir_ring::ring::replication_set_tracker::BoxDynError
                    })
            })
        }
    }

    impl mimir_distributor::distributor::IngesterPushPool for TestInstrumentedPushPool {
        fn get_client_for_instance<'a>(
            &'a self,
            instance: &'a InstanceDesc,
        ) -> BoxFuture<
            'a,
            Result<
                Arc<dyn mimir_distributor::distributor::IngesterPushClient>,
                mimir_ring::ring::replication_set_tracker::BoxDynError,
            >,
        > {
            let addr = instance.addr.clone();
            let zone = instance.zone.clone();
            let existing = self.clients.lock().get(&addr).cloned();
            Box::pin(async move {
                if let Some(c) = existing {
                    return Ok(c);
                }
                let metrics = self.metrics.lock().clone();
                let chan = connect_instrumented_ingester_channel(
                    &self.settings,
                    &addr,
                    &zone,
                    metrics.as_ref(),
                )
                .await
                .map_err(|e| {
                    Arc::new(std::io::Error::other(e))
                        as mimir_ring::ring::replication_set_tracker::BoxDynError
                })?;
                let client: Arc<dyn mimir_distributor::distributor::IngesterPushClient> =
                    Arc::new(TestInstrumentedPushClient {
                        client: mimir_proto::ingesterpb::ingester_client::IngesterClient::new(chan)
                            .max_decoding_message_size(usize::MAX)
                            .max_encoding_message_size(usize::MAX),
                    });
                self.clients.lock().insert(addr, Arc::clone(&client));
                Ok(client)
            })
        }

        fn attach_client_metrics(&self, metrics: IngesterClientMetrics) -> bool {
            *self.metrics.lock() = Some(metrics);
            self.clients.lock().clear();
            true
        }
    }

    #[tokio::test]
    async fn ingester_client_transport_instruments_unary_streaming_compressed_and_presend_failures()
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
        let pre_header_reached = Arc::new(tokio::sync::Notify::new());
        let (_pre_hdr_tx, pre_hdr_rx) = tokio::sync::watch::channel(false);
        let svc =
            mimir_proto::ingesterpb::ingester_server::IngesterServer::new(StubIngesterServer {
                stream_gate: gate_rx,
                pre_header_reached: Arc::clone(&pre_header_reached),
                pre_header_gate: pre_hdr_rx,
            })
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
            .send_compressed(tonic::codec::CompressionEncoding::Gzip);

        let srv = tokio::spawn(async move {
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
            let _ = tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let (query_proxy_addr, query_oracle, query_proxy) = spawn_h2_wire_oracle_proxy(addr).await;
        let (push_proxy_addr, push_oracle, push_proxy) = spawn_h2_wire_oracle_proxy(addr).await;

        let reg = prometheus::Registry::new();
        let hist = prometheus::HistogramVec::new(
            prometheus::HistogramOpts::new(
                "cortex_ingester_client_request_duration_seconds",
                "Time spent doing Ingester requests.",
            ),
            &["operation", "status_code"],
        )
        .unwrap();
        let bytes_counter = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "cortex_ingester_client_transferred_bytes_total",
                "Total bytes transferred to/from the ingester.",
            ),
            &["ingester_zone"],
        )
        .unwrap();
        reg.register(Box::new(hist.clone())).unwrap();
        reg.register(Box::new(bytes_counter.clone())).unwrap();

        let metrics = IngesterClientMetrics {
            request_duration: Some(hist.clone()),
            transferred_bytes: Some(bytes_counter.clone()),
            ingester_clients: None,
            ingester_client_tracker: Default::default(),
        };

        let mut cfg = mimir_config::IngesterClientConfig::default();
        cfg.grpc_client_config.grpc_compression = "gzip".to_string();
        cfg.grpc_client_config.max_send_msg_size = 64 * 1024;
        cfg.grpc_client_config.max_recv_msg_size = 64 * 1024;

        let pool = GrpcIngesterQueryPool::new(&cfg).unwrap();
        assert!(pool.attach_client_metrics(metrics.clone()));
        let inst = InstanceDesc {
            addr: query_proxy_addr.to_string(),
            zone: "zone-a".to_string(),
            ..Default::default()
        };
        let client = pool.get_client_for_instance(&inst).await.unwrap();
        let ctx = RingContext::background();

        // 1. Repeated identical Unary OK RPCs (LabelNames) on the SAME reused HTTP/2 connection:
        //    assert EXACT wire-byte equality with the raw-TCP HTTP/2 oracle AND verify HPACK makes
        //    the second call's response HEADERS wire length strictly smaller than the first!
        let names1 = client
            .label_names(&ctx, "t1", &LabelNamesRequest::default())
            .await
            .unwrap();
        assert_eq!(names1.label_names, vec!["__name__", "job"]);
        let delta1_counter = bytes_counter.with_label_values(&["zone-a"]).get() as usize;
        let delta1_oracle = query_oracle.total_go_wire_bytes();
        assert_eq!(
            delta1_counter, delta1_oracle,
            "first LabelNames counter ({delta1_counter}) must equal exact HTTP/2 wire oracle ({delta1_oracle})"
        );
        let hdrs_after_call1 = query_oracle
            .in_header_bytes
            .load(std::sync::atomic::Ordering::SeqCst);

        let names2 = client
            .label_names(&ctx, "t1", &LabelNamesRequest::default())
            .await
            .unwrap();
        assert_eq!(names2.label_names, vec!["__name__", "job"]);
        let after_call2_counter = bytes_counter.with_label_values(&["zone-a"]).get() as usize;
        let after_call2_oracle = query_oracle.total_go_wire_bytes();
        let delta2_counter = after_call2_counter - delta1_counter;
        let delta2_oracle = after_call2_oracle - delta1_oracle;
        assert_eq!(
            delta2_counter, delta2_oracle,
            "second LabelNames counter delta ({delta2_counter}) must equal exact HTTP/2 wire oracle ({delta2_oracle})"
        );
        let hdrs_call2 = query_oracle
            .in_header_bytes
            .load(std::sync::atomic::Ordering::SeqCst)
            - hdrs_after_call1;
        assert!(
            hdrs_call2 < hdrs_after_call1,
            "reused HTTP/2 connection HPACK should shrink 2nd response headers ({hdrs_call2} < {hdrs_after_call1})"
        );
        assert!(
            delta2_counter < delta1_counter,
            "2nd identical LabelNames wire delta ({delta2_counter}) must reflect HPACK savings vs 1st ({delta1_counter})"
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/LabelNames", "OK"])
                .get_sample_count(),
            2
        );

        // 2. Unary error RPC (LabelValues -> Unavailable) records Unavailable status and exact wire bytes.
        let err = client
            .label_values(&ctx, "t1", &LabelValuesRequest::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Unavailable"));
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/LabelValues", "Unavailable"])
                .get_sample_count(),
            1
        );
        assert_eq!(
            bytes_counter.with_label_values(&["zone-a"]).get() as usize,
            query_oracle.total_go_wire_bytes()
        );

        // 3. Pre-header cancellation (F2): cancel RingContext while server withholds response headers!
        //    RAII DurationGuard MUST still observe (operation, "Canceled") once.
        let (cancel_ctx, cancel_fn) = ctx.with_cancel();
        let reached_fut = pre_header_reached.notified();
        tokio::pin!(reached_fut);
        reached_fut.as_mut().enable();
        let client_cancel = Arc::clone(&client);
        let cancel_task = tokio::spawn(async move {
            client_cancel
                .user_stats(&cancel_ctx, "t1", &UserStatsRequest::default())
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), reached_fut)
            .await
            .expect("server never received UserStats before pre-header cancel");
        cancel_fn.cancel(None);
        let cancel_res = tokio::time::timeout(std::time::Duration::from_secs(3), cancel_task)
            .await
            .expect("canceled UserStats call timed out")
            .unwrap();
        assert!(
            cancel_res.is_err(),
            "canceled UserStats must return an error"
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/UserStats", "Canceled"])
                .get_sample_count(),
            1,
            "canceling RPC before response headers MUST still record Canceled duration"
        );

        // 4. Streaming RPC (QueryStream) observes duration at stream completion, NOT while open,
        //    with bounded timeouts around every event (F29).
        let mut stream = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            client.query_stream(&ctx, "t1", &QueryRequest::default()),
        )
        .await
        .expect("QueryStream open timed out")
        .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), stream.recv())
                .await
                .expect("QueryStream first item timed out (possible buffering until EOF)")
                .unwrap()
                .is_some()
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/QueryStream", "OK"])
                .get_sample_count(),
            0,
            "QueryStream duration must not be observed before stream completes"
        );
        gate_tx.send(true).unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), stream.recv())
                .await
                .expect("QueryStream EOF timed out")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/QueryStream", "OK"])
                .get_sample_count(),
            1,
            "QueryStream duration must be observed on stream completion"
        );

        // Early drop of an open QueryStream before EOF must observe Canceled once.
        let (early_tx, early_rx) = tokio::sync::watch::channel(false);
        let _keep_tx = early_tx;
        let early_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let early_addr = early_listener.local_addr().unwrap();
        let early_svc =
            mimir_proto::ingesterpb::ingester_server::IngesterServer::new(StubIngesterServer {
                stream_gate: early_rx,
                pre_header_reached: Arc::new(tokio::sync::Notify::new()),
                pre_header_gate: tokio::sync::watch::channel(false).1,
            })
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip)
            .send_compressed(tonic::codec::CompressionEncoding::Gzip);
        let early_srv = tokio::spawn(async move {
            let incoming = tokio_stream::wrappers::TcpListenerStream::new(early_listener);
            let _ = tonic::transport::Server::builder()
                .add_service(early_svc)
                .serve_with_incoming(incoming)
                .await;
        });
        let early_inst = InstanceDesc {
            addr: early_addr.to_string(),
            zone: "zone-early".to_string(),
            ..Default::default()
        };
        let early_client = pool.get_client_for_instance(&early_inst).await.unwrap();
        let mut early_stream = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            early_client.query_stream(&ctx, "t1", &QueryRequest::default()),
        )
        .await
        .expect("early-drop QueryStream open timed out")
        .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), early_stream.recv())
                .await
                .expect("early-drop QueryStream first item timed out")
                .unwrap()
                .is_some()
        );
        drop(early_stream);
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/QueryStream", "Canceled"])
                .get_sample_count(),
            1,
            "early drop of QueryStream must observe Canceled once"
        );
        early_srv.abort();

        // 5. Compressed Push & pre-send failure through IngesterPushPool -> exact HTTP/2 wire
        //    oracle equality for zone-b (F3 + F4)!
        let (mut push_settings, _) = ingester_client_settings(&cfg).unwrap();
        push_settings.max_send_msg_size = 8 * 1024;
        let push_pool = TestInstrumentedPushPool {
            settings: push_settings,
            metrics: parking_lot::Mutex::new(None),
            clients: parking_lot::Mutex::new(HashMap::new()),
        };
        assert!(
            mimir_distributor::distributor::IngesterPushPool::attach_client_metrics(
                &push_pool,
                metrics.clone(),
            )
        );
        let push_inst = InstanceDesc {
            addr: push_proxy_addr.to_string(),
            zone: "zone-b".to_string(),
            ..Default::default()
        };
        let push_client =
            mimir_distributor::distributor::IngesterPushPool::get_client_for_instance(
                &push_pool, &push_inst,
            )
            .await
            .unwrap();

        let big_val = "A".repeat(4000);
        let req = mimir_proto::cortexpb::WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![
                    mimir_proto::cortexpb::LabelPair::from_static("__name__", "m"),
                    mimir_proto::cortexpb::LabelPair {
                        name: Bytes::from_static(b"big"),
                        value: Bytes::from(big_val.into_bytes()),
                    },
                ],
                samples: vec![mimir_proto::cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let uncompressed_len = prost::Message::encoded_len(&req);
        let empty_md = tonic::metadata::MetadataMap::new();
        push_client.push(&ctx, "t1", &req, &empty_md).await.unwrap();
        let compressed_wire_bytes = bytes_counter.with_label_values(&["zone-b"]).get() as usize;
        let push_oracle_bytes = push_oracle.total_go_wire_bytes();
        assert_eq!(
            compressed_wire_bytes, push_oracle_bytes,
            "compressed Push transferred bytes ({compressed_wire_bytes}) must match exact HTTP/2 wire oracle ({push_oracle_bytes})"
        );
        assert!(
            push_oracle.out_data_bytes.load(std::sync::atomic::Ordering::SeqCst) > 5
                && compressed_wire_bytes < uncompressed_len / 2,
            "compressed Push must include real compressed request DATA bytes and stay << uncompressed ({uncompressed_len})"
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/Push", "OK"])
                .get_sample_count(),
            1
        );

        // Oversized Push fails pre-send inside GrpcCompressionChannel -> MUST add 0 wire bytes!
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let incompressible: Vec<u8> = (0..(16 * 1024))
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect();
        let too_big_req = mimir_proto::cortexpb::WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![mimir_proto::cortexpb::LabelPair {
                    name: Bytes::from_static(b"big"),
                    value: Bytes::from(incompressible),
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let before_presend_fail = bytes_counter.with_label_values(&["zone-b"]).get();
        let before_oracle = push_oracle.total_go_wire_bytes();
        let fail_err = push_client
            .push(&ctx, "t1", &too_big_req, &empty_md)
            .await
            .unwrap_err();
        assert!(
            fail_err.to_string().contains("ResourceExhausted")
                || fail_err.to_string().contains("larger than max"),
            "unexpected pre-send error: {fail_err}"
        );
        assert_eq!(
            bytes_counter.with_label_values(&["zone-b"]).get(),
            before_presend_fail,
            "pre-send failure must NOT increment transferred_bytes_total"
        );
        assert_eq!(
            push_oracle.total_go_wire_bytes(),
            before_oracle,
            "pre-send failure must transmit 0 wire bytes"
        );
        assert_eq!(
            hist.with_label_values(&["/cortex.Ingester/Push", "ResourceExhausted"])
                .get_sample_count(),
            1
        );

        query_proxy.abort();
        push_proxy.abort();
        srv.abort();
    }
}
