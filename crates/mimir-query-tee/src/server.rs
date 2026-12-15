//! Ported from github.com/grafana/dskit/server/server.go, dskit/middleware/instrument.go,
//! dskit/httpgrpc/server/server.go and net/http/httputil/reverseproxy.go

use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Request, Response, StatusCode};
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Frame};
use mimir_config::ServerConfig;
use mimir_proto::httpgrpcpb::http_server::Http;
use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpRequest, HttpResponse};
use mimir_proto::prost::Message;
use prometheus::Gauge;
use reqwest::Url;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tonic::{Request as TonicRequest, Response as TonicResponse, Status};

use crate::backend::{connection_header_tokens, is_hop_by_hop_or_host};
use crate::config::QueryTeeServerConfig;
use crate::endpoint::{http_error, ProxyEndpoint, ResponseParts};
use crate::router::{
    clean_path, go_escaped_path, make_label_value, Dispatch, Handler, ServerRouter,
};
use crate::server_metrics::{ServerMetrics, StreamTracker};
use crate::trace::{ActiveSpan, TraceOptions};

pub const HTTPGRPC_HANDLE_METHOD: &str = "/httpgrpc.HTTP/Handle";
pub const UNKNOWN_GRPC_METHOD: &str = "unknown";

pub struct PassthroughTarget {
    pub endpoint: Url,
    pub client: reqwest::Client,
}

pub struct ServerState {
    pub router: ServerRouter,
    pub endpoints: Vec<Arc<ProxyEndpoint>>,
    pub passthrough: Option<PassthroughTarget>,
}

pub async fn bind_tcp(address: &str, port: u16) -> std::io::Result<TcpListener> {
    if address.is_empty() {
        match TcpListener::bind(("::", port)).await {
            Ok(listener) => Ok(listener),
            Err(_) => TcpListener::bind(("0.0.0.0", port)).await,
        }
    } else {
        TcpListener::bind((address, port)).await
    }
}

pub fn validate_server_config(cfg: &QueryTeeServerConfig) -> Result<(), String> {
    let defaults = QueryTeeServerConfig::default().server;
    let s: &ServerConfig = &cfg.server;
    let unsupported = |flag: &str, why: &str| -> Result<(), String> {
        Err(format!(
            "unsupported server option {flag}: {why} is not implemented in this port"
        ))
    };
    for (prefix, tls) in [
        ("server.http-tls-", &s.http_tls_config),
        ("server.grpc-tls-", &s.grpc_tls_config),
    ] {
        let set = [
            &tls.cert,
            &tls.key,
            &tls.client_ca,
            &tls.cert_file,
            &tls.key_file,
            &tls.client_auth_type,
            &tls.client_ca_file,
        ]
        .iter()
        .any(|v| !v.is_empty());
        if set {
            return unsupported(&format!("-{prefix}*"), "TLS on the server listeners");
        }
    }
    for (flag, network) in [
        ("-server.http-listen-network", &s.http_listen_network),
        ("-server.grpc-listen-network", &s.grpc_listen_network),
    ] {
        if !["", "tcp", "tcp4", "tcp6"].contains(&network.as_str()) {
            return unsupported(flag, &format!("listen network {network:?}"));
        }
    }
    if s.grpc_listen_conn_limit != 0 {
        return unsupported("-server.grpc-conn-limit", "the gRPC connection limit");
    }
    if s.proxy_protocol_enabled {
        return unsupported("-server.proxy-protocol-enabled", "PROXY protocol");
    }
    if s.http_server_idle_timeout != defaults.http_server_idle_timeout {
        return unsupported(
            "-server.http-idle-timeout",
            "a non-default HTTP idle timeout",
        );
    }
    if s.grpc_server_max_connection_idle != defaults.grpc_server_max_connection_idle {
        return unsupported(
            "-server.grpc.keepalive.max-connection-idle",
            "gRPC max connection idle",
        );
    }
    if s.grpc_server_max_connection_age != defaults.grpc_server_max_connection_age {
        return unsupported(
            "-server.grpc.keepalive.max-connection-age",
            "gRPC max connection age",
        );
    }
    if s.grpc_server_max_connection_age_grace != defaults.grpc_server_max_connection_age_grace {
        return unsupported(
            "-server.grpc.keepalive.max-connection-age-grace",
            "gRPC max connection age grace",
        );
    }
    if s.grpc_server_min_time_between_pings != defaults.grpc_server_min_time_between_pings {
        return unsupported(
            "-server.grpc.keepalive.min-time-between-pings",
            "the gRPC keepalive enforcement policy",
        );
    }
    if s.grpc_server_ping_without_stream_allowed != defaults.grpc_server_ping_without_stream_allowed
    {
        return unsupported(
            "-server.grpc.keepalive.ping-without-stream-allowed",
            "the gRPC keepalive enforcement policy",
        );
    }
    if s.cluster_validation.grpc.enabled || s.cluster_validation.http.protocol.enabled {
        return unsupported(
            "-server.cluster-validation.*.enabled",
            "server-side cluster validation",
        );
    }
    if s.log_request_headers || s.log_source_ips_enabled || s.log_request_at_info_level_enabled {
        return unsupported("-server.log-*", "the dskit request logging middleware");
    }
    Ok(())
}

pub fn text_response(status: StatusCode, content_type: &str, body: &'static str) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn parts_to_response(parts: ResponseParts) -> Response<Body> {
    let mut builder = Response::builder().status(parts.status);
    for (name, value) in &parts.headers {
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from(parts.body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn decoded_path(req: &Request<Body>) -> String {
    percent_encoding::percent_decode_str(req.uri().path())
        .decode_utf8_lossy()
        .into_owned()
}

impl ServerState {
    pub fn route_label(&self, method: &str, path: &str) -> String {
        match self.router.dispatch(method, path) {
            Dispatch::Matched(entry) => make_label_value(&entry.template),
            _ => "other".to_string(),
        }
    }

    pub async fn handle(&self, req: Request<Body>, remote: Option<IpAddr>) -> Response<Body> {
        let path = decoded_path(&req);
        let cleaned = clean_path(&path);
        if cleaned != path {
            let mut location = go_escaped_path(&cleaned);
            if let Some(query) = req.uri().query() {
                location.push('?');
                location.push_str(query);
            }
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::MOVED_PERMANENTLY;
            if let Ok(value) = HeaderValue::from_str(&location) {
                response.headers_mut().insert(header::LOCATION, value);
            }
            return response;
        }
        match self.router.dispatch(req.method().as_str(), &path) {
            Dispatch::Matched(entry) => match entry.handler {
                Handler::Health => Response::new(Body::empty()),
                Handler::Ready => text_response(StatusCode::OK, "text/plain", "ready"),
                Handler::Pprof => text_response(
                    StatusCode::NOT_FOUND,
                    "text/plain",
                    "pprof endpoints are not accessible from the main port, use metrics port instead",
                ),
                Handler::Registered(index) => {
                    let endpoint = self.endpoints[index].clone();
                    let (parts, body) = req.into_parts();
                    let bytes = match body.collect().await {
                        Ok(collected) => collected.to_bytes(),
                        Err(err) => {
                            return parts_to_response(http_error(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                &err.to_string(),
                            ))
                        }
                    };
                    parts_to_response(endpoint.serve(Request::from_parts(parts, bytes)).await)
                }
                Handler::Passthrough => match &self.passthrough {
                    Some(target) => reverse_proxy(target, req, remote).await,
                    None => not_found(),
                },
            },
            Dispatch::MethodNotAllowed => {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::METHOD_NOT_ALLOWED;
                response
            }
            Dispatch::NotFound => not_found(),
        }
    }

    pub async fn handle_http(
        &self,
        metrics: &Arc<ServerMetrics>,
        req: Request<Body>,
        remote: Option<IpAddr>,
        read_deadline: Option<Instant>,
        write_deadline: Option<Instant>,
        trace: &TraceOptions,
    ) -> Result<Response<InstrumentedBody>, tokio::time::error::Elapsed> {
        let method = req.method().as_str().to_string();
        let path = decoded_path(&req);
        let route = self.route_label(&method, &path);
        let span = ActiveSpan::start(trace, &method, &route, &path, req.headers());
        let trace_context = span.as_ref().map(|s| s.context.clone());
        let ws = is_ws_handshake(req.headers());
        metrics
            .inflight_requests
            .with_label_values(&[&method, &route])
            .inc();
        let req_bytes = Arc::new(AtomicU64::new(0));
        let mut metered = Metered {
            metrics: metrics.clone(),
            method,
            route,
            ws,
            start: Instant::now(),
            req_bytes: req_bytes.clone(),
            status: 200,
            written: 0,
            done: false,
            span,
        };
        let req = req.map(|body| {
            Body::new(CountingBody {
                inner: body,
                counter: req_bytes,
                deadline: read_deadline.map(|d| Box::pin(tokio::time::sleep_until(d.into()))),
            })
        });
        let handled = async {
            match write_deadline {
                Some(deadline) => {
                    tokio::time::timeout_at(deadline.into(), self.handle(req, remote)).await
                }
                None => Ok(self.handle(req, remote).await),
            }
        };
        let response = match trace_context {
            Some(context) => mimir_common::tracing::with_trace_context(context, handled).await,
            None => handled.await,
        }?;
        metered.status = response.status().as_u16();
        let (parts, body) = response.into_parts();
        Ok(Response::from_parts(
            parts,
            InstrumentedBody {
                inner: body,
                metered,
                deadline: write_deadline.map(|d| Box::pin(tokio::time::sleep_until(d.into()))),
            },
        ))
    }

    pub async fn handle_grpc(&self, request: HttpRequest) -> Result<HttpResponse, Box<Status>> {
        let mut builder = Request::builder()
            .method(request.method.as_str())
            .uri(request.url.as_str());
        for header in &request.headers {
            let Ok(name) = HeaderName::from_bytes(header.key.as_bytes()) else {
                continue;
            };
            for value in &header.values {
                if let Some(headers) = builder.headers_mut() {
                    if let Ok(value) = HeaderValue::from_str(value) {
                        headers.append(name.clone(), value);
                    }
                }
            }
        }
        let req = builder
            .body(Body::from(request.body.clone()))
            .map_err(|e| Box::new(Status::unknown(e.to_string())))?;
        let response = self.handle(req, None).await;
        let (parts, body) = response.into_parts();
        let body = body
            .collect()
            .await
            .map(|c| c.to_bytes())
            .map_err(|e| Box::new(Status::unknown(e.to_string())))?;
        let mut headers: Vec<HttpGrpcHeader> = Vec::new();
        for name in parts.headers.keys() {
            headers.push(HttpGrpcHeader {
                key: canonical_header_key(name.as_str()),
                values: parts
                    .headers
                    .get_all(name)
                    .iter()
                    .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
                    .collect(),
            });
        }
        let resp = HttpResponse {
            code: i32::from(parts.status.as_u16()),
            headers,
            body,
        };
        if resp.code / 100 == 5 || resp.code / 100 == 4 {
            let message = String::from_utf8_lossy(&resp.body).into_owned();
            return Err(Box::new(
                mimir_proto::grpcutilpb::status_with_http_response(&resp, message),
            ));
        }
        Ok(resp)
    }
}

fn not_found() -> Response<Body> {
    let mut response = text_response(
        StatusCode::NOT_FOUND,
        "text/plain; charset=utf-8",
        "404 page not found\n",
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

fn canonical_header_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut upper = true;
    for ch in key.chars() {
        if upper {
            out.extend(ch.to_uppercase());
        } else {
            out.push(ch);
        }
        upper = ch == '-';
    }
    out
}

fn is_ws_handshake(headers: &HeaderMap) -> bool {
    let upgrade = headers
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if upgrade != "websocket" {
        return false;
    }
    headers
        .get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase()
        .split(',')
        .any(|part| part.trim() == "upgrade")
}

fn single_joining_slash(a: &str, b: &str) -> String {
    match (a.ends_with('/'), b.starts_with('/')) {
        (true, true) => format!("{a}{}", &b[1..]),
        (false, false) => format!("{a}/{b}"),
        _ => format!("{a}{b}"),
    }
}

pub async fn reverse_proxy(
    target: &PassthroughTarget,
    req: Request<Body>,
    remote: Option<IpAddr>,
) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let mut url = target.endpoint.clone();
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_path(&single_joining_slash(
        target.endpoint.path(),
        parts.uri.path(),
    ));
    let target_query = target.endpoint.query().unwrap_or("");
    let request_query = parts.uri.query().unwrap_or("");
    let query = if target_query.is_empty() || request_query.is_empty() {
        format!("{target_query}{request_query}")
    } else {
        format!("{target_query}&{request_query}")
    };
    url.set_query(if query.is_empty() { None } else { Some(&query) });

    let connection_tokens = connection_header_tokens(&parts.headers);
    let mut headers = HeaderMap::new();
    for (name, value) in &parts.headers {
        if (is_hop_by_hop_or_host(name) && name != header::HOST && name != header::CONTENT_LENGTH)
            || connection_tokens.iter().any(|t| t == name.as_str())
        {
            continue;
        }
        headers.append(name.clone(), value.clone());
    }
    if let Some(remote) = remote {
        let mut forwarded: Vec<String> = parts
            .headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .map(str::to_string)
            .collect();
        forwarded.push(remote.to_canonical().to_string());
        if let Ok(value) = HeaderValue::from_str(&forwarded.join(", ")) {
            headers.insert(HeaderName::from_static("x-forwarded-for"), value);
        }
    }
    let mut builder = target
        .client
        .request(parts.method.clone(), url)
        .headers(headers);
    if !body.is_end_stream() {
        builder = builder.body(reqwest::Body::wrap_stream(body.into_data_stream()));
    }
    match builder.send().await {
        Ok(response) => {
            let mut out = Response::builder().status(response.status());
            let response_tokens = connection_header_tokens(response.headers());
            for (name, value) in response.headers() {
                if (is_hop_by_hop_or_host(name)
                    && name != header::HOST
                    && name != header::CONTENT_LENGTH)
                    || response_tokens.iter().any(|t| t == name.as_str())
                {
                    continue;
                }
                out = out.header(name, value);
            }
            out.body(Body::from_stream(response.bytes_stream()))
                .unwrap_or_else(|_| Response::new(Body::empty()))
        }
        Err(_) => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::BAD_GATEWAY;
            response
        }
    }
}

struct Metered {
    metrics: Arc<ServerMetrics>,
    method: String,
    route: String,
    ws: bool,
    start: Instant,
    req_bytes: Arc<AtomicU64>,
    status: u16,
    written: u64,
    done: bool,
    span: Option<ActiveSpan>,
}

impl Metered {
    fn finish(&mut self) {
        if self.done {
            return;
        }
        self.done = true;
        if let Some(span) = self.span.take() {
            span.finish(self.status);
        }
        let m = &self.metrics;
        m.received_message_size
            .with_label_values(&[&self.method, &self.route])
            .observe(self.req_bytes.load(Ordering::Relaxed) as f64);
        m.sent_message_size
            .with_label_values(&[&self.method, &self.route])
            .observe(self.written as f64);
        m.request_duration
            .with_label_values(&[
                &self.method,
                &self.route,
                &self.status.to_string(),
                &self.ws.to_string(),
            ])
            .observe(self.start.elapsed().as_secs_f64());
        m.inflight_requests
            .with_label_values(&[&self.method, &self.route])
            .dec();
    }
}

impl Drop for Metered {
    fn drop(&mut self) {
        self.finish();
    }
}

pub struct InstrumentedBody {
    inner: Body,
    metered: Metered,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl HttpBody for InstrumentedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = &mut *self;
        if let Some(deadline) = this.deadline.as_mut() {
            if deadline.as_mut().poll(cx).is_ready() {
                this.metered.finish();
                return Poll::Ready(Some(Err(axum::Error::new("write timeout"))));
            }
        }
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.metered.written += data.len() as u64;
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(None) => {
                this.metered.finish();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.metered.finish();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct CountingBody {
    inner: Body,
    counter: Arc<AtomicU64>,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl HttpBody for CountingBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let this = &mut *self;
        if let Some(deadline) = this.deadline.as_mut() {
            if deadline.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Some(Err(axum::Error::new("i/o timeout"))));
            }
        }
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled {
            if let Some(data) = frame.data_ref() {
                this.counter.fetch_add(data.len() as u64, Ordering::Relaxed);
            }
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
}

static NEXT_GRPC_CONN_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct GrpcConnInfo {
    pub conn_id: u64,
    pub tcp: tonic::transport::server::TcpConnectInfo,
}

pub struct CountedIo {
    inner: TcpStream,
    gauge: Gauge,
    conn_id: u64,
}

impl CountedIo {
    pub fn new(inner: TcpStream, gauge: Gauge) -> Self {
        gauge.inc();
        Self {
            inner,
            gauge,
            conn_id: NEXT_GRPC_CONN_ID.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl Drop for CountedIo {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

impl AsyncRead for CountedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for CountedIo {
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

impl tonic::transport::server::Connected for CountedIo {
    type ConnectInfo = GrpcConnInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        GrpcConnInfo {
            conn_id: self.conn_id,
            tcp: self.inner.connect_info(),
        }
    }
}

pub struct HttpLoopOptions {
    pub read_timeout: Option<Duration>,
    pub write_timeout: Option<Duration>,
    pub read_header_timeout: Option<Duration>,
    pub graceful_shutdown_timeout: Duration,
    pub trace: TraceOptions,
    pub conn_limit: usize,
}

pub async fn run_http(
    listener: TcpListener,
    state: Arc<ServerState>,
    metrics: Arc<ServerMetrics>,
    opts: HttpLoopOptions,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) {
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    let gauge = metrics.tcp_connections.with_label_values(&["http"]);
    let opts = Arc::new(opts);
    let conn_slots = (opts.conn_limit > 0).then(|| Arc::new(tokio::sync::Semaphore::new(opts.conn_limit)));
    loop {
        let permit = match &conn_slots {
            Some(slots) => tokio::select! {
                permit = slots.clone().acquire_owned() => permit.ok(),
                _ = &mut shutdown => break,
            },
            None => None,
        };
        let (stream, peer) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(pair) => pair,
                Err(_) => continue,
            },
            _ = &mut shutdown => break,
        };
        let _ = stream.set_nodelay(true);
        let io = hyper_util::rt::TokioIo::new(CountedIo::new(stream, gauge.clone()));
        let state = state.clone();
        let metrics = metrics.clone();
        let service_opts = opts.clone();
        let service =
            hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                let state = state.clone();
                let metrics = metrics.clone();
                let opts = service_opts.clone();
                async move {
                    let start = Instant::now();
                    let read_deadline = opts.read_timeout.map(|d| start + d);
                    let write_deadline = opts.write_timeout.map(|d| start + d);
                    state
                        .handle_http(
                            &metrics,
                            req.map(Body::new),
                            Some(peer.ip()),
                            read_deadline,
                            write_deadline,
                            &opts.trace,
                        )
                        .await
                }
            });
        let mut builder =
            hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
        if let Some(timeout) = opts.read_header_timeout {
            builder
                .http1()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(timeout);
        }
        let connection = builder
            .serve_connection_with_upgrades(io, service)
            .into_owned();
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            let _permit = permit;
            let _ = connection.await;
        });
    }
    drop(listener);
    let _ = tokio::time::timeout(opts.graceful_shutdown_timeout, graceful.shutdown()).await;
}

pub struct GrpcService {
    pub state: Arc<ServerState>,
    pub metrics: Arc<ServerMetrics>,
    pub stats_tracking: bool,
}

struct GrpcInflightGuard {
    inflight: Option<Gauge>,
    stream: Option<(Arc<StreamTracker>, u64)>,
}

impl Drop for GrpcInflightGuard {
    fn drop(&mut self) {
        if let Some((tracker, conn_id)) = self.stream.take() {
            tracker.close_stream(conn_id);
        }
        if let Some(inflight) = self.inflight.take() {
            inflight.dec();
        }
    }
}

struct TrackedGrpcBody {
    inner: tonic::body::BoxBody,
    guard: Option<GrpcInflightGuard>,
}

impl HttpBody for TrackedGrpcBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        if matches!(polled, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
            self.guard.take();
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// Wraps a tonic gRPC service so inflight-request and per-connection stream tracking
/// spans the entire RPC lifetime (from stream open before unary request decoding through
/// response body completion, decode rejection, or client cancellation), matching Go's
/// gRPC server stats handler (dskit/middleware/grpc_stats.go).
#[derive(Clone)]
pub struct GrpcStatsService<S> {
    inner: S,
    metrics: Arc<ServerMetrics>,
    stats_tracking: bool,
}

impl<S> GrpcStatsService<S> {
    pub fn new(inner: S, metrics: Arc<ServerMetrics>, stats_tracking: bool) -> Self {
        Self {
            inner,
            metrics,
            stats_tracking,
        }
    }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for GrpcStatsService<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for GrpcStatsService<S>
where
    S: tower::Service<
            http::Request<tonic::body::BoxBody>,
            Response = http::Response<tonic::body::BoxBody>,
        > + Send
        + 'static,
    S::Error: Send + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let guard = if self.stats_tracking {
            let conn_id = req
                .extensions()
                .get::<GrpcConnInfo>()
                .map(|info| info.conn_id)
                .unwrap_or(0);
            let method = if req.uri().path() == HTTPGRPC_HANDLE_METHOD {
                HTTPGRPC_HANDLE_METHOD
            } else {
                UNKNOWN_GRPC_METHOD
            };
            let inflight = self
                .metrics
                .inflight_requests
                .with_label_values(&["gRPC", method]);
            inflight.inc();
            let stream = self.metrics.grpc_stream_tracker.as_ref().map(|tracker| {
                tracker.open_stream(conn_id);
                (Arc::clone(tracker), conn_id)
            });
            Some(GrpcInflightGuard {
                inflight: Some(inflight),
                stream,
            })
        } else {
            None
        };
        let fut = self.inner.call(req);
        Box::pin(async move {
            let resp = fut.await?;
            match guard {
                Some(guard) => Ok(resp.map(|body| {
                    tonic::body::BoxBody::new(TrackedGrpcBody {
                        inner: body,
                        guard: Some(guard),
                    })
                })),
                None => Ok(resp),
            }
        })
    }
}

#[tonic::async_trait]
impl Http for GrpcService {
    async fn handle(
        &self,
        request: TonicRequest<HttpRequest>,
    ) -> Result<TonicResponse<HttpResponse>, Status> {
        let request = request.into_inner();
        let m = &self.metrics;
        let labels = ["gRPC", HTTPGRPC_HANDLE_METHOD];
        let start = Instant::now();
        if self.stats_tracking {
            m.received_message_size
                .with_label_values(&labels)
                .observe(request.encoded_len() as f64);
        }
        let result = self.state.handle_grpc(request).await;
        if self.stats_tracking {
            if let Ok(resp) = &result {
                m.sent_message_size
                    .with_label_values(&labels)
                    .observe(resp.encoded_len() as f64);
            }
        }
        let status_label = match &result {
            Ok(_) => "OK".to_string(),
            Err(status) => mimir_proto::grpcutilpb::extract_http_response(status.as_ref())
                .map(|r| r.code.to_string())
                .unwrap_or_else(|| format!("{:?}", status.code())),
        };
        m.request_duration
            .with_label_values(&["gRPC", HTTPGRPC_HANDLE_METHOD, &status_label, "false"])
            .observe(start.elapsed().as_secs_f64());
        result.map(TonicResponse::new).map_err(|status| *status)
    }
}
