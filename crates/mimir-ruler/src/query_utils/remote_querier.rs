//! Remote query-frontend transport.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/remotequerier.go.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use prost::Message;

use crate::query::{QueryResult, RuleQueryable, RuleSeries};
use crate::query_utils::rule_query_consistency::inject_read_consistency_headers;
use crate::query_utils::QueryContext;

pub const FORMAT_JSON: &str = "json";
pub const FORMAT_PROTOBUF: &str = "protobuf";
pub const MIME_TYPE_FORM_POST: &str = "application/x-www-form-urlencoded";
pub const QUERY_RESPONSE_MIME_TYPE: &str = "application/vnd.mimir.queryresponse+protobuf";
pub const MAX_REQUEST_RETRIES: usize = 3;
pub const READ_ENDPOINT_PATH: &str = "/api/v1/read";
pub const QUERY_ENDPOINT_PATH: &str = "/api/v1/query";

/// prompb remote-read messages (prometheus/prompb/remote.proto, types.proto).
pub mod prompb {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ReadRequest {
        #[prost(message, repeated, tag = "1")]
        pub queries: Vec<Query>,
        #[prost(int32, repeated, tag = "2")]
        pub accepted_response_types: Vec<i32>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Query {
        #[prost(int64, tag = "1")]
        pub start_timestamp_ms: i64,
        #[prost(int64, tag = "2")]
        pub end_timestamp_ms: i64,
        #[prost(message, repeated, tag = "3")]
        pub matchers: Vec<LabelMatcher>,
        #[prost(message, optional, tag = "4")]
        pub hints: Option<ReadHints>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct LabelMatcher {
        /// EQ = 0, NEQ = 1, RE = 2, NRE = 3.
        #[prost(int32, tag = "1")]
        pub r#type: i32,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(string, tag = "3")]
        pub value: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ReadHints {
        #[prost(int64, tag = "1")]
        pub step_ms: i64,
        #[prost(string, tag = "2")]
        pub func: String,
        #[prost(int64, tag = "3")]
        pub start_ms: i64,
        #[prost(int64, tag = "4")]
        pub end_ms: i64,
        #[prost(string, repeated, tag = "5")]
        pub grouping: Vec<String>,
        #[prost(bool, tag = "6")]
        pub by: bool,
        #[prost(int64, tag = "7")]
        pub range_ms: i64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ReadResponse {
        #[prost(message, repeated, tag = "1")]
        pub results: Vec<QueryResult>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct QueryResult {
        #[prost(message, repeated, tag = "1")]
        pub timeseries: Vec<TimeSeries>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TimeSeries {
        #[prost(message, repeated, tag = "1")]
        pub labels: Vec<Label>,
        #[prost(message, repeated, tag = "2")]
        pub samples: Vec<Sample>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Label {
        #[prost(string, tag = "1")]
        pub name: String,
        #[prost(string, tag = "2")]
        pub value: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Sample {
        #[prost(double, tag = "1")]
        pub value: f64,
        #[prost(int64, tag = "2")]
        pub timestamp: i64,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

pub trait HttpRoundTripper: Send + Sync {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String>;

    fn round_trip_with_timeout(
        &self,
        request: HttpRequest,
        _timeout: Duration,
    ) -> Result<HttpResponse, String> {
        self.round_trip(request)
    }
}

pub type Middleware = Box<dyn Fn(&mut HttpRequest) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Debug, PartialEq)]
pub struct QueryFrontendConfig {
    pub address: String,
    pub query_result_response_format: String,
    pub max_retries_rate: f64,
    pub enable_rule_detail_headers: bool,
    pub grpc_client_config: crate::config::GrpcClientConfig,
}

impl Default for QueryFrontendConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            query_result_response_format: FORMAT_PROTOBUF.into(),
            max_retries_rate: 170.0,
            enable_rule_detail_headers: false,
            grpc_client_config: crate::config::GrpcClientConfig::default(),
        }
    }
}

impl QueryFrontendConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            self.query_result_response_format.as_str(),
            FORMAT_JSON | FORMAT_PROTOBUF
        ) {
            return Err(format!(
                "unknown query result response format '{}'. Supported values: json, protobuf",
                self.query_result_response_format
            ));
        }
        if self.address.starts_with("dns://") && !self.address.starts_with("dns:///") {
            return Err(format!(
                r#"address must have "dns:///" prefix when using GRPC service discovery, got: {:?}"#,
                self.address
            ));
        }
        Ok(())
    }
}

/// The series of a remote read (remote.FromQueryResult).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RemoteReadResult {
    pub series: Vec<RuleSeries>,
}

/// rate.NewLimiter(rate.Limit(maxRetryRate), 1): returns how long a retry
/// must wait for its token.
struct RetryLimiter {
    rate: f64,
    next_free: Mutex<Option<Instant>>,
}

impl RetryLimiter {
    fn reserve(&self) -> Option<Duration> {
        if self.rate <= 0.0 {
            return None;
        }
        let interval = Duration::from_secs_f64((1.0 / self.rate).min(3600.0));
        let now = Instant::now();
        let mut next = self.next_free.lock();
        let at = next.map(|n| n.max(now)).unwrap_or(now);
        *next = Some(at + interval);
        Some(at - now)
    }
}

pub struct RemoteQuerier<T: HttpRoundTripper> {
    client: T,
    pub timeout: Duration,
    pub max_retry_rate: f64,
    pub preferred_format: String,
    pub prometheus_http_url: String,
    pub enable_rule_detail_headers: bool,
    pub middlewares: Vec<Middleware>,
    retry_limiter: RetryLimiter,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

impl<T: HttpRoundTripper> RemoteQuerier<T> {
    pub fn new(
        client: T,
        timeout: Duration,
        max_retry_rate: f64,
        preferred_format: impl Into<String>,
        prometheus_http_url: impl Into<String>,
    ) -> Self {
        Self {
            client,
            timeout,
            max_retry_rate,
            preferred_format: preferred_format.into(),
            prometheus_http_url: prometheus_http_url.into(),
            enable_rule_detail_headers: false,
            middlewares: Vec::new(),
            retry_limiter: RetryLimiter {
                rate: max_retry_rate,
                next_free: Mutex::new(None),
            },
            min_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
        }
    }

    pub fn with_middleware(mut self, middleware: Middleware) -> Self {
        self.middlewares.push(middleware);
        self
    }

    pub fn with_rule_detail_headers(mut self, enabled: bool) -> Self {
        self.enable_rule_detail_headers = enabled;
        self
    }

    pub fn create_request(&self, query: &str, timestamp_ms: i64) -> Result<HttpRequest, String> {
        self.create_request_for(query, timestamp_ms, None)
    }

    /// createRequest; `org_id` is injected as X-Scope-OrgID (WithOrgIDMiddleware).
    pub fn create_request_for(
        &self,
        query: &str,
        timestamp_ms: i64,
        org_id: Option<&str>,
    ) -> Result<HttpRequest, String> {
        self.create_request_with_context(query, timestamp_ms, org_id, None)
    }

    pub fn create_request_with_context(
        &self,
        query: &str,
        timestamp_ms: i64,
        org_id: Option<&str>,
        ctx: Option<&QueryContext>,
    ) -> Result<HttpRequest, String> {
        let mut body = format!("query={}", urlencoding(query));
        if timestamp_ms != 0 {
            let ts = format_rfc3339_nano(timestamp_ms);
            body.push_str("&time=");
            body.push_str(&urlencoding(&ts));
        }
        let mut headers = BTreeMap::new();
        headers.insert("Content-Type".into(), MIME_TYPE_FORM_POST.into());
        headers.insert("Content-Length".into(), body.len().to_string());
        let accept = match self.preferred_format.as_str() {
            FORMAT_JSON => "application/json".to_string(),
            FORMAT_PROTOBUF => format!("{QUERY_RESPONSE_MIME_TYPE},application/json"),
            other => return Err(format!("unknown response format '{other}'")),
        };
        headers.insert("Accept".into(), accept);
        headers.insert("User-Agent".into(), user_agent());
        if let Some(org) = org_id {
            headers.insert("X-Scope-OrgID".into(), org.to_string());
        }
        if let Some(ctx) = ctx {
            inject_read_consistency_headers(ctx, &mut headers);
            if self.enable_rule_detail_headers {
                crate::query_utils::rule_detail_headers::inject_rule_detail_headers(
                    ctx,
                    &mut headers,
                )?;
            }
        }
        let mut request = HttpRequest {
            method: "POST".into(),
            url: join_url_path(&self.prometheus_http_url, QUERY_ENDPOINT_PATH),
            headers,
            body: body.into_bytes(),
        };
        for middleware in &self.middlewares {
            middleware(&mut request)?;
        }
        Ok(request)
    }

    pub fn query(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<crate::query::RuleSample>, String> {
        self.query_for(query, timestamp_ms, None)
    }

    /// RemoteQuerier.query: sendRequest with retries, then decode by
    /// Content-Type.
    pub fn query_for(
        &self,
        query: &str,
        timestamp_ms: i64,
        org_id: Option<&str>,
    ) -> Result<Vec<crate::query::RuleSample>, String> {
        self.query_with_context(query, timestamp_ms, org_id, None)
    }

    pub fn query_with_context(
        &self,
        query: &str,
        timestamp_ms: i64,
        org_id: Option<&str>,
        ctx: Option<&QueryContext>,
    ) -> Result<Vec<crate::query::RuleSample>, String> {
        let response = self.send_request_with_context(query, timestamp_ms, org_id, ctx)?;
        if !(200..300).contains(&response.status) {
            return Err(format!(
                "unexpected response status code {}: {}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ));
        }
        let content_type = header_value(&response.headers, "Content-Type").unwrap_or_default();
        crate::query_utils::decoder_for_content_type(&content_type)
            .ok_or_else(|| format!("unknown response content type '{content_type}'"))?
            .decode(&response.body)
    }

    /// sendRequest: 4xx responses and 4xx-coded errors are final; other
    /// failures are retried up to MAX_REQUEST_RETRIES times with backoff,
    /// rate limited by `max_retries_rate`, all within `timeout`.
    fn send_request_with_context(
        &self,
        query: &str,
        timestamp_ms: i64,
        org_id: Option<&str>,
        ctx: Option<&QueryContext>,
    ) -> Result<HttpResponse, String> {
        let deadline = Instant::now() + self.timeout;
        let mut retries = 0usize;
        let mut delay = self.min_backoff;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("context deadline exceeded".into());
            }
            let request = self.create_request_with_context(query, timestamp_ms, org_id, ctx)?;
            let err = match self.client.round_trip_with_timeout(request, remaining) {
                Ok(resp) if resp.status / 100 == 4 => {
                    return Err(format!(
                        "rpc error: code = Code({}) desc = {}",
                        resp.status,
                        String::from_utf8_lossy(&resp.body)
                    ))
                }
                Ok(resp) => return Ok(resp),
                Err(err) => err,
            };
            if err.contains("message larger than max") || error_status_code(&err) / 100 == 4 {
                return Err(err);
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "context deadline exceeded while executing request, last error was: {err}"
                ));
            }
            if retries >= MAX_REQUEST_RETRIES {
                return Err(err);
            }
            retries += 1;
            let Some(limiter_delay) = self.retry_limiter.reserve() else {
                return Err("couldn't reserve a retry token".into());
            };
            let wait = delay.max(limiter_delay.min(Duration::from_secs(60)));
            delay = (delay * 2).min(self.max_backoff);
            if Instant::now() + wait > deadline {
                return Err(format!(
                    "context deadline exceeded while retrying request, last error was: {err}"
                ));
            }
            tracing::warn!(%err, retry_delay = ?wait, "failed to remotely evaluate query expression, will retry");
            std::thread::sleep(wait);
        }
    }

    /// RemoteQuerier.Read: snappy-compressed prompb.ReadRequest in,
    /// snappy-compressed prompb.ReadResponse out.
    pub fn read(&self, query: &prompb::Query, sort_series: bool) -> Result<RemoteReadResult, String> {
        self.read_for(query, sort_series, None)
    }

    pub fn read_for(
        &self,
        query: &prompb::Query,
        sort_series: bool,
        org_id: Option<&str>,
    ) -> Result<RemoteReadResult, String> {
        self.read_with_context(query, sort_series, org_id, None)
    }

    pub fn read_with_context(
        &self,
        query: &prompb::Query,
        sort_series: bool,
        org_id: Option<&str>,
        ctx: Option<&QueryContext>,
    ) -> Result<RemoteReadResult, String> {
        let request = prompb::ReadRequest {
            queries: vec![query.clone()],
            accepted_response_types: Vec::new(),
        };
        let body = snap::raw::Encoder::new()
            .compress_vec(&request.encode_to_vec())
            .map_err(|e| format!("unable to marshal read request: {e}"))?;
        let mut headers = BTreeMap::new();
        headers.insert("Content-Encoding".into(), "snappy".into());
        headers.insert("Accept-Encoding".into(), "snappy".into());
        headers.insert("Content-Type".into(), "application/x-protobuf".into());
        headers.insert("Content-Length".into(), body.len().to_string());
        headers.insert("User-Agent".into(), user_agent());
        headers.insert("X-Prometheus-Remote-Read-Version".into(), "0.1.0".into());
        if let Some(org) = org_id {
            headers.insert("X-Scope-OrgID".into(), org.to_string());
        }
        if let Some(ctx) = ctx {
            inject_read_consistency_headers(ctx, &mut headers);
            if self.enable_rule_detail_headers {
                crate::query_utils::rule_detail_headers::inject_rule_detail_headers(
                    ctx,
                    &mut headers,
                )?;
            }
        }
        let mut request = HttpRequest {
            method: "POST".into(),
            url: join_url_path(&self.prometheus_http_url, READ_ENDPOINT_PATH),
            headers,
            body,
        };
        for middleware in &self.middlewares {
            middleware(&mut request)?;
        }
        if self.timeout.is_zero() {
            return Err("context deadline exceeded".into());
        }
        let response = self.client.round_trip_with_timeout(request, self.timeout)?;
        if !(200..300).contains(&response.status) {
            return Err(format!(
                "unexpected response status code {}: {}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ));
        }
        let content_type = header_value(&response.headers, "Content-Type").unwrap_or_default();
        if !content_type.is_empty() && content_type != "application/x-protobuf" {
            return Err(format!(
                "unexpected response content type {content_type} expected application/x-protobuf"
            ));
        }
        let uncompressed = snap::raw::Decoder::new()
            .decompress_vec(&response.body)
            .map_err(|e| format!("error reading response: {e}"))?;
        let resp = prompb::ReadResponse::decode(uncompressed.as_slice())
            .map_err(|e| format!("unable to unmarshal response body: {e}"))?;
        if resp.results.len() != 1 {
            return Err(format!("responses: want 1, got {}", resp.results.len()));
        }
        let mut series: Vec<RuleSeries> = resp.results[0]
            .timeseries
            .iter()
            .map(|ts| {
                let mut builder = mimir_tsdb::labels::LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
                for l in &ts.labels {
                    builder.set(&l.name, &l.value);
                }
                RuleSeries {
                    labels: builder.labels(),
                    samples: ts.samples.iter().map(|s| (s.timestamp, s.value)).collect(),
                }
            })
            .collect();
        if sort_series {
            series.sort_by(|a, b| a.labels.cmp(&b.labels));
        }
        Ok(RemoteReadResult { series })
    }
}

fn header_value(headers: &BTreeMap<String, String>, name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.clone())
}

/// httpgrpc errors carry their HTTP status as "rpc error: code = Code(<n>)".
pub fn error_status_code(err: &str) -> i32 {
    let Some(idx) = err.find("code = Code(") else {
        return 0;
    };
    err[idx + 12..]
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

fn user_agent() -> String {
    format!("mimir/{}", env!("CARGO_PKG_VERSION"))
}

/// Sends requests through the query-frontend's httpgrpc.HTTP gRPC service
/// (dialQueryFrontendGRPC). Must be called off the async runtime threads.
pub struct HttpGrpcRoundTripper {
    channel: tonic::transport::Channel,
    settings: mimir_common::grpc::GrpcClientSettings,
    cluster_label: String,
    handle: tokio::runtime::Handle,
}

impl HttpGrpcRoundTripper {
    pub fn new(address: &str, handle: tokio::runtime::Handle) -> Result<Self, String> {
        Self::new_with_config(address, &crate::config::GrpcClientConfig::default(), handle)
    }

    pub fn new_with_config(
        address: &str,
        grpc_config: &crate::config::GrpcClientConfig,
        handle: tokio::runtime::Handle,
    ) -> Result<Self, String> {
        let address = address.strip_prefix("dns:///").unwrap_or(address);
        let channel = grpc_config.build_endpoint(address)?.connect_lazy();
        Ok(Self {
            channel,
            settings: grpc_config.to_grpc_client_settings(),
            cluster_label: grpc_config.cluster_validation_label.clone(),
            handle,
        })
    }

    fn execute(&self, request: HttpRequest, timeout: Option<Duration>) -> Result<HttpResponse, String> {
        let org = header_value(&request.headers, "X-Scope-OrgID");
        let req = mimir_proto::httpgrpcpb::HttpRequest {
            method: request.method,
            url: request.url,
            headers: request
                .headers
                .into_iter()
                .map(|(key, value)| mimir_proto::httpgrpcpb::Header { key, values: vec![value] })
                .collect(),
            body: request.body.into(),
        };
        let channel = self.settings.compression_channel(self.channel.clone());
        let (max_recv, max_send) = (self.settings.max_recv_msg_size, self.settings.max_send_msg_size);
        let cluster_label = self.cluster_label.clone();
        self.handle.block_on(async move {
            let rpc = async move {
                let mut client = mimir_proto::httpgrpcpb::http_client::HttpClient::new(channel)
                    .max_decoding_message_size(max_recv)
                    .max_encoding_message_size(max_send);
                let mut req = tonic::Request::new(req);
                if !cluster_label.is_empty() {
                    if let Ok(v) = tonic::metadata::MetadataValue::try_from(cluster_label.as_str()) {
                        req.metadata_mut().insert("x-cluster", v);
                    }
                }
                if let Some(t) = timeout {
                    req.set_timeout(t);
                }
                if let Some(org) = org {
                    if let Ok(v) = tonic::metadata::MetadataValue::try_from(org.as_str()) {
                        req.metadata_mut().insert("x-scope-orgid", v);
                    }
                }
                match client.handle(req).await {
                    Ok(resp) => {
                        let resp = resp.into_inner();
                        Ok(HttpResponse {
                            status: resp.code as u16,
                            headers: resp
                                .headers
                                .into_iter()
                                .map(|h| (h.key, h.values.join(",")))
                                .collect(),
                            body: resp.body.to_vec(),
                        })
                    }
                    Err(status) => Err(format!(
                        "rpc error: code = {:?} desc = {}",
                        status.code(),
                        status.message()
                    )),
                }
            };
            match timeout {
                Some(t) => tokio::time::timeout(t, rpc)
                    .await
                    .map_err(|_| "context deadline exceeded".to_string())?,
                None => rpc.await,
            }
        })
    }
}

impl HttpRoundTripper for HttpGrpcRoundTripper {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.execute(request, None)
    }

    fn round_trip_with_timeout(
        &self,
        request: HttpRequest,
        timeout: Duration,
    ) -> Result<HttpResponse, String> {
        self.execute(request, Some(timeout))
    }
}

/// Sends requests to a Prometheus-compatible HTTP(S) server (dialQueryFrontendHTTP).
pub struct HttpRoundTripperClient {
    client: reqwest::Client,
    handle: tokio::runtime::Handle,
}

impl HttpRoundTripperClient {
    pub fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            client: reqwest::Client::new(),
            handle,
        }
    }

    fn execute(&self, request: HttpRequest, timeout: Option<Duration>) -> Result<HttpResponse, String> {
        let client = self.client.clone();
        self.handle.block_on(async move {
            let fut = async move {
                let method =
                    reqwest::Method::from_bytes(request.method.as_bytes()).map_err(|e| e.to_string())?;
                let mut req = client.request(method, &request.url).body(request.body);
                if let Some(t) = timeout {
                    req = req.timeout(t);
                }
                for (k, v) in &request.headers {
                    req = req.header(k, v);
                }
                let resp = req.send().await.map_err(|e| e.to_string())?;
                let status = resp.status().as_u16();
                let headers = resp
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or_default().to_string()))
                    .collect();
                let body = resp.bytes().await.map_err(|e| e.to_string())?.to_vec();
                Ok(HttpResponse { status, headers, body })
            };
            match timeout {
                Some(t) => tokio::time::timeout(t, fut)
                    .await
                    .map_err(|_| "context deadline exceeded".to_string())?,
                None => fut.await,
            }
        })
    }
}

impl HttpRoundTripper for HttpRoundTripperClient {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.execute(request, None)
    }

    fn round_trip_with_timeout(
        &self,
        request: HttpRequest,
        timeout: Duration,
    ) -> Result<HttpResponse, String> {
        self.execute(request, Some(timeout))
    }
}

impl HttpRoundTripper for Box<dyn HttpRoundTripper> {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        (**self).round_trip(request)
    }

    fn round_trip_with_timeout(
        &self,
        request: HttpRequest,
        timeout: Duration,
    ) -> Result<HttpResponse, String> {
        (**self).round_trip_with_timeout(request, timeout)
    }
}

/// DialQueryFrontend: an http(s):// address is a Prometheus HTTP API,
/// anything else is a query-frontend gRPC address. Returns the transport and
/// the Prometheus API base path.
pub fn dial_query_frontend(
    cfg: &QueryFrontendConfig,
    prometheus_http_prefix: &str,
    handle: tokio::runtime::Handle,
) -> Result<(Box<dyn HttpRoundTripper>, String), String> {
    if cfg.address.starts_with("http://") || cfg.address.starts_with("https://") {
        return Ok((Box::new(HttpRoundTripperClient::new(handle)), cfg.address.clone()));
    }
    Ok((
        Box::new(HttpGrpcRoundTripper::new_with_config(
            &cfg.address,
            &cfg.grpc_client_config,
            handle,
        )?),
        prometheus_http_prefix.to_string(),
    ))
}

fn selector_to_prompb_query(query: &str, timestamp_ms: i64) -> Result<prompb::Query, String> {
    let (expr, err) = mimir_promql::parse_expr(query);
    if let Err(err) = err {
        return Err(format!("invalid series selector {query:?}: {err}"));
    }
    let (vector_selector, range_ms) = match expr {
        Some(mimir_promql::ast::Expr::MatrixSelector(ms)) => {
            let range_ms = ms.range_ns.div_euclid(1_000_000).max(0);
            match *ms.vector_selector {
                mimir_promql::ast::Expr::VectorSelector(vs) => (vs, range_ms),
                _ => return Err(format!("expected vector selector inside matrix selector: {query:?}")),
            }
        }
        Some(mimir_promql::ast::Expr::VectorSelector(vs)) => (vs, 0),
        _ => return Err(format!("expected matrix or vector selector: {query:?}")),
    };
    let matchers = vector_selector
        .label_matchers
        .into_iter()
        .map(|m| {
            let r#type = match m.match_type {
                mimir_tsdb::matcher::MatchType::Equal => 0,
                mimir_tsdb::matcher::MatchType::NotEqual => 1,
                mimir_tsdb::matcher::MatchType::RegexMatch => 2,
                mimir_tsdb::matcher::MatchType::RegexNotMatch => 3,
            };
            prompb::LabelMatcher {
                r#type,
                name: m.name,
                value: m.value,
            }
        })
        .collect();
    Ok(prompb::Query {
        start_timestamp_ms: timestamp_ms - range_ms,
        end_timestamp_ms: timestamp_ms,
        matchers,
        hints: None,
    })
}

/// The ruler's queryable in remote-evaluation mode: every query goes to the
/// query-frontend with the tenant (or the '|'-joined federated source
/// tenants) as X-Scope-OrgID.
pub struct RemoteRuleQueryable<T: HttpRoundTripper + 'static> {
    pub querier: Arc<RemoteQuerier<T>>,
}

#[async_trait]
impl<T: HttpRoundTripper + 'static> RuleQueryable for RemoteRuleQueryable<T> {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        self.instant_query_for_tenant("", &[], query, timestamp_ms).await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.instant_query_for_tenant_with_context(
            &QueryContext::default(),
            tenant,
            source_tenants,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn instant_query_with_context(
        &self,
        ctx: &QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.instant_query_for_tenant_with_context(ctx, "", &[], query, timestamp_ms)
            .await
    }

    async fn instant_query_for_tenant_with_context(
        &self,
        ctx: &QueryContext,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        let ctx = ctx.clone();
        let org = if source_tenants.is_empty() {
            tenant.to_string()
        } else {
            let mut ids: Vec<String> = source_tenants.to_vec();
            ids.sort();
            ids.dedup();
            ids.join("|")
        };
        let querier = Arc::clone(&self.querier);
        let timeout = querier.timeout;
        let query = query.to_string();
        let start = Instant::now();
        let samples = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || {
                querier.query_with_context(
                    &query,
                    timestamp_ms,
                    (!org.is_empty()).then_some(org.as_str()),
                    Some(&ctx),
                )
            }),
        )
        .await
        .map_err(|_| "context deadline exceeded".to_string())?
        .map_err(|e| e.to_string())??;
        Ok(QueryResult {
            stats: crate::query::RuleQueryStats {
                wall_time_ns: start.elapsed().as_nanos() as u64,
                result_series: samples.len() as u64,
                ..Default::default()
            },
            samples,
            warnings: Vec::new(),
        })
    }

    async fn select_series(&self, query: &str, timestamp_ms: i64) -> Result<Vec<RuleSeries>, String> {
        self.select_series_for_tenant("", query, timestamp_ms).await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.select_series_for_tenant_with_context(
            &QueryContext::default(),
            tenant,
            query,
            timestamp_ms,
        )
        .await
    }

    async fn select_series_with_context(
        &self,
        ctx: &QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.select_series_for_tenant_with_context(ctx, "", query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        ctx: &QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        let ctx = ctx.clone();
        let prompb_query = selector_to_prompb_query(query, timestamp_ms)?;
        let querier = Arc::clone(&self.querier);
        let timeout = querier.timeout;
        let org = tenant.to_string();
        let result = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || {
                querier.read_with_context(
                    &prompb_query,
                    true,
                    (!org.is_empty()).then_some(org.as_str()),
                    Some(&ctx),
                )
            }),
        )
        .await
        .map_err(|_| "context deadline exceeded".to_string())?
        .map_err(|e| e.to_string())??;
        Ok(result.series)
    }
}

fn join_url_path(base: &str, path: &str) -> String {
    format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    )
}

fn urlencoding(value: &str) -> String {
    let mut out = String::new();
    for byte in value.as_bytes() {
        match *byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// time.Time.Format(time.RFC3339Nano).
fn format_rfc3339_nano(ms: i64) -> String {
    crate::api::format_time_ms(ms)
}
