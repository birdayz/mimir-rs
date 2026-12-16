//! HTTP client for querying Mimir and writing series.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/client.go

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::cortexpb::{LabelPair, MetricMetadata, TimeSeries};
use prometheus::Registry;
use reqwest::header::{
    HeaderMap, HeaderValue, AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, USER_AGENT,
};
use reqwest::{Client as HttpClient, Url};

use crate::config::{ClientConfig, DEFAULT_TENANT};
use crate::util::{Matrix, QueryValue, Vector, WriteProtocol};
use crate::write_read_util::MimirClient;

pub const MAX_ERR_MSG_LEN: usize = 256;
pub const DEFAULT_USER_AGENT: &str = "mimir-continuous-test";
pub const READ_CONSISTENCY_HEADER: &str = "X-Read-Consistency";
pub const READ_CONSISTENCY_STRONG: &str = "strong";
pub const CHUNK_INFO_LOGGING_HEADER: &str = "X-Mimir-Chunk-Info-Logger";
pub const CLUSTER_VALIDATION_LABEL_HEADER: &str = "X-Cluster";

#[derive(Debug, Clone, Default)]
pub struct RequestOptions {
    pub results_cache_disabled: bool,
    pub additional_headers: HashMap<String, String>,
}

pub type RequestOption = Box<dyn Fn(&mut RequestOptions) + Send + Sync>;

pub fn with_results_cache_enabled(enabled: bool) -> RequestOption {
    Box::new(move |options| options.results_cache_disabled = !enabled)
}

pub fn with_additional_headers(headers: HashMap<String, String>) -> RequestOption {
    Box::new(move |options| options.additional_headers = headers.clone())
}

pub(crate) fn apply_request_options(options: &[RequestOption]) -> RequestOptions {
    let mut actual = RequestOptions::default();
    for option in options {
        option(&mut actual);
    }
    actual
}

/// Builds the HTTP headers added to every request, matching clientRoundTripper.RoundTrip.
/// `read_consistency` mirrors the strong read consistency level Go only puts on the request
/// context for query and query_range.
pub fn build_request_headers(
    cfg: &ClientConfig,
    options: &RequestOptions,
    read_consistency: bool,
) -> HeaderMap {
    let mut headers = HeaderMap::new();

    if options.results_cache_disabled {
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    for (k, v) in &options.additional_headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(name, value);
        }
    }

    if !cfg.bearer_token.is_empty() {
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", cfg.bearer_token)) {
            headers.insert(AUTHORIZATION, v);
        }
        if cfg.tenant_id != DEFAULT_TENANT {
            if let Ok(v) = HeaderValue::from_str(&cfg.tenant_id) {
                headers.insert("X-Scope-OrgID", v);
            }
        }
    } else if !cfg.basic_auth_user.is_empty() && !cfg.basic_auth_password.is_empty() {
        let encoded = base64_encode(format!(
            "{}:{}",
            cfg.basic_auth_user, cfg.basic_auth_password
        ));
        if let Ok(v) = HeaderValue::from_str(&format!("Basic {encoded}")) {
            headers.insert(AUTHORIZATION, v);
        }
        if cfg.tenant_id != DEFAULT_TENANT {
            if let Ok(v) = HeaderValue::from_str(&cfg.tenant_id) {
                headers.insert("X-Scope-OrgID", v);
            }
        }
    } else if let Ok(v) = HeaderValue::from_str(&cfg.tenant_id) {
        headers.insert("X-Scope-OrgID", v);
    }

    if !cfg.user_agent.is_empty() {
        if let Ok(v) = HeaderValue::from_str(&cfg.user_agent) {
            headers.insert(USER_AGENT, v);
        }
    }
    if read_consistency {
        headers.insert(
            READ_CONSISTENCY_HEADER,
            HeaderValue::from_static(READ_CONSISTENCY_STRONG),
        );
    }
    if cfg.request_debug {
        headers.insert(
            CHUNK_INFO_LOGGING_HEADER,
            HeaderValue::from_static("series_id"),
        );
    }
    if !cfg.cluster_validation_label.is_empty() {
        if let Ok(v) = HeaderValue::from_str(&cfg.cluster_validation_label) {
            headers.insert(CLUSTER_VALIDATION_LABEL_HEADER, v);
        }
    }
    headers
}

fn base64_encode(input: String) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

pub struct Client {
    pub protocol: WriteProtocol,
    pub cfg: ClientConfig,
    http: HttpClient,
    read_base: Url,
}

impl Client {
    pub fn new(
        cfg: ClientConfig,
        logger: Arc<dyn Logger>,
        reg: Option<&Registry>,
    ) -> Result<Self, String> {
        if cfg.write_base_endpoint.is_empty() {
            return Err("the write endpoint has not been set".to_string());
        }
        if cfg.read_base_endpoint.is_empty() {
            return Err("the read endpoint has not been set".to_string());
        }
        if (cfg.tenant_id != DEFAULT_TENANT
            && !cfg.basic_auth_user.is_empty()
            && !cfg.basic_auth_password.is_empty()
            && !cfg.bearer_token.is_empty())
            || (!cfg.basic_auth_user.is_empty()
                && !cfg.basic_auth_password.is_empty()
                && !cfg.bearer_token.is_empty())
        {
            return Err("either set tests.tenant-id or tests.basic-auth-user/tests.basic-auth-password or tests.bearer-token".to_string());
        }
        if !cfg.cluster_validation_label.is_empty() {
            if let Some(reg) = reg {
                let cv = prometheus::CounterVec::new(
                    prometheus::Opts::new(
                        "mimir_continuous_test_client_invalid_cluster_validation_label_requests_total",
                        "Number of requests with invalid cluster validation label.",
                    )
                    .const_label("protocol", "http"),
                    &["method"],
                )
                .map_err(|e| e.to_string())?;
                let _ = reg.register(Box::new(cv));
            }
            logger.log(
                LogLevel::Info,
                &[
                    (
                        "msg",
                        "including cluster validation header with HTTP requests",
                    ),
                    ("cluster_validation_label", &cfg.cluster_validation_label),
                ],
            );
        } else {
            logger.log(
                LogLevel::Info,
                &[(
                    "msg",
                    "not including cluster validation header with HTTP requests",
                )],
            );
        }

        let read_base = Url::parse(&cfg.read_base_endpoint.to_string())
            .map_err(|e| format!("failed to create read client: {e}"))?;
        let http = HttpClient::builder()
            .build()
            .map_err(|e| format!("failed to create HTTP client: {e}"))?;
        Ok(Self {
            protocol: cfg.write_protocol,
            cfg,
            http,
            read_base,
        })
    }

    /// Mirrors the Prometheus API client URL builder: the read base path is kept and the
    /// endpoint appended with Go's `path.Join` (which cleans the result).
    fn endpoint_url(&self, endpoint: &str) -> Url {
        let mut url = self.read_base.clone();
        let mut path = go_path_join(url.path(), endpoint);
        if !path.starts_with('/') {
            path.insert(0, '/');
        }
        url.set_path(&path);
        url
    }

    /// Mirrors `u.Query()` followed by `Set` for each override: base query parameters are kept,
    /// the overridden keys are replaced, and keys come out sorted like `url.Values.Encode`.
    fn merged_query(&self, set: &[(&str, String)]) -> String {
        let mut pairs: Vec<(String, String)> = self
            .read_base
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        for (k, v) in set {
            pairs.retain(|(pk, _)| pk != k);
            pairs.push(((*k).to_string(), v.clone()));
        }
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        go_query_encode(&pairs)
    }

    /// Mirrors apiClientImpl.DoGetFallback: POST the form-encoded args and fall back to GET
    /// when the server answers 403, 405 or 501. Like Go's single context deadline, the read
    /// timeout covers the POST, the optional GET and reading both bodies.
    async fn do_get_fallback(
        &self,
        url: Url,
        args: Vec<(&'static str, String)>,
        options: &RequestOptions,
    ) -> Result<serde_json::Value, String> {
        let encoded = self.merged_query(&args);
        let headers = build_request_headers(&self.cfg, options, true);
        let attempt = async {
            let resp = self
                .http
                .post(url.clone())
                .headers(headers.clone())
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(encoded.clone())
                .send()
                .await
                .map_err(|e| e.to_string())?;
            let status = resp.status();
            if matches!(status.as_u16(), 403 | 405 | 501) {
                // Go's Do reads the whole response before DoGetFallback retries, all under the
                // same deadline; a body that fails for another reason does not stop the retry.
                let _ = resp.bytes().await;
                let mut get_url = url.clone();
                get_url.set_query(Some(&encoded));
                let resp = self
                    .http
                    .get(get_url)
                    .headers(headers.clone())
                    .send()
                    .await
                    .map_err(|e| e.to_string())?;
                return Self::decode_json(resp).await;
            }
            Self::decode_json(resp).await
        };
        match tokio::time::timeout(self.cfg.read_timeout, attempt).await {
            Ok(res) => res,
            Err(_) => Err("context deadline exceeded".to_string()),
        }
    }

    async fn get_json(
        &self,
        url: Url,
        options: &RequestOptions,
    ) -> Result<serde_json::Value, String> {
        let headers = build_request_headers(&self.cfg, options, false);
        self.finish_json(self.http.get(url).headers(headers)).await
    }

    async fn finish_json(&self, req: reqwest::RequestBuilder) -> Result<serde_json::Value, String> {
        let resp = req
            .timeout(self.cfg.read_timeout)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        Self::decode_json(resp).await
    }

    async fn decode_json(resp: reqwest::Response) -> Result<serde_json::Value, String> {
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(format!(
                "server returned HTTP status {status} and body {body:?} (truncated to {MAX_ERR_MSG_LEN} bytes)"
            ));
        }
        resp.json::<serde_json::Value>()
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        options: &[RequestOption],
    ) -> Result<Matrix, String> {
        let options = apply_request_options(options);
        let args = vec![
            ("query", query.to_string()),
            ("start", format_time_seconds(start_ms)),
            ("end", format_time_seconds(end_ms)),
            ("step", format_step(step_ms)),
        ];
        let value = self
            .do_get_fallback(self.endpoint_url("api/v1/query_range"), args, &options)
            .await?;
        match crate::wire::parse_query_response(&value, true)? {
            QueryValue::Matrix(m) => Ok(m),
            QueryValue::Vector(_) => {
                Err("was expecting to get a Matrix, but got vector".to_string())
            }
        }
    }

    pub async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        options: &[RequestOption],
    ) -> Result<Vector, String> {
        let options = apply_request_options(options);
        let mut args = vec![("query", query.to_string())];
        if ts_ms != 0 {
            args.push(("time", format_time_seconds(ts_ms)));
        }
        let value = self
            .do_get_fallback(self.endpoint_url("api/v1/query"), args, &options)
            .await?;
        match crate::wire::parse_query_response(&value, false)? {
            QueryValue::Vector(v) => Ok(v),
            QueryValue::Matrix(_) => {
                Err("was expecting to get a Vector, but got matrix".to_string())
            }
        }
    }

    pub async fn metadata(&self, metric_name: &str) -> Result<Metadata, String> {
        let mut url = self.endpoint_url("api/v1/metadata");
        let query = self.merged_query(&[("metric", metric_name.to_string()), ("limit", "1".to_string())]);
        url.set_query(Some(&query));
        let value = self.get_json(url, &RequestOptions::default()).await?;
        let data = value
            .get("data")
            .and_then(|d| d.as_object())
            .ok_or_else(|| "metadata response missing data".to_string())?;
        let entries = data
            .get(metric_name)
            .and_then(|v| v.as_array())
            .ok_or_else(|| format!("metadata for metric {metric_name:?} not found"))?;
        let first = entries
            .first()
            .ok_or_else(|| format!("metadata for metric {metric_name:?} not found"))?;
        Ok(Metadata {
            r#type: first
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            help: first
                .get("help")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
            unit: first
                .get("unit")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string(),
        })
    }

    pub async fn write_series(
        &self,
        series: &[TimeSeries],
        metadata: &[MetricMetadata],
    ) -> (i32, Result<(), String>) {
        let mut last_status = 0;
        let mut remaining = series;
        while !remaining.is_empty() {
            let end = remaining.len().min(self.cfg.write_batch_size);
            let batch = &remaining[..end];
            remaining = &remaining[end..];
            let (status, result) = crate::writer::writer_for_protocol(
                self.protocol,
                &self.http,
                &self.cfg,
                batch,
                metadata,
            )
            .await;
            last_status = status;
            if let Err(e) = result {
                return (last_status, Err(e));
            }
        }
        (last_status, Ok(()))
    }

    pub fn protocol(&self) -> WriteProtocol {
        self.protocol
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    pub r#type: String,
    pub help: String,
    pub unit: String,
}

/// Go's `path.Join(base, elem)`: join with `/` and `path.Clean` the result.
fn go_path_join(base: &str, elem: &str) -> String {
    let joined = match (base.is_empty(), elem.is_empty()) {
        (true, true) => return String::new(),
        (true, false) => elem.to_string(),
        (false, true) => base.to_string(),
        (false, false) => format!("{base}/{elem}"),
    };
    let rooted = joined.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for seg in joined.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|s| *s != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let body = out.join("/");
    match (rooted, body.is_empty()) {
        (true, _) => format!("/{body}"),
        (false, true) => ".".to_string(),
        (false, false) => body,
    }
}

/// Go's `url.Values.Encode` for already ordered pairs (`url.QueryEscape` on keys and values).
fn go_query_encode(pairs: &[(String, String)]) -> String {
    fn escape(s: &str, out: &mut String) {
        for &b in s.as_bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(b as char)
                }
                b' ' => out.push('+'),
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
    }
    let mut out = String::new();
    for (i, (k, v)) in pairs.iter().enumerate() {
        if i > 0 {
            out.push('&');
        }
        escape(k, &mut out);
        out.push('=');
        escape(v, &mut out);
    }
    out
}

fn format_time_seconds(ms: i64) -> String {
    // strconv.FormatFloat(float64(sec)+float64(nsec)/1e9, 'f', -1, 64)
    let negative = ms < 0;
    let abs = ms.unsigned_abs();
    let secs = abs / 1000;
    let mut out = if negative {
        format!("-{secs}")
    } else {
        secs.to_string()
    };
    let millis = abs % 1000;
    if millis != 0 {
        let mut frac = format!("{millis:03}");
        while frac.ends_with('0') {
            frac.pop();
        }
        out.push('.');
        out.push_str(&frac);
    }
    out
}

fn format_step(ms: i64) -> String {
    let secs = ms as f64 / 1000.0;
    if secs.fract() == 0.0 {
        format!("{}", secs as i64)
    } else {
        format!("{secs}")
    }
}

#[async_trait]
impl MimirClient for Client {
    async fn write_series(
        &self,
        series: &[TimeSeries],
        metadata: &[MetricMetadata],
    ) -> (i32, Result<(), String>) {
        Client::write_series(self, series, metadata).await
    }

    async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        options: &[RequestOption],
    ) -> Result<Matrix, String> {
        Client::query_range(self, query, start_ms, end_ms, step_ms, options).await
    }

    async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        options: &[RequestOption],
    ) -> Result<Vector, String> {
        Client::query(self, query, ts_ms, options).await
    }

    async fn metadata(&self, metric_name: &str) -> Result<Metadata, String> {
        Client::metadata(self, metric_name).await
    }

    fn protocol(&self) -> WriteProtocol {
        self.protocol
    }
}

pub fn make_label(name: &str, value: &str) -> LabelPair {
    LabelPair::from_strs(name, value)
}
