//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/analyse_prometheus.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Context, Result};
use serde::Serialize;

use crate::client::client::user_agent;
use crate::env_var::EnvVarNames;
use crate::kingpin::Context as KingpinContext;

fn serialize_nil_slice_if_empty<S: serde::Serializer>(
    v: &[String],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    if v.is_empty() {
        serializer.serialize_none()
    } else {
        v.serialize(serializer)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct MetricsInPrometheus {
    pub total_active_series: u64,
    pub in_use_active_series: u64,
    pub additional_active_series: u64,
    pub in_use_metric_counts: Vec<MetricCount>,
    pub additional_metric_counts: Vec<MetricCount>,
    #[serde(serialize_with = "serialize_nil_slice_if_empty")]
    pub errors: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct MetricCount {
    pub metric: String,
    pub count: i64,
    pub job_counts: Vec<JobCount>,
}

#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct JobCount {
    pub job: String,
    pub count: i64,
}

#[derive(Clone, Debug, Default)]
pub struct PrometheusAnalyzeCommand {
    pub address: String,
    pub prometheus_http_prefix: String,
    pub username: String,
    pub tenant_id: String,
    pub password: String,
    pub auth_token: String,
    pub read_timeout: Duration,
    pub grafana_metrics_file: String,
    pub ruler_metrics_file: String,
    pub output_file: String,
    pub concurrency: usize,
    pub logger: crate::log::Logger,
}

impl PrometheusAnalyzeCommand {
    pub fn run(&self) -> Result<MetricsInPrometheus> {
        let metrics_used = self.parse_used_metrics()?;
        let api = self.new_api()?;
        let result = identify_metrics_in_prometheus(
            &metrics_used,
            &api,
            self.concurrency.max(1),
            self.read_timeout,
            &self.logger,
        )?;
        self.write(&result)?;
        Ok(result)
    }

    fn parse_used_metrics(&self) -> Result<Vec<String>> {
        let mut metrics_used = Vec::new();
        let mut grafana = MetricsInGrafanaFile::default();
        parse_metric_file_if_exist(&self.grafana_metrics_file, &mut grafana)?;
        metrics_used.extend(grafana.metrics_used);
        let mut ruler = MetricsInRulerFile::default();
        parse_metric_file_if_exist(&self.ruler_metrics_file, &mut ruler)?;
        metrics_used.extend(ruler.metrics_used);
        if metrics_used.is_empty() {
            return Err(anyhow!("no Grafana or Ruler metrics files"));
        }
        Ok(metrics_used)
    }

    fn new_api(&self) -> Result<PrometheusApi> {
        let mut address = self.address.clone();
        if !self.prometheus_http_prefix.is_empty() {
            address = join_path(&address, &self.prometheus_http_prefix)?;
        }
        Ok(PrometheusApi {
            address,
            username: self.username.clone(),
            tenant_id: self.tenant_id.clone(),
            password: self.password.clone(),
            auth_token: self.auth_token.clone(),
        })
    }

    fn write(&self, output: &MetricsInPrometheus) -> Result<()> {
        let bytes = marshal_indent_go(output)?;
        std::fs::write(&self.output_file, bytes).map_err(Into::into)
    }
}

#[derive(Clone, Debug, Default)]
struct MetricsInGrafanaFile {
    metrics_used: Vec<String>,
}

#[derive(Clone, Debug, Default)]
struct MetricsInRulerFile {
    metrics_used: Vec<String>,
}

fn parse_metric_file_if_exist<T>(path: &str, out: &mut T) -> Result<()>
where
    T: for<'de> serde::Deserialize<'de>,
{
    if !std::path::Path::new(path).exists() {
        return Ok(());
    }
    let bytes = std::fs::read(path)?;
    *out = serde_json::from_slice(&bytes)?;
    Ok(())
}

impl<'de> serde::Deserialize<'de> for MetricsInGrafanaFile {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Raw {
            #[serde(default, rename = "metricsUsed")]
            metrics_used: Vec<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            metrics_used: raw.metrics_used,
        })
    }
}

impl serde::Serialize for MetricsInRulerFile {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("MetricsInRuler", 1)?;
        state.serialize_field("metricsUsed", &self.metrics_used)?;
        state.end()
    }
}

impl<'de> serde::Deserialize<'de> for MetricsInRulerFile {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Raw {
            #[serde(default, rename = "metricsUsed")]
            metrics_used: Vec<String>,
        }
        let raw = Raw::deserialize(deserializer)?;
        Ok(Self {
            metrics_used: raw.metrics_used,
        })
    }
}

#[derive(Clone, Debug)]
pub struct PrometheusApi {
    pub address: String,
    pub username: String,
    pub tenant_id: String,
    pub password: String,
    pub auth_token: String,
}

pub trait PrometheusApiLike {
    fn label_values(
        &self,
        label: &str,
        start: SystemTime,
        end: SystemTime,
        timeout: Duration,
    ) -> Result<Vec<String>>;
    fn query(&self, query: &str, time: SystemTime, timeout: Duration) -> Result<Option<Vec<(String, f64)>>>;
}

impl PrometheusApiLike for PrometheusApi {
    fn label_values(
        &self,
        label: &str,
        start: SystemTime,
        end: SystemTime,
        timeout: Duration,
    ) -> Result<Vec<String>> {
        let mut url = self.url(&format!("/api/v1/label/{label}/values"))?;
        let mut params = parse_query_values(&url);
        set_query_value(&mut params, "start", format_time_param(start));
        set_query_value(&mut params, "end", format_time_param(end));
        let encoded = encode_query_values(&params);
        url.set_query(if encoded.is_empty() {
            None
        } else {
            Some(&encoded)
        });
        let body = self.get(url, timeout)?;
        let value: serde_json::Value = serde_json::from_slice(&body)?;
        let data = value
            .get("data")
            .and_then(|data| data.as_array())
            .ok_or_else(|| anyhow!("response data is not an array"))?;
        Ok(data
            .iter()
            .filter_map(|value| value.as_str().map(str::to_string))
            .collect())
    }

    fn query(&self, query: &str, time: SystemTime, timeout: Duration) -> Result<Option<Vec<(String, f64)>>> {
        let url = self.url("/api/v1/query")?;
        let mut params = parse_query_values(&url);
        set_query_value(&mut params, "query", query.to_string());
        set_query_value(&mut params, "time", format_time_param(time));
        let encoded = encode_query_values(&params);
        let body = self.post_with_get_fallback(url, &encoded, timeout)?;
        let value: serde_json::Value = serde_json::from_slice(&body)?;
        if value.get("status").and_then(|status| status.as_str()) == Some("error") {
            let error_type = value
                .get("errorType")
                .and_then(|value| value.as_str())
                .unwrap_or_default();
            let error = value
                .get("error")
                .and_then(|value| value.as_str())
                .unwrap_or_default();
            return Err(anyhow!("{error_type}: {error}"));
        }
        let data = value.get("data").cloned().unwrap_or_default();
        let result_type = data
            .get("resultType")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        if result_type != "vector" {
            return Ok(None);
        }
        let mut out = Vec::new();
        for sample in data
            .get("result")
            .and_then(|result| result.as_array())
            .into_iter()
            .flatten()
        {
            let metric = sample.get("metric").cloned().unwrap_or_default();
            let job = metric
                .get("job")
                .and_then(|value| value.as_str())
                .unwrap_or_default()
                .to_string();
            let value = sample
                .get("value")
                .and_then(|value| value.as_array())
                .and_then(|pair| pair.get(1))
                .and_then(|value| value.as_str())
                .and_then(|value| value.parse::<f64>().ok())
                .unwrap_or(0.0);
            out.push((job, value));
        }
        Ok(Some(out))
    }
}

impl PrometheusApi {
    fn url(&self, path: &str) -> Result<reqwest::Url> {
        let mut url = join_path_url(&self.address, path)?;
        url.set_fragment(None);
        Ok(url)
    }

    fn apply_headers(&self, mut request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request = request.header("User-Agent", user_agent());
        if !self.username.is_empty() {
            request = request.basic_auth(&self.username, Some(&self.password));
        } else if !self.password.is_empty() {
            request = request.basic_auth(&self.tenant_id, Some(&self.password));
        } else if !self.auth_token.is_empty() {
            request = request.bearer_auth(&self.auth_token);
        }
        if !self.tenant_id.is_empty() {
            request = request.header("X-Scope-OrgID", &self.tenant_id);
        }
        request
    }

    fn get(&self, url: reqwest::Url, timeout: Duration) -> Result<Vec<u8>> {
        if timeout.is_zero() {
            return Err(anyhow!("context deadline exceeded"));
        }
        let (_, client) = http_runtime_and_client()?;
        block_on_http(with_deadline(timeout, async move {
            let response = self.apply_headers(client.get(url)).send().await?;
            let status = response.status();
            let body = response.bytes().await?;
            if !status.is_success() {
                let text = String::from_utf8_lossy(&body);
                return Err(anyhow!(
                    "server returned HTTP status: {status}, body: {text:?}"
                ));
            }
            Ok(body.to_vec())
        }))
    }

    /// Matches prometheus/client_golang api/prometheus/v1 DoGetFallback: sends POST with
    /// application/x-www-form-urlencoded body, reads the full response body, and falls back
    /// to GET on 403/405/501 under a single shared deadline covering headers and bodies.
    fn post_with_get_fallback(
        &self,
        mut url: reqwest::Url,
        encoded_args: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>> {
        if timeout.is_zero() {
            return Err(anyhow!("context deadline exceeded"));
        }
        let (_, client) = http_runtime_and_client()?;
        let encoded_args = encoded_args.to_string();
        block_on_http(with_deadline(timeout, async move {
            let response = self
                .apply_headers(
                    client
                        .post(url.clone())
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .body(encoded_args.clone()),
                )
                .send()
                .await?;
            let status = response.status();
            if matches!(
                status,
                reqwest::StatusCode::FORBIDDEN
                    | reqwest::StatusCode::METHOD_NOT_ALLOWED
                    | reqwest::StatusCode::NOT_IMPLEMENTED
            ) {
                let mut response = response;
                while let Ok(Some(_)) = response.chunk().await {}
                url.set_query(if encoded_args.is_empty() {
                    None
                } else {
                    Some(&encoded_args)
                });
                let get_response = self.apply_headers(client.get(url)).send().await?;
                let get_status = get_response.status();
                let get_body = get_response.bytes().await?;
                if !get_status.is_success() {
                    let text = String::from_utf8_lossy(&get_body);
                    return Err(anyhow!(
                        "server returned HTTP status: {get_status}, body: {text:?}"
                    ));
                }
                return Ok(get_body.to_vec());
            }
            let body = response.bytes().await?;
            if !status.is_success() {
                let text = String::from_utf8_lossy(&body);
                return Err(anyhow!(
                    "server returned HTTP status: {status}, body: {text:?}"
                ));
            }
            Ok(body.to_vec())
        }))
    }
}

fn join_path(base: &str, path: &str) -> Result<String> {
    Ok(join_path_url(base, path)?.to_string())
}

fn join_path_url(base: &str, path: &str) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(base).context("parse address")?;
    let base_path = url.path().trim_end_matches('/');
    let suffix = path.trim_start_matches('/');
    let joined = if suffix.is_empty() {
        base_path.to_string()
    } else {
        format!("{base_path}/{suffix}")
    };
    url.set_path(&joined);
    Ok(url)
}

fn http_runtime_and_client() -> Result<&'static (tokio::runtime::Runtime, reqwest::Client)> {
    static HTTP: std::sync::OnceLock<Result<(tokio::runtime::Runtime, reqwest::Client), String>> =
        std::sync::OnceLock::new();
    let res = HTTP.get_or_init(|| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|err| format!("build http runtime: {err}"))?;
        let client = reqwest::Client::builder()
            .build()
            .map_err(|err| format!("build http client: {err}"))?;
        Ok((rt, client))
    });
    res.as_ref().map_err(|err| anyhow!("{err}"))
}

fn block_on_http<F, T>(fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>> + Send,
    T: Send,
{
    let (rt, _) = http_runtime_and_client()?;
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::scope(|s| s.spawn(|| rt.block_on(fut)).join())
            .map_err(|_| anyhow!("http worker thread panicked"))?
    } else {
        rt.block_on(fut)
    }
}

async fn with_deadline<F, T>(timeout: Duration, fut: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    if timeout.is_zero() {
        return Err(anyhow!("context deadline exceeded"));
    }
    match std::time::Instant::now().checked_add(timeout) {
        Some(deadline) => tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), fut)
            .await
            .map_err(|_| anyhow!("context deadline exceeded"))?,
        None => fut.await,
    }
}

/// Parses raw URL query matching Go net/url.ParseQuery (drops pairs with ';' or invalid
/// percent escapes, and preserves raw unescaped bytes without lossy UTF-8 replacement).
fn parse_query_values(url: &reqwest::Url) -> BTreeMap<Vec<u8>, Vec<Vec<u8>>> {
    let mut values: BTreeMap<Vec<u8>, Vec<Vec<u8>>> = BTreeMap::new();
    let raw = match url.query() {
        Some(q) if !q.is_empty() => q,
        _ => return values,
    };
    for pair in raw.split('&') {
        if pair.is_empty() || pair.contains(';') {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        let (Some(k_bytes), Some(v_bytes)) = (query_unescape_bytes(k), query_unescape_bytes(v))
        else {
            continue;
        };
        values.entry(k_bytes).or_default().push(v_bytes);
    }
    values
}

fn query_unescape_bytes(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return None;
                }
                let hi = from_hex(bytes[i + 1])?;
                let lo = from_hex(bytes[i + 2])?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    Some(out)
}

fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn set_query_value(values: &mut BTreeMap<Vec<u8>, Vec<Vec<u8>>>, key: &str, value: String) {
    values.insert(key.as_bytes().to_vec(), vec![value.into_bytes()]);
}

fn encode_query_values(values: &BTreeMap<Vec<u8>, Vec<Vec<u8>>>) -> String {
    let mut parts = Vec::new();
    for (k, vs) in values {
        let ek = form_encode_bytes(k);
        for v in vs {
            parts.push(format!("{ek}={}", form_encode_bytes(v)));
        }
    }
    parts.join("&")
}

fn form_encode_bytes(value: &[u8]) -> String {
    let mut out = String::new();
    for &byte in value {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else if byte == b' ' {
            out.push('+');
        } else {
            out.push('%');
            out.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            out.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    out
}

fn format_time_param(time: SystemTime) -> String {
    let duration = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0));
    let seconds = duration.as_secs() as f64 + f64::from(duration.subsec_nanos()) / 1e9;
    format!("{seconds}")
}

#[derive(Clone, Debug, Default)]
struct Stat {
    total_count: i64,
    job_count: BTreeMap<String, i64>,
}

type Stats = BTreeMap<String, Stat>;

#[derive(Clone, Debug, Default)]
pub struct AnalyzeResult {
    stats: Stats,
    cardinality: u64,
    metric_errors: Vec<String>,
}

pub fn analyze_prometheus<A: PrometheusApiLike + Send + Sync>(
    api: &A,
    metrics: &[String],
    skip: impl Fn(&str) -> bool + Send + Sync + 'static,
    job_concurrency: usize,
    read_timeout: Duration,
    logger: &crate::log::Logger,
) -> Result<AnalyzeResult> {
    let metrics: Vec<String> = metrics
        .iter()
        .filter(|metric| !skip(metric))
        .cloned()
        .collect();
    let concurrency = job_concurrency.max(1).min(metrics.len().max(1));
    let chunk_size = metrics.len().div_ceil(concurrency);
    let stats = Arc::new(Mutex::new(Stats::new()));
    let metric_errors = Arc::new(Mutex::new(Vec::new()));
    let cardinality = Arc::new(std::sync::atomic::AtomicU64::new(0));
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for chunk in metrics.chunks(chunk_size.max(1)) {
            let chunk = chunk.to_vec();
            let stats = Arc::clone(&stats);
            let metric_errors = Arc::clone(&metric_errors);
            let cardinality = Arc::clone(&cardinality);
            let logger = logger.clone();
            handles.push(scope.spawn(move || {
                for metric in chunk {
                    let query = format!("count by (job) ({metric}{{__ignore_usage__=\"\"}})");
                    match api.query(&query, SystemTime::now(), read_timeout) {
                        Ok(Some(vector)) if !vector.is_empty() => {
                            let mut stats_guard =
                                stats.lock().unwrap_or_else(|e| e.into_inner());
                            let counts = stats_guard.entry(metric.clone()).or_default();
                            for (job, value) in vector {
                                let value = value as i64;
                                counts.total_count += value;
                                *counts.job_count.entry(job).or_insert(0) += value;
                                cardinality.fetch_add(
                                    value.max(0) as u64,
                                    std::sync::atomic::Ordering::SeqCst,
                                );
                            }
                            logger.debug(
                                "metric",
                                &[("metric", metric.clone()), ("value", "vector".to_string())],
                            );
                        }
                        Ok(_) => {
                            logger.debug(
                                "no active metrics found for",
                                &[("metric", metric.clone())],
                            );
                        }
                        Err(err) => {
                            let err_str = format!(
                                "skipped {metric} analysis because failed to run query {query}: {err}"
                            );
                            logger.warn(&err_str, &[]);
                            metric_errors
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .push(err_str);
                        }
                    }
                }
            }));
        }
        for handle in handles {
            let _ = handle.join();
        }
    });
    Ok(AnalyzeResult {
        stats: Arc::try_unwrap(stats)
            .map(|mutex| mutex.into_inner().unwrap_or_default())
            .unwrap_or_default(),
        cardinality: Arc::try_unwrap(cardinality)
            .map(|value| value.into_inner())
            .unwrap_or_default(),
        metric_errors: Arc::try_unwrap(metric_errors)
            .map(|mutex| mutex.into_inner().unwrap_or_default())
            .unwrap_or_default(),
    })
}

pub fn identify_metrics_in_prometheus<A: PrometheusApiLike + Send + Sync>(
    metrics_used: &[String],
    api: &A,
    job_concurrency: usize,
    read_timeout: Duration,
    logger: &crate::log::Logger,
) -> Result<MetricsInPrometheus> {
    logger.debug("starting to analyze metrics in use", &[]);
    let in_use = analyze_prometheus(api, metrics_used, |_| false, job_concurrency, read_timeout, logger)?;
    logger.info(
        "active series are being used in dashboards",
        &[("count", in_use.cardinality.to_string())],
    );
    logger.debug("starting to analyze metrics not in use", &[]);
    let metric_names = query_metric_names(api, read_timeout, logger)?;
    let in_use_stats = in_use.stats.clone();
    let not_in_use = analyze_prometheus(
        api,
        &metric_names,
        move |metric| in_use_stats.get(metric).is_some_and(|stat| stat.total_count > 0),
        job_concurrency,
        read_timeout,
        logger,
    )?;
    logger.info(
        "active series are NOT being used in dashboards",
        &[("count", not_in_use.cardinality.to_string())],
    );
    let output = result(in_use, not_in_use);
    logger.info(
        "in use active series metric count",
        &[("count", output.in_use_metric_counts.len().to_string())],
    );
    logger.info(
        "not in use active series metric count",
        &[("count", output.additional_metric_counts.len().to_string())],
    );
    Ok(output)
}

fn query_metric_names<A: PrometheusApiLike + Send + Sync>(
    api: &A,
    read_timeout: Duration,
    logger: &crate::log::Logger,
) -> Result<Vec<String>> {
    let end = SystemTime::now();
    let start = end - Duration::from_secs(10 * 60);
    let names = with_backoff(read_timeout, || api.label_values("__name__", start, end, read_timeout))
        .map_err(|err| anyhow!("error querying for metric names: {err}"))?;
    logger.info("found metric names", &[("count", names.len().to_string())]);
    Ok(names)
}

fn with_backoff<T>(timeout: Duration, f: impl Fn() -> Result<T>) -> Result<T> {
    let start = std::time::Instant::now();
    let mut delay = Duration::from_millis(0);
    let mut last_err = None;
    for _ in 0..10 {
        match f() {
            Ok(value) => return Ok(value),
            Err(err) => last_err = Some(err),
        }
        if start.elapsed() >= timeout {
            break;
        }
        delay = (delay * 2).max(Duration::from_millis(100));
        std::thread::sleep(delay.min(Duration::from_secs(10)).min(timeout.saturating_sub(start.elapsed())));
    }
    Err(last_err.unwrap_or_else(|| anyhow!("context deadline exceeded")))
}

fn result(in_use: AnalyzeResult, not_in_use: AnalyzeResult) -> MetricsInPrometheus {
    let mut in_use_metric_counts = in_use.metrics_counts();
    let mut additional_metric_counts = not_in_use.metrics_counts();
    in_use_metric_counts.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.metric.cmp(&b.metric)));
    additional_metric_counts
        .sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.metric.cmp(&b.metric)));
    MetricsInPrometheus {
        in_use_active_series: in_use.cardinality,
        additional_active_series: not_in_use.cardinality,
        in_use_metric_counts,
        additional_metric_counts,
        total_active_series: in_use.cardinality + not_in_use.cardinality,
        errors: in_use
            .metric_errors
            .into_iter()
            .chain(not_in_use.metric_errors)
            .collect(),
    }
}

impl AnalyzeResult {
    pub fn metrics_counts(&self) -> Vec<MetricCount> {
        let mut counts = Vec::new();
        for (metric, stat) in &self.stats {
            let mut job_counts = Vec::new();
            for (job, count) in &stat.job_count {
                job_counts.push(JobCount {
                    job: job.clone(),
                    count: *count,
                });
            }
            job_counts.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.job.cmp(&b.job)));
            counts.push(MetricCount {
                metric: metric.clone(),
                count: stat.total_count,
                job_counts,
            });
        }
        counts.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.metric.cmp(&b.metric)));
        counts
    }
}

fn marshal_indent_go<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let text = serde_json::to_string_pretty(value)?;
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '<' => out.push_str("\\u003c"),
            '>' => out.push_str("\\u003e"),
            '&' => out.push_str("\\u0026"),
            _ => out.push(ch),
        }
    }
    Ok(out.into_bytes())
}

pub fn run(ctx: &KingpinContext, _env: &EnvVarNames) -> Result<()> {
    let cmd = PrometheusAnalyzeCommand {
        address: ctx.flag("address").to_string(),
        prometheus_http_prefix: ctx.flag("prometheus-http-prefix").to_string(),
        username: ctx.flag("user").to_string(),
        tenant_id: ctx.flag("id").to_string(),
        password: ctx.flag("key").to_string(),
        auth_token: ctx.flag("auth-token").to_string(),
        read_timeout: if ctx.flag("read-timeout").is_empty() {
            Duration::from_secs(30)
        } else {
            ctx.duration("read-timeout")
        },
        grafana_metrics_file: if ctx.flag("grafana-metrics-file").is_empty() {
            "metrics-in-grafana.json".to_string()
        } else {
            ctx.flag("grafana-metrics-file").to_string()
        },
        ruler_metrics_file: if ctx.flag("ruler-metrics-file").is_empty() {
            "metrics-in-ruler.json".to_string()
        } else {
            ctx.flag("ruler-metrics-file").to_string()
        },
        output_file: if ctx.flag("output").is_empty() {
            "prometheus-metrics.json".to_string()
        } else {
            ctx.flag("output").to_string()
        },
        concurrency: if ctx.int("concurrency") <= 0 {
            std::thread::available_parallelism()
                .map(|value| value.get())
                .unwrap_or(1)
        } else {
            ctx.int("concurrency") as usize
        },
        logger: crate::log::Logger::default(),
    };
    cmd.run().map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[derive(Debug, Clone)]
    struct RecordedRequest {
        method: String,
        target: String,
        content_type: Option<String>,
        body: String,
    }

    fn spawn_mock_prometheus() -> (String, std::thread::JoinHandle<Vec<RecordedRequest>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            let mut recorded = Vec::new();
            // 1 in-use query + 1 label values request + 1 unused metric query
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let n = stream.read(&mut tmp).unwrap();
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = head.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("").to_string();
                let target = parts.next().unwrap_or("").to_string();
                let mut content_len = 0usize;
                let mut content_type = None;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        let k_lower = k.trim().to_ascii_lowercase();
                        if k_lower == "content-length" {
                            content_len = v.trim().parse().unwrap_or(0);
                        } else if k_lower == "content-type" {
                            content_type = Some(v.trim().to_string());
                        }
                    }
                }
                while buf.len() < header_end + 4 + content_len {
                    let n = stream.read(&mut tmp).unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = String::from_utf8_lossy(
                    &buf[header_end + 4..header_end + 4 + content_len],
                )
                .to_string();
                let resp_body = if target.starts_with("/prometheus/api/v1/query") && method == "POST"
                {
                    r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"app"},"value":[1700000000,"3"]}]}}"#
                } else if target.starts_with("/prometheus/api/v1/label/__name__/values?")
                    && method == "GET"
                {
                    r#"{"status":"success","data":["http_requests_total","unused_metric"]}"#
                } else {
                    let msg = "404 page not found\n";
                    let resp = format!(
                        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{msg}",
                        msg.len()
                    );
                    stream.write_all(resp.as_bytes()).unwrap();
                    recorded.push(RecordedRequest {
                        method,
                        target,
                        content_type,
                        body,
                    });
                    continue;
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                stream.write_all(resp.as_bytes()).unwrap();
                recorded.push(RecordedRequest {
                    method,
                    target,
                    content_type,
                    body,
                });
            }
            recorded
        });
        (format!("http://{addr}"), handle)
    }

    fn run_analyze_case(use_prefix_flag: bool) {
        let (base_url, handle) = spawn_mock_prometheus();
        let dir = tempfile::tempdir().unwrap();
        let grafana_file = dir.path().join("metrics-in-grafana.json");
        let output_file = dir.path().join("prometheus-metrics.json");
        std::fs::write(&grafana_file, r#"{"metricsUsed":["http_requests_total"]}"#).unwrap();

        let (address, prometheus_http_prefix) = if use_prefix_flag {
            (base_url, "/prometheus".to_string())
        } else {
            (format!("{base_url}/prometheus"), String::new())
        };

        let cmd = PrometheusAnalyzeCommand {
            address,
            prometheus_http_prefix,
            tenant_id: "tenant-1".to_string(),
            read_timeout: Duration::from_secs(5),
            grafana_metrics_file: grafana_file.to_string_lossy().to_string(),
            ruler_metrics_file: dir.path().join("missing.json").to_string_lossy().to_string(),
            output_file: output_file.to_string_lossy().to_string(),
            concurrency: 1,
            ..Default::default()
        };
        let result = cmd.run().unwrap();
        assert_eq!(result.in_use_active_series, 3);
        assert_eq!(result.additional_active_series, 3);
        assert_eq!(result.total_active_series, 6);

        let requests = handle.join().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].method, "POST");
        assert_eq!(requests[0].target, "/prometheus/api/v1/query");
        assert_eq!(
            requests[0].content_type.as_deref(),
            Some("application/x-www-form-urlencoded")
        );
        assert!(
            requests[0].body.starts_with(
                "query=count+by+%28job%29+%28http_requests_total%7B__ignore_usage__%3D%22%22%7D%29&time="
            ),
            "unexpected query body: {}",
            requests[0].body
        );
        assert_eq!(requests[1].method, "GET");
        assert!(
            requests[1]
                .target
                .starts_with("/prometheus/api/v1/label/__name__/values?end="),
            "unexpected label values target: {}",
            requests[1].target
        );
        assert!(requests[1].target.contains("&start="));
        assert_eq!(requests[2].method, "POST");
        assert_eq!(requests[2].target, "/prometheus/api/v1/query");
    }

    #[test]
    fn analyze_prometheus_preserves_prefix_flag_and_posts_queries() {
        run_analyze_case(true);
    }

    #[test]
    fn analyze_prometheus_preserves_address_path_and_posts_queries() {
        run_analyze_case(false);
    }

    fn read_http_request(stream: &mut std::net::TcpStream) -> std::io::Result<RecordedRequest> {
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "EOF before HTTP header terminator",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let mut lines = head.lines();
        let req_line = lines.next().unwrap_or("");
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut content_len = 0usize;
        let mut content_type = None;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let k_lower = k.trim().to_ascii_lowercase();
                if k_lower == "content-length" {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if k_lower == "content-type" {
                    content_type = Some(v.trim().to_string());
                }
            }
        }
        while buf.len() < header_end + 4 + content_len {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "EOF before HTTP body completed",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body = String::from_utf8_lossy(
            &buf[header_end + 4..header_end + 4 + content_len],
        )
        .to_string();
        Ok(RecordedRequest {
            method,
            target,
            content_type,
            body,
        })
    }

    fn write_http_response(stream: &mut std::net::TcpStream, status: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(resp.as_bytes());
        let _ = stream.flush();
    }

    struct BoundedMockServer {
        addr: std::net::SocketAddr,
        stop: Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<Vec<RecordedRequest>>>,
    }

    impl BoundedMockServer {
        fn start<F>(handler: F) -> Self
        where
            F: Fn(usize, &RecordedRequest, &mut std::net::TcpStream) + Send + Sync + 'static,
        {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stop_bg = Arc::clone(&stop);
            let handler = Arc::new(handler);
            let handle = std::thread::spawn(move || {
                let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
                let next_idx = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let mut workers = Vec::new();
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while !stop_bg.load(std::sync::atomic::Ordering::SeqCst)
                    && std::time::Instant::now() < deadline
                {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let _ = stream.set_nonblocking(false);
                            let handler = Arc::clone(&handler);
                            let recorded = Arc::clone(&recorded);
                            let next_idx = Arc::clone(&next_idx);
                            workers.push(std::thread::spawn(move || {
                                if let Ok(req) = read_http_request(&mut stream) {
                                    let idx = next_idx
                                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                    recorded.lock().unwrap().push(req.clone());
                                    handler(idx, &req, &mut stream);
                                }
                            }));
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(_) => break,
                    }
                }
                for worker in workers {
                    let _ = worker.join();
                }
                Arc::try_unwrap(recorded).unwrap().into_inner().unwrap()
            });
            Self {
                addr,
                stop,
                handle: Some(handle),
            }
        }

        fn finish(mut self) -> Vec<RecordedRequest> {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            self.handle.take().unwrap().join().unwrap()
        }
    }

    impl Drop for BoundedMockServer {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    #[test]
    fn analyze_prometheus_merges_base_query_params_and_strips_fragment() {
        let vector_body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"app"},"value":[1700000000,"2"]}]}}"#;
        let labels_body = r#"{"status":"success","data":["http_requests_total"]}"#;

        let server = BoundedMockServer::start(move |idx, _req, stream| match idx {
            0 => write_http_response(stream, "405 Method Not Allowed", "no post"),
            1 => write_http_response(stream, "200 OK", vector_body),
            2 => write_http_response(stream, "200 OK", labels_body),
            _ => write_http_response(stream, "500 Internal Server Error", "unexpected"),
        });

        let api = PrometheusApi {
            address: format!(
                "http://{}/prom/sub?cluster=eu&cluster=us&query=old&time=1&start=1&end=2&route=%FF&semi=a;b&bad=%ZZ#frag",
                server.addr
            ),
            username: String::new(),
            tenant_id: "tenant-1".to_string(),
            password: String::new(),
            auth_token: String::new(),
        };

        let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let result = api.query("up", t, Duration::from_secs(5)).unwrap();
        assert_eq!(result, Some(vec![("app".to_string(), 2.0)]));

        let labels = api
            .label_values(
                "__name__",
                UNIX_EPOCH + Duration::from_secs(1_699_999_400),
                t,
                Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(labels, vec!["http_requests_total".to_string()]);

        let requests = server.finish();
        assert_eq!(requests.len(), 3);

        // POST keeps raw base query without fragment; form body merges Go-style (replaces
        // colliding query/time, retains repeated cluster, preserves opaque %FF, drops ';' and %ZZ).
        assert_eq!(requests[0].method, "POST");
        assert_eq!(
            requests[0].target,
            "/prom/sub/api/v1/query?cluster=eu&cluster=us&query=old&time=1&start=1&end=2&route=%FF&semi=a;b&bad=%ZZ"
        );
        assert!(!requests[0].target.contains('#'));
        assert_eq!(
            requests[0].body,
            "cluster=eu&cluster=us&end=2&query=up&route=%FF&start=1&time=1700000000"
        );

        // Fallback GET carries the exact merged query parameters, without fragment.
        assert_eq!(requests[1].method, "GET");
        assert_eq!(
            requests[1].target,
            "/prom/sub/api/v1/query?cluster=eu&cluster=us&end=2&query=up&route=%FF&start=1&time=1700000000"
        );

        // /api/v1/label/__name__/values replaces start/end, retains repeated cluster & %FF, drops ';' & %ZZ.
        assert_eq!(requests[2].method, "GET");
        assert_eq!(
            requests[2].target,
            "/prom/sub/api/v1/label/__name__/values?cluster=eu&cluster=us&end=1700000000&query=old&route=%FF&start=1699999400&time=1"
        );
    }

    #[test]
    fn post_with_get_fallback_retries_on_403_405_501_with_identical_args() {
        let vector_body = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"api"},"value":[1700000000,"5"]}]}}"#;
        for (code, status_line) in [
            (403, "403 Forbidden"),
            (405, "405 Method Not Allowed"),
            (501, "501 Not Implemented"),
        ] {
            let server = BoundedMockServer::start(move |idx, _req, stream| {
                if idx == 0 {
                    write_http_response(stream, status_line, "fallback");
                } else {
                    write_http_response(stream, "200 OK", vector_body);
                }
            });

            let api = PrometheusApi {
                address: format!("http://{}/prom?cluster=eu#frag", server.addr),
                username: String::new(),
                tenant_id: "tenant-1".to_string(),
                password: String::new(),
                auth_token: String::new(),
            };
            let result = api
                .query("up", UNIX_EPOCH + Duration::from_secs(1_700_000_000), Duration::from_secs(5))
                .unwrap_or_else(|err| panic!("expected fallback GET to succeed for HTTP {code}: {err}"));
            assert_eq!(result, Some(vec![("api".to_string(), 5.0)]));

            let requests = server.finish();
            assert_eq!(requests.len(), 2, "HTTP {code} should perform POST then GET");
            assert_eq!(requests[0].method, "POST");
            assert_eq!(requests[0].target, "/prom/api/v1/query?cluster=eu");
            assert_eq!(requests[0].body, "cluster=eu&query=up&time=1700000000");
            assert_eq!(requests[1].method, "GET");
            assert_eq!(
                requests[1].target,
                format!("/prom/api/v1/query?{}", requests[0].body)
            );
        }
    }

    #[test]
    fn post_with_get_fallback_does_not_retry_on_500() {
        let server = BoundedMockServer::start(|_idx, _req, stream| {
            write_http_response(stream, "500 Internal Server Error", "boom");
        });

        let api = PrometheusApi {
            address: format!("http://{}/prom", server.addr),
            username: String::new(),
            tenant_id: "tenant-1".to_string(),
            password: String::new(),
            auth_token: String::new(),
        };
        let err = api
            .query("up", UNIX_EPOCH + Duration::from_secs(1_700_000_000), Duration::from_secs(5))
            .expect_err("HTTP 500 must not fall back to GET");
        assert!(err.to_string().contains("500"), "{err}");
        let requests = server.finish();
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, vec!["POST"]);
    }

    #[test]
    fn zero_timeout_fails_immediately_for_api_and_cli() {
        let server = BoundedMockServer::start(|_idx, _req, stream| {
            write_http_response(stream, "200 OK", r#"{"status":"success","data":[]}"#);
        });
        let api = PrometheusApi {
            address: format!("http://{}/prom", server.addr),
            username: String::new(),
            tenant_id: String::new(),
            password: String::new(),
            auth_token: String::new(),
        };

        let err = api
            .query("up", UNIX_EPOCH, Duration::ZERO)
            .expect_err("zero timeout on query must fail immediately");
        assert!(err.to_string().contains("context deadline exceeded"), "{err}");

        let err = api
            .label_values("__name__", UNIX_EPOCH, UNIX_EPOCH, Duration::ZERO)
            .expect_err("zero timeout on label_values must fail immediately");
        assert!(err.to_string().contains("context deadline exceeded"), "{err}");

        // CLI-level --read-timeout=0s must NOT silently substitute 30s.
        let dir = tempfile::tempdir().unwrap();
        let grafana_file = dir.path().join("metrics-in-grafana.json");
        let output_file = dir.path().join("prometheus-metrics.json");
        std::fs::write(&grafana_file, r#"{"metricsUsed":["http_requests_total"]}"#).unwrap();

        let ctx = KingpinContext::new(vec!["analyze".into(), "prometheus".into()])
            .with_flag("address", &format!("http://{}/prom", server.addr))
            .with_flag("read-timeout", "0s")
            .with_flag("grafana-metrics-file", &grafana_file.display().to_string())
            .with_flag("ruler-metrics-file", &dir.path().join("missing.json").display().to_string())
            .with_flag("output", &output_file.display().to_string())
            .with_flag("concurrency", "1");
        let cli_err = run(&ctx, &EnvVarNames::default())
            .expect_err("CLI --read-timeout=0s must fail with deadline exceeded");
        assert!(
            cli_err.to_string().contains("context deadline exceeded"),
            "unexpected CLI error: {cli_err}"
        );

        let requests = server.finish();
        assert!(
            requests.is_empty(),
            "zero timeout must send 0 HTTP requests, got: {requests:?}"
        );
    }

    #[test]
    fn post_with_get_fallback_enforces_single_shared_deadline_including_body() {
        // 1. Duration::MAX must not panic in Instant arithmetic.
        let fast_server = BoundedMockServer::start(|_idx, _req, stream| {
            write_http_response(
                stream,
                "200 OK",
                r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
            );
        });
        let fast_api = PrometheusApi {
            address: format!("http://{}/prom", fast_server.addr),
            username: String::new(),
            tenant_id: String::new(),
            password: String::new(),
            auth_token: String::new(),
        };
        assert_eq!(
            fast_api.query("up", UNIX_EPOCH, Duration::MAX).unwrap(),
            Some(Vec::new())
        );
        let _ = fast_server.finish();

        // 2. Shared deadline across POST (200ms -> 405) + fallback GET (headers flushed
        // immediately at ~200ms, body delayed 200ms => 200ms each < 300ms, combined 400ms > 300ms):
        // GET headers arrive well inside the deadline and body read must fail on the shared budget.
        let slow_get_body_server = BoundedMockServer::start(|idx, _req, stream| {
            if idx == 0 {
                std::thread::sleep(Duration::from_millis(200));
                write_http_response(stream, "405 Method Not Allowed", "use get");
            } else {
                let body = r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#;
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(headers.as_bytes());
                let _ = stream.flush();
                std::thread::sleep(Duration::from_millis(200));
                let _ = stream.write_all(body.as_bytes());
                let _ = stream.flush();
            }
        });
        let api = PrometheusApi {
            address: format!("http://{}/prom", slow_get_body_server.addr),
            username: String::new(),
            tenant_id: "tenant-1".to_string(),
            password: String::new(),
            auth_token: String::new(),
        };
        let err = api
            .query("up", UNIX_EPOCH, Duration::from_millis(300))
            .expect_err("slow GET body exceeding shared deadline must fail");
        assert!(
            err.to_string().contains("context deadline exceeded"),
            "expected deadline error, got: {err}"
        );
        let requests = slow_get_body_server.finish();
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(
            methods,
            vec!["POST", "GET"],
            "expected POST followed by fallback GET, got: {requests:?}"
        );

        // 3. Slow 405 body held open past deadline: must fail with deadline exceeded and
        // never issue the fallback GET. Concurrent accept ensures a premature GET would be
        // accepted and recorded immediately instead of blocked behind POST.
        let slow_405_body_server = BoundedMockServer::start(|_idx, req, stream| {
            if req.method == "GET" {
                write_http_response(
                    stream,
                    "200 OK",
                    r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
                );
                return;
            }
            let body = "delayed-405-body";
            let headers = format!(
                "HTTP/1.1 405 Method Not Allowed\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(headers.as_bytes());
            let _ = stream.flush();
            std::thread::sleep(Duration::from_millis(350));
            let _ = stream.write_all(body.as_bytes());
            let _ = stream.flush();
        });
        let api_405 = PrometheusApi {
            address: format!("http://{}/prom", slow_405_body_server.addr),
            username: String::new(),
            tenant_id: "tenant-1".to_string(),
            password: String::new(),
            auth_token: String::new(),
        };
        let err = api_405
            .query("up", UNIX_EPOCH, Duration::from_millis(180))
            .expect_err("slow 405 body exceeding deadline must fail");
        assert!(
            err.to_string().contains("context deadline exceeded"),
            "expected deadline error, got: {err}"
        );
        let requests = slow_405_body_server.finish();
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(
            methods,
            vec!["POST"],
            "fallback GET must not be sent after 405 body expires deadline"
        );

        // 4. Truncated 405 POST body with time remaining must still fall back to GET and succeed.
        let truncated_405_server = BoundedMockServer::start(|idx, _req, stream| {
            if idx == 0 {
                let headers = "HTTP/1.1 405 Method Not Allowed\r\nContent-Type: text/plain\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial";
                let _ = stream.write_all(headers.as_bytes());
                let _ = stream.flush();
            } else {
                write_http_response(
                    stream,
                    "200 OK",
                    r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#,
                );
            }
        });
        let api_truncated = PrometheusApi {
            address: format!("http://{}/prom", truncated_405_server.addr),
            username: String::new(),
            tenant_id: "tenant-1".to_string(),
            password: String::new(),
            auth_token: String::new(),
        };
        assert_eq!(
            api_truncated
                .query("up", UNIX_EPOCH, Duration::from_secs(2))
                .expect("truncated 405 body with time remaining must fall back to GET"),
            Some(Vec::new())
        );
        let requests = truncated_405_server.finish();
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(
            methods,
            vec!["POST", "GET"],
            "expected POST followed by fallback GET after truncated 405 body"
        );
    }

    #[test]
    fn empty_errors_serializes_as_null_matching_go_nil_slice() {
        let empty = MetricsInPrometheus::default();
        let json = serde_json::to_string(&empty).unwrap();
        assert!(
            json.contains(r#""errors":null"#),
            "expected empty errors to serialize as null: {json}"
        );

        let with_err = MetricsInPrometheus {
            errors: vec!["boom".to_string()],
            ..Default::default()
        };
        let json_err = serde_json::to_string(&with_err).unwrap();
        assert!(
            json_err.contains(r#""errors":["boom"]"#),
            "expected non-empty errors array: {json_err}"
        );
    }
}
