//! Shared test helpers ported from github.com/grafana/mimir/tools/querytee/*_test.go

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use http::{HeaderMap, Request};
use mimir_common::logging::{LogLevel, Logger};
use mimir_query_tee::backend::{BackendResponse, ProxyBackend};
use mimir_query_tee::comparator::SampleComparisonOptions;
use mimir_query_tee::comparator::{ModelTime, SamplesComparator};
use mimir_query_tee::config::{ResponsesComparator, Route};
use mimir_query_tee::endpoint::QueryRequestDecoder;
use mimir_query_tee::{ComparisonResult, ProxyMetrics};
use reqwest::Url;

pub struct MockLogger {
    pub messages: Mutex<Vec<(LogLevel, BTreeMap<String, String>)>>,
}

impl Default for MockLogger {
    fn default() -> Self {
        Self {
            messages: Mutex::new(Vec::new()),
        }
    }
}

impl MockLogger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn messages(&self) -> Vec<(LogLevel, BTreeMap<String, String>)> {
        self.messages.lock().map(|m| m.clone()).unwrap_or_default()
    }

    pub fn contains(&self, msg: &str) -> bool {
        self.messages()
            .iter()
            .any(|(_, m)| m.get("msg").map(String::as_str) == Some(msg))
    }

    pub fn has(&self, msg: &str, key: &str, value: &str) -> bool {
        self.messages().iter().any(|(_, m)| {
            m.get("msg").map(String::as_str) == Some(msg)
                && m.get(key).map(String::as_str) == Some(value)
        })
    }
}

impl Logger for MockLogger {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        let mut map = BTreeMap::new();
        for (k, v) in kvs {
            map.insert((*k).to_string(), (*v).to_string());
        }
        if let Ok(mut messages) = self.messages.lock() {
            messages.push((level, map));
        }
    }
}

#[derive(Clone)]
pub struct MockBackend {
    pub name: String,
    pub endpoint: Url,
    pub preferred: bool,
    pub request_proportion: Arc<Mutex<f64>>,
    pub configured_proportion: bool,
    pub min_age: Duration,
    pub exclude_tenants: Vec<String>,
    pub include_tenants: Vec<String>,
    pub latencies: Arc<Vec<Duration>>,
    pub status: u16,
    pub content_type: String,
    pub body: Bytes,
    pub error: Option<String>,
    pub calls: Arc<AtomicUsize>,
}

impl MockBackend {
    pub fn new(name: &str, preferred: bool) -> Self {
        Self {
            name: name.to_string(),
            endpoint: Url::parse("http://localhost:9090")
                .or_else(|_| Url::parse("http://localhost"))
                .unwrap_or_else(|_| {
                    Url::parse("http://127.0.0.1").unwrap_or_else(|_| unreachable!("valid url"))
                }),
            preferred,
            request_proportion: Arc::new(Mutex::new(1.0)),
            configured_proportion: false,
            min_age: Duration::ZERO,
            exclude_tenants: Vec::new(),
            include_tenants: Vec::new(),
            latencies: Arc::new(Vec::new()),
            status: 200,
            content_type: "application/json".to_string(),
            body: Bytes::from_static(b"{}"),
            error: None,
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_latencies(mut self, latencies: &[Duration]) -> Self {
        self.latencies = Arc::new(latencies.to_vec());
        self
    }

    pub fn with_response(mut self, status: u16, content_type: &str, body: &str) -> Self {
        self.status = status;
        self.content_type = content_type.to_string();
        self.body = Bytes::from(body.to_string());
        self
    }

    pub fn with_tenants(mut self, exclude: &[&str], include: &[&str]) -> Self {
        self.exclude_tenants = exclude.iter().map(|s| s.to_string()).collect();
        self.include_tenants = include.iter().map(|s| s.to_string()).collect();
        self
    }

    pub fn with_min_age(mut self, age: Duration) -> Self {
        self.min_age = age;
        self
    }
}

impl ProxyBackend for MockBackend {
    fn name(&self) -> &str {
        &self.name
    }

    fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    fn preferred(&self) -> bool {
        self.preferred
    }

    fn request_proportion(&self) -> f64 {
        self.request_proportion.lock().map(|v| *v).unwrap_or(1.0)
    }

    fn set_request_proportion(&self, proportion: f64) {
        if let Ok(mut value) = self.request_proportion.lock() {
            *value = proportion;
        }
    }

    fn has_configured_proportion(&self) -> bool {
        self.configured_proportion
    }

    fn min_data_queried_age(&self) -> Duration {
        self.min_age
    }

    fn should_handle_query(&self, min_query_time: Option<chrono::DateTime<Utc>>) -> bool {
        let Some(min_query_time) = min_query_time else {
            return true;
        };
        if self.min_age == Duration::ZERO {
            return true;
        }
        let cutoff = Utc::now() - chrono::Duration::from_std(self.min_age).unwrap_or_default();
        min_query_time < cutoff
    }

    fn should_handle_tenants(&self, tenant_ids: &[String]) -> bool {
        if !self.include_tenants.is_empty() {
            if tenant_ids.is_empty() {
                return false;
            }
            return tenant_ids.iter().all(|t| self.include_tenants.contains(t));
        }
        if self.exclude_tenants.is_empty() || tenant_ids.is_empty() {
            return true;
        }
        tenant_ids.iter().any(|t| !self.exclude_tenants.contains(t))
    }

    fn forward_request(
        &self,
        _req: Request<Bytes>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = BackendResponse> + Send + '_>> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let latency = self.latencies.get(index).copied().unwrap_or(Duration::ZERO);
        let response = BackendResponse {
            elapsed: latency,
            status: self.status,
            body: self.body.clone(),
            content_type: self.content_type.clone(),
            headers: HeaderMap::new(),
            error: self.error.clone(),
        };
        Box::pin(async move { response })
    }
}

pub struct MockComparator {
    pub result: ComparisonResult,
    pub error: Option<String>,
    pub calls: AtomicUsize,
    pub by_body: Mutex<BTreeMap<String, ComparisonResult>>,
}

impl MockComparator {
    pub fn new(result: ComparisonResult, error: Option<&str>) -> Arc<Self> {
        Arc::new(Self {
            result,
            error: error.map(str::to_string),
            calls: AtomicUsize::new(0),
            by_body: Mutex::new(BTreeMap::new()),
        })
    }
}

impl ResponsesComparator for MockComparator {
    fn compare(
        &self,
        _expected: &[u8],
        actual: &[u8],
        _evaluation_time: chrono::DateTime<Utc>,
    ) -> (ComparisonResult, Result<(), String>) {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let body = String::from_utf8_lossy(actual).to_string();
        let result = self
            .by_body
            .lock()
            .ok()
            .and_then(|m| m.get(&body).copied())
            .unwrap_or(self.result);
        let err = self.error.clone().map_or(Ok(()), Err);
        (result, err)
    }
}

pub fn metrics() -> Arc<ProxyMetrics> {
    Arc::new(ProxyMetrics::new(Some(&prometheus::Registry::new())))
}

pub fn metrics_with_registry() -> (Arc<ProxyMetrics>, Arc<prometheus::Registry>) {
    let registry = Arc::new(prometheus::Registry::new());
    (
        Arc::new(ProxyMetrics::new(Some(registry.as_ref()))),
        registry,
    )
}

pub fn endpoint_with(
    backends: Vec<Arc<MockBackend>>,
    comparator: Option<Arc<dyn ResponsesComparator>>,
) -> mimir_query_tee::ProxyEndpoint {
    let backends: Vec<Arc<dyn ProxyBackend>> = backends
        .into_iter()
        .map(|b| b as Arc<dyn ProxyBackend>)
        .collect();
    mimir_query_tee::ProxyEndpoint::new(
        backends,
        Route {
            route_name: "test".to_string(),
            ..Default::default()
        },
        metrics(),
        MockLogger::new(),
        comparator,
        Duration::ZERO,
        1.0,
        false,
        Arc::new(mimir_query_tee::CodecQueryDecoder::default()),
    )
}

pub fn endpoint_with_samples_comparator(
    backends: Vec<Arc<MockBackend>>,
    opts: SampleComparisonOptions,
    skip_preferred_failures: bool,
) -> mimir_query_tee::ProxyEndpoint {
    let comparator: Arc<dyn ResponsesComparator> = Arc::new(SamplesComparator::new(opts));
    let backends: Vec<Arc<dyn ProxyBackend>> = backends
        .into_iter()
        .map(|b| b as Arc<dyn ProxyBackend>)
        .collect();
    mimir_query_tee::ProxyEndpoint::new(
        backends,
        Route {
            route_name: "test".to_string(),
            ..Default::default()
        },
        metrics(),
        MockLogger::new(),
        Some(comparator),
        Duration::ZERO,
        1.0,
        skip_preferred_failures,
        Arc::new(mimir_query_tee::CodecQueryDecoder::default()),
    )
}

pub struct NullDecoder;
impl QueryRequestDecoder for NullDecoder {
    fn decode_min_time(&self, _req: &Request<Bytes>) -> Option<ModelTime> {
        None
    }
}
