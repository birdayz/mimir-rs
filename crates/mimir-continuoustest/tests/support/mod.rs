#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::cortexpb::{MetricMetadata, TimeSeries};

use mimir_continuoustest::client::{Metadata, RequestOption};
use mimir_continuoustest::util::{Matrix, Vector, WriteProtocol};
use mimir_continuoustest::write_read_util::MimirClient;

pub type ResponseQueue = std::sync::Arc<
    std::sync::Mutex<Vec<Result<Vec<mimir_continuoustest::util::SampleStream>, String>>>,
>;

#[derive(Debug, Clone)]
pub enum Call {
    WriteSeries(Vec<TimeSeries>, Vec<MetricMetadata>),
    QueryRange(String, i64, i64, i64),
    Query(String, i64),
    Metadata(String),
    Protocol,
}

#[derive(Clone, Default)]
pub struct MockClient {
    pub calls: Arc<Mutex<Vec<Call>>>,
    pub write_status: Arc<Mutex<(i32, Option<String>)>>,
    pub query_range_response: Arc<Mutex<Option<Result<Matrix, String>>>>,
    pub query_response: Arc<Mutex<Option<Result<Vector, String>>>>,
    pub metadata_response: Arc<Mutex<HashMap<String, Result<Metadata, String>>>>,
    pub protocol: Arc<Mutex<WriteProtocol>>,
}

impl MockClient {
    pub fn new() -> Self {
        Self {
            write_status: Arc::new(Mutex::new((200, None))),
            protocol: Arc::new(Mutex::new(WriteProtocol::Prometheus)),
            ..Default::default()
        }
    }

    pub fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    pub fn count(&self, pred: impl Fn(&Call) -> bool) -> usize {
        self.calls().iter().filter(|c| pred(c)).count()
    }

    pub fn writes(&self) -> Vec<(Vec<TimeSeries>, Vec<MetricMetadata>)> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::WriteSeries(s, m) => Some((s, m)),
                _ => None,
            })
            .collect()
    }

    pub fn query_ranges(&self) -> Vec<(String, i64, i64, i64)> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::QueryRange(q, s, e, st) => Some((q, s, e, st)),
                _ => None,
            })
            .collect()
    }

    pub fn queries(&self) -> Vec<(String, i64)> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::Query(q, ts) => Some((q, ts)),
                _ => None,
            })
            .collect()
    }
}

#[async_trait]
impl MimirClient for MockClient {
    async fn write_series(
        &self,
        series: &[TimeSeries],
        metadata: &[MetricMetadata],
    ) -> (i32, Result<(), String>) {
        self.calls
            .lock()
            .unwrap()
            .push(Call::WriteSeries(series.to_vec(), metadata.to_vec()));
        let (status, err) = self.write_status.lock().unwrap().clone();
        (status, err.map_or(Ok(()), Err))
    }

    async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        _options: &[RequestOption],
    ) -> Result<Matrix, String> {
        self.calls.lock().unwrap().push(Call::QueryRange(
            query.to_string(),
            start_ms,
            end_ms,
            step_ms,
        ));
        self.query_range_response
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        _options: &[RequestOption],
    ) -> Result<Vector, String> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Query(query.to_string(), ts_ms));
        self.query_response
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    async fn metadata(&self, metric_name: &str) -> Result<Metadata, String> {
        self.calls
            .lock()
            .unwrap()
            .push(Call::Metadata(metric_name.to_string()));
        self.metadata_response
            .lock()
            .unwrap()
            .get(metric_name)
            .cloned()
            .unwrap_or_else(|| Ok(Metadata::default()))
    }

    fn protocol(&self) -> WriteProtocol {
        *self.protocol.lock().unwrap()
    }
}

pub struct NopLogger;

impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

pub mod http;

pub fn counter_value(reg: &prometheus::Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    for family in reg.gather() {
        if family.get_name() != name {
            continue;
        }
        for metric in family.get_metric() {
            let mut ok = true;
            for (k, v) in labels {
                let found = metric
                    .get_label()
                    .iter()
                    .any(|lp| lp.get_name() == *k && lp.get_value() == *v);
                if !found {
                    ok = false;
                    break;
                }
            }
            if ok {
                return metric.get_counter().get_value();
            }
        }
    }
    0.0
}

pub fn metric_family_exists(reg: &prometheus::Registry, name: &str) -> bool {
    reg.gather().iter().any(|f| f.get_name() == name)
}

pub fn nop_logger() -> Arc<dyn Logger> {
    Arc::new(NopLogger)
}

pub fn test_config_float() -> mimir_continuoustest::config::WriteReadSeriesTestConfig {
    mimir_continuoustest::config::WriteReadSeriesTestConfig {
        num_series: 2,
        with_floats: true,
        with_histograms: false,
        ..Default::default()
    }
}

pub fn test_config_hist() -> mimir_continuoustest::config::WriteReadSeriesTestConfig {
    mimir_continuoustest::config::WriteReadSeriesTestConfig {
        num_series: 2,
        with_floats: false,
        with_histograms: true,
        ..Default::default()
    }
}

pub fn test_config_ooo() -> mimir_continuoustest::config::WriteReadOOOTestConfig {
    mimir_continuoustest::config::WriteReadOOOTestConfig {
        enabled: true,
        num_series: 2,
        max_ooo_lag: std::time::Duration::from_secs(3600),
        max_query_age: std::time::Duration::from_secs(3 * 24 * 3600),
    }
}

pub fn float_samples_sum(
    from: i64,
    to: i64,
    num_series: i64,
    step: i64,
    generate_value: &dyn Fn(i64) -> f64,
) -> Vec<mimir_continuoustest::util::SamplePair> {
    let mut out = Vec::new();
    let mut ts = from;
    while ts <= to {
        out.push(mimir_continuoustest::util::SamplePair {
            timestamp_ms: ts,
            value: num_series as f64 * generate_value(ts),
        });
        ts += step;
    }
    out
}

pub fn histogram_samples_sum(
    from: i64,
    to: i64,
    num_series: i64,
    step: i64,
    generate_sample_histogram: &dyn Fn(
        i64,
        i64,
    ) -> Option<mimir_proto::compat::PromSampleHistogram>,
) -> Vec<mimir_continuoustest::util::SampleHistogramPair> {
    let mut out = Vec::new();
    let mut ts = from;
    while ts <= to {
        out.push(mimir_continuoustest::util::SampleHistogramPair {
            timestamp_ms: ts,
            histogram: generate_sample_histogram(ts, num_series),
        });
        ts += step;
    }
    out
}
