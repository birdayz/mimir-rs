//! Prometheus Remote Write v2 writer.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/prometheus2_writer.go
//! (using pkg/util/rw2util.FromWriteRequest).

use std::collections::HashMap;

use bytes::Bytes;
use mimir_proto::cortexpb::{
    self, ExemplarRw2, MetadataRw2, MetricMetadata, TimeSeries, TimeSeriesRw2, WriteRequest,
};
use mimir_proto::prost::Message;
use reqwest::header::{HeaderValue, CONTENT_ENCODING, CONTENT_TYPE};

use crate::client::{build_request_headers, RequestOptions, MAX_ERR_MSG_LEN};
use crate::config::ClientConfig;
use crate::prometheus_writer::truncate_body;

/// Builds the RW2 request exactly like rw2util.FromWriteRequest.
pub fn from_write_request(req: &WriteRequest) -> WriteRequest {
    let mut metadata_by_metric_name: HashMap<&str, &MetricMetadata> = HashMap::new();
    for m in &req.metadata {
        metadata_by_metric_name.insert(m.metric_family_name.as_str(), m);
    }

    let mut symbols = SymbolTableBuilder::new();
    let mut timeseries = Vec::new();

    for ts in &req.timeseries {
        let mut exemplars_builder = SymbolTableBuilder::new();
        let exemplars: Vec<ExemplarRw2> = ts
            .exemplars
            .iter()
            .map(|e| {
                let mut refs = Vec::with_capacity(e.labels.len() * 2);
                let mut labels: Vec<_> = e.labels.iter().collect();
                labels.sort_by(|a, b| a.name.cmp(&b.name).then(a.value.cmp(&b.value)));
                for l in labels {
                    refs.push(symbols.get_symbol(&String::from_utf8_lossy(&l.name)));
                    refs.push(symbols.get_symbol(&String::from_utf8_lossy(&l.value)));
                    let _ = &mut exemplars_builder;
                }
                ExemplarRw2 {
                    labels_refs: refs,
                    value: e.value,
                    timestamp: e.timestamp_ms,
                }
            })
            .collect();

        let metric_name = ts
            .labels
            .iter()
            .find(|l| l.name.as_ref() == b"__name__")
            .map(|l| String::from_utf8_lossy(&l.value).into_owned())
            .unwrap_or_default();

        let mut metric_type = cortexpb::metadata_rw2::MetricType::Unspecified as i32;
        let mut help = String::new();
        let mut unit = String::new();
        if let Some(metadata) = metadata_by_metric_name.remove(metric_name.as_str()) {
            metric_type = metadata.r#type;
            help = metadata.help.clone();
            unit = metadata.unit.clone();
        }

        let mut labels: Vec<_> = ts.labels.iter().collect();
        labels.sort_by(|a, b| a.name.cmp(&b.name).then(a.value.cmp(&b.value)));
        let mut labels_refs = Vec::with_capacity(labels.len() * 2);
        for l in labels {
            labels_refs.push(symbols.get_symbol(&String::from_utf8_lossy(&l.name)));
            labels_refs.push(symbols.get_symbol(&String::from_utf8_lossy(&l.value)));
        }

        let metadata = MetadataRw2 {
            r#type: metric_type,
            help_ref: symbols.get_symbol(&help),
            unit_ref: symbols.get_symbol(&unit),
        };

        if !ts.samples.is_empty() {
            timeseries.push(TimeSeriesRw2 {
                labels_refs: labels_refs.clone(),
                samples: ts.samples.clone(),
                histograms: Vec::new(),
                exemplars: exemplars.clone(),
                metadata: Some(metadata),
                created_timestamp: 0,
            });
        }
        if !ts.histograms.is_empty() {
            timeseries.push(TimeSeriesRw2 {
                labels_refs,
                samples: Vec::new(),
                histograms: ts.histograms.clone(),
                exemplars,
                metadata: Some(metadata),
                created_timestamp: 0,
            });
        }
    }

    for metadata in metadata_by_metric_name.into_values() {
        let metric_type = metadata.r#type;
        let labels_refs = vec![
            symbols.get_symbol("__name__"),
            symbols.get_symbol(&metadata.metric_family_name),
        ];
        let metadata = MetadataRw2 {
            r#type: metric_type,
            help_ref: symbols.get_symbol(&metadata.help),
            unit_ref: symbols.get_symbol(&metadata.unit),
        };
        timeseries.push(TimeSeriesRw2 {
            labels_refs,
            samples: Vec::new(),
            histograms: Vec::new(),
            exemplars: Vec::new(),
            metadata: Some(metadata),
            created_timestamp: 0,
        });
    }

    WriteRequest {
        symbols_rw2: symbols.into_symbols(),
        timeseries_rw2: timeseries,
        ..Default::default()
    }
}

struct SymbolTableBuilder {
    symbols: Vec<String>,
    map: HashMap<String, u32>,
}

impl SymbolTableBuilder {
    fn new() -> Self {
        let mut map = HashMap::new();
        map.insert(String::new(), 0);
        Self {
            symbols: vec![String::new()],
            map,
        }
    }

    fn get_symbol(&mut self, symbol: &str) -> u32 {
        if let Some(&idx) = self.map.get(symbol) {
            return idx;
        }
        let idx = self.symbols.len() as u32;
        self.symbols.push(symbol.to_string());
        self.map.insert(symbol.to_string(), idx);
        idx
    }

    fn into_symbols(self) -> Vec<String> {
        self.symbols
    }
}

pub async fn send_write_request(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    series: &[TimeSeries],
    metadata: &[MetricMetadata],
) -> (i32, Result<(), String>) {
    let req = WriteRequest {
        timeseries: series.to_vec(),
        metadata: metadata.to_vec(),
        ..Default::default()
    };
    let rw2 = from_write_request(&req);
    let data = rw2.encode_to_vec();
    let compressed = match snap::raw::Encoder::new().compress_vec(&data) {
        Ok(c) => c,
        Err(e) => return (0, Err(e.to_string())),
    };
    let url = format!(
        "{}/api/v1/push",
        cfg.write_base_endpoint.to_string().trim_end_matches('/')
    );
    let request = http
        .post(url)
        .headers(build_request_headers(cfg, &RequestOptions::default(), false))
        .header(CONTENT_ENCODING, HeaderValue::from_static("snappy"))
        .header(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf;proto=io.prometheus.write.v2.Request"),
        )
        .header(
            "X-Prometheus-Remote-Write-Version",
            HeaderValue::from_static("2.0.0"),
        )
        .timeout(cfg.write_timeout)
        .body(compressed);
    let resp = match request.send().await {
        Ok(r) => r,
        Err(e) => return (0, Err(e.to_string())),
    };
    let status = resp.status();
    let status_code = status.as_u16() as i32;
    if status_code / 100 != 2 {
        let body = resp.text().await.unwrap_or_default();
        return (
            status_code,
            Err(format!(
                "server returned HTTP status {} and body {:?} (truncated to {} bytes)",
                status,
                truncate_body(&body),
                MAX_ERR_MSG_LEN
            )),
        );
    }
    (status_code, Ok(()))
}

#[allow(dead_code)]
fn _bytes_marker(_: Bytes) {}
