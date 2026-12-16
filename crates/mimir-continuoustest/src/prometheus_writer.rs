//! Prometheus Remote Write v1 writer.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/prometheus_writer.go

use mimir_proto::cortexpb::{MetricMetadata, TimeSeries, WriteRequest};
use mimir_proto::prost::Message;
use reqwest::header::{HeaderValue, CONTENT_ENCODING, CONTENT_TYPE};

use crate::client::{build_request_headers, RequestOptions, MAX_ERR_MSG_LEN};
use crate::config::ClientConfig;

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
    let data = req.encode_to_vec();
    let compressed = snap::raw::Encoder::new().compress_vec(&data);
    let compressed = match compressed {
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
            HeaderValue::from_static("application/x-protobuf"),
        )
        .header(
            "X-Prometheus-Remote-Write-Version",
            HeaderValue::from_static("0.1.0"),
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

pub(crate) fn truncate_body(body: &str) -> String {
    body.chars().take(MAX_ERR_MSG_LEN).collect()
}
