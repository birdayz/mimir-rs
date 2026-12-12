//! Writer dispatch shared by the continuous-test HTTP client.

use mimir_proto::cortexpb::{MetricMetadata, TimeSeries};

use crate::config::ClientConfig;
use crate::util::WriteProtocol;

pub async fn writer_for_protocol(
    protocol: WriteProtocol,
    http: &reqwest::Client,
    cfg: &ClientConfig,
    series: &[TimeSeries],
    metadata: &[MetricMetadata],
) -> (i32, Result<(), String>) {
    match protocol {
        WriteProtocol::Prometheus => {
            crate::prometheus_writer::send_write_request(http, cfg, series, metadata).await
        }
        WriteProtocol::Prometheus2 => {
            crate::prometheus2_writer::send_write_request(http, cfg, series, metadata).await
        }
        WriteProtocol::OtlpHttp => {
            crate::otlp_writer::send_write_request(http, cfg, series, metadata).await
        }
    }
}

pub use writer_for_protocol as writer_for_protocol_fn;
