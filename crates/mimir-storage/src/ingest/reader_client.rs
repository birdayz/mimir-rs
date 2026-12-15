//! Kafka reader client factory and metrics configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/ingest/reader_client.go

use std::sync::Arc;
use std::time::Duration;

use mimir_config::KafkaConfig;
use prometheus::Registry;

use super::kafka_client::KafkaClientError;
use super::kprom::KpromMetrics;
use super::util::IngestKafkaClient;

pub const READER_FETCH_MIN_BYTES: i32 = 1;
pub const READER_FETCH_MAX_BYTES: i32 = 100_000_000;
pub const READER_FETCH_MAX_PARTITION_BYTES: i32 = 50_000_000;
pub const READER_BROKER_MAX_READ_BYTES: i32 = 1_000_000_000;

/// Kafka client configured for partition reading, supporting SASL authentication and metrics.
pub struct KafkaReaderClient {
    client: Arc<IngestKafkaClient>,
    pub fetch_min_bytes: i32,
    pub fetch_max_bytes: i32,
    pub fetch_max_wait: Duration,
    pub fetch_max_partition_bytes: i32,
    pub broker_max_read_bytes: i32,
}

impl KafkaReaderClient {
    pub fn new(
        cfg: &KafkaConfig,
        metrics: Option<Arc<KpromMetrics>>,
    ) -> Result<Self, KafkaClientError> {
        let client = Arc::new(IngestKafkaClient::from_config_with_kprom(cfg, metrics)?);
        let fetch_max_wait =
            Duration::from_nanos(cfg.fetch_max_wait.as_nanos().max(0) as u64);
        Ok(Self {
            client,
            fetch_min_bytes: READER_FETCH_MIN_BYTES,
            fetch_max_bytes: READER_FETCH_MAX_BYTES,
            fetch_max_wait,
            fetch_max_partition_bytes: READER_FETCH_MAX_PARTITION_BYTES,
            broker_max_read_bytes: READER_BROKER_MAX_READ_BYTES,
        })
    }

    pub fn inner(&self) -> &Arc<IngestKafkaClient> {
        &self.client
    }

    pub async fn ping(&self) -> Result<(), KafkaClientError> {
        self.client.ping().await
    }

    pub async fn close(&self) {
        self.client.close().await;
    }
}

pub fn new_kafka_reader_client(
    cfg: &KafkaConfig,
    metrics: Option<Arc<KpromMetrics>>,
) -> Result<KafkaReaderClient, KafkaClientError> {
    KafkaReaderClient::new(cfg, metrics)
}

pub fn new_kafka_reader_client_metrics(
    prefix: &str,
    component: &str,
    reg: Option<&Registry>,
) -> Arc<KpromMetrics> {
    KpromMetrics::new(prefix, component, reg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, Bytes, BytesMut};
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::metadata_response::MetadataResponseBroker;
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsResponse, BrokerId, MetadataResponse, RequestHeader, ResponseHeader,
    };
    use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use prometheus::{Encoder, TextEncoder};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn sample_value(
        families: &[prometheus::proto::MetricFamily],
        name: &str,
        expected_labels: &[(&str, &str)],
    ) -> Option<f64> {
        for fam in families {
            if fam.get_name() != name {
                continue;
            }
            for m in fam.get_metric() {
                let matches = expected_labels.iter().all(|(k, v)| {
                    m.get_label()
                        .iter()
                        .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
                });
                if matches {
                    if m.has_counter() {
                        return Some(m.get_counter().get_value());
                    }
                    if m.has_gauge() {
                        return Some(m.get_gauge().get_value());
                    }
                }
            }
        }
        None
    }

    #[tokio::test]
    async fn reader_client_metrics_use_kprom_underscore_and_node_id() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_read_bytes = Arc::new(AtomicUsize::new(0));
        let srv_written_bytes = Arc::new(AtomicUsize::new(0));
        let read_c = Arc::clone(&srv_read_bytes);
        let write_c = Arc::clone(&srv_written_bytes);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let read_c = Arc::clone(&read_c);
                let write_c = Arc::clone(&write_c);
                tokio::spawn(async move {
                    let (mut rd, mut wr) = sock.into_split();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if rd.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let api_key = ApiKey::try_from(key_i16).unwrap();
                        let req_hdr =
                            RequestHeader::decode(&mut buf, api_key.request_header_version(ver))
                                .unwrap();
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                            0
                        } else {
                            api_key.response_header_version(ver)
                        };
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                        match api_key {
                            ApiKey::ApiVersions => {
                                let mut r = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 0, 12),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    r.api_keys.push(av);
                                }
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = addr.port() as i32;
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b];
                                r.encode(&mut out, ver).unwrap();
                            }
                            _ => break,
                        }
                        let body_len = (out.len() - 4) as u32;
                        out[..4].copy_from_slice(&body_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                        if api_key != ApiKey::ApiVersions {
                            read_c.fetch_add(4 + len, Ordering::SeqCst);
                            write_c.fetch_add(out.len(), Ordering::SeqCst);
                        }
                    }
                });
            }
        });

        let reg = Registry::new();
        let metrics = new_kafka_reader_client_metrics(
            super::super::reader::READER_METRICS_PREFIX,
            "query-frontend",
            Some(&reg),
        );
        let cfg = KafkaConfig {
            address: mimir_config::StringSliceCSV(vec![addr.to_string()]),
            ..Default::default()
        };
        let client = new_kafka_reader_client(&cfg, Some(metrics)).unwrap();
        client.ping().await.unwrap();
        client.close().await;
        srv.abort();

        let families = reg.gather();
        let mut rendered = Vec::new();
        TextEncoder::new().encode(&families, &mut rendered).unwrap();
        let text = String::from_utf8(rendered).unwrap();
        assert_eq!(
            sample_value(
                &families,
                "cortex_ingest_storage_reader_connects_total",
                &[("component", "query-frontend"), ("node_id", "seed_0")],
            ),
            Some(1.0),
            "expected connects_total=1 for seed_0:\n{text}"
        );
        let expected_client_written = srv_read_bytes.load(Ordering::SeqCst) as f64;
        let expected_client_read = srv_written_bytes.load(Ordering::SeqCst) as f64;
        assert!(expected_client_written > 0.0 && expected_client_read > 0.0);
        assert_eq!(
            sample_value(
                &families,
                "cortex_ingest_storage_reader_write_bytes_total",
                &[("component", "query-frontend"), ("node_id", "seed_0")],
            ),
            Some(expected_client_written),
            "client write_bytes_total must match exact bytes read by mock broker:\n{text}"
        );
        assert_eq!(
            sample_value(
                &families,
                "cortex_ingest_storage_reader_read_bytes_total",
                &[("component", "query-frontend"), ("node_id", "seed_0")],
            ),
            Some(expected_client_read),
            "client read_bytes_total must match exact bytes written by mock broker:\n{text}"
        );
        assert_eq!(
            sample_value(
                &families,
                "cortex_ingest_storage_reader_buffered_fetch_bytes",
                &[("component", "query-frontend")],
            ),
            Some(0.0),
            "expected underscored buffered_fetch_bytes=0:\n{text}"
        );
        assert!(
            !text.contains("cortex_ingest_storage_readerconnects_total"),
            "must not emit un-underscored reader metrics:\n{text}"
        );
        assert!(
            !text.contains("produce_batches_total"),
            "must not emit KafkaClientExtendedMetrics produce_* on reader client:\n{text}"
        );
    }
}
