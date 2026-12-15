//! Targeted regression tests for Kafka multi-partition coalescing, wire frame caps,
//! per-partition deadline/failure isolation, cold-metadata close safety, and FIFO retry ordering.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/ingest/writer.go
//! - github.com/grafana/mimir/pkg/storage/ingest/writer_client.go
//! - github.com/grafana/mimir/pkg/storage/ingest/INTERNALS.md

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, BrokerId, MetadataRequest, MetadataResponse, ProduceRequest,
    ProduceResponse, RequestHeader, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::RecordBatchDecoder;
use mimir_config::{GoDuration, KafkaConfig, StringSliceCSV};
use mimir_proto::cortexpb;
use parking_lot::Mutex as SyncMutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::compression::KafkaCompression;
use super::kafka_client::{
    KafkaClient, KafkaClientError, PartitionProduceBatch, ProduceRecord,
    DEFAULT_MAX_BROKER_WRITE_BYTES,
};
use super::writer::{IngestWriter, PartitionWriteRequest, WriterError};
use super::writer_client::{
    KafkaProducer, KafkaProducerClient, KafkaWriterClient, KafkaWriterClientOptions,
    ProduceContext, ProducerError, WriterRecord,
};

fn decode_record_keys(raw: &Bytes) -> Vec<Vec<u8>> {
    let mut b = raw.clone();
    let recs = RecordBatchDecoder::decode_with_custom_compression::<
        Bytes,
        fn(&mut Bytes, kafka_protocol::records::Compression) -> anyhow::Result<Bytes>,
    >(&mut b, None)
    .expect("decode record batch v2");
    recs.into_iter()
        .map(|r| r.key.map(|k| k.to_vec()).unwrap_or_default())
        .collect()
}

fn sample_write_request() -> cortexpb::WriteRequest {
    cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_static("__name__", "m")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1000,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// F8: A metadata lookup failure on an uncached unauthorized topic must not reject batches for a
/// cached healthy topic.
#[tokio::test]
async fn produce_multi_isolates_uncached_topic_metadata_failure_from_cached_topic() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            let mreq = MetadataRequest::decode(&mut buf, ver).unwrap();
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            for req_t in mreq.topics.unwrap_or_default() {
                                let Some(name) = req_t.name else {
                                    continue;
                                };
                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(name.clone());
                                if name.0.as_str() == "topic-unauth" {
                                    mt.error_code = ResponseError::TopicAuthorizationFailed.code();
                                } else {
                                    let mut mp = MetadataResponsePartition::default();
                                    mp.partition_index = 0;
                                    mp.leader_id = BrokerId(0);
                                    mt.partitions.push(mp);
                                }
                                r.topics.push(mt);
                            }
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = 77;
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let client = KafkaClient::new(
        vec![addr.to_string()],
        "test-meta-iso",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    // Cache topic-ok so it has a known leader; leave topic-unauth uncached.
    client.refresh_metadata(&["topic-ok"]).await.unwrap();

    let outcomes = tokio::time::timeout(
        Duration::from_secs(5),
        client.produce_multi(vec![
            PartitionProduceBatch {
                topic: "topic-ok".to_string(),
                partition: 0,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"k-ok")),
                    value: Some(Bytes::from_static(b"v-ok")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
            PartitionProduceBatch {
                topic: "topic-unauth".to_string(),
                partition: 0,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"k-bad")),
                    value: Some(Bytes::from_static(b"v-bad")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
        ]),
    )
    .await
    .expect("produce_multi timed out");

    assert_eq!(outcomes.len(), 2);
    assert_eq!(outcomes[0].as_ref().unwrap(), &77);
    assert!(
        matches!(
            outcomes[1],
            Err(KafkaClientError::Broker(
                ResponseError::TopicAuthorizationFailed
            ))
        ),
        "expected TopicAuthorizationFailed for uncached topic, got {:?}",
        outcomes[1]
    );

    client.close().await;
    srv.abort();
}

/// F11 + F38: Aggregate ProduceRequest wire size cap (default 100 MiB) splits oversized
/// same-broker groups into size-bounded frames, AND duplicate (topic, partition) entries are
/// placed in consecutive ordered frames with exact offset attribution.
#[tokio::test]
async fn produce_multi_enforces_aggregate_wire_cap_and_sequences_duplicate_partitions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let frame_wire_lens: Arc<SyncMutex<Vec<usize>>> = Arc::new(SyncMutex::new(Vec::new()));
    type RecordedFrame = Vec<(i32, Vec<Vec<u8>>)>;
    let frame_parts: Arc<SyncMutex<Vec<RecordedFrame>>> =
        Arc::new(SyncMutex::new(Vec::new()));
    let next_offsets: Arc<SyncMutex<HashMap<i32, i64>>> = Arc::new(SyncMutex::new(HashMap::new()));

    let lens_srv = Arc::clone(&frame_wire_lens);
    let parts_srv = Arc::clone(&frame_parts);
    let offs_srv = Arc::clone(&next_offsets);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let lens_c = Arc::clone(&lens_srv);
            let parts_c = Arc::clone(&parts_srv);
            let offs_c = Arc::clone(&offs_srv);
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("cap-topic")));
                            for pid in 0..4 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            lens_c.lock().push(4 + len);
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut frame_seen = Vec::new();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let keys = decode_record_keys(rp.records.as_ref().unwrap());
                                    let count = keys.len() as i64;
                                    frame_seen.push((rp.index, keys));
                                    let mut map = offs_c.lock();
                                    let entry = map
                                        .entry(rp.index)
                                        .or_insert((rp.index as i64) * 100);
                                    let base = *entry;
                                    *entry += count;
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = base;
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            parts_c.lock().push(frame_seen);
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let client = KafkaClient::new(
        vec![addr.to_string()],
        "test-cap",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    // Default matches upstream franz-go maxBrokerWriteBytes (100 MiB).
    assert_eq!(client.max_broker_write_bytes(), DEFAULT_MAX_BROKER_WRITE_BYTES);
    assert_eq!(client.max_broker_write_bytes(), 100 << 20);

    // Lower cap to 2 KiB and send 4x 800B partition batches -> must split into multiple frames,
    // each strictly <= 2 KiB including wire framing overhead.
    client.set_max_broker_write_bytes(2048);
    let big_val = Bytes::from(vec![b'a'; 800]);
    let outcomes = client
        .produce_multi(
            (0..4)
                .map(|pid| PartitionProduceBatch {
                    topic: "cap-topic".to_string(),
                    partition: pid,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from(format!("p{pid}"))),
                        value: Some(big_val.clone()),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                })
                .collect(),
        )
        .await;
    for (pid, res) in outcomes.iter().enumerate() {
        assert_eq!(res.as_ref().unwrap(), &((pid as i64) * 100));
    }
    let lens = frame_wire_lens.lock().clone();
    assert!(lens.len() >= 2, "expected wire-cap split, got frames {lens:?}");
    for &wl in &lens {
        assert!(wl <= 2048, "frame wire length {wl} exceeded 2048-byte cap");
    }

    // F38: Duplicate (topic, partition) entries must go in consecutive ordered frames and get
    // distinct, strictly ordered base offsets.
    frame_parts.lock().clear();
    client.set_max_broker_write_bytes(DEFAULT_MAX_BROKER_WRITE_BYTES);
    let dup_outcomes = client
        .produce_multi(vec![
            PartitionProduceBatch {
                topic: "cap-topic".to_string(),
                partition: 1,
                compression: KafkaCompression::None,
                records: vec![
                    ProduceRecord {
                        key: Some(Bytes::from_static(b"first-a")),
                        value: Some(Bytes::from_static(b"v1")),
                        headers: vec![],
                        timestamp_ms: None,
                    },
                    ProduceRecord {
                        key: Some(Bytes::from_static(b"first-b")),
                        value: Some(Bytes::from_static(b"v2")),
                        headers: vec![],
                        timestamp_ms: None,
                    },
                ],
            },
            PartitionProduceBatch {
                topic: "cap-topic".to_string(),
                partition: 1,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"second-a")),
                    value: Some(Bytes::from_static(b"v3")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
        ])
        .await;
    assert_eq!(dup_outcomes[0].as_ref().unwrap(), &101);
    assert_eq!(dup_outcomes[1].as_ref().unwrap(), &103);
    let recorded = frame_parts.lock().clone();
    assert_eq!(recorded.len(), 2, "duplicate partition must split into 2 ordered frames");
    assert_eq!(
        recorded[0],
        vec![(1, vec![b"first-a".to_vec(), b"first-b".to_vec()])]
    );
    assert_eq!(recorded[1], vec![(1, vec![b"second-a".to_vec()])]);

    client.close().await;
    srv.abort();
}

/// F12 + F13: IngestWriter::multi_write_sync across two leaders (one healthy, one stalled) AND
/// single leader with a mixed response whose internal retry stalls must retain acknowledged
/// partition offsets and list ONLY the stalled partition in FailedPartitions.
#[tokio::test]
async fn ingest_writer_multi_write_sync_preserves_acknowledged_offsets_on_stalled_sibling() {
    // Part 1: Two leaders — broker 0 acks partition 0, broker 1 stalls partition 1 past deadline.
    let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a0: SocketAddr = l0.local_addr().unwrap();
    let a1: SocketAddr = l1.local_addr().unwrap();

    let spawn_broker = |listener: TcpListener, stall_produce: bool| {
        tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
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
                                    (ApiKey::Produce as i16, 3, 9),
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
                                let mut b0 = MetadataResponseBroker::default();
                                b0.node_id = BrokerId(0);
                                b0.host = StrBytes::from_static_str("127.0.0.1");
                                b0.port = a0.port() as i32;
                                let mut b1 = MetadataResponseBroker::default();
                                b1.node_id = BrokerId(1);
                                b1.host = StrBytes::from_static_str("127.0.0.1");
                                b1.port = a1.port() as i32;
                                let mut mt = MetadataResponseTopic::default();
                                mt.name =
                                    Some(TopicName(StrBytes::from_static_str("two-leaders")));
                                for (pid, leader) in [(0, 0), (1, 1)] {
                                    let mut mp = MetadataResponsePartition::default();
                                    mp.partition_index = pid;
                                    mp.leader_id = BrokerId(leader);
                                    mt.partitions.push(mp);
                                }
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b0, b1];
                                r.topics = vec![mt];
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                if stall_produce {
                                    // Hold response forever until connection drops.
                                    tokio::time::sleep(Duration::from_secs(30)).await;
                                    break;
                                }
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 42;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => break,
                        }
                        let body_len = (out.len() - 4) as u32;
                        out[..4].copy_from_slice(&body_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        })
    };
    let s0 = spawn_broker(l0, false);
    let s1 = spawn_broker(l1, true);

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![a0.to_string()]),
        topic: "two-leaders".to_string(),
        write_timeout: GoDuration::from_millis(250),
        write_timeout_overhead: GoDuration::from_millis(50),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let writer = IngestWriter::from_config(&cfg, None).unwrap();
    let sample_req = sample_write_request();
    let err = writer
        .multi_write_sync(
            "two-leaders",
            "user-1",
            &[
                PartitionWriteRequest {
                    partition_id: 0,
                    write_request: &sample_req,
                },
                PartitionWriteRequest {
                    partition_id: 1,
                    write_request: &sample_req,
                },
            ],
        )
        .await
        .unwrap_err();
    match err {
        WriterError::FailedPartitions { partitions, .. } => {
            assert_eq!(
                partitions,
                vec![1],
                "already-acknowledged partition 0 must NOT appear in FailedPartitions"
            );
        }
        other => panic!("expected FailedPartitions([1]), got {other:?}"),
    }
    s0.abort();
    s1.abort();

    // Part 2: Single leader — partition 0 acks immediately, partition 1 returns
    // NotLeaderOrFollower on attempt 0, and its internal retry stalls past write_timeout.
    let ls = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_s = ls.local_addr().unwrap();
    let p1_calls = Arc::new(AtomicUsize::new(0));
    let p1_srv = Arc::clone(&p1_calls);
    let srv_s = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = ls.accept().await else {
                break;
            };
            let p1_c = Arc::clone(&p1_srv);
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            b.port = addr_s.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name =
                                Some(TopicName(StrBytes::from_static_str("mixed-stall")));
                            for pid in 0..2 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut stall = false;
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    if rp.index == 0 {
                                        pr.error_code = 0;
                                        pr.base_offset = 99;
                                    } else {
                                        let n = p1_c.fetch_add(1, Ordering::SeqCst);
                                        if n == 0 {
                                            pr.error_code =
                                                ResponseError::NotLeaderOrFollower.code();
                                        } else {
                                            stall = true;
                                        }
                                    }
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            if stall {
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                break;
                            }
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let mut cfg2 = KafkaConfig {
        address: StringSliceCSV(vec![addr_s.to_string()]),
        topic: "mixed-stall".to_string(),
        write_timeout: GoDuration::from_millis(250),
        write_timeout_overhead: GoDuration::from_millis(50),
        ..Default::default()
    };
    cfg2.dial_timeout = GoDuration::from_secs(2);
    let writer2 = IngestWriter::from_config(&cfg2, None).unwrap();
    let err2 = writer2
        .multi_write_sync(
            "mixed-stall",
            "user-1",
            &[
                PartitionWriteRequest {
                    partition_id: 0,
                    write_request: &sample_req,
                },
                PartitionWriteRequest {
                    partition_id: 1,
                    write_request: &sample_req,
                },
            ],
        )
        .await
        .unwrap_err();
    match err2 {
        WriterError::FailedPartitions { partitions, .. } => {
            assert_eq!(
                partitions,
                vec![1],
                "stalled internal retry on partition 1 must NOT lose acknowledged partition 0"
            );
        }
        other => panic!("expected FailedPartitions([1]), got {other:?}"),
    }
    srv_s.abort();
}

/// F15: Cold metadata lookup must NOT block warm writes or close().
#[tokio::test]
async fn cold_metadata_does_not_block_warm_writes_or_close() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            let mreq = MetadataRequest::decode(&mut buf, ver).unwrap();
                            let topics = mreq.topics.unwrap_or_default();
                            if topics
                                .iter()
                                .any(|t| t.name.as_ref().map(|n| n.0.as_str()) == Some("cold-stall"))
                            {
                                // Stall metadata lookup for cold-stall well past close().
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                break;
                            }
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("warm-topic")));
                            for pid in 0..2 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = 50 + rp.index as i64;
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "warm-topic".to_string(),
        write_timeout: GoDuration::from_secs(10),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let client = KafkaWriterClient::new(
        &cfg,
        4,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: false,
        },
    )
    .unwrap();

    // Warm "warm-topic" first.
    let warm_ok = tokio::time::timeout(
        Duration::from_secs(2),
        client.produce_sync(WriterRecord {
            topic: "warm-topic".to_string(),
            partition: 0,
            key: Bytes::from_static(b"init"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        }),
    )
    .await
    .expect("warmup timed out")
    .unwrap();
    assert_eq!(warm_ok, 50);

    // Enqueue 2 cold-topic partitions + 2 warm-topic partitions in the same linger window.
    let (c0_tx, c0_rx) = tokio::sync::oneshot::channel();
    let (c1_tx, c1_rx) = tokio::sync::oneshot::channel();
    let (w0_tx, w0_rx) = tokio::sync::oneshot::channel();
    let (w1_tx, w1_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "cold-stall".to_string(),
            partition: 0,
            key: Bytes::from_static(b"c0"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = c0_tx.send(res);
        }),
    );
    client.produce(
        WriterRecord {
            topic: "cold-stall".to_string(),
            partition: 1,
            key: Bytes::from_static(b"c1"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = c1_tx.send(res);
        }),
    );
    client.produce(
        WriterRecord {
            topic: "warm-topic".to_string(),
            partition: 0,
            key: Bytes::from_static(b"w0"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = w0_tx.send(res);
        }),
    );
    client.produce(
        WriterRecord {
            topic: "warm-topic".to_string(),
            partition: 1,
            key: Bytes::from_static(b"w1"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = w1_tx.send(res);
        }),
    );

    // Warm writes MUST complete quickly despite cold-stall's stalled metadata lookup.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), w0_rx)
            .await
            .expect("warm p0 blocked by cold metadata")
            .unwrap()
            .unwrap(),
        50
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), w1_rx)
            .await
            .expect("warm p1 blocked by cold metadata")
            .unwrap()
            .unwrap(),
        51
    );

    // Subsequent warm write must also proceed immediately (dispatch_loop is not blocked).
    let w2 = tokio::time::timeout(
        Duration::from_secs(2),
        client.produce_sync(WriterRecord {
            topic: "warm-topic".to_string(),
            partition: 1,
            key: Bytes::from_static(b"w2"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        }),
    )
    .await
    .expect("subsequent warm write blocked by cold metadata")
    .unwrap();
    assert_eq!(w2, 51);

    // Closing must immediately fail the locally held cold-topic callbacks with Closed.
    client.close();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), c0_rx)
            .await
            .expect("cold p0 callback did not fire promptly on close")
            .unwrap(),
        Err(ProducerError::Closed)
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), c1_rx)
            .await
            .expect("cold p1 callback did not fire promptly on close")
            .unwrap(),
        Err(ProducerError::Closed)
    ));
    assert_eq!(client.buffered_produce_records(), 0);
    srv.abort();
}

/// F25 + F20 + F40 + F41: Coalesced batch with multiple records per partition, shuffled broker
/// responses, terminal + missing-partition errors, AND overlapping follow-up write + forced
/// retry past internal client retry (both max_inflight=1 and close-while-held).
#[tokio::test]
async fn coalesced_producer_preserves_fifo_order_under_overlapping_retry_shuffled_responses_and_close()
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let (hold_first_tx, hold_first_rx) = tokio::sync::watch::channel(false);
    let first_seen = Arc::new(AtomicBool::new(false));
    let p2_fail_budget = Arc::new(AtomicUsize::new(2)); // Fail twice -> forces writer-level retry past kafka_client's 1 internal retry!
    let p1_fail_budget = Arc::new(AtomicUsize::new(2)); // Also fail p1 twice -> exercises multi-partition retry fan-out under max_inflight=1 (F20)!
    let accepted_by_part: Arc<SyncMutex<HashMap<i32, Vec<Vec<u8>>>>> =
        Arc::new(SyncMutex::new(HashMap::new()));
    let next_offsets: Arc<SyncMutex<HashMap<i32, i64>>> = Arc::new(SyncMutex::new(HashMap::new()));
    let frame_log: Arc<SyncMutex<Vec<Vec<i32>>>> = Arc::new(SyncMutex::new(Vec::new()));

    let hold_rx_srv = hold_first_rx.clone();
    let first_seen_srv = Arc::clone(&first_seen);
    let p2_srv = Arc::clone(&p2_fail_budget);
    let p1_srv = Arc::clone(&p1_fail_budget);
    let acc_srv = Arc::clone(&accepted_by_part);
    let offs_srv = Arc::clone(&next_offsets);
    let frames_srv = Arc::clone(&frame_log);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let mut hold_rx = hold_rx_srv.clone();
            let first_seen = Arc::clone(&first_seen_srv);
            let p2_fail = Arc::clone(&p2_srv);
            let p1_fail = Arc::clone(&p1_srv);
            let acc = Arc::clone(&acc_srv);
            let offs = Arc::clone(&offs_srv);
            let frames = Arc::clone(&frames_srv);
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            let mut mt = MetadataResponseTopic::default();
                            mt.name =
                                Some(TopicName(StrBytes::from_static_str("fifo-coalesce")));
                            for pid in 0..5 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            if !first_seen.swap(true, Ordering::SeqCst) {
                                // Hold first coalesced reply so caller can enqueue follow-up records!
                                let _ = hold_rx.wait_for(|v| *v).await;
                            }
                            let mut seen_pids = Vec::new();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                // Reverse partition response order to catch positional misattribution (F40).
                                for rp in rt.partition_data.iter().rev() {
                                    seen_pids.push(rp.index);
                                    let keys = decode_record_keys(rp.records.as_ref().unwrap());
                                    if rp.index == 4 {
                                        // Omit partition 4 from ProduceResponse (tests missing-partition detection).
                                        continue;
                                    }
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    if rp.index == 3 {
                                        // Terminal error on partition 3.
                                        pr.error_code = ResponseError::MessageTooLarge.code();
                                        pr.base_offset = -1;
                                    } else if rp.index == 2
                                        && p2_fail
                                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                                v.checked_sub(1)
                                            })
                                            .is_ok()
                                    {
                                        pr.error_code = ResponseError::NotLeaderOrFollower.code();
                                        pr.base_offset = -1;
                                    } else if rp.index == 1
                                        && p1_fail
                                            .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                                v.checked_sub(1)
                                            })
                                            .is_ok()
                                    {
                                        pr.error_code = ResponseError::RequestTimedOut.code();
                                        pr.base_offset = -1;
                                    } else {
                                        let mut map = offs.lock();
                                        let base = map
                                            .entry(rp.index)
                                            .or_insert((rp.index as i64) * 100);
                                        pr.base_offset = *base;
                                        *base += keys.len() as i64;
                                        acc.lock().entry(rp.index).or_default().extend(keys);
                                    }
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            seen_pids.sort();
                            frames.lock().push(seen_pids);
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "fifo-coalesce".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_millis(800),
        write_timeout_overhead: GoDuration::from_millis(100),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    // max_inflight = 1 exercises F20 retry fan-out with both p1 and p2 failing simultaneously
    // while a follow-up batch on p2 is already queued!
    let producer = KafkaProducer::from_config(
        &cfg,
        1,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: false,
        },
    )
    .unwrap();

    // First batch: multiple records per partition across p0 (ok), p1 (retriable), p2 (retriable),
    // p3 (terminal MessageTooLarge), p4 (omitted from ProduceResponse).
    let batch1 = vec![
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 0,
            key: Bytes::from_static(b"p0-a"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 0,
            key: Bytes::from_static(b"p0-b"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 1,
            key: Bytes::from_static(b"p1-first"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 2,
            key: Bytes::from_static(b"p2-first-a"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 2,
            key: Bytes::from_static(b"p2-first-b"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        WriterRecord {
            topic: "fifo-coalesce".to_string(),
            partition: 3,
            key: Bytes::from_static(b"p3-too-large"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
    ];
    let p_first = Arc::clone(&producer);
    let h1 = tokio::spawn(async move {
        p_first
            .produce_sync(&ProduceContext::background(), batch1)
            .await
    });

    // Wait until the broker actually receives the first coalesced ProduceRequest (and is holding it).
    let started = Instant::now();
    while !first_seen.load(Ordering::SeqCst) {
        assert!(started.elapsed() < Duration::from_secs(3), "first batch never reached broker");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // While the first coalesced response is held, enqueue a follow-up batch on p2 (and p1)!
    let p_second = Arc::clone(&producer);
    let h2 = tokio::spawn(async move {
        p_second
            .produce_sync(
                &ProduceContext::background(),
                vec![
                    WriterRecord {
                        topic: "fifo-coalesce".to_string(),
                        partition: 2,
                        key: Bytes::from_static(b"p2-second"),
                        value: Bytes::from_static(b"v"),
                        ..Default::default()
                    },
                    WriterRecord {
                        topic: "fifo-coalesce".to_string(),
                        partition: 1,
                        key: Bytes::from_static(b"p1-second"),
                        value: Bytes::from_static(b"v"),
                        ..Default::default()
                    },
                ],
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    // Release the held first response -> p1 & p2 both fail past internal retry, triggering writer
    // retry fan-out under max_inflight=1 while follow-ups are already queued!
    hold_first_tx.send(true).unwrap();

    let res1 = tokio::time::timeout(Duration::from_secs(5), h1)
        .await
        .unwrap_or_else(|_| panic!("batch1 timed out; frames={:?}", *frame_log.lock()))
        .unwrap();
    let res2 = tokio::time::timeout(Duration::from_secs(5), h2)
        .await
        .unwrap_or_else(|_| panic!("batch2 timed out; frames={:?}", *frame_log.lock()))
        .unwrap();

    // Verify exact per-record offsets and errors despite reversed response order (F40).
    fn by_key<'a>(
        res: &'a [super::writer_client::ProduceResult],
        k: &[u8],
    ) -> &'a super::writer_client::ProduceResult {
        res.iter()
            .find(|r| r.record.key.as_ref() == k)
            .unwrap_or_else(|| panic!("missing key {:?}", String::from_utf8_lossy(k)))
    }
    assert!(by_key(&res1, b"p0-a").err.is_none());
    assert_eq!(by_key(&res1, b"p0-a").record.offset, 0);
    assert!(by_key(&res1, b"p0-b").err.is_none());
    assert_eq!(by_key(&res1, b"p0-b").record.offset, 1);
    assert!(by_key(&res1, b"p1-first").err.is_none());
    assert_eq!(by_key(&res1, b"p1-first").record.offset, 100);
    assert!(by_key(&res1, b"p2-first-a").err.is_none());
    assert_eq!(by_key(&res1, b"p2-first-a").record.offset, 200);
    assert!(by_key(&res1, b"p2-first-b").err.is_none());
    assert_eq!(by_key(&res1, b"p2-first-b").record.offset, 201);
    assert!(matches!(
        by_key(&res1, b"p3-too-large").err,
        Some(ProducerError::MessageTooLargeDetail { .. })
    ));

    assert!(by_key(&res2, b"p2-second").err.is_none());
    assert_eq!(by_key(&res2, b"p2-second").record.offset, 202);
    assert!(by_key(&res2, b"p1-second").err.is_none());
    assert_eq!(by_key(&res2, b"p1-second").record.offset, 101);

    // Strict FIFO order on BOTH retrying partitions (p2-first-* before p2-second, p1-first before p1-second).
    {
        let acc = accepted_by_part.lock();
        assert_eq!(
            acc.get(&2).unwrap(),
            &vec![
                b"p2-first-a".to_vec(),
                b"p2-first-b".to_vec(),
                b"p2-second".to_vec()
            ]
        );
        assert_eq!(
            acc.get(&1).unwrap(),
            &vec![b"p1-first".to_vec(), b"p1-second".to_vec()]
        );
    }

    // Also test missing-partition error detection on partition 4 (omitted by broker).
    let res_missing = tokio::time::timeout(
        Duration::from_secs(5),
        producer.produce_sync(
            &ProduceContext::background(),
            vec![
                WriterRecord {
                    topic: "fifo-coalesce".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"p0-c"),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                },
                WriterRecord {
                    topic: "fifo-coalesce".to_string(),
                    partition: 4,
                    key: Bytes::from_static(b"p4-missing"),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                },
            ],
        ),
    )
    .await
    .expect("missing-partition test timed out");
    assert!(by_key(&res_missing, b"p0-c").err.is_none());
    assert!(by_key(&res_missing, b"p4-missing").err.is_some());

    assert_eq!(producer.buffered_produce_records(), 0);

    producer.close();

    // Also verify close() while a coalesced response is held completes all callbacks promptly
    // with Closed and leaves 0 buffered records (F25).
    let (hold2_tx, _hold2_rx) = tokio::sync::watch::channel(false);
    let _ = hold2_tx;
    first_seen.store(false, Ordering::SeqCst);
    // Reset hold_first_tx by creating a fresh producer against a fresh held-response broker.
    srv.abort();

    let l_close = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_close = l_close.local_addr().unwrap();
    let seen_close = Arc::new(AtomicBool::new(false));
    let seen_close_srv = Arc::clone(&seen_close);
    let srv_close = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l_close.accept().await else {
                break;
            };
            let seen_c = Arc::clone(&seen_close_srv);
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            b.port = addr_close.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name =
                                Some(TopicName(StrBytes::from_static_str("close-held")));
                            for pid in 0..2 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            seen_c.store(true, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            break;
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let mut cfg_close = KafkaConfig {
        address: StringSliceCSV(vec![addr_close.to_string()]),
        topic: "close-held".to_string(),
        write_timeout: GoDuration::from_secs(10),
        ..Default::default()
    };
    cfg_close.dial_timeout = GoDuration::from_secs(2);
    let prod_close = KafkaProducer::from_config(
        &cfg_close,
        2,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: false,
        },
    )
    .unwrap();
    let p_c = Arc::clone(&prod_close);
    let held_handle = tokio::spawn(async move {
        p_c.produce_sync(
            &ProduceContext::background(),
            vec![
                WriterRecord {
                    topic: "close-held".to_string(),
                    partition: 0,
                    key: Bytes::from_static(b"c0"),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                },
                WriterRecord {
                    topic: "close-held".to_string(),
                    partition: 1,
                    key: Bytes::from_static(b"c1"),
                    value: Bytes::from_static(b"v"),
                    ..Default::default()
                },
            ],
        )
        .await
    });
    let st = Instant::now();
    while !seen_close.load(Ordering::SeqCst) {
        assert!(st.elapsed() < Duration::from_secs(3), "held close batch never sent");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    prod_close.close();
    let close_res = tokio::time::timeout(Duration::from_secs(2), held_handle)
        .await
        .expect("produce_sync did not complete promptly on close")
        .unwrap();
    assert_eq!(close_res.len(), 2);
    for r in &close_res {
        assert!(matches!(r.err, Some(ProducerError::Closed)), "expected Closed, got {:?}", r.err);
    }
    assert_eq!(prod_close.buffered_produce_records(), 0);
    srv_close.abort();
}

/// F18: An expired partition in a coalesced group must NOT expire or drain a fresh partition on
/// the same broker.
#[tokio::test]
async fn expired_partition_does_not_expire_fresh_sibling_on_same_broker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let gate_rx_srv = gate_rx.clone();
    let hold_p0_once = Arc::new(AtomicBool::new(true));
    let hold_srv = Arc::clone(&hold_p0_once);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let mut rx = gate_rx_srv.clone();
            let hold = Arc::clone(&hold_srv);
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
                                (ApiKey::Produce as i16, 3, 9),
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
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("age-iso")));
                            for pid in 0..3 {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(0);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            if hold.swap(false, Ordering::SeqCst) {
                                let _ = rx.wait_for(|v| *v).await;
                            }
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = 10 + rp.index as i64;
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            resp.encode(&mut out, ver).unwrap();
                        }
                        _ => break,
                    }
                    let body_len = (out.len() - 4) as u32;
                    out[..4].copy_from_slice(&body_len.to_be_bytes());
                    if wr.write_all(&out).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "age-iso".to_string(),
        write_timeout: GoDuration::from_millis(350),
        write_timeout_overhead: GoDuration::from_millis(50),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    // max_inflight = 1 so the first held RPC occupies the single slot while old-p1 ages and
    // fresh-p2 arrives right before the slot opens!
    let client = KafkaWriterClient::new(
        &cfg,
        1,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: true,
        },
    )
    .unwrap();
    // Pre-warm metadata.
    let (h_tx, h_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "age-iso".to_string(),
            partition: 0,
            key: Bytes::from_static(b"hold"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = h_tx.send(res);
        }),
    );
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Enqueue old record on partition 1 while slot is occupied.
    let (old_tx, old_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "age-iso".to_string(),
            partition: 1,
            key: Bytes::from_static(b"old-p1"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = old_tx.send(res);
        }),
    );
    // Let old-p1 burn almost its entire 350ms write_timeout (360ms).
    tokio::time::sleep(Duration::from_millis(360)).await;

    // Enqueue fresh record on partition 2 right before releasing the slot.
    let (fresh_tx, fresh_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "age-iso".to_string(),
            partition: 2,
            key: Bytes::from_static(b"fresh-p2"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = fresh_tx.send(res);
        }),
    );
    gate_tx.send(true).unwrap();

    let _ = tokio::time::timeout(Duration::from_secs(2), h_rx).await;
    let old_res = tokio::time::timeout(Duration::from_secs(2), old_rx)
        .await
        .expect("old-p1 callback timed out")
        .unwrap();
    let fresh_res = tokio::time::timeout(Duration::from_secs(2), fresh_rx)
        .await
        .expect("fresh-p2 callback timed out")
        .unwrap();

    assert!(
        matches!(old_res, Err(ProducerError::RecordTimeout)),
        "old-p1 must expire with RecordTimeout, got {old_res:?}"
    );
    assert_eq!(
        fresh_res.expect("fresh-p2 must NOT be expired by old-p1's deadline"),
        12
    );
    assert_eq!(client.buffered_produce_records(), 0);
    client.close();
    srv.abort();
}
