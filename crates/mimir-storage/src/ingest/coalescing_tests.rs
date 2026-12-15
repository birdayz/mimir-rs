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
    let fail_first_dup_once = Arc::new(AtomicBool::new(false));
    let accepted_p1: Arc<SyncMutex<Vec<Vec<u8>>>> = Arc::new(SyncMutex::new(Vec::new()));

    let lens_srv = Arc::clone(&frame_wire_lens);
    let parts_srv = Arc::clone(&frame_parts);
    let offs_srv = Arc::clone(&next_offsets);
    let fail_dup_srv = Arc::clone(&fail_first_dup_once);
    let acc_p1_srv = Arc::clone(&accepted_p1);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let lens_c = Arc::clone(&lens_srv);
            let parts_c = Arc::clone(&parts_srv);
            let offs_c = Arc::clone(&offs_srv);
            let fail_first_dup_once_c = Arc::clone(&fail_dup_srv);
            let accepted_p1_c = Arc::clone(&acc_p1_srv);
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
                                    let fail_dup = rp.index == 1
                                        && keys.first().map(|k| k.as_slice()) == Some(b"first-a")
                                        && !fail_first_dup_once_c.swap(true, Ordering::SeqCst);
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    if fail_dup {
                                        pr.error_code = ResponseError::NotLeaderOrFollower.code();
                                        pr.base_offset = -1;
                                    } else {
                                        let mut map = offs_c.lock();
                                        let entry = map
                                            .entry(rp.index)
                                            .or_insert((rp.index as i64) * 100);
                                        let base = *entry;
                                        *entry += count;
                                        pr.error_code = 0;
                                        pr.base_offset = base;
                                        if rp.index == 1 {
                                            accepted_p1_c.lock().extend(keys.clone());
                                        }
                                    }
                                    frame_seen.push((rp.index, keys));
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

    // F11/F35: An indivisible oversized SINGLETON batch (> 2048B cap) must NEVER reach the broker
    // and must fail locally with MessageTooLarge.
    frame_wire_lens.lock().clear();
    let too_big_single = client
        .produce_multi(vec![PartitionProduceBatch {
            topic: "cap-topic".to_string(),
            partition: 0,
            compression: KafkaCompression::None,
            records: vec![ProduceRecord {
                key: Some(Bytes::from_static(b"oversized-single")),
                value: Some(Bytes::from(vec![b'z'; 3000])),
                headers: vec![],
                timestamp_ms: None,
            }],
        }])
        .await;
    assert!(
        matches!(
            too_big_single[0],
            Err(KafkaClientError::Broker(ResponseError::MessageTooLarge))
        ),
        "indivisible oversized singleton must return MessageTooLarge, got {:?}",
        too_big_single[0]
    );
    assert!(
        frame_wire_lens.lock().is_empty(),
        "oversized singleton must NEVER transmit a frame to the broker"
    );

    // F11/F35/F4: An oversized MULTI-RECORD singleton partition batch (> 2048B) must split at
    // record boundaries into consecutive ordered frames all <= 2048B, delivering EVERY record
    // in exact input order and once each!
    frame_wire_lens.lock().clear();
    frame_parts.lock().clear();
    let split_single = client
        .produce_multi(vec![PartitionProduceBatch {
            topic: "cap-topic".to_string(),
            partition: 0,
            compression: KafkaCompression::None,
            records: (0..3)
                .map(|i| ProduceRecord {
                    key: Some(Bytes::from(format!("srec-{i}"))),
                    value: Some(Bytes::from(vec![b'm'; 800])),
                    headers: vec![],
                    timestamp_ms: None,
                })
                .collect(),
        }])
        .await;
    assert_eq!(split_single[0].as_ref().unwrap(), &1);
    let split_lens = frame_wire_lens.lock().clone();
    assert!(
        split_lens.len() >= 2,
        "oversized multi-record singleton must split across >= 2 frames, got {split_lens:?}"
    );
    for &wl in &split_lens {
        assert!(wl <= 2048, "split singleton frame {wl} exceeded 2048-byte cap");
    }
    let split_p0_keys: Vec<Vec<u8>> = frame_parts
        .lock()
        .iter()
        .flat_map(|frame| {
            frame
                .iter()
                .filter(|(pid, _)| *pid == 0)
                .flat_map(|(_, ks)| ks.iter().cloned())
        })
        .collect();
    assert_eq!(
        split_p0_keys,
        vec![b"srec-0".to_vec(), b"srec-1".to_vec(), b"srec-2".to_vec()],
        "split multi-record singleton must deliver every key in exact input order and once each"
    );

    // F17/F36: Duplicate (topic, partition) entries where frame 1 gets retriable NotLeaderOrFollower
    // MUST block frame 2 until frame 1 retries and commits first -> strict FIFO order & offsets!
    frame_parts.lock().clear();
    accepted_p1.lock().clear();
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
    assert_eq!(
        *accepted_p1.lock(),
        vec![b"first-a".to_vec(), b"first-b".to_vec(), b"second-a".to_vec()],
        "second duplicate batch MUST NOT commit before first duplicate's retry succeeds (F17)"
    );
    let recorded = frame_parts.lock().clone();
    assert_eq!(
        recorded.len(),
        3,
        "expected [first (rejected), first (retried), second] frames, got {recorded:?}"
    );
    assert_eq!(
        recorded[0],
        vec![(1, vec![b"first-a".to_vec(), b"first-b".to_vec()])]
    );
    assert_eq!(
        recorded[1],
        vec![(1, vec![b"first-a".to_vec(), b"first-b".to_vec()])]
    );
    assert_eq!(recorded[2], vec![(1, vec![b"second-a".to_vec()])]);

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

    // F9: Assert cold initial KafkaProducer frame actually coalesced all 4 partitions
    // [0, 1, 2, 3], and retry frames never re-sent already-settled p0 or terminal p3!
    {
        let frames = frame_log.lock().clone();
        assert!(
            frames.len() >= 2,
            "expected initial coalesced frame plus retry frames, got {frames:?}"
        );
        assert_eq!(
            frames[0],
            vec![0, 1, 2, 3],
            "initial cold KafkaProducer frame MUST coalesce all 4 partitions [0, 1, 2, 3]"
        );
        for retry_frame in &frames[1..] {
            assert!(
                !retry_frame.contains(&0) && !retry_frame.contains(&3),
                "retry/follow-up frame {retry_frame:?} must never re-send succeeded p0 or terminal p3"
            );
        }
    }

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

    // F39: Verify exact UnexpectedResponse error on KafkaClient::produce_multi directly when p4 is
    // omitted from ProduceResponse, while sibling p0 succeeds with its offset.
    let raw_missing = KafkaClient::new(
        vec![addr.to_string()],
        "missing-check",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    let direct_out = raw_missing
        .produce_multi(vec![
            PartitionProduceBatch {
                topic: "fifo-coalesce".to_string(),
                partition: 0,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"p0-direct")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
            PartitionProduceBatch {
                topic: "fifo-coalesce".to_string(),
                partition: 4,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"p4-direct")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
        ])
        .await;
    assert!(direct_out[0].is_ok());
    assert!(
        matches!(
            &direct_out[1],
            Err(KafkaClientError::UnexpectedResponse(msg)) if msg.contains("missing partition 4")
        ),
        "expected exact UnexpectedResponse naming partition 4, got {:?}",
        direct_out[1]
    );
    raw_missing.close().await;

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
    let (gate1_tx, gate1_rx) = tokio::sync::watch::channel(false);
    let (gate2_tx, gate2_rx) = tokio::sync::watch::channel(false);
    let p0_received = Arc::new(tokio::sync::Notify::new());
    let coalesced_received = Arc::new(tokio::sync::Notify::new());
    let seen_frames: Arc<SyncMutex<Vec<Vec<i32>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let frame_idx = Arc::new(AtomicUsize::new(0));

    let p0_rec_srv = Arc::clone(&p0_received);
    let coal_rec_srv = Arc::clone(&coalesced_received);
    let frames_srv = Arc::clone(&seen_frames);
    let fidx_srv = Arc::clone(&frame_idx);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let mut rx1 = gate1_rx.clone();
            let mut rx2 = gate2_rx.clone();
            let p0_rec = Arc::clone(&p0_rec_srv);
            let coal_rec = Arc::clone(&coal_rec_srv);
            let frames = Arc::clone(&frames_srv);
            let fidx = Arc::clone(&fidx_srv);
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
                            let mut pids: Vec<i32> = req
                                .topic_data
                                .iter()
                                .flat_map(|t| t.partition_data.iter().map(|p| p.index))
                                .collect();
                            pids.sort();
                            frames.lock().push(pids);
                            let idx = fidx.fetch_add(1, Ordering::SeqCst);
                            if idx == 0 {
                                p0_rec.notify_waiters();
                                let _ = rx1.wait_for(|v| *v).await;
                            } else if idx == 1 {
                                coal_rec.notify_waiters();
                                let _ = rx2.wait_for(|v| *v).await;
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
        write_timeout: GoDuration::from_millis(450),
        write_timeout_overhead: GoDuration::from_millis(50),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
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
    client.inner().refresh_metadata(&["age-iso"]).await.unwrap();

    // 1. Occupy broker 0's single in-flight slot with p0 and wait deterministically for receipt.
    let p0_wait = p0_received.notified();
    tokio::pin!(p0_wait);
    p0_wait.as_mut().enable();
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
    tokio::time::timeout(Duration::from_secs(2), p0_wait)
        .await
        .expect("broker never received hold-p0");

    // 2. Enqueue old-p1 while slot is occupied, let it age 240ms (still live with ~210ms left!),
    //    then enqueue fresh-p2 (~450ms left!) and release p0 so BOTH enter ONE coalesced frame [1, 2].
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
    tokio::time::sleep(Duration::from_millis(240)).await;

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
    // Let dispatch_loop move fresh-p2 into broker 0's pending sink before releasing p0.
    tokio::time::sleep(Duration::from_millis(25)).await;

    let coal_wait = coalesced_received.notified();
    tokio::pin!(coal_wait);
    coal_wait.as_mut().enable();
    gate1_tx.send(true).unwrap();

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), h_rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        10
    );
    tokio::time::timeout(Duration::from_secs(2), coal_wait)
        .await
        .expect("broker never received coalesced [old-p1, fresh-p2] frame");
    assert_eq!(
        *seen_frames.lock(),
        vec![vec![0], vec![1, 2]],
        "old-p1 and fresh-p2 must coalesce into ONE shared ProduceRequest frame (F10/F40)"
    );

    // 3. Hold the shared [1, 2] response 240ms -> strictly crosses old-p1's 450ms deadline while
    //    fresh-p2 still has ~180ms remaining, then release!
    tokio::time::sleep(Duration::from_millis(240)).await;
    gate2_tx.send(true).unwrap();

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

    // F10 + F42/F43: Drive produce_multi_with_deadlines with TWO LIVE distinct deadlines in ONE
    // shared frame (and also [Some(short), None]); verify the broker received BOTH partitions in
    // one frame, hold the response until ONLY the shorter deadline elapses, then release ->
    // shorter-deadline partition times out while the longer/undated sibling succeeds!
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap();
    let received_shared = Arc::new(tokio::sync::Notify::new());
    let shared_frames: Arc<SyncMutex<Vec<Vec<i32>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let (rel2_tx, rel2_rx) = tokio::sync::watch::channel(false);
    let rec_srv = Arc::clone(&received_shared);
    let frames_srv = Arc::clone(&shared_frames);
    let srv2 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l2.accept().await else {
                break;
            };
            let rec_c = Arc::clone(&rec_srv);
            let frames_c = Arc::clone(&frames_srv);
            let mut rx = rel2_rx.clone();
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
                            b.port = addr2.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("shared-dl")));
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
                            let mut pids: Vec<i32> = req
                                .topic_data
                                .iter()
                                .flat_map(|t| t.partition_data.iter().map(|p| p.index))
                                .collect();
                            pids.sort();
                            frames_c.lock().push(pids);
                            rec_c.notify_waiters();
                            let _ = rx.wait_for(|v| *v).await;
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

    let kc2 = KafkaClient::new(
        vec![addr2.to_string()],
        "shared-dl",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    kc2.refresh_metadata(&["shared-dl"]).await.unwrap();

    // Test both (Some(120ms), Some(2000ms)) AND (Some(120ms), None) in a single shared wire frame!
    let now_t = tokio::time::Instant::now();
    let short_dl = Some(now_t + Duration::from_millis(120));
    let long_dl = Some(now_t + Duration::from_secs(2));
    let mut notified = Box::pin(received_shared.clone().notified_owned());
    notified.as_mut().enable();
    let prod_fut = kc2.produce_multi_with_deadlines(
        vec![
            PartitionProduceBatch {
                topic: "shared-dl".to_string(),
                partition: 0,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"short-p0")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
            PartitionProduceBatch {
                topic: "shared-dl".to_string(),
                partition: 1,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"long-p1")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
            PartitionProduceBatch {
                topic: "shared-dl".to_string(),
                partition: 2,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"undated-p2")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            },
        ],
        vec![short_dl, long_dl, None],
        None,
        None,
    );
    let release_task = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("broker never received shared multi-deadline frame");
        // Wait strictly past short_dl (120ms) while still well before long_dl (2000ms).
        tokio::time::sleep(Duration::from_millis(180)).await;
        let _ = rel2_tx.send(true);
    });
    let out_shared = prod_fut.await;
    release_task.await.unwrap();
    assert_eq!(
        *shared_frames.lock(),
        vec![vec![0, 1, 2]],
        "all 3 live partitions must enter ONE shared ProduceRequest frame"
    );
    assert!(
        matches!(out_shared[0], Err(KafkaClientError::RequestTimeout(_))),
        "short-deadline p0 must time out, got {:?}",
        out_shared[0]
    );
    assert_eq!(out_shared[1].as_ref().unwrap(), &51);
    assert_eq!(out_shared[2].as_ref().unwrap(), &52);

    kc2.close().await;
    srv2.abort();
}
