//! Round-3 Astra hardening regression tests for Kafka coalescing, strict multi-permit FIFO,
//! per-broker retry isolation, delayed-dial deadline filtering, cold-metadata permit/close
//! isolation, and per-broker in-flight caps during retry fan-out.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/ingest/writer.go
//! - github.com/grafana/mimir/pkg/storage/ingest/writer_client.go
//! - vendor/github.com/twmb/franz-go/pkg/kgo/sink.go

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
use super::kafka_client::{KafkaClient, KafkaClientError, PartitionProduceBatch, ProduceRecord};
use super::writer::{IngestWriter, PartitionWriteRequest, WriterError};
use super::writer_client::{
    KafkaProducerClient, KafkaWriterClient, KafkaWriterClientOptions, ProducerError, WriterRecord,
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

fn encode_api_versions(ver: i16, out: &mut BytesMut) {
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
    r.encode(out, ver).unwrap();
}

/// F8 + F22: With max_inflight_per_broker = 2 (NOT 1!), a coalesced batch [p0, p1] hits Broker 0.
/// Broker 0 acks p1 and rejects p0 with NotLeaderOrFollower (moving p0 to Broker 1) while the
/// metadata refresh for p0 is held by a barrier. A follow-up batch for p0 arrives while a second
/// permit is free — it MUST NOT overtake p0-first onto Broker 1!
#[tokio::test]
async fn multi_permit_fifo_and_held_leader_refresh_never_overtakes_retrying_coalesced_batch() {
    let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr0 = l0.local_addr().unwrap();
    let addr1 = l1.local_addr().unwrap();

    let p0_moved = Arc::new(AtomicBool::new(false));
    let meta_refresh_started = Arc::new(tokio::sync::Notify::new());
    let (release_meta_tx, release_meta_rx) = tokio::sync::watch::channel(false);
    let broker1_keys: Arc<SyncMutex<Vec<Vec<u8>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let broker1_next_off = Arc::new(AtomicUsize::new(500));

    // Broker 0: initially leads p0 and p1. On first Produce for p0, returns NotLeaderOrFollower,
    // flips p0_moved = true, and holds subsequent Metadata refreshes until release_meta_rx fires!
    let p0_moved_0 = Arc::clone(&p0_moved);
    let meta_started_0 = Arc::clone(&meta_refresh_started);
    let rel_meta_0 = release_meta_rx.clone();
    let srv0 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l0.accept().await else {
                break;
            };
            let p0_moved = Arc::clone(&p0_moved_0);
            let meta_started = Arc::clone(&meta_started_0);
            let mut rel_meta = rel_meta_0.clone();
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Metadata => {
                            let _ = MetadataRequest::decode(&mut buf, ver).unwrap();
                            let moved = p0_moved.load(Ordering::SeqCst);
                            if moved {
                                meta_started.notify_waiters();
                                let _ = rel_meta.wait_for(|v| *v).await;
                            }
                            let mut b0 = MetadataResponseBroker::default();
                            b0.node_id = BrokerId(0);
                            b0.host = StrBytes::from_static_str("127.0.0.1");
                            b0.port = addr0.port() as i32;
                            let mut b1 = MetadataResponseBroker::default();
                            b1.node_id = BrokerId(1);
                            b1.host = StrBytes::from_static_str("127.0.0.1");
                            b1.port = addr1.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("fifo-multi")));
                            let mut mp0 = MetadataResponsePartition::default();
                            mp0.partition_index = 0;
                            mp0.leader_id = BrokerId(if moved { 1 } else { 0 });
                            let mut mp1 = MetadataResponsePartition::default();
                            mp1.partition_index = 1;
                            mp1.leader_id = BrokerId(0);
                            mt.partitions = vec![mp0, mp1];
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b0, b1];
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
                                    if rp.index == 0 {
                                        p0_moved.store(true, Ordering::SeqCst);
                                        pr.error_code = ResponseError::NotLeaderOrFollower.code();
                                        pr.base_offset = -1;
                                    } else {
                                        pr.error_code = 0;
                                        pr.base_offset = 100;
                                    }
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

    // Broker 1: new leader for p0 after leadership transfer. Records accepted key order.
    let keys_1 = Arc::clone(&broker1_keys);
    let off_1 = Arc::clone(&broker1_next_off);
    let srv1 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l1.accept().await else {
                break;
            };
            let keys_c = Arc::clone(&keys_1);
            let off_c = Arc::clone(&off_1);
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Metadata => {
                            let mut b0 = MetadataResponseBroker::default();
                            b0.node_id = BrokerId(0);
                            b0.host = StrBytes::from_static_str("127.0.0.1");
                            b0.port = addr0.port() as i32;
                            let mut b1 = MetadataResponseBroker::default();
                            b1.node_id = BrokerId(1);
                            b1.host = StrBytes::from_static_str("127.0.0.1");
                            b1.port = addr1.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("fifo-multi")));
                            let mut mp0 = MetadataResponsePartition::default();
                            mp0.partition_index = 0;
                            mp0.leader_id = BrokerId(1);
                            let mut mp1 = MetadataResponsePartition::default();
                            mp1.partition_index = 1;
                            mp1.leader_id = BrokerId(0);
                            mt.partitions = vec![mp0, mp1];
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b0, b1];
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
                                    let ks = decode_record_keys(rp.records.as_ref().unwrap());
                                    let base = off_c.fetch_add(ks.len(), Ordering::SeqCst) as i64;
                                    keys_c.lock().extend(ks);
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = base;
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
        address: StringSliceCSV(vec![addr0.to_string()]),
        topic: "fifo-multi".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(4),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    // max_inflight_per_broker = 2 so follow-up writes are NOT artificially serialized by 1 permit!
    let client = KafkaWriterClient::new(
        &cfg,
        2,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: false,
        },
    )
    .unwrap();
    client.inner().refresh_metadata(&["fifo-multi"]).await.unwrap();

    let meta_wait = meta_refresh_started.notified();
    tokio::pin!(meta_wait);
    meta_wait.as_mut().enable();

    let (p0_first_tx, p0_first_rx) = tokio::sync::oneshot::channel();
    let (p1_tx, p1_rx) = tokio::sync::oneshot::channel();
    client.produce_batch(vec![
        (
            WriterRecord {
                topic: "fifo-multi".to_string(),
                partition: 0,
                key: Bytes::from_static(b"p0-first"),
                value: Bytes::from_static(b"v1"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = p0_first_tx.send(res);
            }),
        ),
        (
            WriterRecord {
                topic: "fifo-multi".to_string(),
                partition: 1,
                key: Bytes::from_static(b"p1-ok"),
                value: Bytes::from_static(b"v1"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = p1_tx.send(res);
            }),
        ),
    ]);

    // p1 succeeds immediately while p0 enters its held metadata refresh!
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), p1_rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        100
    );
    tokio::time::timeout(Duration::from_secs(2), meta_wait)
        .await
        .expect("p0 retry never entered metadata refresh");

    // While metadata refresh is held AND permits are free, enqueue p0-second!
    let (p0_second_tx, p0_second_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "fifo-multi".to_string(),
            partition: 0,
            key: Bytes::from_static(b"p0-second"),
            value: Bytes::from_static(b"v2"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = p0_second_tx.send(res);
        }),
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        broker1_keys.lock().is_empty(),
        "p0-second MUST NOT reach Broker 1 while p0-first is retrying"
    );

    release_meta_tx.send(true).unwrap();

    let off1 = tokio::time::timeout(Duration::from_secs(3), p0_first_rx)
        .await
        .expect("p0-first timed out")
        .unwrap()
        .expect("p0-first failed");
    let off2 = tokio::time::timeout(Duration::from_secs(3), p0_second_rx)
        .await
        .expect("p0-second timed out")
        .unwrap()
        .expect("p0-second failed");
    assert_eq!(off1, 500);
    assert_eq!(off2, 501);
    assert_eq!(
        *broker1_keys.lock(),
        vec![b"p0-first".to_vec(), b"p0-second".to_vec()],
        "Broker 1 must commit p0-first strictly before p0-second under multi-permit contention"
    );

    client.close();
    srv0.abort();
    srv1.abort();
}

/// F13: Stall connection negotiation (ApiVersions on Produce connection) until p0 expires while p1
/// is still live. p0 must return RequestTimeout AND NEVER BE WRITTEN TO THE BROKER!
#[tokio::test]
async fn delayed_connection_setup_never_sends_already_expired_batch_to_broker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let produced_pids: Arc<SyncMutex<Vec<i32>>> = Arc::new(SyncMutex::new(Vec::new()));

    let cc_srv = Arc::clone(&conn_count);
    let pids_srv = Arc::clone(&produced_pids);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let idx = cc_srv.fetch_add(1, Ordering::SeqCst);
            let pids_c = Arc::clone(&pids_srv);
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
                            // Connection 0 is the Metadata connection; connection 1+ is the
                            // Produce connection — stall its handshake past p0's 80ms deadline!
                            if idx >= 1 {
                                tokio::time::sleep(Duration::from_millis(180)).await;
                            }
                            encode_api_versions(ver, &mut out);
                        }
                        ApiKey::Metadata => {
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("dial-exp")));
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
                                    pids_c.lock().push(rp.index);
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = 70 + rp.index as i64;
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
        "dial-exp",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    // Pre-warm metadata (uses connection 0); Produce connection (connection 1) is still cold.
    client.refresh_metadata(&["dial-exp"]).await.unwrap();

    let now = tokio::time::Instant::now();
    let outcomes = client
        .produce_multi_with_deadlines(
            vec![
                PartitionProduceBatch {
                    topic: "dial-exp".to_string(),
                    partition: 0,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p0-expired-during-dial")),
                        value: Some(Bytes::from_static(b"v")),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                },
                PartitionProduceBatch {
                    topic: "dial-exp".to_string(),
                    partition: 1,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p1-live")),
                        value: Some(Bytes::from_static(b"v")),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                },
            ],
            vec![
                Some(now + Duration::from_millis(80)),
                Some(now + Duration::from_secs(2)),
            ],
            None,
            None,
        )
        .await;

    assert!(
        matches!(outcomes[0], Err(KafkaClientError::RequestTimeout(_))),
        "p0 must expire during delayed dial, got {:?}",
        outcomes[0]
    );
    assert_eq!(outcomes[1].as_ref().unwrap(), &71);
    assert_eq!(
        *produced_pids.lock(),
        vec![1],
        "broker must receive ONLY live p1; already-expired p0 must NEVER be sent on the wire (F13)"
    );

    client.close().await;
    srv.abort();
}

/// F15: Broker A promptly rejects p0 with NotLeaderOrFollower (and in Part 2 RequestTimedOut)
/// while Broker B stalls p1 past the shared deadline. p0 MUST retry immediately and SUCCEED
/// without waiting for Broker B!
#[tokio::test]
async fn stalled_broker_never_exhausts_sibling_brokers_retry_budget() {
    let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr0 = l0.local_addr().unwrap();
    let addr1 = l1.local_addr().unwrap();
    let addr2 = l2.local_addr().unwrap();

    let p0_redirected = Arc::new(AtomicBool::new(false));
    let p0_rto_once = Arc::new(AtomicBool::new(false));
    let (stop_stall_tx, stop_stall_rx) = tokio::sync::watch::channel(false);

    // Broker 0: initially leads p0, returns NotLeaderOrFollower once and points metadata to Broker 2.
    let p0_redir_0 = Arc::clone(&p0_redirected);
    let srv0 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l0.accept().await else {
                break;
            };
            let p0_redir = Arc::clone(&p0_redir_0);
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Metadata => {
                            let moved = p0_redir.load(Ordering::SeqCst);
                            let mut brokers = Vec::new();
                            for (nid, a) in [(0, addr0), (1, addr1), (2, addr2)] {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(nid);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = a.port() as i32;
                                brokers.push(b);
                            }
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("retry-iso")));
                            let mut mp0 = MetadataResponsePartition::default();
                            mp0.partition_index = 0;
                            mp0.leader_id = BrokerId(if moved { 2 } else { 0 });
                            let mut mp1 = MetadataResponsePartition::default();
                            mp1.partition_index = 1;
                            mp1.leader_id = BrokerId(1);
                            mt.partitions = vec![mp0, mp1];
                            let mut r = MetadataResponse::default();
                            r.brokers = brokers;
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            p0_redir.store(true, Ordering::SeqCst);
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = ResponseError::NotLeaderOrFollower.code();
                                    pr.base_offset = -1;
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

    // Broker 1: leads p1, stalls Produce forever until stop_stall_rx fires.
    let srv1 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l1.accept().await else {
                break;
            };
            let mut rx = stop_stall_rx.clone();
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Produce => {
                            let _ = rx.wait_for(|v| *v).await;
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

    // Broker 2: replacement leader for p0; first time returns RequestTimedOut (for Part 2
    // IngestWriter outer-retry isolation), then succeeds with offset 999!
    let rto_2 = Arc::clone(&p0_rto_once);
    let srv2 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l2.accept().await else {
                break;
            };
            let rto = Arc::clone(&rto_2);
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    if rto.swap(false, Ordering::SeqCst) {
                                        pr.error_code = ResponseError::RequestTimedOut.code();
                                        pr.base_offset = -1;
                                    } else {
                                        pr.error_code = 0;
                                        pr.base_offset = 999;
                                    }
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

    // Part 1: KafkaClient::produce_multi_with_deadline — Broker 0 NotLeaderOrFollower retries on
    // Broker 2 immediately while Broker 1 stalls past the 400ms shared deadline!
    let client = KafkaClient::new(
        vec![addr0.to_string()],
        "retry-iso",
        "",
        Duration::from_secs(2),
        Duration::from_secs(2),
    )
    .unwrap();
    client.refresh_metadata(&["retry-iso"]).await.unwrap();
    let dl = tokio::time::Instant::now() + Duration::from_millis(400);
    let outcomes = client
        .produce_multi_with_deadline(
            vec![
                PartitionProduceBatch {
                    topic: "retry-iso".to_string(),
                    partition: 0,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p0")),
                        value: Some(Bytes::from_static(b"v")),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                },
                PartitionProduceBatch {
                    topic: "retry-iso".to_string(),
                    partition: 1,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p1")),
                        value: Some(Bytes::from_static(b"v")),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                },
            ],
            Some(dl),
        )
        .await;
    assert_eq!(
        outcomes[0].as_ref().expect("p0 must retry and succeed despite stalled Broker 1"),
        &999
    );
    assert!(matches!(outcomes[1], Err(KafkaClientError::RequestTimeout(_))));
    client.close().await;

    // Part 2: IngestWriter::multi_write_sync — Broker 2 returns RequestTimedOut once (requiring
    // writer-level outer retry) while Broker 1 stalls; p0 MUST still succeed while ONLY p1 fails!
    p0_rto_once.store(true, Ordering::SeqCst);
    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr0.to_string()]),
        topic: "retry-iso".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_millis(450),
        write_timeout_overhead: GoDuration::from_millis(50),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let writer = IngestWriter::from_config(&cfg, None).unwrap();
    let sample_wr = cortexpb::WriteRequest {
        timeseries: vec![cortexpb::TimeSeries {
            labels: vec![cortexpb::LabelPair::from_static("__name__", "m")],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1000,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let err = writer
        .multi_write_sync(
            "retry-iso",
            "t1",
            &[
                PartitionWriteRequest {
                    partition_id: 0,
                    write_request: &sample_wr,
                },
                PartitionWriteRequest {
                    partition_id: 1,
                    write_request: &sample_wr,
                },
            ],
        )
        .await
        .expect_err("stalled p1 must return FailedPartitions");
    match err {
        WriterError::FailedPartitions { partitions, .. } => {
            assert_eq!(
                partitions,
                vec![1],
                "p0 must complete its outer retry independently of stalled Broker 1"
            );
        }
        other => panic!("expected FailedPartitions([1]), got {other:?}"),
    }

    let _ = stop_stall_tx.send(true);
    srv0.abort();
    srv1.abort();
    srv2.abort();
}

/// F19 + F21:
/// - F21: With max_inflight_per_broker = 1, a cold-only drain whose Metadata stalls MUST NOT hold
///   any send permit; a subsequent warm write on a cached topic completes promptly.
/// - F19: A SINGLETON cold topic whose Metadata stalls MUST immediately fail with Closed when
///   close() is called (not wait for the 10s write_timeout!).
#[tokio::test]
async fn cold_singleton_close_wakes_immediately_and_cold_metadata_never_holds_send_permit() {
    let l_warm = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_warm = l_warm.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l_warm.accept().await else {
                break;
            };
            let mut rx = stop_rx.clone();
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Metadata => {
                            let req = MetadataRequest::decode(&mut buf, ver).unwrap();
                            let topics: Vec<String> = req
                                .topics
                                .unwrap_or_default()
                                .into_iter()
                                .filter_map(|t| t.name.map(|n| n.0.to_string()))
                                .collect();
                            if topics.iter().any(|t| t.starts_with("cold-")) {
                                // Stall cold metadata indefinitely until test finishes!
                                let _ = rx.wait_for(|v| *v).await;
                                break;
                            }
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr_warm.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("warm-t")));
                            let mut mp = MetadataResponsePartition::default();
                            mp.partition_index = 0;
                            mp.leader_id = BrokerId(0);
                            mt.partitions = vec![mp];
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
    });

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr_warm.to_string()]),
        topic: "warm-t".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(10),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    // max_inflight_per_broker = 1!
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
    client.inner().refresh_metadata(&["warm-t"]).await.unwrap();

    // F21: First drain is a COLD-ONLY multi-partition batch whose Metadata stalls!
    let (c0_tx, c0_rx) = tokio::sync::oneshot::channel();
    let (c1_tx, c1_rx) = tokio::sync::oneshot::channel();
    client.produce_batch(vec![
        (
            WriterRecord {
                topic: "cold-multi".to_string(),
                partition: 0,
                key: Bytes::from_static(b"cm0"),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = c0_tx.send(res);
            }),
        ),
        (
            WriterRecord {
                topic: "cold-multi".to_string(),
                partition: 1,
                key: Bytes::from_static(b"cm1"),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = c1_tx.send(res);
            }),
        ),
    ]);
    // F19: Also enqueue a SINGLETON cold topic whose Metadata stalls!
    let (cs_tx, cs_rx) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "cold-singleton".to_string(),
            partition: 0,
            key: Bytes::from_static(b"cs0"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = cs_tx.send(res);
        }),
    );
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Now enqueue a warm write on cached "warm-t" while cold metadata is stalled with max_inflight=1:
    // MUST succeed promptly because cold metadata holds ZERO send permits!
    let warm_off = tokio::time::timeout(
        Duration::from_secs(1),
        client.produce_sync(WriterRecord {
            topic: "warm-t".to_string(),
            partition: 0,
            key: Bytes::from_static(b"warm"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        }),
    )
    .await
    .expect("warm write starved by stalled cold metadata permit (F21)")
    .expect("warm write failed");
    assert_eq!(warm_off, 42);

    // Now close() -> BOTH cold-multi AND cold-singleton MUST fail immediately with Closed (< 500ms,
    // NOT waiting for the 10s write_timeout)!
    let close_started = Instant::now();
    client.close();
    for (name, rx) in [("cold-multi-0", c0_rx), ("cold-multi-1", c1_rx), ("cold-singleton", cs_rx)] {
        let res = tokio::time::timeout(Duration::from_millis(500), rx)
            .await
            .unwrap_or_else(|_| panic!("{name} did not wake on close() (F19)"))
            .unwrap();
        assert!(
            matches!(res, Err(ProducerError::Closed)),
            "{name} expected ProducerError::Closed, got {res:?}"
        );
    }
    assert!(
        close_started.elapsed() < Duration::from_millis(500),
        "close() took too long: {:?}",
        close_started.elapsed()
    );
    assert_eq!(client.buffered_produce_records(), 0);

    let _ = stop_tx.send(true);
    srv.abort();
}

/// F24: When N partitions in a coalesced frame fail simultaneously and fan out into retry tasks on
/// the same broker with max_inflight_per_broker = 1, that broker MUST NEVER observe > 1 concurrent
/// ProduceRequest!
#[tokio::test]
async fn retry_fanout_respects_per_broker_max_inflight() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let first_frame_failed = Arc::new(AtomicBool::new(false));
    let active_produces = Arc::new(AtomicUsize::new(0));
    let max_concurrent_produces = Arc::new(AtomicUsize::new(0));

    let failed_srv = Arc::clone(&first_frame_failed);
    let active_srv = Arc::clone(&active_produces);
    let max_srv = Arc::clone(&max_concurrent_produces);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let failed_c = Arc::clone(&failed_srv);
            let active_c = Arc::clone(&active_srv);
            let max_c = Arc::clone(&max_srv);
            tokio::spawn(async move {
                let (mut rd, wr) = sock.into_split();
                let wr = Arc::new(tokio::sync::Mutex::new(wr));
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
                    let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                        0
                    } else {
                        api_key.response_header_version(ver)
                    };
                    let mut resp_hdr = ResponseHeader::default();
                    resp_hdr.correlation_id = req_hdr.correlation_id;

                    match api_key {
                        ApiKey::ApiVersions => {
                            let mut out = BytesMut::new();
                            out.put_u32(0);
                            resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                            encode_api_versions(ver, &mut out);
                            let body_len = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&body_len.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        ApiKey::Metadata => {
                            let mut out = BytesMut::new();
                            out.put_u32(0);
                            resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("fanout-cap")));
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
                            let body_len = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&body_len.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let cur = active_c.fetch_add(1, Ordering::SeqCst) + 1;
                            max_c.fetch_max(cur, Ordering::SeqCst);
                            let is_first = !failed_c.swap(true, Ordering::SeqCst);
                            let wr_c = Arc::clone(&wr);
                            let active_d = Arc::clone(&active_c);
                            tokio::spawn(async move {
                                // Sleep 60ms on retries so any concurrent retry fan-out violating
                                // max_inflight_per_broker=1 overlaps and increments max_c > 1!
                                if !is_first {
                                    tokio::time::sleep(Duration::from_millis(60)).await;
                                }
                                active_d.fetch_sub(1, Ordering::SeqCst);
                                let mut out = BytesMut::new();
                                out.put_u32(0);
                                resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        if is_first {
                                            pr.error_code = ResponseError::RequestTimedOut.code();
                                            pr.base_offset = -1;
                                        } else {
                                            pr.error_code = 0;
                                            pr.base_offset = 200 + rp.index as i64;
                                        }
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                                let body_len = (out.len() - 4) as u32;
                                out[..4].copy_from_slice(&body_len.to_be_bytes());
                                let _ = wr_c.lock().await.write_all(&out).await;
                            });
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "fanout-cap".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(4),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let client = KafkaWriterClient::new(
        &cfg,
        1,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: true,
            disable_linger: false,
        },
    )
    .unwrap();
    client.inner().refresh_metadata(&["fanout-cap"]).await.unwrap();

    let mut rxs = Vec::new();
    let mut batch = Vec::new();
    for pid in 0..3 {
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<i64, ProducerError>>();
        rxs.push((pid, rx));
        batch.push((
            WriterRecord {
                topic: "fanout-cap".to_string(),
                partition: pid,
                key: Bytes::from(format!("k-{pid}")),
                value: Bytes::from_static(b"v"),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx.send(res);
            }) as super::writer_client::ProduceCallback,
        ));
    }
    client.produce_batch(batch);

    for (pid, rx) in rxs {
        let off = tokio::time::timeout(Duration::from_secs(4), rx)
            .await
            .expect("retry fanout timed out")
            .unwrap()
            .expect("retry failed");
        assert_eq!(off, 200 + pid as i64);
    }
    assert_eq!(
        max_concurrent_produces.load(Ordering::SeqCst),
        1,
        "retry fan-out of 3 partitions MUST NEVER exceed max_inflight_per_broker = 1 (F24)"
    );
    assert_eq!(client.buffered_produce_records(), 0);

    client.close();
    srv.abort();
}
