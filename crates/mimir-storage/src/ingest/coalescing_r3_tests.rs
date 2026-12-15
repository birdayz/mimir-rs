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
use super::kafka_client::{
    KafkaClient, KafkaClientError, PartitionProduceBatch, ProduceRecord, TestWriteGate,
};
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
    type FrameLog = Vec<(i32, Vec<Vec<u8>>)>;
    let broker0_frames: Arc<SyncMutex<Vec<FrameLog>>> = Arc::new(SyncMutex::new(Vec::new()));
    let broker1_keys: Arc<SyncMutex<Vec<Vec<u8>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let broker1_next_off = Arc::new(AtomicUsize::new(500));

    // Broker 0: initially leads p0 and p1. On first Produce for p0, returns NotLeaderOrFollower,
    // flips p0_moved = true, and holds subsequent Metadata refreshes until release_meta_rx fires!
    let p0_moved_0 = Arc::clone(&p0_moved);
    let meta_started_0 = Arc::clone(&meta_refresh_started);
    let rel_meta_0 = release_meta_rx.clone();
    let b0_frames_0 = Arc::clone(&broker0_frames);
    let srv0 = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l0.accept().await else {
                break;
            };
            let p0_moved = Arc::clone(&p0_moved_0);
            let meta_started = Arc::clone(&meta_started_0);
            let mut rel_meta = rel_meta_0.clone();
            let b0_frames = Arc::clone(&b0_frames_0);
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
                            let mut frame_log = Vec::new();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let keys = decode_record_keys(rp.records.as_ref().unwrap());
                                    frame_log.push((rp.index, keys));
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
                            b0_frames.lock().push(frame_log);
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
    {
        let b0 = broker0_frames.lock();
        assert_eq!(
            b0.len(),
            1,
            "Broker 0 must see ONLY the single initial coalesced [p0-first, p1-ok] frame, got {b0:?}"
        );
        let mut init_parts = b0[0].clone();
        init_parts.sort_by_key(|(pid, _)| *pid);
        assert_eq!(
            init_parts,
            vec![
                (0, vec![b"p0-first".to_vec()]),
                (1, vec![b"p1-ok".to_vec()]),
            ],
            "initial frame must coalesce p0-first and p1-ok, and p0-second must NEVER hit Broker 0"
        );
    }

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
    assert_eq!(
        broker0_frames.lock().len(),
        1,
        "p0-second must NEVER have been sent to Broker 0 even after release"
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

/// R4-1 (F1 + F15): When a multi-record batch splits across the broker wire cap, retrying a
/// failed tail chunk MUST NEVER re-send the already-acknowledged prefix, and every record callback
/// MUST receive its own chunk's true broker-assigned base offset (even with interleaved writes).
#[tokio::test]
async fn r4_split_batch_retry_never_duplicates_acked_prefix_and_reports_true_chunk_offsets() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let committed_keys: Arc<SyncMutex<Vec<Vec<u8>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let produce_calls = Arc::new(AtomicUsize::new(0));
    let fail_tail_once = Arc::new(AtomicBool::new(false));
    let next_off = Arc::new(AtomicUsize::new(100));

    let keys_srv = Arc::clone(&committed_keys);
    let calls_srv = Arc::clone(&produce_calls);
    let fail_srv = Arc::clone(&fail_tail_once);
    let off_srv = Arc::clone(&next_off);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let keys_c = Arc::clone(&keys_srv);
            let calls_c = Arc::clone(&calls_srv);
            let fail_c = Arc::clone(&fail_srv);
            let off_c = Arc::clone(&off_srv);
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
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("split-r4")));
                            let mut mp = MetadataResponsePartition::default();
                            mp.partition_index = 0;
                            mp.leader_id = BrokerId(0);
                            mt.partitions.push(mp);
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let call_num = calls_c.fetch_add(1, Ordering::SeqCst);
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let ks = decode_record_keys(rp.records.as_ref().unwrap());
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    // Fail the second wire chunk once with retriable RequestTimedOut!
                                    if call_num == 1 && !fail_c.swap(true, Ordering::SeqCst) {
                                        pr.error_code = ResponseError::RequestTimedOut.code();
                                        pr.base_offset = -1;
                                    } else {
                                        // Simulate another producer interleaving +50 offsets between chunks!
                                        let base = if call_num == 0 {
                                            off_c.fetch_add(ks.len(), Ordering::SeqCst) as i64
                                        } else {
                                            let prev = off_c.load(Ordering::SeqCst);
                                            let jumped = prev + 50;
                                            off_c.store(jumped + ks.len(), Ordering::SeqCst);
                                            jumped as i64
                                        };
                                        keys_c.lock().extend(ks);
                                        pr.error_code = 0;
                                        pr.base_offset = base;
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

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "split-r4".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(5),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let client = KafkaWriterClient::new(
        &cfg,
        1,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: false,
            disable_linger: true,
        },
    )
    .unwrap();
    client.inner().refresh_metadata(&["split-r4"]).await.unwrap();
    // Force 3 x 800B records in a single batch to split across 2 wire chunks!
    client.inner().set_max_broker_write_bytes(2048);

    let mut rxs: Vec<tokio::sync::oneshot::Receiver<Result<i64, ProducerError>>> = Vec::new();
    let mut batch = Vec::new();
    for i in 0..3 {
        let (tx, rx) = tokio::sync::oneshot::channel();
        rxs.push(rx);
        batch.push((
            WriterRecord {
                topic: "split-r4".to_string(),
                partition: 0,
                key: Bytes::from(format!("split-k{i}")),
                value: Bytes::from(vec![b'x'; 800]),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx.send(res);
            }) as super::writer_client::ProduceCallback,
        ));
    }
    client.produce_batch(batch);

    let mut offsets = Vec::new();
    for rx in rxs {
        offsets.push(
            tokio::time::timeout(Duration::from_secs(4), rx)
                .await
                .expect("split batch timed out")
                .unwrap()
                .expect("split batch failed"),
        );
    }
    // Chunk 0 held [split-k0, split-k1] at base 100 -> offsets 100, 101.
    // Chunk 1 failed once, then retried ONLY [split-k2] and landed at interleaved offset 152!
    assert_eq!(
        *committed_keys.lock(),
        vec![
            b"split-k0".to_vec(),
            b"split-k1".to_vec(),
            b"split-k2".to_vec(),
        ],
        "retrying failed split tail MUST NEVER re-send already-acknowledged prefix chunks (F1)"
    );
    assert_eq!(
        offsets,
        vec![100, 101, 152],
        "callbacks MUST report each chunk's true broker base offset, not first_base + idx (F15)"
    );
    assert_eq!(client.buffered_produce_records(), 0);
    assert_eq!(client.buffered_produce_bytes(), 0);

    client.close();
    srv.abort();
}

/// R4-2 (F13): With max_inflight_per_broker = 2 on a single broker, batch A fails with
/// NotEnoughReplicas while batch B is queued for the same partition. Because partition FIFO is
/// NEVER released on socket flush before the broker response, B MUST NOT commit before A's retry!
#[tokio::test]
async fn r4_same_partition_fifo_never_releases_on_flush_before_response() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let committed: Arc<SyncMutex<Vec<Vec<u8>>>> = Arc::new(SyncMutex::new(Vec::new()));
    let fail_a_once = Arc::new(AtomicBool::new(false));
    let next_off = Arc::new(AtomicUsize::new(100));

    let committed_srv = Arc::clone(&committed);
    let fail_srv = Arc::clone(&fail_a_once);
    let off_srv = Arc::clone(&next_off);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let committed_c = Arc::clone(&committed_srv);
            let fail_c = Arc::clone(&fail_srv);
            let off_c = Arc::clone(&off_srv);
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
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("fifo-ner")));
                            let mut mp = MetadataResponsePartition::default();
                            mp.partition_index = 0;
                            mp.leader_id = BrokerId(0);
                            mt.partitions.push(mp);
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
                                    let ks = decode_record_keys(rp.records.as_ref().unwrap());
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    if ks.first().map(|k| k.as_slice()) == Some(b"batch-a")
                                        && !fail_c.swap(true, Ordering::SeqCst)
                                    {
                                        // Delay slightly to widen the window where a broken
                                        // flush-release implementation would send batch-b ahead!
                                        tokio::time::sleep(Duration::from_millis(40)).await;
                                        pr.error_code = ResponseError::NotEnoughReplicas.code();
                                        pr.base_offset = -1;
                                    } else {
                                        let base =
                                            off_c.fetch_add(ks.len(), Ordering::SeqCst) as i64;
                                        committed_c.lock().extend(ks);
                                        pr.error_code = 0;
                                        pr.base_offset = base;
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

    let mut cfg = KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "fifo-ner".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(5),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    // max_inflight_per_broker = 2!
    let client = KafkaWriterClient::new(
        &cfg,
        2,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: false,
            disable_linger: true,
        },
    )
    .unwrap();
    client.set_batch_max_bytes(96);
    client.inner().refresh_metadata(&["fifo-ner"]).await.unwrap();

    let (tx_a, rx_a) = tokio::sync::oneshot::channel();
    let (tx_b, rx_b) = tokio::sync::oneshot::channel();
    client.produce_batch(vec![
        (
            WriterRecord {
                topic: "fifo-ner".to_string(),
                partition: 0,
                key: Bytes::from_static(b"batch-a"),
                value: Bytes::from(vec![b'a'; 60]),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx_a.send(res);
            }),
        ),
        (
            WriterRecord {
                topic: "fifo-ner".to_string(),
                partition: 0,
                key: Bytes::from_static(b"batch-b"),
                value: Bytes::from(vec![b'b'; 60]),
                ..Default::default()
            },
            Box::new(move |_r, res| {
                let _ = tx_b.send(res);
            }),
        ),
    ]);

    let off_a = tokio::time::timeout(Duration::from_secs(4), rx_a)
        .await
        .expect("batch-a timed out")
        .unwrap()
        .expect("batch-a failed");
    let off_b = tokio::time::timeout(Duration::from_secs(4), rx_b)
        .await
        .expect("batch-b timed out")
        .unwrap()
        .expect("batch-b failed");
    assert_eq!(off_a, 100);
    assert_eq!(off_b, 101);
    assert_eq!(
        *committed.lock(),
        vec![b"batch-a".to_vec(), b"batch-b".to_vec()],
        "batch-b MUST NEVER commit before batch-a's retry under max_inflight=2 (F13)"
    );

    client.close();
    srv.abort();
}

/// R4-3 (F18): After a partition times out (with a follow-up batch queued behind it under
/// max_inflight = 1), timeout cleanup MUST release the partition worker so a subsequent fresh
/// write to the SAME partition succeeds promptly and NEVER hangs until close!
#[tokio::test]
async fn r4_timeout_cleanup_never_orphans_partition_worker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let stall = Arc::new(AtomicBool::new(true));
    let first_seen = Arc::new(tokio::sync::Notify::new());
    let stall_srv = Arc::clone(&stall);
    let seen_srv = Arc::clone(&first_seen);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
            let stall_c = Arc::clone(&stall_srv);
            let seen_c = Arc::clone(&seen_srv);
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
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("orphan-r4")));
                            let mut mp = MetadataResponsePartition::default();
                            mp.partition_index = 0;
                            mp.leader_id = BrokerId(0);
                            mt.partitions.push(mp);
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            if stall_c.load(Ordering::SeqCst) {
                                seen_c.notify_waiters();
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                break;
                            }
                            let mut resp = ProduceResponse::default();
                            for rt in &req.topic_data {
                                let mut tr = TopicProduceResponse::default();
                                tr.name = rt.name.clone();
                                for rp in &rt.partition_data {
                                    let mut pr = PartitionProduceResponse::default();
                                    pr.index = rp.index;
                                    pr.error_code = 0;
                                    pr.base_offset = 777;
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
        topic: "orphan-r4".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_millis(200),
        write_timeout_overhead: GoDuration::from_millis(30),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let client = KafkaWriterClient::new(
        &cfg,
        1,
        None,
        KafkaWriterClientOptions {
            disable_default_topic: false,
            disable_linger: true,
        },
    )
    .unwrap();
    client.inner().refresh_metadata(&["orphan-r4"]).await.unwrap();

    let notified = first_seen.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let (tx_a, rx_a) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "orphan-r4".to_string(),
            partition: 0,
            key: Bytes::from_static(b"a-timeout"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_a.send(res);
        }),
    );
    tokio::time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("batch A never reached broker");

    // Enqueue B while A is stalled on the single broker permit.
    let (tx_b, rx_b) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "orphan-r4".to_string(),
            partition: 0,
            key: Bytes::from_static(b"b-queued"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_b.send(res);
        }),
    );

    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx_a)
            .await
            .unwrap()
            .unwrap(),
        Err(ProducerError::RecordTimeout)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx_b)
            .await
            .unwrap()
            .unwrap(),
        Err(ProducerError::RecordTimeout)
    );

    // Broker recovers -> fresh write C to the SAME partition MUST succeed immediately!
    stall.store(false, Ordering::SeqCst);
    let (tx_c, rx_c) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "orphan-r4".to_string(),
            partition: 0,
            key: Bytes::from_static(b"c-fresh"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_c.send(res);
        }),
    );
    let off_c = tokio::time::timeout(Duration::from_secs(3), rx_c)
        .await
        .expect("fresh write after timeout HUNG — partition worker was orphaned (F18)!")
        .unwrap()
        .expect("fresh write after timeout failed");
    assert_eq!(off_c, 777);
    assert_eq!(client.buffered_produce_records(), 0);

    client.close();
    srv.abort();
}

/// R4-4 (F12): When partition 0 is queued waiting for Broker A's permit and metadata moves
/// partition 0 to Broker B (whose max_inflight=1 permit is already occupied), opening A's permit
/// MUST drop A's permit and acquire B's permit BEFORE sending so Broker B NEVER sees > 1
/// concurrent Produce request!
#[tokio::test]
async fn r4_leader_change_transfers_permit_to_new_broker_before_sending() {
    let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr0 = l0.local_addr().unwrap();
    let addr1 = l1.local_addr().unwrap();

    let p0_on_b1 = Arc::new(AtomicBool::new(false));
    let a_entered = Arc::new(tokio::sync::Notify::new());
    let b_entered = Arc::new(tokio::sync::Notify::new());
    let (release_a_tx, release_a_rx) = tokio::sync::watch::channel(false);
    let (release_b_tx, release_b_rx) = tokio::sync::watch::channel(false);
    let b_active = Arc::new(AtomicUsize::new(0));
    let b_max_concurrent = Arc::new(AtomicUsize::new(0));
    let b_seen_p0 = Arc::new(AtomicBool::new(false));

    // Broker A (node 0): initially leads p0 and p2. Holds p2 until release_a_rx fires.
    let p0_flag_a = Arc::clone(&p0_on_b1);
    let a_ent = Arc::clone(&a_entered);
    let rel_a = release_a_rx.clone();
    let srv_a = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l0.accept().await else {
                break;
            };
            let p0_flag = Arc::clone(&p0_flag_a);
            let ent = Arc::clone(&a_ent);
            let mut rel = rel_a.clone();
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
                            let bl = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&bl.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        ApiKey::Metadata => {
                            let mut out = BytesMut::new();
                            out.put_u32(0);
                            resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                            let mut b0 = MetadataResponseBroker::default();
                            b0.node_id = BrokerId(0);
                            b0.host = StrBytes::from_static_str("127.0.0.1");
                            b0.port = addr0.port() as i32;
                            let mut b1 = MetadataResponseBroker::default();
                            b1.node_id = BrokerId(1);
                            b1.host = StrBytes::from_static_str("127.0.0.1");
                            b1.port = addr1.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("move-perm")));
                            for (pid, lid) in [
                                (0, if p0_flag.load(Ordering::SeqCst) { 1 } else { 0 }),
                                (1, 1),
                                (2, 0),
                            ] {
                                let mut mp = MetadataResponsePartition::default();
                                mp.partition_index = pid;
                                mp.leader_id = BrokerId(lid);
                                mt.partitions.push(mp);
                            }
                            let mut r = MetadataResponse::default();
                            r.brokers = vec![b0, b1];
                            r.topics = vec![mt];
                            r.encode(&mut out, ver).unwrap();
                            let bl = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&bl.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            ent.notify_waiters();
                            let _ = rel.wait_for(|v| *v).await;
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
                                    pr.error_code = 0;
                                    pr.base_offset = 100 + rp.index as i64;
                                    tr.partition_responses.push(pr);
                                }
                                resp.responses.push(tr);
                            }
                            resp.encode(&mut out, ver).unwrap();
                            let bl = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&bl.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        _ => break,
                    }
                }
            });
        }
    });

    // Broker B (node 1): leads p1 (and later p0). Reads Produce concurrently to detect any
    // max_inflight=1 violation!
    let b_ent = Arc::clone(&b_entered);
    let rel_b = release_b_rx.clone();
    let b_act = Arc::clone(&b_active);
    let b_max = Arc::clone(&b_max_concurrent);
    let b_p0 = Arc::clone(&b_seen_p0);
    let srv_b = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = l1.accept().await else {
                break;
            };
            let ent = Arc::clone(&b_ent);
            let rel_conn = rel_b.clone();
            let act = Arc::clone(&b_act);
            let max_c = Arc::clone(&b_max);
            let seen_p0 = Arc::clone(&b_p0);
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
                            let bl = (out.len() - 4) as u32;
                            out[..4].copy_from_slice(&bl.to_be_bytes());
                            if wr.lock().await.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                        ApiKey::Produce => {
                            let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                            let cur = act.fetch_add(1, Ordering::SeqCst) + 1;
                            max_c.fetch_max(cur, Ordering::SeqCst);
                            ent.notify_waiters();
                            let mut rel = rel_conn.clone();
                            let wr_c = Arc::clone(&wr);
                            let act_c = Arc::clone(&act);
                            let seen_p0_c = Arc::clone(&seen_p0);
                            tokio::spawn(async move {
                                let _ = rel.wait_for(|v| *v).await;
                                act_c.fetch_sub(1, Ordering::SeqCst);
                                let mut out = BytesMut::new();
                                out.put_u32(0);
                                resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        if rp.index == 0 {
                                            seen_p0_c.store(true, Ordering::SeqCst);
                                        }
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 200 + rp.index as i64;
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                resp.encode(&mut out, ver).unwrap();
                                let bl = (out.len() - 4) as u32;
                                out[..4].copy_from_slice(&bl.to_be_bytes());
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
        address: StringSliceCSV(vec![addr0.to_string()]),
        topic: "move-perm".to_string(),
        producer_compression: "none".to_string(),
        write_timeout: GoDuration::from_secs(5),
        ..Default::default()
    };
    cfg.dial_timeout = GoDuration::from_secs(2);
    let client = KafkaWriterClient::new(
        &cfg,
        1, // max_inflight_per_broker = 1!
        None,
        KafkaWriterClientOptions {
            disable_default_topic: false,
            disable_linger: true,
        },
    )
    .unwrap();
    client.inner().refresh_metadata(&["move-perm"]).await.unwrap();

    // Occupy Broker A's single permit (p2) AND Broker B's single permit (p1).
    let a_wait = a_entered.notified();
    let b_wait = b_entered.notified();
    tokio::pin!(a_wait);
    tokio::pin!(b_wait);
    a_wait.as_mut().enable();
    b_wait.as_mut().enable();

    let (tx_p2, rx_p2) = tokio::sync::oneshot::channel();
    let (tx_p1, rx_p1) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "move-perm".to_string(),
            partition: 2,
            key: Bytes::from_static(b"p2"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_p2.send(res);
        }),
    );
    client.produce(
        WriterRecord {
            topic: "move-perm".to_string(),
            partition: 1,
            key: Bytes::from_static(b"p1"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_p1.send(res);
        }),
    );
    tokio::time::timeout(Duration::from_secs(2), a_wait)
        .await
        .expect("p2 never entered Broker A");
    tokio::time::timeout(Duration::from_secs(2), b_wait)
        .await
        .expect("p1 never entered Broker B");

    // Enqueue p0 while its cached leader is still Broker A (queues in Broker A's sink!).
    let (tx_p0, rx_p0) = tokio::sync::oneshot::channel();
    client.produce(
        WriterRecord {
            topic: "move-perm".to_string(),
            partition: 0,
            key: Bytes::from_static(b"p0-rerouted"),
            value: Bytes::from_static(b"v"),
            ..Default::default()
        },
        Box::new(move |_r, res| {
            let _ = tx_p0.send(res);
        }),
    );
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Now move p0's metadata to Broker B while Broker B's single permit is STILL occupied!
    p0_on_b1.store(true, Ordering::SeqCst);
    client.inner().refresh_metadata(&["move-perm"]).await.unwrap();

    // Release Broker A's permit -> p0 MUST drop A's permit and wait for B's permit!
    release_a_tx.send(true).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx_p2)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        102
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        b_max_concurrent.load(Ordering::SeqCst),
        1,
        "Broker A's permit MUST NEVER authorize a concurrent send to Broker B (F12)"
    );

    // Now release Broker B -> p1 finishes, then p0 acquires B's permit and succeeds on B!
    release_b_tx.send(true).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx_p1)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        201
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx_p0)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        200
    );
    assert!(b_seen_p0.load(Ordering::SeqCst), "p0 must have landed on Broker B");
    assert_eq!(
        b_max_concurrent.load(Ordering::SeqCst),
        1,
        "Broker B max_inflight=1 must hold throughout permit transfer"
    );

    client.close();
    srv_a.abort();
    srv_b.abort();
}

/// R4-5 (F6 + F3): Live mixed frame queued in the socket writer task behind a barrier:
/// - Part A: p0 expires while queued while p1 stays live -> writer rebuilds frame right before
///   write_all so ONLY p1 hits the wire!
/// - Part B: producer closes while a live frame is queued -> writer skips write_all so ZERO
///   Produce frames hit the wire!
#[tokio::test]
async fn r4_queued_socket_frame_filters_expired_and_closed_before_wire_write() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let produced_pids: Arc<SyncMutex<Vec<i32>>> = Arc::new(SyncMutex::new(Vec::new()));

    let pids_srv = Arc::clone(&produced_pids);
    let srv = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                break;
            };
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
                        ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                        ApiKey::Metadata => {
                            let mut b = MetadataResponseBroker::default();
                            b.node_id = BrokerId(0);
                            b.host = StrBytes::from_static_str("127.0.0.1");
                            b.port = addr.port() as i32;
                            let mut mt = MetadataResponseTopic::default();
                            mt.name = Some(TopicName(StrBytes::from_static_str("sock-gate")));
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
                                    pr.base_offset = 90 + rp.index as i64;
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

    let client = Arc::new(
        KafkaClient::new(
            vec![addr.to_string()],
            "sock-gate",
            "",
            Duration::from_secs(2),
            Duration::from_secs(2),
        )
        .unwrap(),
    );
    // Warm both Metadata AND Produce connections BEFORE installing the socket write gate!
    client.refresh_metadata(&["sock-gate"]).await.unwrap();
    let warm = client
        .produce_multi(vec![PartitionProduceBatch {
            topic: "sock-gate".to_string(),
            partition: 1,
            compression: KafkaCompression::None,
            records: vec![ProduceRecord {
                key: Some(Bytes::from_static(b"warmup")),
                value: Some(Bytes::from_static(b"v")),
                headers: vec![],
                timestamp_ms: None,
            }],
        }])
        .await;
    assert_eq!(warm[0].as_ref().unwrap(), &91);
    produced_pids.lock().clear();

    // Part A: Hold a LIVE mixed [p0 (80ms), p1 (2s)] frame at the socket writer until p0 expires!
    let entered = Arc::new(tokio::sync::Notify::new());
    let entered_count = Arc::new(AtomicUsize::new(0));
    let (rel_tx, rel_rx) = tokio::sync::watch::channel(false);
    client.set_test_write_gate(Some(Arc::new(TestWriteGate {
        entered: Arc::clone(&entered),
        entered_count: Arc::clone(&entered_count),
        release: rel_rx,
    })));

    let wait_entered = entered.notified();
    tokio::pin!(wait_entered);
    wait_entered.as_mut().enable();

    let now = tokio::time::Instant::now();
    let c1 = Arc::clone(&client);
    let prod_handle = tokio::spawn(async move {
        c1.produce_multi_with_deadlines(
            vec![
                PartitionProduceBatch {
                    topic: "sock-gate".to_string(),
                    partition: 0,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p0-short")),
                        value: Some(Bytes::from_static(b"v")),
                        headers: vec![],
                        timestamp_ms: None,
                    }],
                },
                PartitionProduceBatch {
                    topic: "sock-gate".to_string(),
                    partition: 1,
                    compression: KafkaCompression::None,
                    records: vec![ProduceRecord {
                        key: Some(Bytes::from_static(b"p1-long")),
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
        .await
    });

    if entered_count.load(Ordering::SeqCst) == 0 {
        tokio::time::timeout(Duration::from_secs(2), wait_entered)
            .await
            .expect("live mixed frame never reached socket writer gate");
    }
    // Cross ONLY p0's deadline while both live entries are already queued in the socket writer!
    tokio::time::sleep(Duration::from_millis(120)).await;
    rel_tx.send(true).unwrap();

    let outcomes = tokio::time::timeout(Duration::from_secs(2), prod_handle)
        .await
        .expect("mixed produce timed out")
        .unwrap();
    assert!(
        matches!(outcomes[0], Err(KafkaClientError::RequestTimeout(_))),
        "p0 expired while queued in socket writer, got {:?}",
        outcomes[0]
    );
    assert_eq!(outcomes[1].as_ref().unwrap(), &91);
    assert_eq!(
        *produced_pids.lock(),
        vec![1],
        "socket writer MUST rebuild queued frame to strip expired p0 before write_all (F6/F3)"
    );

    // Part B: Close while a live frame is parked in the socket writer -> ZERO bytes hit the wire!
    produced_pids.lock().clear();
    let entered_b = Arc::new(tokio::sync::Notify::new());
    let entered_count_b = Arc::new(AtomicUsize::new(0));
    let (rel_b_tx, rel_b_rx) = tokio::sync::watch::channel(false);
    client.set_test_write_gate(Some(Arc::new(TestWriteGate {
        entered: Arc::clone(&entered_b),
        entered_count: Arc::clone(&entered_count_b),
        release: rel_b_rx,
    })));
    let wait_b = entered_b.notified();
    tokio::pin!(wait_b);
    wait_b.as_mut().enable();

    let (close_tx, close_rx) = tokio::sync::watch::channel(false);
    let c2 = Arc::clone(&client);
    let close_handle = tokio::spawn(async move {
        c2.produce_multi_with_deadlines(
            vec![PartitionProduceBatch {
                topic: "sock-gate".to_string(),
                partition: 0,
                compression: KafkaCompression::None,
                records: vec![ProduceRecord {
                    key: Some(Bytes::from_static(b"p0-closed")),
                    value: Some(Bytes::from_static(b"v")),
                    headers: vec![],
                    timestamp_ms: None,
                }],
            }],
            vec![Some(tokio::time::Instant::now() + Duration::from_secs(2))],
            Some(close_rx),
            None,
        )
        .await
    });
    if entered_count_b.load(Ordering::SeqCst) == 0 {
        tokio::time::timeout(Duration::from_secs(2), wait_b)
            .await
            .expect("live frame never reached socket writer gate");
    }
    close_tx.send(true).unwrap();
    let closed_out = tokio::time::timeout(Duration::from_secs(2), close_handle)
        .await
        .expect("close produce timed out")
        .unwrap();
    assert!(matches!(
        closed_out[0],
        Err(KafkaClientError::ConnectionClosed)
    ));
    // Now release the socket writer gate -> frame MUST be discarded without writing to TCP!
    rel_b_tx.send(true).unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        produced_pids.lock().is_empty(),
        "post-close queued socket frame MUST NEVER hit the wire (F6)"
    );

    client.set_test_write_gate(None);
    client.close().await;
    srv.abort();
}

/// R4-6 (F9 + F11): Direct IngestWriter isolates:
/// - Part A (F9): Cached healthy partition starts producing immediately even when an uncached
///   partition's metadata refresh stalls past write_timeout.
/// - Part B (F11): When p0 and p1 initially share Broker A and A returns RequestTimedOut for p0
///   + NotLeaderOrFollower for p1 (moving p1 to stalled Broker B), p0 retries and commits on A
///   immediately without waiting for p1's deadline!
#[tokio::test]
async fn r4_direct_writer_isolates_cold_metadata_and_sibling_leader_move_retry_budgets() {
    // Part A (F9): Warm p0 vs uncached p1 with stalled metadata refresh.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stall_meta = Arc::new(AtomicBool::new(false));
        let p0_committed = Arc::new(AtomicUsize::new(0));

        let stall_srv = Arc::clone(&stall_meta);
        let p0_srv = Arc::clone(&p0_committed);
        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let stall_c = Arc::clone(&stall_srv);
                let p0_c = Arc::clone(&p0_srv);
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
                                if stall_c.load(Ordering::SeqCst) {
                                    tokio::time::sleep(Duration::from_secs(30)).await;
                                    break;
                                }
                                // Initially advertise ONLY partition 0 so partition 1 is uncached!
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = addr.port() as i32;
                                let mut mt = MetadataResponseTopic::default();
                                mt.name = Some(TopicName(StrBytes::from_static_str("cold-iso")));
                                let mut mp0 = MetadataResponsePartition::default();
                                mp0.partition_index = 0;
                                mp0.leader_id = BrokerId(0);
                                mt.partitions.push(mp0);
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
                                        if rp.index == 0 {
                                            p0_c.fetch_add(1, Ordering::SeqCst);
                                        }
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        pr.error_code = 0;
                                        pr.base_offset = 10;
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

        let client = Arc::new(
            KafkaClient::new(
                vec![addr.to_string()],
                "cold-iso",
                "",
                Duration::from_secs(2),
                Duration::from_secs(2),
            )
            .unwrap()
            .with_produce_timeout(Duration::from_millis(350)),
        );
        // Warm ONLY partition 0; partition 1 stays uncached!
        client.refresh_metadata(&["cold-iso"]).await.unwrap();
        stall_meta.store(true, Ordering::SeqCst);

        let writer = IngestWriter::with_client(
            Arc::clone(&client),
            super::version::RecordVersion::V1,
            KafkaCompression::None,
            1_000_000,
            None,
        );
        let make_wr = |v: f64| cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair {
                    name: Bytes::from_static(b"__name__"),
                    value: Bytes::from_static(b"m"),
                }],
                samples: vec![cortexpb::Sample {
                    value: v,
                    timestamp_ms: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let wr0 = make_wr(1.0);
        let wr1 = make_wr(2.0);
        let err = writer
            .multi_write_sync(
                "cold-iso",
                "u1",
                &[
                    PartitionWriteRequest {
                        partition_id: 0,
                        write_request: &wr0,
                    },
                    PartitionWriteRequest {
                        partition_id: 1,
                        write_request: &wr1,
                    },
                ],
            )
            .await
            .expect_err("uncached p1 must fail when metadata stalls");
        match err {
            WriterError::FailedPartitions { partitions, .. } => {
                assert_eq!(
                    partitions,
                    vec![1],
                    "cached healthy p0 MUST succeed despite stalled cold metadata for p1 (F9)"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(p0_committed.load(Ordering::SeqCst), 1);

        client.close().await;
        srv.abort();
    }

    // Part B (F11): p0 & p1 share Broker A; A returns RequestTimedOut for p0 + NotLeaderOrFollower
    // for p1 (moving p1 to stalled Broker B). p0 MUST retry and succeed on A!
    {
        let l0 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr0 = l0.local_addr().unwrap();
        let addr1 = l1.local_addr().unwrap();

        let p1_moved = Arc::new(AtomicBool::new(false));
        let p0_attempts = Arc::new(AtomicUsize::new(0));

        let moved_0 = Arc::clone(&p1_moved);
        let p0_att_0 = Arc::clone(&p0_attempts);
        let srv0 = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = l0.accept().await else {
                    break;
                };
                let moved = Arc::clone(&moved_0);
                let p0_att = Arc::clone(&p0_att_0);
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
                                mt.name = Some(TopicName(StrBytes::from_static_str("move-iso")));
                                let mut mp0 = MetadataResponsePartition::default();
                                mp0.partition_index = 0;
                                mp0.leader_id = BrokerId(0);
                                let mut mp1 = MetadataResponsePartition::default();
                                mp1.partition_index = 1;
                                mp1.leader_id =
                                    BrokerId(if moved.load(Ordering::SeqCst) { 1 } else { 0 });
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
                                            let a = p0_att.fetch_add(1, Ordering::SeqCst);
                                            if a == 0 {
                                                pr.error_code =
                                                    ResponseError::RequestTimedOut.code();
                                                pr.base_offset = -1;
                                            } else {
                                                pr.error_code = 0;
                                                pr.base_offset = 42;
                                            }
                                        } else {
                                            moved.store(true, Ordering::SeqCst);
                                            pr.error_code =
                                                ResponseError::NotLeaderOrFollower.code();
                                            pr.base_offset = -1;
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

        // Broker B (node 1): stalls Produce forever!
        let srv1 = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = l1.accept().await else {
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
                            ApiKey::ApiVersions => encode_api_versions(ver, &mut out),
                            ApiKey::Produce => {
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

        let client = Arc::new(
            KafkaClient::new(
                vec![addr0.to_string()],
                "move-iso",
                "",
                Duration::from_secs(2),
                Duration::from_secs(2),
            )
            .unwrap()
            .with_produce_timeout(Duration::from_millis(400)),
        );
        client.refresh_metadata(&["move-iso"]).await.unwrap();

        let writer = IngestWriter::with_client(
            Arc::clone(&client),
            super::version::RecordVersion::V1,
            KafkaCompression::None,
            1_000_000,
            None,
        );
        let make_wr = |v: f64| cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair {
                    name: Bytes::from_static(b"__name__"),
                    value: Bytes::from_static(b"m"),
                }],
                samples: vec![cortexpb::Sample {
                    value: v,
                    timestamp_ms: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let wr0 = make_wr(1.0);
        let wr1 = make_wr(2.0);
        let err = writer
            .multi_write_sync(
                "move-iso",
                "u1",
                &[
                    PartitionWriteRequest {
                        partition_id: 0,
                        write_request: &wr0,
                    },
                    PartitionWriteRequest {
                        partition_id: 1,
                        write_request: &wr1,
                    },
                ],
            )
            .await
            .expect_err("stalled p1 on moved Broker B must fail");
        match err {
            WriterError::FailedPartitions { partitions, .. } => {
                assert_eq!(
                    partitions,
                    vec![1],
                    "p0 MUST retry and succeed on healthy Broker A without waiting for p1's stalled new leader (F11)"
                );
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(p0_attempts.load(Ordering::SeqCst), 2);

        client.close().await;
        srv0.abort();
        srv1.abort();
    }
}
