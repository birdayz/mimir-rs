//! Differential test against pkg/storage/ingest/writer_client.go and franz-go's producer.

use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use mimir_config::{GoDuration, KafkaConfig, StringSliceCSV};
use mimir_conformance::oracle::ensure_go_oracle_built;
use mimir_storage::ingest::{
    KafkaProducerClient, KafkaWriterClient, KafkaWriterClientOptions, WriterRecord,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpSocket;
use tokio::process::Command;

#[tokio::test]
async fn refused_first_dial_follows_new_leader_like_go() -> Result<()> {
    // Reserve the old leader's port without listening for the entire test.
    let old = TcpSocket::new_v4()?;
    old.bind("127.0.0.1:0".parse()?)?;
    let mut oracle = Command::new(ensure_go_oracle_built()?)
        .arg("kafka-dial")
        .arg(old.local_addr()?.port().to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(oracle.stdout.take().unwrap()).lines();
    let seed = lines.next_line().await?.context("missing kfake address")?;
    let cfg = KafkaConfig {
        address: StringSliceCSV(vec![seed]),
        topic: "ingest".into(),
        write_timeout: GoDuration::from_secs(45),
        ..Default::default()
    };
    let writer = KafkaWriterClient::new(&cfg, 4, None, KafkaWriterClientOptions::default())?;
    let mut rust = Vec::new();
    for value in ["during", "after"] {
        let offset = writer
            .produce_sync(WriterRecord {
                topic: cfg.topic.clone(),
                partition: 0,
                value: Bytes::from_static(value.as_bytes()),
                ..Default::default()
            })
            .await?;
        let leader = writer
            .inner()
            .cached_partition_leader_node(&cfg.topic, 0)
            .context("missing leader after produce")?;
        rust.push((offset, leader));
    }
    writer.close();
    let status = tokio::time::timeout(Duration::from_secs(65), oracle.wait()).await??;
    assert!(status.success(), "kafka-dial oracle: {status}");
    let go: Vec<(i64, i32)> =
        serde_json::from_str(&lines.next_line().await?.context("missing Go acks")?)?;
    assert_eq!(go, [(0, 0), (1, 0)]);
    assert_eq!(rust, go);
    Ok(())
}
