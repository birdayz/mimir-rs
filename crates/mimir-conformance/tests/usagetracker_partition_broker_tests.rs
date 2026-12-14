//! Usage-tracker `KafkaPartitionBroker` offset, timestamp, produce and fetch paths against a real
//! (kfake) Kafka broker.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/partition_handler.go (findEndOffset,
//! findOffsetAfter, ProduceSync and PollRecords usage)

mod common;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::*;
use mimir_config::{GoDuration, KafkaConfig, StringSliceCSV};
use mimir_storage::ingest::{
    KafkaCompression, KafkaReaderClient, KafkaWriterClient, KafkaWriterClientOptions,
};
use mimir_usagetracker::partition_handler::{KafkaPartitionBroker, PartitionBroker};

fn kafka_cfg(addr: &str) -> KafkaConfig {
    KafkaConfig {
        address: StringSliceCSV(vec![addr.to_string()]),
        topic: "ingest".to_string(),
        write_timeout: GoDuration::from_secs(5),
        auto_create_topic_enabled: false,
        ..Default::default()
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_kafka_partition_broker_offsets_timestamps_produce_and_fetch() {
    let events_kafka = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let snapshots_kafka = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let now = now_millis();
    let old = now - 3_600_000;
    for addr in [events_kafka.broker_addr(), snapshots_kafka.broker_addr()] {
        let client = kafka_client(addr);
        produce_async(&client, "ingest", 0, old, b"a").await;
        produce_async(&client, "ingest", 0, old + 1_000, b"b").await;
        produce_async(&client, "ingest", 0, now, b"c").await;
    }

    let events_cfg = kafka_cfg(events_kafka.broker_addr());
    let snapshots_cfg = kafka_cfg(snapshots_kafka.broker_addr());
    let broker = KafkaPartitionBroker::new(
        KafkaWriterClient::new(&events_cfg, 4, None, KafkaWriterClientOptions::default()).unwrap(),
        KafkaWriterClient::new(&snapshots_cfg, 4, None, KafkaWriterClientOptions::default())
            .unwrap(),
        Arc::new(KafkaReaderClient::new(&events_cfg, None).unwrap()),
        Arc::new(KafkaReaderClient::new(&snapshots_cfg, None).unwrap()),
        "ingest".to_string(),
        "ingest".to_string(),
        KafkaCompression::None,
        Duration::from_millis(200),
    );

    assert_eq!(3, broker.end_offset(0).await.unwrap(), "events end offset is the next offset");
    assert_eq!(3, broker.snapshots_end_offset(0).await.unwrap());
    assert_eq!(0, broker.events_start_offset(0).await.unwrap());

    assert_eq!(0, broker.first_offset_after(0, old - 1).await.unwrap());
    assert_eq!(1, broker.first_offset_after(0, old + 500).await.unwrap());
    assert_eq!(
        3,
        broker.first_offset_after(0, now + 3_600_000).await.unwrap(),
        "no record recent enough falls back to the end offset"
    );
    assert_eq!(0, broker.snapshots_first_offset_after(0, old - 1).await.unwrap());
    assert_eq!(1, broker.snapshots_first_offset_after(0, old + 500).await.unwrap());
    assert_eq!(
        3,
        broker
            .snapshots_first_offset_after(0, now + 3_600_000)
            .await
            .unwrap(),
        "no snapshot record recent enough falls back to the end offset"
    );

    let headers = vec![("event_type".to_string(), b"series_created".to_vec())];
    assert_eq!(3, broker.produce(0, headers.clone(), b"event".to_vec()).await.unwrap());
    assert_eq!(4, broker.end_offset(0).await.unwrap());
    let batch = broker
        .fetch_batch(0, 3, 10, Duration::from_millis(500))
        .await
        .unwrap();
    assert_eq!(4, batch.next_offset);
    assert_eq!(1, batch.records.len());
    assert_eq!(3, batch.records[0].offset);
    assert_eq!(b"event".to_vec(), batch.records[0].value);
    assert_eq!(headers, batch.records[0].headers);
    let caught_up = broker
        .fetch_batch(0, 4, 10, Duration::from_millis(100))
        .await
        .unwrap();
    assert!(caught_up.records.is_empty());
    assert_eq!(4, caught_up.next_offset);

    assert_eq!(3, broker.produce(-1, Vec::new(), b"snapshot".to_vec()).await.unwrap());
    assert_eq!(4, broker.snapshots_end_offset(0).await.unwrap());
    let snapshots = broker
        .snapshots_fetch(0, 3, 1, Duration::from_millis(500))
        .await
        .unwrap();
    assert_eq!(1, snapshots.len());
    assert_eq!(b"snapshot".to_vec(), snapshots[0].value);
    assert_eq!(
        4,
        broker.end_offset(0).await.unwrap(),
        "snapshot produce must not hit the events topic"
    );

    broker.close().await;
}
