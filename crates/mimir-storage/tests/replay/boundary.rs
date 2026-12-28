//! Replay boundary fixture for pkg/storage/ingest/reader_test.go.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::{ListOffsetsResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use mimir_storage::ingest::{FetchedRecord, RecordBatchConsumer, SingleClusterPartitionReader};
use parking_lot::Mutex as SyncMutex;

use super::helpers::{create_test_kafka_config, FakeKafkaCluster, HookAction};

struct UnusedConsumer;
impl RecordBatchConsumer for UnusedConsumer {
    fn consume(
        &self,
        _: Vec<FetchedRecord>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        unreachable!("resolving the start offset must not consume records")
    }
}

pub async fn run(tail_ms: i64, delta_ns: u64, extra_period_ns: u64) -> ((i64, i64), Vec<i64>) {
    const TOPIC: &str = "test-topic";
    const PARTITION_ID: i32 = 1;
    let cluster = FakeKafkaCluster::start(PARTITION_ID + 1, TOPIC).await;
    cluster.produce_direct(
        TOPIC,
        PARTITION_ID,
        None,
        Some(Bytes::from_static(b"tail")),
        vec![],
        Some(tail_ms),
    );
    let observed = Arc::new(SyncMutex::new(Vec::new()));
    let timestamps = Arc::clone(&observed);
    *cluster.hooks.list_offsets.lock() = Some(Arc::new(move |req| {
        let timestamps = Arc::clone(&timestamps);
        Box::pin(async move {
            let ts = req.topics[0].partitions[0].timestamp;
            if ts <= 0 {
                return HookAction::PassThrough;
            }
            timestamps.lock().push(ts);
            let mut resp = ListOffsetsResponse::default();
            let mut lt = ListOffsetsTopicResponse::default();
            lt.name = TopicName(StrBytes::from_static_str(TOPIC));
            let mut lp = ListOffsetsPartitionResponse::default();
            lp.partition_index = PARTITION_ID;
            lp.offset = -1;
            lp.timestamp = -1;
            lt.partitions = vec![lp];
            resp.topics = vec![lt];
            HookAction::Respond(resp)
        })
    }));

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = create_test_kafka_config(&cluster.addr, TOPIC);
    cfg.consume_from_position_at_startup = "last-offset".to_string();
    cfg.consumer_group_offset_commit_file_enforced = true;
    let reader = SingleClusterPartitionReader::new(
        cfg,
        PARTITION_ID,
        "test-group",
        Some(dir.path().join("offset.json")),
        Arc::new(UnusedConsumer),
        None,
    )
    .unwrap()
    .with_max_replay_period(Duration::from_secs(3600) + Duration::from_nanos(extra_period_ns));

    let now = UNIX_EPOCH
        + Duration::from_millis(tail_ms as u64 + 3_600_000)
        + Duration::from_nanos(delta_ns);
    let offsets = tokio::time::timeout(
        Duration::from_secs(5),
        reader.get_start_offset_with_clock(|| now),
    )
    .await
    .unwrap()
    .unwrap();
    cluster.close();
    let lookups = observed.lock().clone();
    (offsets, lookups)
}
