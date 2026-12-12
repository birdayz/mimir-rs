//! Ported from github.com/grafana/mimir/pkg/blockbuilder/multi_cluster_merge_test.go

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mimir_blockbuilder::blockbuilder::{
    KafkaClusterSource, RecordBatcher, RecordChannelConsumer, RecordConsumer,
};
use mimir_blockbuilder::schedulerpb::OffsetRange;
use mimir_storage::ingest::FetchedRecord;
use parking_lot::Mutex;
use tokio::sync::mpsc;

fn rec(offset: i64, ms: i64) -> FetchedRecord {
    FetchedRecord {
        offset,
        timestamp_ms: ms,
        key: Bytes::new(),
        value: Bytes::new(),
        headers: Vec::new(),
    }
}

fn valued_rec(offset: i64, ms: i64, val: &str) -> FetchedRecord {
    FetchedRecord {
        offset,
        timestamp_ms: ms,
        key: Bytes::new(),
        value: Bytes::from(val.to_string()),
        headers: Vec::new(),
    }
}

fn closed_source(cluster_id: i32, recs: Vec<FetchedRecord>) -> KafkaClusterSource {
    let (source, tx, _err) = KafkaClusterSource::new(cluster_id, recs.len().max(1));
    for r in recs {
        tx.try_send(r).unwrap();
    }
    drop(tx);
    source
}

async fn collect_merge(sources: &mut [KafkaClusterSource]) -> Result<Vec<i64>, String> {
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let mut got = Vec::new();
    mimir_blockbuilder::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp(
        &rx,
        sources,
        |r| {
            got.push(r.timestamp_ms);
            Ok(())
        },
    )
    .await?;
    Ok(got)
}

// Upstream: pkg/blockbuilder/multi_cluster_merge_test.go::TestMergeSourcesByTimestamp
#[tokio::test]
async fn test_merge_sources_by_timestamp() {
    let mut sources = vec![
        closed_source(0, vec![rec(0, 10), rec(1, 30)]),
        closed_source(1, vec![rec(0, 20), rec(1, 40)]),
    ];
    assert_eq!(
        collect_merge(&mut sources).await.unwrap(),
        vec![10, 20, 30, 40]
    );

    let fast = closed_source(0, vec![rec(0, 10), rec(1, 40)]);
    let (slow, slow_tx, _err) = KafkaClusterSource::new(1, 1);
    let handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        slow_tx.send(rec(0, 20)).await.unwrap();
        slow_tx.send(rec(1, 30)).await.unwrap();
        drop(slow_tx);
    });
    let mut sources = vec![fast, slow];
    assert_eq!(
        collect_merge(&mut sources).await.unwrap(),
        vec![10, 20, 30, 40]
    );
    handle.await.unwrap();

    let mut sources = vec![
        closed_source(0, vec![rec(0, 50), rec(1, 30), rec(2, 40)]),
        closed_source(1, vec![rec(0, 20)]),
    ];
    assert_eq!(
        collect_merge(&mut sources).await.unwrap(),
        vec![20, 50, 30, 40]
    );

    let (s0, tx0, _e0) = KafkaClusterSource::new(0, 1);
    tx0.try_send(valued_rec(0, 50, "a")).unwrap();
    drop(tx0);
    let (s1, tx1, _e1) = KafkaClusterSource::new(1, 1);
    tx1.try_send(valued_rec(0, 50, "b")).unwrap();
    drop(tx1);
    let mut got = Vec::new();
    let (_tx, rx) = tokio::sync::watch::channel(false);
    mimir_blockbuilder::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp(
        &rx,
        &mut [s1, s0],
        |r| {
            got.push(String::from_utf8(r.value.to_vec()).unwrap());
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(got, vec!["a".to_string(), "b".to_string()]);

    let mut sources = vec![closed_source(0, vec![]), closed_source(1, vec![rec(0, 10)])];
    assert_eq!(collect_merge(&mut sources).await.unwrap(), vec![10]);

    let (bad, tx, err_slot) = KafkaClusterSource::new(1, 1);
    tx.try_send(rec(0, 20)).unwrap();
    drop(tx);
    *err_slot.lock() = Some("boom".into());
    let mut sources = vec![closed_source(0, vec![rec(0, 10)]), bad];
    assert_eq!(collect_merge(&mut sources).await.unwrap_err(), "boom");

    let mut sources = vec![closed_source(0, vec![rec(0, 10)])];
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let err = mimir_blockbuilder::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp(
        &rx,
        &mut sources,
        |_r| Err("emit failed".into()),
    )
    .await
    .unwrap_err();
    assert_eq!(err, "emit failed");

    let (blocked, _tx, _err) = KafkaClusterSource::new(0, 1);
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    cancel_tx.send(true).unwrap();
    let err = mimir_blockbuilder::blockbuilder::multi_cluster_merge::merge_sources_by_timestamp(
        &cancel_rx,
        &mut [blocked],
        |_r| Ok(()),
    )
    .await
    .unwrap_err();
    assert!(err.contains("context canceled"));
}

// Upstream: pkg/blockbuilder/multi_cluster_merge_test.go::TestKafkaClusterSource_Next
#[tokio::test]
async fn test_kafka_cluster_source_next() {
    let (mut source, tx, _err) = KafkaClusterSource::new(0, 1);
    tx.try_send(rec(0, 10)).unwrap();
    drop(tx);
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let r = source.next(&rx).await.unwrap();
    assert_eq!(r.unwrap().offset, 0);
    assert!(source.next(&rx).await.unwrap().is_none());

    let (mut source, tx, err_slot) = KafkaClusterSource::new(0, 1);
    drop(tx);
    *err_slot.lock() = Some("producer failed".into());
    let err = source.next(&rx).await.unwrap_err();
    assert_eq!(err, "producer failed");

    let (mut source, _tx, _err) = KafkaClusterSource::new(0, 1);
    let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    cancel_tx.send(true).unwrap();
    let err = source.next(&cancel_rx).await.unwrap_err();
    assert!(err.contains("context canceled"));
}

#[derive(Clone, Default)]
struct CaptureConsumer {
    batches: Arc<Mutex<Vec<Vec<FetchedRecord>>>>,
    err: Option<String>,
}

impl RecordConsumer for CaptureConsumer {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        self.batches.lock().push(records);
        Ok(())
    }
}

// Upstream: pkg/blockbuilder/multi_cluster_merge_test.go::TestRecordBatcher
#[test]
fn test_record_batcher() {
    let c = CaptureConsumer::default();
    let mut b = RecordBatcher::new(c.clone(), 2);
    assert!(!b.add(rec(0, 10)).unwrap());
    assert!(b.add(rec(1, 20)).unwrap());
    assert!(!b.add(rec(2, 30)).unwrap());
    b.flush().unwrap();
    let batches = c.batches.lock();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), 2);
    assert_eq!(batches[1].len(), 1);
    assert_eq!(batches[1][0].offset, 2);

    let c = CaptureConsumer::default();
    let mut b = RecordBatcher::new(c.clone(), 2);
    b.flush().unwrap();
    assert!(c.batches.lock().is_empty());

    let c = CaptureConsumer {
        err: Some("consume failed".into()),
        ..Default::default()
    };
    let mut b = RecordBatcher::new(c, 1);
    assert_eq!(b.add(rec(0, 10)).unwrap_err(), "consume failed");
}

// Upstream: pkg/blockbuilder/multi_cluster_merge_test.go::TestRecordChannelConsumer
#[test]
fn test_record_channel_consumer() {
    let (tx, mut rx) = mpsc::channel(2);
    let c = RecordChannelConsumer { records: tx };
    c.consume(vec![rec(0, 10), rec(1, 20)]).unwrap();
    let mut got = Vec::new();
    while let Ok(r) = rx.try_recv() {
        got.push(r.offset);
    }
    assert_eq!(got, vec![0, 1]);

    let (tx, _rx) = mpsc::channel(1);
    let c = RecordChannelConsumer { records: tx };
    assert!(c.consume(vec![rec(0, 10)]).is_ok());
    let err = c.consume(vec![rec(1, 20), rec(2, 30)]).unwrap_err();
    assert!(err.contains("context canceled"));
}

#[test]
fn test_offset_ranges_helper() {
    let range = OffsetRange {
        start_offset: 1,
        end_offset: 2,
    };
    assert_eq!(range.start_offset, 1);
}
