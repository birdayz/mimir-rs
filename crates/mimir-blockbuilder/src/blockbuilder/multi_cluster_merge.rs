//! Multi-cluster timestamp-ordered record merge.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/blockbuilder/multi_cluster_merge.go
//! - github.com/grafana/mimir/pkg/blockbuilder/multi_cluster_merge_heap.go

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::Arc;
use std::time::Duration;

use mimir_storage::ingest::FetchedRecord;
use parking_lot::Mutex;
use tokio::sync::mpsc;

use crate::schedulerpb::{JobSpec, OffsetRange};

pub const MERGE_SOURCE_BUFFER_SIZE: usize = 1000;
pub const MERGE_MAX_BATCH_RECORDS: usize = 1000;

/// Kafka cluster's offset range to consume.
#[derive(Clone, Debug)]
pub struct KafkaClusterOffsetRange {
    pub range: OffsetRange,
    pub cluster_id: i32,
}

pub trait RecordConsumer: Send + Sync {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String>;
}

pub struct KafkaClusterSource {
    pub cluster_id: i32,
    pub records: mpsc::Receiver<FetchedRecord>,
    pub final_err: Arc<Mutex<Option<String>>>,
}

impl KafkaClusterSource {
    pub fn new(
        cluster_id: i32,
        capacity: usize,
    ) -> (
        Self,
        mpsc::Sender<FetchedRecord>,
        Arc<Mutex<Option<String>>>,
    ) {
        let (tx, rx) = mpsc::channel(capacity);
        let final_err = Arc::new(Mutex::new(None));
        (
            Self {
                cluster_id,
                records: rx,
                final_err: final_err.clone(),
            },
            tx,
            final_err,
        )
    }

    pub async fn next(
        &mut self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<Option<FetchedRecord>, String> {
        tokio::select! {
            record = self.records.recv() => match record {
                Some(r) => Ok(Some(r)),
                None => match self.final_err.lock().clone() {
                    Some(err) => Err(err),
                    None => Ok(None),
                },
            },
            _ = wait_for_cancel(ctx) => Err("context canceled".into()),
        }
    }

    pub async fn close(
        tx: mpsc::Sender<FetchedRecord>,
        err_slot: &Arc<Mutex<Option<String>>>,
        err: Option<String>,
    ) {
        *err_slot.lock() = err;
        drop(tx);
    }
}

pub struct RecordChannelConsumer {
    pub records: mpsc::Sender<FetchedRecord>,
}

impl RecordConsumer for RecordChannelConsumer {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String> {
        for record in records {
            if self.records.try_send(record).is_err() {
                return Err("context canceled".into());
            }
        }
        Ok(())
    }
}

impl<T: RecordConsumer + ?Sized> RecordConsumer for Arc<T> {
    fn consume(&self, records: Vec<FetchedRecord>) -> Result<(), String> {
        (**self).consume(records)
    }
}

pub struct RecordBatcher<C: RecordConsumer> {
    consumer: C,
    pub max_batch: usize,
    pub batch: Vec<FetchedRecord>,
}

impl<C: RecordConsumer> RecordBatcher<C> {
    pub fn new(consumer: C, max_batch: usize) -> Self {
        Self {
            consumer,
            max_batch,
            batch: Vec::new(),
        }
    }

    pub fn add(&mut self, record: FetchedRecord) -> Result<bool, String> {
        self.batch.push(record);
        if self.batch.len() < self.max_batch {
            return Ok(false);
        }
        self.flush()?;
        Ok(true)
    }

    pub fn flush(&mut self) -> Result<(), String> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(&mut self.batch);
        self.consumer.consume(batch)
    }
}

/// SourceHeadHeap is a min-heap of per-source heads ordered by (timestamp, cluster ID).
#[derive(Clone)]
pub struct SourceHead {
    pub record: FetchedRecord,
    pub cluster_id: i32,
    pub source_index: usize,
}

impl PartialEq for SourceHead {
    fn eq(&self, other: &Self) -> bool {
        self.record.timestamp_ms == other.record.timestamp_ms
            && self.cluster_id == other.cluster_id
            && self.source_index == other.source_index
    }
}
impl Eq for SourceHead {}
impl PartialOrd for SourceHead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SourceHead {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap is a max-heap; reverse to make a min-heap.
        other
            .record
            .timestamp_ms
            .cmp(&self.record.timestamp_ms)
            .then_with(|| other.cluster_id.cmp(&self.cluster_id))
    }
}

pub async fn merge_sources_by_timestamp(
    ctx: &tokio::sync::watch::Receiver<bool>,
    sources: &mut [KafkaClusterSource],
    mut emit_record: impl FnMut(FetchedRecord) -> Result<(), String>,
) -> Result<(), String> {
    let mut heads: BinaryHeap<SourceHead> = BinaryHeap::new();
    for (source_index, source) in sources.iter_mut().enumerate() {
        match source.next(ctx).await {
            Ok(Some(record)) => heads.push(SourceHead {
                record,
                cluster_id: source.cluster_id,
                source_index,
            }),
            Ok(None) => {}
            Err(err) => return Err(err),
        }
    }
    while let Some(head) = heads.pop() {
        emit_record(head.record)?;
        match sources[head.source_index].next(ctx).await {
            Ok(Some(record)) => heads.push(SourceHead {
                record,
                cluster_id: head.cluster_id,
                source_index: head.source_index,
            }),
            Ok(None) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

pub fn merge_records_by_timestamp(sources: Vec<Vec<FetchedRecord>>) -> Vec<(usize, FetchedRecord)> {
    let mut out = Vec::new();
    for (idx, records) in sources.into_iter().enumerate() {
        for r in records {
            out.push((idx, r));
        }
    }
    out.sort_by(|a, b| a.1.timestamp_ms.cmp(&b.1.timestamp_ms).then(a.0.cmp(&b.0)));
    out
}

pub async fn consume_multi_cluster(
    ctx: &tokio::sync::watch::Receiver<bool>,
    consumers: Vec<Arc<dyn RecordConsumer>>,
    source_specs: Vec<(i32, OffsetRange)>,
    mut consume_range: impl FnMut(
        i32,
        i64,
        i64,
        Arc<dyn RecordConsumer>,
    ) -> futures::future::BoxFuture<'static, Result<(), String>>,
    merged_consumer: Arc<dyn RecordConsumer>,
) -> Result<(), String> {
    let mut active = Vec::new();
    for (cluster_id, range) in source_specs {
        if range.start_offset < range.end_offset {
            active.push((cluster_id, range));
        }
    }
    if active.is_empty() {
        return Ok(());
    }
    if active.len() == 1 {
        let (cluster_id, range) = active[0];
        let consumer = consumers
            .get(cluster_id as usize)
            .cloned()
            .unwrap_or_else(|| consumers[0].clone());
        return consume_range(cluster_id, range.start_offset, range.end_offset, consumer).await;
    }

    let mut sources = Vec::new();
    let mut tasks = Vec::new();
    for (cluster_id, range) in &active {
        let (source, tx, err_slot) = KafkaClusterSource::new(*cluster_id, MERGE_SOURCE_BUFFER_SIZE);
        // Keep the channel open until final_err is visible to the merge.
        let keepalive = tx.clone();
        let source_consumer =
            Arc::new(RecordChannelConsumer { records: tx }) as Arc<dyn RecordConsumer>;
        sources.push(source);
        let fut = consume_range(
            *cluster_id,
            range.start_offset,
            range.end_offset,
            source_consumer,
        );
        let err_slot = err_slot.clone();
        tasks.push(tokio::spawn(async move {
            let res = fut.await;
            let err = res.as_ref().err().cloned();
            *err_slot.lock() = err.clone();
            drop(keepalive);
            res
        }));
    }

    let mut batcher = RecordBatcher::new(merged_consumer, MERGE_MAX_BATCH_RECORDS);
    let merge_result = merge_sources_by_timestamp(ctx, &mut sources, |record| {
        batcher.add(record)?;
        Ok(())
    })
    .await;
    if merge_result.is_ok() {
        batcher.flush()?;
    }
    for task in tasks {
        let _ = task.await;
    }
    merge_result
}

async fn wait_for_cancel(ctx: &tokio::sync::watch::Receiver<bool>) {
    let mut ctx = ctx.clone();
    while !*ctx.borrow() {
        if ctx.changed().await.is_err() {
            return;
        }
    }
}

#[allow(dead_code)]
fn _duration_marker(_: Duration) {}
#[allow(dead_code)]
fn _job_spec_marker(_: &JobSpec) {}
