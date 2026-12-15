//! Kafka-backed ingest-storage writer for the distributor.
//!
//! Ported from the ingest-storage write path in
//! github.com/grafana/mimir/pkg/distributor/distributor.go.

use std::sync::Arc;
use std::time::Duration;

use mimir_storage::ingest::{
    BorrowedPartitionSlice, PartitionWriteRequestWithRaw, PreparedPartitionBatch, ProduceContext,
    Writer,
};

use crate::distributor::{PartitionWriteRequestOwned, PartitionWriter};
use mimir_ring::ring::replication_set_tracker::BoxDynError;

fn produce_context(timeout: Option<Duration>) -> ProduceContext {
    match timeout {
        Some(dur) => ProduceContext::background().with_timeout(dur),
        None => ProduceContext::background(),
    }
}

fn writer_error_to_box(err: mimir_storage::ingest::WriterError) -> BoxDynError {
    if crate::errors::error_chain_has_producer_deadline_exceeded(&err) {
        return Arc::new(crate::errors::ContextCauseError {
            message: err.to_string(),
            ctx: mimir_common::errors::ContextError::DeadlineExceeded,
        });
    }
    Arc::new(err)
}

pub struct KafkaPartitionWriter {
    writer: Arc<Writer>,
}

impl KafkaPartitionWriter {
    pub fn new(writer: Arc<Writer>) -> Self {
        Self { writer }
    }

    pub fn writer(&self) -> &Arc<Writer> {
        &self.writer
    }

    pub fn close(&self) {
        self.writer.stop();
    }
    async fn write_owned(
        &self,
        topic: &str,
        tenant_id: &str,
        requests: Vec<PartitionWriteRequestOwned>,
        timeout: Option<Duration>,
    ) -> Result<(), BoxDynError> {
        if requests.is_empty() {
            return Ok(());
        }
        let partition_requests: Vec<PartitionWriteRequestWithRaw<'_>> = requests
            .iter()
            .map(|r| PartitionWriteRequestWithRaw {
                partition_id: r.partition_id,
                write_request: &r.write_request,
                raw_timeseries: (!r.raw_timeseries.is_empty())
                    .then_some(r.raw_timeseries.as_slice()),
            })
            .collect();
        self.writer
            .multi_write_sync_with_raw(&produce_context(timeout), topic, tenant_id, &partition_requests)
            .await
            .map_err(writer_error_to_box)
    }
}

impl PartitionWriter for KafkaPartitionWriter {
    fn write_partitions<'a>(
        &'a self,
        topic: &'a str,
        tenant_id: &'a str,
        requests: Vec<PartitionWriteRequestOwned>,
        timeout: Option<Duration>,
    ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
        Box::pin(self.write_owned(topic, tenant_id, requests, timeout))
    }

    fn supports_borrowed_write(&self) -> bool {
        true
    }

    fn prepare_borrowed_partitions(
        &self,
        topic: &str,
        tenant_id: &str,
        req: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
        slices: &[BorrowedPartitionSlice<'_>],
        initial_metadata_index: usize,
        labels_prevalidated_utf8: bool,
    ) -> Result<PreparedPartitionBatch, BoxDynError> {
        self.prepare_borrowed_partitions_with_raw(
            topic,
            tenant_id,
            req,
            slices,
            initial_metadata_index,
            labels_prevalidated_utf8,
            false,
        )
    }

    fn prepare_borrowed_partitions_with_raw(
        &self,
        topic: &str,
        tenant_id: &str,
        req: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
        slices: &[BorrowedPartitionSlice<'_>],
        initial_metadata_index: usize,
        labels_prevalidated_utf8: bool,
        preserve_raw_rw1: bool,
    ) -> Result<PreparedPartitionBatch, BoxDynError> {
        self.writer
            .prepare_borrowed_partitions_with_raw(
                topic,
                tenant_id,
                req,
                slices,
                initial_metadata_index,
                labels_prevalidated_utf8,
                preserve_raw_rw1,
            )
            .map_err(|err| Arc::new(err) as BoxDynError)
    }

    fn produce_prepared_batch<'a>(
        &'a self,
        batch: PreparedPartitionBatch,
        timeout: Option<Duration>,
    ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
        Box::pin(async move {
            self.writer
                .produce_prepared_batch(&produce_context(timeout), batch)
                .await
                .map_err(writer_error_to_box)
        })
    }
}
