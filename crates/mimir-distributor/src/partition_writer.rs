//! Kafka-backed ingest-storage writer for the distributor.
//!
//! Ported from the ingest-storage write path in
//! github.com/grafana/mimir/pkg/distributor/distributor.go.

use std::sync::Arc;

use mimir_storage::ingest::{PartitionWriteRequest, ProduceContext, Writer};

use crate::distributor::{PartitionWriteRequestOwned, PartitionWriter};
use crate::errors::wrap_partitions_push_error;
use mimir_ring::ring::replication_set_tracker::BoxDynError;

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
    ) -> Result<(), BoxDynError> {
        if requests.is_empty() {
            return Ok(());
        }
        let partition_requests: Vec<PartitionWriteRequest<'_>> = requests
            .iter()
            .map(|r| PartitionWriteRequest {
                partition_id: r.partition_id,
                write_request: &r.write_request,
            })
            .collect();
        self.writer
            .multi_write_sync(
                &ProduceContext::background(),
                topic,
                tenant_id,
                &partition_requests,
            )
            .await
            .map_err(|err| {
                let too_large = matches!(
                    err,
                    mimir_storage::ingest::WriterError::WriteRequestDataItemTooLarge
                );
                Arc::new(wrap_partitions_push_error(err, too_large)) as BoxDynError
            })
    }
}

impl PartitionWriter for KafkaPartitionWriter {
    fn write_partitions<'a>(
        &'a self,
        topic: &'a str,
        tenant_id: &'a str,
        requests: Vec<PartitionWriteRequestOwned>,
    ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
        Box::pin(self.write_owned(topic, tenant_id, requests))
    }
}
