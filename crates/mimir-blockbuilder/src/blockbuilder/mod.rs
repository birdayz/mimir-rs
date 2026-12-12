//! Block-builder service.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/blockbuilder/blockbuilder.go
//! - github.com/grafana/mimir/pkg/blockbuilder/config.go
//! - github.com/grafana/mimir/pkg/blockbuilder/metrics.go
//! - github.com/grafana/mimir/pkg/blockbuilder/multi_cluster_merge.go
//! - github.com/grafana/mimir/pkg/blockbuilder/multi_cluster_merge_heap.go
//! - github.com/grafana/mimir/pkg/blockbuilder/tsdb.go

#[allow(clippy::module_inception)]
pub mod blockbuilder;
pub mod metrics;
pub mod multi_cluster_merge;
pub mod sparse_header;
pub mod tsdb;

pub use blockbuilder::{BlockBuilder, ClusterResources, SchedulerClientTrait};
pub use metrics::{BlockBuilderMetrics, TsdbBuilderMetrics};
pub use multi_cluster_merge::{
    KafkaClusterOffsetRange, KafkaClusterSource, RecordBatcher, RecordChannelConsumer,
    RecordConsumer, SourceHead, MERGE_MAX_BATCH_RECORDS, MERGE_SOURCE_BUFFER_SIZE,
};
pub use tsdb::{new_tsdb_builder, verify_block, TsdbBuilder, TsdbTenant, UserTsdb};
