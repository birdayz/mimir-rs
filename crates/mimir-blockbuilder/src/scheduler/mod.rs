//! Block-builder scheduler.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler

pub mod jobs;
pub mod metrics;
pub mod observation_ordering;
pub mod offset_scanner;
pub mod partition_state;
#[allow(clippy::module_inception)]
pub mod scheduler;

pub use crate::config::BlockBuilderSchedulerConfig;
pub use jobs::{
    is_already_exists, is_bad_epoch, is_creation_disallowed, is_no_job_available, is_not_assigned,
    is_not_found, job_id_for_spec, JobCreationPolicy, JobError, JobQueue, JobSnapshot,
    LimitPerPartitionJobCreationPolicy, NoOpJobCreationPolicy,
};
pub use metrics::{
    compartment_count, new_cluster_metrics, new_scheduler_metrics, SchedulerMetrics,
    SingleClusterMetrics,
};
pub use observation_ordering::{
    order_observations_for_import, Observation, ERR_OBSERVATION_OFFSET_CYCLE,
};
pub use offset_scanner::{
    new_offset_scanner, scan_probe_times, OffsetFinder, OffsetScanner, OffsetStore, OffsetTime,
    PartitionOffsets,
};
pub use partition_state::{
    classify_beyond_spec, new_partition_state, new_single_cluster_offsets, truncate_time,
    AdvancingOffset, JobState, OffsetTime as PartitionOffsetTime, PartitionState,
    SingleClusterOffsets, SpecBeyond, OFFSET_EMPTY,
};
pub use scheduler::{
    fetch_committed_offsets, limit_per_partition_job_creation_policy, list_end_offsets,
    list_offsets_after_millis, list_start_offsets, new_scheduler, BlockBuilderScheduler,
    ObservationState, SchedulerAdminClient, ERR_OBSERVATION_TRANSITIONING,
    ERR_PARTITION_NOT_INITIALIZED,
};
