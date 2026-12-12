# Shared contracts for mimir-blockbuilder

All src files begin with //! Ported from github.com/grafana/mimir/pkg/blockbuilder/... matching the Go files.

## Existing module: schedulerpb (src/schedulerpb/mod.rs) -- DO NOT MODIFY
Exports:
- JobKey { id: String, epoch: i64 } (Clone, Eq, Hash, Default, prost::Message)
- OffsetRange { start_offset: i64, end_offset: i64 } (Copy, Eq, Hash, Default, prost::Message)
- JobSpec { topic: String, partition: i32, start_offset: i64, end_offset: i64, offset_ranges: HashMap<i32, OffsetRange> } (Clone, PartialEq, Default, prost::Message)
  - ranges() -> BTreeMap<i32, OffsetRange>
  - ranges_string() -> String
  - validate(compartments_enabled: bool, num_compartments: usize) -> Result<(), String>
- AssignJobRequest { worker_id }, AssignJobResponse { key: Option<JobKey>, spec: Option<JobSpec> }
- UpdateJobRequest { key: Option<JobKey>, worker_id: String, spec: Option<JobSpec>, complete: bool }
- UpdateJobResponse {}
- SchedulerClient trait, SchedulerClientImpl, SchedulerServiceClient
- BlockBuilderSchedulerServer trait (assign_job/update_job)

## Config module (src/config.rs) exports:
- CompartmentsConfig { enabled: bool, read: ReadCompartmentConfig, write: WriteCompartmentConfig }
- ReadCompartmentConfig { num_compartments: usize }
- WriteCompartmentConfig { num_compartments: usize }
- BlockBuilderConfig fields (serde Deserialize, Default):
  instance_id String, data_dir String, scheduler_config SchedulerConfig (blockbuilder scheduler client config),
  apply_max_global_series_per_user_below i64, generate_sparse_index_headers bool,
  verify_blocks_before_upload bool, kafka KafkaConfig (serde skip), blocks_storage BlocksStorageConfig (serde skip),
  compartments CompartmentsConfig (serde skip)
- SchedulerConfig (blockbuilder client): address String, grpc_client_config GRPCClientConfig,
  update_interval GoDuration, max_update_age GoDuration
- BlockBuilderSchedulerConfig: consumer_group String, scheduling_interval GoDuration,
  job_size GoDuration, startup_observe_time GoDuration, job_lease_expiry GoDuration,
  lookback_on_no_commit GoDuration, max_scan_age GoDuration, max_jobs_per_partition i64,
  enqueue_interval GoDuration, job_failures_allowed i64, kafka KafkaConfig (serde skip),
  compartments CompartmentsConfig (serde skip)
  - num_clusters() -> usize
  - validate() -> Result<(), String>

## Scheduler module public API (src/scheduler/mod.rs re-exports):
- BlockBuilderScheduler, Config (= BlockBuilderSchedulerConfig), New:
  BlockBuilderScheduler::new(cfg: Config, logger: Logger, reg: Option<&Registry>) -> Result<Arc<Self>, String>
  implements mimir_common::services::Service
- SchedulerMetrics (metrics.rs)
- JobQueue<T> (jobs.rs), JobKey/JobSpec generic queue API:
  new_job_queue(lease_expiry: Duration, policy, job_failures_allowed: i64, metrics: SchedulerMetrics, logger) -> JobQueue<T>
  assign(worker_id) -> Result<(JobKey,T), JobError>
  import_job(key, worker_id, spec) -> Result<(), JobError>
  add(id, spec) -> Result<(), JobError>
  renew_lease(key, worker_id) -> Result<(), JobError>
  complete_job(key, worker_id) -> Result<(), JobError>
  clear_expired_leases(), remove_job(key), count(), assigned(), set_epoch(i64)
- JobCreationPolicy trait:
  can_create_job(&self, key: &JobKey, spec: &T, existing: &[&T]) -> Result<(), String>
  (Use a slice not iterator to keep it simple; it is called under the queue lock.)
- job_id_for_spec(compartments_enabled, spec) -> String
- partition_state: PartitionState struct methods used by scheduler/tests:
  new_partition_state(topic, partition, num_clusters, compartments_enabled, metrics: Arc<SchedulerMetrics>, logger) -> PartitionState
  update_end_offset(cluster_id, end)
  update_time(ts, job_size) -> Result<Option<JobSpec>, String>
  replay_offsets_at_startup(per_cluster: &[Vec<OffsetTime>], job_size, logger)
  offsets_summary(include_committed, include_planned) -> String
  init_commit(cluster_id, commit)
  add_pending_job(job), add_planned_job(id, spec)
  complete_job(job_id) -> Result<(), String>
  start_offset_empty(cluster), committed_offset(cluster), committed_empty(cluster)
  planned_offset(cluster), planned_empty(cluster)
  committed_beyond_spec(spec) -> SpecBeyond, planned_beyond_spec, planned_valid_next_spec
  offset_times: pub struct OffsetTime { offset: i64, time: DateTime<Utc> } in offset_scanner.rs
  single cluster offsets tests (TestNewSingleClusterOffsets, TestReplayOffsetsAtStartup):
  new_single_cluster_offsets(metrics, logger) -> SingleClusterOffsets with update_end_offset,
  start_offset/end_offset pub fields, committed/planned AdvancingOffset.
  AdvancingOffset: new(name, metrics, logger), advance(job_id, range), offset(), set(), empty(),
    valid_next_offset_range(range), beyond_offset_range(range)
- offset_scanner (offset_scanner.rs):
  OffsetTime { offset: i64, time: DateTime<Utc> }
  OffsetStore trait: async fn offset_after_time(ctx, topic, partition, t) -> Result<(i64, DateTime<Utc>, bool, String)>
  offset_scanner struct with new_offset_scanner(stores, topic, end_time, job_size, max_scan_age, record_time_delta)
  probe_single_cluster_offsets(ctx, cluster_id, po, logger) -> Result<Vec<OffsetTime>, String>
  probe_initial_partition_offsets(ctx, cluster_offsets: &[Option<PartitionOffsets>], logger) -> Result<Vec<Vec<OffsetTime>>, String>
  scan_probe_times(end_time, job_size, min_scan_time) -> Vec<DateTime<Utc>>
  PartitionOffsets { partition: i32, start: i64, resume: i64, end: i64 }
  OffsetFinder over KafkaClient (see scheduler.rs)
  offset_after_time: timestamp < 0: -1 => end offset true; < -1 => panic
- observation_ordering (observation_ordering.rs):
  Observation { key: JobKey, spec: JobSpec, worker_id: String, complete: bool }
  order_observations_for_import(observations: &mut Vec<Observation>, num_clusters: usize) -> Result<Vec<Observation>, String>
  ERR_OBSERVATION_OFFSET_CYCLE = "observation offsets form a cycle across clusters"
- metrics (metrics.rs):
  SchedulerMetrics with exact metric names from scheduler/metrics.go.
  new_scheduler_metrics(reg: Option<&Registry>, compartments_enabled: bool, num_clusters: usize) -> SchedulerMetrics
  new_cluster_metrics(reg, compartments_enabled, num_clusters) -> Vec<SingleClusterMetrics>
  SingleClusterMetrics fields: start_offset, end_offset, committed_offset, planned_offset (GaugeVec with "partition"),
  end_offset_probe_failed (Counter), flush_failed (Counter).
  In compartments mode, use a per-cluster wrapped registry with const label write_compartment="N".
  Metrics must be cloneable (prometheus types clone). For the wrapping registry use
  prometheus::Registry::new() + register collector wrappers with const labels, OR register
  into the parent with custom collectors. Simplest: create a sub-registry per cluster and
  register metrics; if parent given, wrap each collector with a const-label wrapper. Since
  prometheus crate has no WrapRegistererWith, implement metric wrapping: build each metric via
  GaugeVec::new(Opts::new(...).const_label("write_compartment", N), &["partition"]). This yields
  identical gathered output.
- Logger: use tracing; use tracing::{debug, info, warn, error}.

## Block builder module public API (src/blockbuilder/mod.rs):
- BlockBuilder, BlockBuilderConfig
- BlockBuilderMetrics / TsdbBuilderMetrics (metrics.rs)
- TSDBBuilder (tsdb.rs): new_tsdb_builder(...), push_to_storage_and_release_request(ctx, req), compact_to_reduce_in_memory_series, compact_and_upload, close
- multi_cluster_merge: kafka_cluster_offset_range, RecordBatcher, merge_sources_by_timestamp, kafka_cluster_source, source_head_heap
- consume_partition_section abstraction

## Tests
Every upstream Test* function gets one Rust #[test] with marker immediately above:
// Upstream: pkg/blockbuilder/<sub>/<file>_test.go::TestName
Use snake_case names. Keep each test file <= 1200 lines, split into multiple files if needed (still under tests/ or inline modules).
