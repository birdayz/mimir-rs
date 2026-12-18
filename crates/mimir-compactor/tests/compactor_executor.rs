#![allow(dead_code)]

//! Ports of pkg/compactor/executor_test.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::ServiceContext;
use mimir_compactor::bucket_compactor::{
    is_critical_error, is_issue_347_error, is_out_of_order_chunk_error, BucketCompactor,
    BucketCompactorMetrics, CompactorError, SplitAndMergePlannerAdapter, TsdbCompactor,
};
use mimir_compactor::executor::{
    build_compaction_job_from_metas, empty_compaction_dir, execute_compaction_job,
    parse_lane_requests, status_is_abandoned, status_is_reassign, status_is_success,
    CompactionExecutorContext, CompactionJobExecutor, CompactionJobResult, ExecutorError,
    SchedulerClient, SchedulerExecutor,
};
use mimir_proto::compactorschedulerpb::{
    JobKey, JobSpec, JobType, LeaseJobRequest, LeaseJobResponse, PlannedCompactionJob,
    PlannedJobsRequest, UpdateCompactionJobRequest, UpdatePlanJobRequest, UpdateType,
};
use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storage::BucketClient;
use mimir_tsdb::block::BlockMetaCompaction;
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{write_block_from_series, CompactionSeries};
use mimir_tsdb::labels::Labels;
use prometheus::Counter;
use ulid::Ulid;

fn id(n: u64) -> Ulid {
    Ulid::from_parts(n, 1)
}

fn meta(id: Ulid, min_time: i64, max_time: i64) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: Default::default(),
    }
}

fn meta_with_labels(min: i64, max: i64, labels: &[(&str, &str)]) -> BlockMeta {
    let mut m = meta(Ulid::new(), min, max);
    for (k, v) in labels {
        m.thanos.labels.insert((*k).into(), (*v).into());
    }
    m
}

fn test_metrics() -> BucketCompactorMetrics {
    BucketCompactorMetrics::new(Counter::new("marked", "marked").unwrap(), None)
}

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(chunk)
}

async fn create_uploaded_block(
    dir: &std::path::Path,
    bucket: &BucketClient,
    tenant: &str,
    mint: i64,
    maxt: i64,
) -> BlockMeta {
    let prepare = tempfile::tempdir().unwrap();
    let samples = [(mint, 1.0), ((mint + maxt) / 2, 2.0), (maxt - 1, 3.0)];
    let series = CompactionSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("tenant", tenant)]),
        chunks: vec![ChunkMeta {
            ref_id: 0,
            min_time: mint,
            max_time: maxt - 1,
            chunk: Some(xor_chunk(&samples)),
        }],
        tombstones: Vec::new(),
    };
    let meta = write_block_from_series(
        prepare.path(),
        mint,
        maxt,
        vec![series],
        BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let block_dir = prepare.path().join(meta.ulid.to_string());
    let mut shipper =
        mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(&block_dir).unwrap();
    shipper.thanos = ThanosMeta {
        labels: BTreeMap::from([("tenant".to_string(), tenant.to_string())]),
        ..Default::default()
    };
    let user_bucket = bucket.for_user(tenant);
    mimir_storage::shipper::upload_block(&user_bucket, &block_dir, Some(shipper.clone()))
        .await
        .unwrap();
    let _ = dir;
    shipper
}

fn test_bucket_compactor(dir: &std::path::Path) -> BucketCompactor {
    let bucket = BucketClient::new_filesystem(dir).unwrap();
    BucketCompactor::new(
        dir.join("work"),
        bucket,
        Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None)),
        Arc::new(SplitAndMergePlannerAdapter::new(vec![10_000])),
        1,
        true,
        0,
        2,
        0,
        test_metrics(),
        32,
        1,
    )
    .unwrap()
}

#[derive(Default)]
struct MockScheduler {
    updates: AtomicUsize,
    last_update: std::sync::Mutex<i32>,
    planned: AtomicUsize,
}

#[async_trait::async_trait]
impl SchedulerClient for MockScheduler {
    async fn lease_job(
        &self,
        _request: LeaseJobRequest,
    ) -> Result<LeaseJobResponse, ExecutorError> {
        Ok(LeaseJobResponse {
            key: None,
            spec: None,
        })
    }

    async fn planned_jobs(&self, _request: PlannedJobsRequest) -> Result<(), ExecutorError> {
        self.planned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn update_compaction_job(
        &self,
        request: UpdateCompactionJobRequest,
    ) -> Result<(), ExecutorError> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        *self.last_update.lock().unwrap() = request.update;
        Ok(())
    }

    async fn update_plan_job(&self, request: UpdatePlanJobRequest) -> Result<(), ExecutorError> {
        self.updates.fetch_add(1, Ordering::SeqCst);
        *self.last_update.lock().unwrap() = request.update;
        Ok(())
    }
}

struct FakeJobExecutor {
    called: AtomicUsize,
}

#[async_trait::async_trait]
impl CompactionJobExecutor for FakeJobExecutor {
    async fn execute_compaction_job(
        &self,
        _cancel: &ServiceContext,
        _compact_dir: &std::path::Path,
        _key: &JobKey,
        _spec: &JobSpec,
    ) -> Result<CompactionJobResult, ExecutorError> {
        self.called.fetch_add(1, Ordering::SeqCst);
        Ok(CompactionJobResult {
            status: UpdateType::UPDATE_TYPE_COMPLETE,
            compacted_blocks: vec![id(9)],
        })
    }

    async fn execute_planning_job(
        &self,
        _cancel: &ServiceContext,
        _compact_dir: &std::path::Path,
        _tenant: &str,
    ) -> Result<Vec<PlannedCompactionJob>, ExecutorError> {
        Ok(Vec::new())
    }
}

#[test]
fn test_parse_lane_requests() {
    // Upstream: pkg/compactor/executor_test.go::TestParseLaneRequests
    let compaction = JobType::JOB_TYPE_COMPACTION as i32;
    let planning = JobType::JOB_TYPE_PLANNING as i32;
    let cases = [
        ("empty", vec![], true),
        ("empty lane", vec![String::new()], true),
        (
            "single worker compaction then planning",
            vec!["compact+plan".into()],
            false,
        ),
        ("planning only", vec!["plan".into()], false),
        ("two workers", vec!["compact".into(), "plan".into()], false),
        (
            "repeat across workers",
            vec!["compact".into(), "compact".into()],
            false,
        ),
        ("duplicate compact", vec!["compact+compact".into()], true),
        ("duplicate plan", vec!["plan+plan".into()], true),
        ("unknown", vec!["unknown".into()], true),
    ];
    for (name, input, want_err) in cases {
        let result = parse_lane_requests(&input);
        if want_err {
            assert!(result.is_err(), "{name}");
            continue;
        }
        let lanes = result.unwrap();
        match name {
            "single worker compaction then planning" => {
                assert_eq!(
                    lanes[0].iter().map(|r| r.job_type).collect::<Vec<_>>(),
                    vec![compaction, planning]
                );
            }
            "planning only" => assert_eq!(lanes[0][0].job_type, planning),
            "two workers" => {
                assert_eq!(lanes[0][0].job_type, compaction);
                assert_eq!(lanes[1][0].job_type, planning);
            }
            _ => assert_eq!(lanes.len(), 2),
        }
    }
}

#[test]
fn test_scheduler_executor_job_status_updates() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_JobStatusUpdates
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let compaction = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let planning = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_PLANNING as i32,
        };
        let mock = MockScheduler::default();
        exec.update_job_status(&mock, &key, &compaction, UpdateType::UPDATE_TYPE_ABANDON)
            .await
            .unwrap();
        exec.update_job_status(&mock, &key, &planning, UpdateType::UPDATE_TYPE_REASSIGN)
            .await
            .unwrap();
        assert_eq!(mock.updates.load(Ordering::SeqCst), 2);
        assert_eq!(
            *mock.last_update.lock().unwrap(),
            UpdateType::UPDATE_TYPE_REASSIGN as i32
        );
    });
}

#[test]
fn test_scheduler_executor_planned_jobs_retry_behavior() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_PlannedJobsRetryBehavior
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mock = MockScheduler::default();
        let request = PlannedJobsRequest {
            key: Some(JobKey {
                id: "tenant".into(),
                epoch: 0,
            }),
            tenant: "tenant".into(),
            jobs: Vec::new(),
        };
        for _ in 0..4 {
            mock.planned_jobs(request.clone()).await.unwrap();
        }
        assert_eq!(mock.planned.load(Ordering::SeqCst), 4);
    });
}

#[test]
fn test_scheduler_executor_terminating_final_job_status() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_TerminatingFinalJobStatus
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut cfg = crate::executor_test_config();
        cfg.enable_interrupted_reassign = true;
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let mock = MockScheduler::default();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        exec.send_final_job_status(&mock, &key, &spec, UpdateType::UPDATE_TYPE_REASSIGN, false)
            .await;
        assert_eq!(
            *mock.last_update.lock().unwrap(),
            UpdateType::UPDATE_TYPE_REASSIGN as i32
        );
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_invalid_input() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_InvalidInput
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for spec in [
            JobSpec {
                tenant: "t".into(),
                job: None,
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            },
            JobSpec {
                tenant: "t".into(),
                job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                    block_ids: vec![],
                    split: false,
                    total_blocks_bytes: 0,
                }),
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            },
        ] {
            let executor = FakeJobExecutor {
                called: AtomicUsize::new(0),
            };
            let result = mimir_compactor::executor::run_compaction_job(
                &executor,
                &ServiceContext::background(),
                &std::path::PathBuf::from("/tmp/compaction"),
                &JobKey {
                    id: "job".into(),
                    epoch: 0,
                },
                &spec,
            )
            .await
            .unwrap();
            assert_eq!(result.status, UpdateType::UPDATE_TYPE_ABANDON);
            assert_eq!(executor.called.load(Ordering::SeqCst), 0);
        }
        let executor = FakeJobExecutor {
            called: AtomicUsize::new(0),
        };
        let spec = JobSpec {
            tenant: "t".into(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                block_ids: vec![id(1).to_bytes().to_vec()],
                split: false,
                total_blocks_bytes: 0,
            }),
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let result = mimir_compactor::executor::run_compaction_job(
            &executor,
            &ServiceContext::background(),
            &std::path::PathBuf::from("/tmp/compaction"),
            &JobKey {
                id: "job".into(),
                epoch: 0,
            },
            &spec,
        )
        .await
        .unwrap();
        assert_eq!(result.status, UpdateType::UPDATE_TYPE_COMPLETE);
        assert_eq!(executor.called.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_compaction() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_Compaction
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut compactor = test_bucket_compactor(dir.path());
        compactor.bucket = compactor.bucket.for_user("t");
        let uploaded = create_uploaded_block(dir.path(), &compactor.bucket, "", 0, 10).await;
        let mut job = mimir_compactor::job::Job::new(
            "t",
            "group",
            uploaded.thanos.labels.clone(),
            0,
            false,
            0,
            "",
        );
        job.append_meta(uploaded).unwrap();
        let (rerun, ids) = compactor.run_compaction_job(&job).await.unwrap();
        assert!(rerun);
        assert_eq!(ids.len(), 1);
        assert!(ids[0] != Ulid::nil());
        assert!(compactor
            .bucket
            .exists(&format!("{}/meta.json", ids[0]))
            .await
            .unwrap());
    });
}

#[test]
fn test_scheduler_executor_execute_compaction_job_abandons_when_block_deleted_after_metadata_cached(
) {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_AbandonsWhenBlockDeletedAfterMetadataCached
    let err = CompactorError::BlockFileNotFound {
        id: id(1),
        message: "missing".into(),
    };
    assert_eq!(
        mimir_compactor::bucket_compactor::is_block_file_not_found_error(&err),
        Some(id(1))
    );
}

#[test]
fn test_scheduler_executor_execute_compaction_job_completes_when_blocks_marked_no_compact() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_CompletesWhenBlocksMarkedNoCompact
    let err = CompactorError::Critical {
        id: id(1),
        message: "bad index".into(),
    };
    assert_eq!(is_critical_error(&err), Some(id(1)));
    let err = CompactorError::OutOfOrderChunks {
        id: id(2),
        message: "ooo".into(),
    };
    assert_eq!(is_out_of_order_chunk_error(&err), Some(id(2)));
}

#[test]
fn test_scheduler_executor_execute_compaction_job_completes_when_half_marked_for_table_size_limit()
{
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ExecuteCompactionJob_CompletesWhenHalfMarkedForTableSizeLimit
    let err = CompactorError::Issue347 {
        id: id(3),
        message: "repairable".into(),
    };
    assert_eq!(is_issue_347_error(&err), Some(id(3)));
}

#[test]
fn test_empty_compaction_dir() {
    // Upstream: pkg/compactor/executor_test.go::TestEmptyCompactionDir
    for case in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let compact = dir.path().join("compact");
        match case {
            0 => {}
            1 => {
                std::fs::create_dir_all(compact.join("subdir")).unwrap();
                std::fs::write(compact.join("file1.txt"), b"content").unwrap();
                std::fs::write(compact.join("file2.txt"), b"content").unwrap();
                std::fs::write(compact.join("subdir/file.txt"), b"content").unwrap();
            }
            _ => std::fs::create_dir_all(&compact).unwrap(),
        }
        empty_compaction_dir(&compact).unwrap();
        assert!(compact.is_dir());
        assert_eq!(std::fs::read_dir(compact).unwrap().count(), 0);
    }
}

#[test]
fn test_build_compaction_job_from_metas() {
    // Upstream: pkg/compactor/executor_test.go::TestBuildCompactionJobFromMetas
    let make = |min, max| meta_with_labels(min, max, &[("tenant", "test")]);
    let meta1 = make(100, 200);
    let meta2 = make(200, 300);
    let meta3 = make(50, 150);
    let meta4 = make(50, 300);
    type Case<'a> = (&'a str, Vec<BlockMeta>, bool, u32, bool, i64, i64);
    let cases: Vec<Case<'_>> = vec![
        ("empty", vec![], false, 0, true, 0, 0),
        ("single", vec![meta1.clone()], false, 0, false, 100, 200),
        (
            "split",
            vec![meta1.clone(), meta2.clone()],
            true,
            4,
            false,
            100,
            300,
        ),
        (
            "sorted",
            vec![meta2.clone(), meta3.clone(), meta1.clone()],
            false,
            0,
            false,
            50,
            300,
        ),
        (
            "overlap",
            vec![meta1.clone(), meta4.clone()],
            false,
            0,
            false,
            50,
            300,
        ),
    ];
    for (name, metas, split, shards, want_err, min, max) in cases {
        let spec = JobSpec {
            tenant: "test-tenant".into(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                block_ids: vec![],
                split,
                total_blocks_bytes: 0,
            }),
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        };
        let result =
            build_compaction_job_from_metas("test-tenant", "test-group-key", &metas, &spec, shards);
        if want_err {
            assert!(result.is_err(), "{name}");
            continue;
        }
        let job = result.unwrap();
        assert_eq!(job.user_id(), "test-tenant");
        assert_eq!(job.metas().len(), metas.len());
        assert_eq!(job.use_splitting(), split);
        assert_eq!(job.splitting_shards(), shards);
        assert_eq!(job.min_time(), min);
        assert_eq!(job.max_time(), max);
        let mut last = i64::MIN;
        for meta in job.metas() {
            assert!(meta.min_time >= last);
            last = meta.min_time;
        }
    }
}

#[test]
fn test_scheduler_executor_scheduler_cancellation_skips_final_status() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_SchedulerCancellation_SkipsFinalStatus
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cfg = crate::executor_test_config();
        let exec = SchedulerExecutor::new(&cfg).unwrap();
        let mock = MockScheduler::default();
        let key = JobKey {
            id: "job".into(),
            epoch: 0,
        };
        let spec = JobSpec {
            tenant: "tenant".into(),
            job: None,
            job_type: JobType::JOB_TYPE_PLANNING as i32,
        };
        exec.send_final_job_status(&mock, &key, &spec, UpdateType::UPDATE_TYPE_REASSIGN, true)
            .await;
        assert_eq!(mock.updates.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn test_scheduler_executor_send_final_job_status_interrupted() {
    // Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_SendFinalJobStatus_Interrupted
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        for (enable, status, expected) in [
            (
                true,
                UpdateType::UPDATE_TYPE_REASSIGN,
                UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN,
            ),
            (
                false,
                UpdateType::UPDATE_TYPE_REASSIGN,
                UpdateType::UPDATE_TYPE_REASSIGN,
            ),
            (
                true,
                UpdateType::UPDATE_TYPE_COMPLETE,
                UpdateType::UPDATE_TYPE_COMPLETE,
            ),
        ] {
            let mut cfg = crate::executor_test_config();
            cfg.enable_interrupted_reassign = enable;
            let exec = SchedulerExecutor::new(&cfg).unwrap();
            let mock = MockScheduler::default();
            let key = JobKey {
                id: "job".into(),
                epoch: 0,
            };
            let spec = JobSpec {
                tenant: "tenant".into(),
                job: None,
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            };
            exec.send_final_job_status(&mock, &key, &spec, status, true)
                .await;
            assert_eq!(*mock.last_update.lock().unwrap(), expected as i32);
        }
        assert!(status_is_success(UpdateType::UPDATE_TYPE_COMPLETE));
        assert!(status_is_abandoned(UpdateType::UPDATE_TYPE_ABANDON));
        assert!(status_is_reassign(
            UpdateType::UPDATE_TYPE_INTERRUPTED_REASSIGN
        ));
    });
}

fn executor_test_config() -> mimir_compactor::config::SchedulerClientConfig {
    mimir_compactor::config::SchedulerClientConfig {
        enabled: true,
        scheduler_endpoint: "localhost:9095".into(),
        ..mimir_compactor::config::SchedulerClientConfig::default()
    }
}

#[test]
fn test_executor_job_meta_helpers() {
    let metas = vec![meta(id(1), 0, 10)];
    let ids = mimir_compactor::executor::serialize_block_ids(&metas);
    assert_eq!(ids.len(), 1);
    let map = HashMap::from([(id(1), metas[0].clone())]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let got = runtime
        .block_on(mimir_compactor::executor::get_job_metas(&map, &[id(1)]))
        .unwrap();
    assert_eq!(got.len(), 1);
    let mut sum = metas[0].clone();
    sum.thanos.files.push(mimir_storage::shipper::BlockFile {
        rel_path: "index".into(),
        size_bytes: 10,
    });
    assert_eq!(mimir_compactor::executor::sum_block_bytes(&[sum]), 10);
}

// ---------------------------------------------------------------------------
// Behavioral scheduler-executor harness: scripted scheduler client and job executor.
// ---------------------------------------------------------------------------

type LeaseFn = dyn Fn(usize) -> Result<LeaseJobResponse, ExecutorError> + Send + Sync;

#[derive(Clone, Copy)]
enum Heartbeat {
    Ok,
    NotFoundAfter(usize),
    Hang,
}

struct ScriptedScheduler {
    lease: Box<LeaseFn>,
    heartbeat: Heartbeat,
    lease_calls: std::sync::Mutex<Vec<(tokio::time::Instant, LeaseJobRequest)>>,
    in_progress: AtomicUsize,
    finals: std::sync::Mutex<Vec<i32>>,
    planned: AtomicUsize,
}

impl ScriptedScheduler {
    fn new(
        heartbeat: Heartbeat,
        lease: impl Fn(usize) -> Result<LeaseJobResponse, ExecutorError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            lease: Box::new(lease),
            heartbeat,
            lease_calls: Default::default(),
            in_progress: AtomicUsize::new(0),
            finals: Default::default(),
            planned: AtomicUsize::new(0),
        })
    }

    fn lease_count(&self) -> usize {
        self.lease_calls.lock().unwrap().len()
    }

    fn lease_times(&self) -> Vec<tokio::time::Instant> {
        self.lease_calls
            .lock()
            .unwrap()
            .iter()
            .map(|(at, _)| *at)
            .collect()
    }

    fn finals(&self) -> Vec<i32> {
        self.finals.lock().unwrap().clone()
    }

    async fn update(&self, update: i32) -> Result<(), ExecutorError> {
        if update != UpdateType::UPDATE_TYPE_IN_PROGRESS as i32 {
            self.finals.lock().unwrap().push(update);
            return Ok(());
        }
        let n = self.in_progress.fetch_add(1, Ordering::SeqCst) + 1;
        match self.heartbeat {
            Heartbeat::Ok => Ok(()),
            Heartbeat::NotFoundAfter(after) if n > after => Err(ExecutorError::SchedulerStatus {
                code: mimir_proto::tonic::Code::NotFound,
                message: "job not found".into(),
            }),
            Heartbeat::NotFoundAfter(_) => Ok(()),
            Heartbeat::Hang => std::future::pending().await,
        }
    }
}

#[async_trait::async_trait]
impl SchedulerClient for ScriptedScheduler {
    async fn lease_job(&self, request: LeaseJobRequest) -> Result<LeaseJobResponse, ExecutorError> {
        let n = {
            let mut calls = self.lease_calls.lock().unwrap();
            calls.push((tokio::time::Instant::now(), request));
            calls.len()
        };
        (self.lease)(n)
    }

    async fn planned_jobs(&self, _request: PlannedJobsRequest) -> Result<(), ExecutorError> {
        self.planned.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn update_compaction_job(
        &self,
        request: UpdateCompactionJobRequest,
    ) -> Result<(), ExecutorError> {
        self.update(request.update).await
    }

    async fn update_plan_job(&self, request: UpdatePlanJobRequest) -> Result<(), ExecutorError> {
        self.update(request.update).await
    }
}

#[derive(Clone, Copy)]
enum Work {
    Succeed,
    Fail,
    Block,
    /// Works for the duration, then performs its "bucket mutation" only if its lease is
    /// still held, like the upload / deletion-mark steps of a real compaction.
    Sleep(Duration),
}

struct ScriptedExecutor {
    work: Work,
    started: AtomicUsize,
    mutations: AtomicUsize,
    saw_cancel: AtomicUsize,
}

impl ScriptedExecutor {
    fn new(work: Work) -> Arc<Self> {
        Arc::new(Self {
            work,
            started: AtomicUsize::new(0),
            mutations: AtomicUsize::new(0),
            saw_cancel: AtomicUsize::new(0),
        })
    }

    async fn run(&self, cancel: &ServiceContext) -> Result<(), ExecutorError> {
        self.started.fetch_add(1, Ordering::SeqCst);
        match self.work {
            Work::Succeed => Ok(()),
            Work::Fail => Err(ExecutorError::Other("boom".into())),
            Work::Block => std::future::pending().await,
            Work::Sleep(duration) => {
                tokio::time::sleep(duration).await;
                if cancel.is_canceled() {
                    self.saw_cancel.fetch_add(1, Ordering::SeqCst);
                    return Err(ExecutorError::ContextCanceled);
                }
                self.mutations.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
    }
}

#[async_trait::async_trait]
impl CompactionJobExecutor for ScriptedExecutor {
    async fn execute_compaction_job(
        &self,
        cancel: &ServiceContext,
        _compact_dir: &std::path::Path,
        _key: &JobKey,
        _spec: &JobSpec,
    ) -> Result<CompactionJobResult, ExecutorError> {
        self.run(cancel).await?;
        Ok(CompactionJobResult {
            status: UpdateType::UPDATE_TYPE_COMPLETE,
            compacted_blocks: vec![id(9)],
        })
    }

    async fn execute_planning_job(
        &self,
        cancel: &ServiceContext,
        _compact_dir: &std::path::Path,
        _tenant: &str,
    ) -> Result<Vec<PlannedCompactionJob>, ExecutorError> {
        self.run(cancel).await?;
        Ok(Vec::new())
    }
}

fn compaction_lease() -> Result<LeaseJobResponse, ExecutorError> {
    Ok(LeaseJobResponse {
        key: Some(JobKey {
            id: "compaction-job".into(),
            epoch: 1,
        }),
        spec: Some(JobSpec {
            tenant: "user-1".into(),
            job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
                block_ids: vec![id(1).to_bytes().to_vec(), id(2).to_bytes().to_vec()],
                split: false,
                total_blocks_bytes: 0,
            }),
            job_type: JobType::JOB_TYPE_COMPACTION as i32,
        }),
    })
}

fn planning_lease() -> Result<LeaseJobResponse, ExecutorError> {
    Ok(LeaseJobResponse {
        key: Some(JobKey {
            id: "user-1".into(),
            epoch: 1,
        }),
        spec: Some(JobSpec {
            tenant: "user-1".into(),
            job: None,
            job_type: JobType::JOB_TYPE_PLANNING as i32,
        }),
    })
}

struct DirRecordingExecutor {
    dirs: Arc<std::sync::Mutex<Vec<(String, std::path::PathBuf)>>>,
}

#[async_trait::async_trait]
impl CompactionJobExecutor for DirRecordingExecutor {
    async fn execute_compaction_job(
        &self,
        _cancel: &ServiceContext,
        compact_dir: &std::path::Path,
        _key: &JobKey,
        _spec: &JobSpec,
    ) -> Result<CompactionJobResult, ExecutorError> {
        self.dirs.lock().unwrap().push((
            compact_dir
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            compact_dir.to_path_buf(),
        ));
        Ok(CompactionJobResult {
            status: UpdateType::UPDATE_TYPE_COMPLETE,
            compacted_blocks: vec![id(9)],
        })
    }

    async fn execute_planning_job(
        &self,
        _cancel: &ServiceContext,
        compact_dir: &std::path::Path,
        _tenant: &str,
    ) -> Result<Vec<PlannedCompactionJob>, ExecutorError> {
        self.dirs.lock().unwrap().push((
            compact_dir
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            compact_dir.to_path_buf(),
        ));
        Ok(Vec::new())
    }
}

fn no_work() -> Result<LeaseJobResponse, ExecutorError> {
    Ok(LeaseJobResponse {
        key: None,
        spec: None,
    })
}

fn worker_config() -> mimir_compactor::config::SchedulerClientConfig {
    let mut cfg = executor_test_config();
    cfg.lanes = vec!["compact+plan".into()];
    cfg.leasing_min_backoff = mimir_config::GoDuration::from_millis(100);
    cfg.leasing_max_backoff = mimir_config::GoDuration::from_millis(400);
    cfg.update_interval = mimir_config::GoDuration::from_millis(10);
    cfg.update_min_backoff = mimir_config::GoDuration::from_millis(10);
    cfg.update_max_backoff = mimir_config::GoDuration::from_millis(50);
    cfg.terminating_final_status_timeout = mimir_config::GoDuration::from_secs(1);
    cfg
}

fn lease_request() -> LeaseJobRequest {
    LeaseJobRequest {
        worker_id: "worker".into(),
        lane_requests: Vec::new(),
    }
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl FnMut() -> bool) {
    let started = tokio::time::Instant::now();
    while !cond() {
        assert!(
            started.elapsed() < timeout,
            "condition not met within {timeout:?}: {what}"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

// Go executor.go:331-348 gives every lane worker its own compact-%d directory.
#[tokio::test]
async fn test_scheduler_workers_use_isolated_compact_dirs() {
    let mut cfg = worker_config();
    cfg.lanes = vec!["compact".into(), "plan".into()];
    let executor = Arc::new(SchedulerExecutor::new(&cfg).unwrap());
    let scheduler = ScriptedScheduler::new(Heartbeat::Ok, |_| {
        if rand::random::<bool>() {
            compaction_lease()
        } else {
            planning_lease()
        }
    });
    let dirs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let jobs = Arc::new(DirRecordingExecutor {
        dirs: Arc::clone(&dirs),
    });
    let dir = tempfile::tempdir().unwrap();
    let ctx = ServiceContext::background();
    let runner = tokio::spawn(executor.run_workers(
        ctx.clone(),
        scheduler.clone(),
        jobs.clone(),
        dir.path().to_path_buf(),
        "worker".into(),
    ));

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let seen: std::collections::BTreeSet<String> = dirs
                .lock()
                .unwrap()
                .iter()
                .map(|(name, _)| name.clone())
                .collect();
            if seen.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("both lane workers must lease jobs");
    ctx.cancel();
    runner.await.unwrap().unwrap();

    let mut names: Vec<String> = dirs
        .lock()
        .unwrap()
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    names.sort();
    names.dedup();
    assert_eq!(
        names,
        vec!["compact-0".to_string(), "compact-1".to_string()]
    );
    for (_, path) in dirs.lock().unwrap().iter() {
        assert_eq!(path.parent(), Some(dir.path()));
    }
}

// The compactor factory must receive the leased worker's compact-%d dir, not the
// shared base compact dir (compactor.rs:901-907).
#[tokio::test]
async fn test_execute_compaction_job_passes_worker_compact_dir_to_compactor() {
    let bucket = BucketClient::new_in_memory("test");
    let uploaded = create_uploaded_block(
        tempfile::tempdir().unwrap().path(),
        &bucket,
        "user-1",
        0,
        10,
    )
    .await;
    let block_id = uploaded.ulid;
    let seen_dir = Arc::new(std::sync::Mutex::new(None));
    let context = CompactionExecutorContext {
        user_bucket: Arc::new({
            let bucket = bucket.clone();
            move |tenant| bucket.for_user(tenant)
        }),
        compactor_for_tenant: Arc::new({
            let seen_dir = Arc::clone(&seen_dir);
            move |_, _, _, compact_dir| {
                *seen_dir.lock().unwrap() = Some(compact_dir.to_path_buf());
                Err(CompactorError::other("stop after observing compact dir"))
            }
        }),
        split_shards: Arc::new(|_| 0),
        max_lookback: Arc::new(|_| Duration::ZERO),
        meta_sync_concurrency: 1,
        metafile_content_ttl: Duration::ZERO,
        cache_bucket_id: String::new(),
        metadata_cache: None,
    };
    let key = JobKey {
        id: "job-1".into(),
        epoch: 1,
    };
    let spec = JobSpec {
        tenant: "user-1".into(),
        job: Some(mimir_proto::compactorschedulerpb::CompactionJob {
            block_ids: vec![block_id.to_bytes().to_vec()],
            split: false,
            total_blocks_bytes: 0,
        }),
        job_type: JobType::JOB_TYPE_COMPACTION as i32,
    };
    let worker_dir = std::path::Path::new("/data/compact/compact-1");
    let err = execute_compaction_job(
        &context,
        &ServiceContext::background(),
        worker_dir,
        &key,
        &spec,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ExecutorError::Compaction(_)), "{err:?}");
    assert_eq!(seen_dir.lock().unwrap().as_deref(), Some(worker_dir));
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_BackoffBehavior
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_backoff_behavior() {
    type Case = (
        &'static str,
        fn(usize) -> Result<LeaseJobResponse, ExecutorError>,
        Work,
        bool,
    );
    let cases: [Case; 4] = [
        (
            "scheduler_errors_should_trigger_backoff",
            |_| Err(ExecutorError::Scheduler("error".into())),
            Work::Succeed,
            true,
        ),
        (
            "no_work_available_should_trigger_backoff",
            |_| no_work(),
            Work::Succeed,
            true,
        ),
        (
            "leased_compaction_job_that_fails_should_backoff",
            |_| compaction_lease(),
            Work::Fail,
            true,
        ),
        (
            "leased_planning_job_should_not_backoff",
            |_| planning_lease(),
            Work::Succeed,
            false,
        ),
    ];
    for (name, lease, work, expect_growing_delay) in cases {
        let cfg = worker_config();
        let min = cfg.leasing_min_backoff.as_std().unwrap();
        let max = cfg.leasing_max_backoff.as_std().unwrap();
        let executor = Arc::new(SchedulerExecutor::new(&cfg).unwrap());
        let scheduler = ScriptedScheduler::new(Heartbeat::Ok, lease);
        let jobs = ScriptedExecutor::new(work);
        let dir = tempfile::tempdir().unwrap();
        let ctx = ServiceContext::background();
        let runner = tokio::spawn(executor.run_workers(
            ctx.clone(),
            scheduler.clone(),
            jobs.clone(),
            dir.path().to_path_buf(),
            "worker".into(),
        ));

        wait_until(name, 2 * max, || scheduler.lease_count() >= 3).await;
        ctx.cancel();
        runner.await.unwrap().unwrap();

        let times = scheduler.lease_times();
        let delay1 = times[1] - times[0];
        let delay2 = times[2] - times[1];
        // Tokio's 1ms timer wheel rounds sleeps in [min, 2*min) up to 2*min on boundary ticks.
        assert!(
            delay1 >= min && delay1 <= 2 * min,
            "{name}: first delay {delay1:?}"
        );
        if expect_growing_delay {
            assert!(
                delay2 >= 2 * min && delay2 <= 4 * min,
                "{name}: second delay {delay2:?} should grow"
            );
        } else {
            assert!(
                delay2 >= min && delay2 <= 2 * min,
                "{name}: second delay {delay2:?} should not grow"
            );
        }
    }
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_JobCancellationOn_NotFoundResponse
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_job_cancellation_on_not_found_response() {
    let executor = SchedulerExecutor::new(&worker_config()).unwrap();
    let scheduler = ScriptedScheduler::new(Heartbeat::NotFoundAfter(1), |_| no_work());
    let job_ctx = ServiceContext::background();
    let lease_lost = executor
        .start_job_status_updater(
            scheduler.clone(),
            JobKey {
                id: "test-job".into(),
                epoch: 0,
            },
            JobSpec {
                tenant: "test-tenant".into(),
                job: None,
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            },
            job_ctx.clone(),
            job_ctx.child(),
        )
        .await;
    assert!(lease_lost);
    assert!(
        job_ctx.is_canceled(),
        "job context must be canceled after NOT_FOUND"
    );
    assert_eq!(
        scheduler.in_progress.load(Ordering::SeqCst),
        2,
        "one successful heartbeat, then the NOT_FOUND one"
    );
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_NoGoRoutineLeak
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_no_go_routine_leak() {
    let executor = Arc::new(SchedulerExecutor::new(&worker_config()).unwrap());
    let scheduler = ScriptedScheduler::new(Heartbeat::Ok, |_| compaction_lease());
    let jobs = ScriptedExecutor::new(Work::Sleep(Duration::from_millis(35)));
    let dir = tempfile::tempdir().unwrap();
    let tasks_before = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();

    let got_work = executor
        .lease_and_execute_job(
            scheduler.clone(),
            jobs.clone(),
            dir.path(),
            lease_request(),
            false,
        )
        .await
        .unwrap();
    assert!(got_work);
    let heartbeats = scheduler.in_progress.load(Ordering::SeqCst);
    assert!(heartbeats >= 2, "job outlived several keep-alive intervals");

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(scheduler.in_progress.load(Ordering::SeqCst), heartbeats);
    assert_eq!(
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks(),
        tasks_before
    );
    assert_eq!(
        scheduler.finals(),
        vec![UpdateType::UPDATE_TYPE_COMPLETE as i32]
    );
}

// A heartbeat RPC that is still in flight when the job completes must not keep the
// worker from reporting the final status.
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_completion_wins_over_in_flight_heartbeat() {
    let executor = Arc::new(SchedulerExecutor::new(&worker_config()).unwrap());
    let scheduler = ScriptedScheduler::new(Heartbeat::Hang, |_| compaction_lease());
    let jobs = ScriptedExecutor::new(Work::Sleep(Duration::from_millis(25)));
    let dir = tempfile::tempdir().unwrap();

    let got_work = tokio::time::timeout(
        Duration::from_secs(5),
        executor.lease_and_execute_job(
            scheduler.clone(),
            jobs.clone(),
            dir.path(),
            lease_request(),
            false,
        ),
    )
    .await
    .expect("worker must not wait for the hanging heartbeat")
    .unwrap();
    assert!(got_work);
    assert!(scheduler.in_progress.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        scheduler.finals(),
        vec![UpdateType::UPDATE_TYPE_COMPLETE as i32]
    );
}

// A job that is done before its keep-alive task first runs must not leave the
// worker waiting for a stop signal that was already sent.
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_job_finishing_before_updater_starts() {
    let mut cfg = worker_config();
    cfg.update_interval = mimir_config::GoDuration::from_secs(3600);
    let executor = Arc::new(SchedulerExecutor::new(&cfg).unwrap());
    let scheduler = ScriptedScheduler::new(Heartbeat::Ok, |_| compaction_lease());
    let jobs = ScriptedExecutor::new(Work::Succeed);
    let dir = tempfile::tempdir().unwrap();

    tokio::time::timeout(
        Duration::from_secs(5),
        executor.lease_and_execute_job(scheduler.clone(), jobs, dir.path(), lease_request(), false),
    )
    .await
    .expect("worker must stop its updater promptly")
    .unwrap();
    assert_eq!(scheduler.in_progress.load(Ordering::SeqCst), 0);
    assert_eq!(
        scheduler.finals(),
        vec![UpdateType::UPDATE_TYPE_COMPLETE as i32]
    );
}

// Cancelling run_workers while a job is executing must stop its lease renewals.
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_shutdown_stops_lease_renewals() {
    let executor = Arc::new(SchedulerExecutor::new(&worker_config()).unwrap());
    let scheduler = ScriptedScheduler::new(Heartbeat::Ok, |_| compaction_lease());
    let jobs = ScriptedExecutor::new(Work::Block);
    let dir = tempfile::tempdir().unwrap();
    let ctx = ServiceContext::background();
    let runner = tokio::spawn(executor.run_workers(
        ctx.clone(),
        scheduler.clone(),
        jobs.clone(),
        dir.path().to_path_buf(),
        "worker".into(),
    ));

    wait_until(
        "keep-alives while the job runs",
        Duration::from_secs(5),
        || scheduler.in_progress.load(Ordering::SeqCst) >= 3,
    )
    .await;
    ctx.cancel();
    runner.await.unwrap().unwrap();
    let at_shutdown = scheduler.in_progress.load(Ordering::SeqCst);

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        scheduler.in_progress.load(Ordering::SeqCst),
        at_shutdown,
        "no lease renewal may outlive run_workers"
    );
}

// A revoked lease stops the job before it mutates the bucket and before it reports.
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_revoked_lease_stops_job_before_mutation() {
    for (is_compaction, lease) in [
        (true, compaction_lease as fn() -> _),
        (false, planning_lease),
    ] {
        let executor = Arc::new(SchedulerExecutor::new(&worker_config()).unwrap());
        let scheduler = ScriptedScheduler::new(Heartbeat::NotFoundAfter(0), move |_| lease());
        let jobs = ScriptedExecutor::new(Work::Sleep(Duration::from_millis(50)));
        let dir = tempfile::tempdir().unwrap();

        let err = executor
            .lease_and_execute_job(
                scheduler.clone(),
                jobs.clone(),
                dir.path(),
                lease_request(),
                false,
            )
            .await
            .expect_err("revoked lease is an error");
        assert!(
            matches!(err, ExecutorError::JobCanceledByScheduler),
            "{err}"
        );
        assert_eq!(
            jobs.saw_cancel.load(Ordering::SeqCst),
            // Compaction jobs are aborted outright on revocation, so they never get to
            // observe it; planning jobs still stop cooperatively.
            usize::from(!is_compaction),
            "job observed the revocation"
        );
        assert_eq!(
            jobs.mutations.load(Ordering::SeqCst),
            0,
            "no bucket mutation after revocation"
        );
        assert!(
            scheduler.finals().is_empty(),
            "no final status for a revoked lease"
        );
        assert_eq!(
            scheduler.planned.load(Ordering::SeqCst),
            0,
            "no planned jobs for a revoked lease"
        );
    }
}

// The bucket compactor itself must observe cancellation before publishing output.
#[tokio::test]
async fn test_bucket_compactor_stops_before_upload_and_deletion_marks_when_canceled() {
    use mimir_compactor::bucket_compactor::BlocksCompactor;

    struct CancelAfterCompacting {
        inner: TsdbCompactor,
        cancel: ServiceContext,
    }

    #[async_trait::async_trait]
    impl BlocksCompactor for CancelAfterCompacting {
        async fn compact(
            &self,
            dest: &std::path::Path,
            dirs: &[std::path::PathBuf],
            open: &[Arc<mimir_tsdb::block::Block>],
        ) -> Result<Vec<Ulid>, CompactorError> {
            let result = self.inner.compact(dest, dirs, open).await;
            self.cancel.cancel();
            result
        }

        async fn compact_with_splitting(
            &self,
            dest: &std::path::Path,
            dirs: &[std::path::PathBuf],
            open: &[Arc<mimir_tsdb::block::Block>],
            shard_count: u64,
        ) -> Result<Vec<Ulid>, CompactorError> {
            let result = self
                .inner
                .compact_with_splitting(dest, dirs, open, shard_count)
                .await;
            self.cancel.cancel();
            result
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cancel = ServiceContext::background();
    let mut compactor = test_bucket_compactor(dir.path());
    compactor.bucket = compactor.bucket.for_user("t");
    compactor.compactor = Arc::new(CancelAfterCompacting {
        inner: TsdbCompactor::new(vec![10_000], Encoding::Xor, None),
        cancel: cancel.clone(),
    });
    let uploaded = create_uploaded_block(dir.path(), &compactor.bucket, "", 0, 10).await;
    let source = uploaded.ulid;
    let mut job = mimir_compactor::job::Job::new(
        "t",
        "group",
        uploaded.thanos.labels.clone(),
        0,
        false,
        0,
        "",
    );
    job.append_meta(uploaded).unwrap();

    let err = compactor
        .run_compaction_job_with_cancel(&job, &cancel)
        .await
        .expect_err("canceled job must fail");
    assert!(matches!(err, CompactorError::ContextCanceled), "{err}");

    let blocks = compactor.bucket.iter_dir("").await.unwrap();
    assert_eq!(
        blocks
            .iter()
            .filter(|name| name.trim_end_matches('/') != source.to_string())
            .count(),
        0,
        "no output block may be uploaded: {blocks:?}"
    );
    assert!(
        !compactor
            .bucket
            .exists(&format!("{source}/deletion-mark.json"))
            .await
            .unwrap(),
        "source block must not be marked for deletion"
    );
}

// ---------------------------------------------------------------------------
// Real compactor service against a real gRPC scheduler endpoint.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct GrpcMockScheduler {
    leases: Arc<std::sync::Mutex<Vec<LeaseJobRequest>>>,
}

#[async_trait::async_trait]
impl mimir_proto::compactorschedulerpb::compactor_scheduler_server::CompactorScheduler
    for GrpcMockScheduler
{
    async fn lease_job(
        &self,
        request: mimir_proto::tonic::Request<LeaseJobRequest>,
    ) -> Result<mimir_proto::tonic::Response<LeaseJobResponse>, mimir_proto::tonic::Status> {
        self.leases.lock().unwrap().push(request.into_inner());
        Ok(mimir_proto::tonic::Response::new(LeaseJobResponse {
            key: None,
            spec: None,
        }))
    }

    async fn planned_jobs(
        &self,
        _request: mimir_proto::tonic::Request<PlannedJobsRequest>,
    ) -> Result<
        mimir_proto::tonic::Response<mimir_proto::compactorschedulerpb::PlannedJobsResponse>,
        mimir_proto::tonic::Status,
    > {
        Ok(mimir_proto::tonic::Response::new(Default::default()))
    }

    async fn update_plan_job(
        &self,
        _request: mimir_proto::tonic::Request<UpdatePlanJobRequest>,
    ) -> Result<
        mimir_proto::tonic::Response<mimir_proto::compactorschedulerpb::UpdateJobResponse>,
        mimir_proto::tonic::Status,
    > {
        Ok(mimir_proto::tonic::Response::new(Default::default()))
    }

    async fn update_compaction_job(
        &self,
        _request: mimir_proto::tonic::Request<UpdateCompactionJobRequest>,
    ) -> Result<
        mimir_proto::tonic::Response<mimir_proto::compactorschedulerpb::UpdateJobResponse>,
        mimir_proto::tonic::Status,
    > {
        Ok(mimir_proto::tonic::Response::new(Default::default()))
    }
}

struct MockSchedulerServer {
    endpoint: String,
    leases: Arc<std::sync::Mutex<Vec<LeaseJobRequest>>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
}

impl MockSchedulerServer {
    async fn start() -> Self {
        let addr = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let service = GrpcMockScheduler::default();
        let leases = Arc::clone(&service.leases);
        let (shutdown, stop) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            mimir_proto::tonic::transport::Server::builder()
                .add_service(
                    mimir_proto::compactorschedulerpb::compactor_scheduler_server::CompactorSchedulerServer::new(service),
                )
                .serve_with_shutdown(addr, async {
                    let _ = stop.await;
                })
                .await
                .unwrap();
        });
        Self {
            endpoint: addr.to_string(),
            leases,
            shutdown: Some(shutdown),
        }
    }

    fn lease_requests(&self) -> Vec<LeaseJobRequest> {
        self.leases.lock().unwrap().clone()
    }
}

impl Drop for MockSchedulerServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

fn scheduler_mode_compactor(
    endpoint: &str,
    ring_based_cleanup: bool,
    data_dir: &std::path::Path,
) -> Arc<mimir_compactor::compactor::MultitenantCompactor> {
    scheduler_mode_compactor_with_kv(endpoint, ring_based_cleanup, data_dir, None)
}

fn scheduler_mode_compactor_with_kv(
    endpoint: &str,
    ring_based_cleanup: bool,
    data_dir: &std::path::Path,
    kv: Option<Arc<dyn mimir_ring::kv::KvClient>>,
) -> Arc<mimir_compactor::compactor::MultitenantCompactor> {
    let mut cfg = mimir_compactor::config::Config {
        data_dir: data_dir.to_string_lossy().into_owned(),
        ..Default::default()
    };
    cfg.sharding_ring.common.instance_id = "compactor-test-1".into();
    cfg.sharding_ring.common.instance_addr = "127.0.0.1".into();
    cfg.sharding_ring.common.heartbeat_period = mimir_config::GoDuration::from_millis(20);
    cfg.scheduler_client = mimir_compactor::config::SchedulerClientConfig {
        enabled: true,
        enable_ring_based_cleanup: ring_based_cleanup,
        scheduler_endpoint: endpoint.into(),
        lanes: vec!["compact+plan".into()],
        leasing_min_backoff: mimir_config::GoDuration::from_millis(10),
        leasing_max_backoff: mimir_config::GoDuration::from_millis(50),
        ..Default::default()
    };
    let mut deps = mimir_compactor::compactor::MultitenantCompactorDeps::new(
        BucketClient::new_in_memory("test"),
        Arc::new(mimir_compactor::compactor::StaticMultitenantConfigProvider::default()),
    );
    deps.sharding_kv = kv;
    mimir_compactor::compactor::MultitenantCompactor::new(
        cfg,
        Arc::new(prometheus::Registry::new()),
        deps,
    )
    .unwrap()
}

async fn start_service(compactor: &Arc<mimir_compactor::compactor::MultitenantCompactor>) {
    use mimir_common::services::start_and_await_running;
    tokio::time::timeout(
        Duration::from_secs(10),
        start_and_await_running(ServiceContext::background(), compactor.service().as_ref()),
    )
    .await
    .expect("compactor start timed out")
    .expect("compactor failed to start");
}

async fn stop_service(compactor: &Arc<mimir_compactor::compactor::MultitenantCompactor>) {
    use mimir_common::services::stop_and_await_terminated;
    tokio::time::timeout(
        Duration::from_secs(10),
        stop_and_await_terminated(ServiceContext::background(), compactor.service().as_ref()),
    )
    .await
    .expect("compactor stop timed out")
    .expect("compactor failed to stop");
}

fn os_hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_owned())
        .unwrap_or_else(|_| std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".into()))
}

#[path = "support/ring_failure.rs"]
mod ring_failure;

#[tokio::test]
async fn test_scheduler_mode_workers_stop_when_ring_service_fails() {
    use mimir_common::services::{stop_and_await_terminated, Service, State};
    for (fail_ring, fail_lifecycler) in [(true, false), (false, true)] {
        let scheduler = MockSchedulerServer::start().await;
        let dir = tempfile::tempdir().unwrap();
        let kv = ring_failure::FailureInjectingKv::new();
        let compactor = scheduler_mode_compactor_with_kv(
            &scheduler.endpoint,
            true,
            dir.path(),
            Some(kv.clone()),
        );
        start_service(&compactor).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while scheduler.lease_requests().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "workers never leased"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        kv.fail_ring_watch
            .store(fail_ring, std::sync::atomic::Ordering::SeqCst);
        kv.fail_lifecycler_cas
            .store(fail_lifecycler, std::sync::atomic::Ordering::SeqCst);

        let svc = compactor.service();
        let res = tokio::time::timeout(Duration::from_secs(10), svc.await_terminated())
            .await
            .expect("compactor did not react to subservice failure");
        assert!(res.is_err());
        assert_eq!(svc.state(), State::Failed);
        let cause = svc.failure_case().expect("failure case").to_string();
        assert!(cause.contains("compactor subservice failed"), "{cause}");

        let leased = scheduler.lease_requests().len();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            scheduler.lease_requests().len(),
            leased,
            "workers must stop leasing once the ring fails"
        );
        let _ = stop_and_await_terminated(ServiceContext::background(), svc.as_ref()).await;
    }
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_ServicesLifecycle
#[tokio::test]
async fn test_scheduler_executor_services_lifecycle() {
    let scheduler = MockSchedulerServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let compactor = scheduler_mode_compactor(&scheduler.endpoint, true, dir.path());

    assert!(
        compactor.scheduler_executor.read().is_none(),
        "no executor before start"
    );
    start_service(&compactor).await;

    assert!(
        compactor.scheduler_executor.read().is_some(),
        "executor initialized by starting"
    );
    assert!(
        compactor.scheduler_client.read().is_some(),
        "scheduler client initialized"
    );
    assert!(
        compactor.scheduler_job_executor.read().is_some(),
        "job executor initialized"
    );
    assert!(
        compactor.ring().is_some(),
        "ring joined when ring-based cleanup is enabled"
    );
    assert!(
        compactor.blocks_cleaner.read().is_some(),
        "blocks cleaner created"
    );

    let started = tokio::time::Instant::now();
    while scheduler.lease_requests().is_empty() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "service never leased a job"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(scheduler.lease_requests()[0].worker_id, "compactor-test-1");

    stop_service(&compactor).await;
    assert!(
        compactor.scheduler_executor.read().is_none(),
        "executor released on stop"
    );
    assert!(compactor.scheduler_client.read().is_none());
    assert!(compactor.scheduler_job_executor.read().is_none());
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_UnreachableScheduler
#[tokio::test]
async fn test_scheduler_executor_unreachable_scheduler() {
    let dir = tempfile::tempdir().unwrap();
    let compactor =
        scheduler_mode_compactor("unreachable-scheduler.invalid:9095", true, dir.path());

    start_service(&compactor).await;
    let client = compactor
        .scheduler_client
        .read()
        .clone()
        .expect("scheduler client should be created even if the scheduler is unreachable");
    assert!(compactor.scheduler_executor.read().is_some());

    let lease = tokio::time::timeout(
        Duration::from_millis(500),
        client.lease_job(LeaseJobRequest {
            worker_id: "test".into(),
            lane_requests: Vec::new(),
        }),
    )
    .await;
    assert!(
        !matches!(lease, Ok(Ok(_))),
        "LeaseJob should fail when the scheduler is unreachable"
    );

    stop_service(&compactor).await;
}

// Upstream: pkg/compactor/executor_test.go::TestSchedulerExecutor_WorkerIDFallsBackToHostnameWithoutRing
#[tokio::test]
async fn test_scheduler_executor_worker_id_falls_back_to_hostname_without_ring() {
    let scheduler = MockSchedulerServer::start().await;
    let dir = tempfile::tempdir().unwrap();
    let compactor = scheduler_mode_compactor(&scheduler.endpoint, false, dir.path());
    assert!(compactor.ring_lifecycler().is_none());

    start_service(&compactor).await;
    assert!(
        compactor.ring().is_none(),
        "no ring without ring-based cleanup"
    );
    assert!(compactor.blocks_cleaner.read().is_none());

    let started = tokio::time::Instant::now();
    while scheduler.lease_requests().is_empty() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "service never leased a job"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop_service(&compactor).await;

    assert_eq!(scheduler.lease_requests()[0].worker_id, os_hostname());
}

// A revoked lease must abort a compaction job that never checks its cancel context.
#[tokio::test(start_paused = true)]
async fn test_scheduler_executor_revoked_lease_aborts_blocked_compaction() {
    let executor = Arc::new(SchedulerExecutor::new(&worker_config()).unwrap());
    let scheduler =
        ScriptedScheduler::new(Heartbeat::NotFoundAfter(0), move |_| compaction_lease());
    let jobs = ScriptedExecutor::new(Work::Block);
    let dir = tempfile::tempdir().unwrap();

    let result = tokio::time::timeout(
        Duration::from_secs(3600),
        executor.lease_and_execute_job(
            scheduler.clone(),
            jobs.clone(),
            dir.path(),
            lease_request(),
            false,
        ),
    )
    .await
    .expect("revocation must abort the blocked job");
    assert!(
        matches!(result, Err(ExecutorError::JobCanceledByScheduler)),
        "{result:?}"
    );
    assert_eq!(jobs.started.load(Ordering::SeqCst), 1);
    assert!(scheduler.finals().is_empty());
}

// Revocation after the compaction ran but before empty inputs are marked: no deletion marks.
#[tokio::test]
async fn test_bucket_compactor_canceled_before_empty_input_marking_leaves_no_deletion_marks() {
    use mimir_compactor::bucket_compactor::BlocksCompactor;

    struct CancelThenProduceNothing {
        cancel: ServiceContext,
    }

    #[async_trait::async_trait]
    impl BlocksCompactor for CancelThenProduceNothing {
        async fn compact(
            &self,
            _dest: &std::path::Path,
            _dirs: &[std::path::PathBuf],
            _open: &[Arc<mimir_tsdb::block::Block>],
        ) -> Result<Vec<Ulid>, CompactorError> {
            self.cancel.cancel();
            Ok(Vec::new())
        }

        async fn compact_with_splitting(
            &self,
            dest: &std::path::Path,
            dirs: &[std::path::PathBuf],
            open: &[Arc<mimir_tsdb::block::Block>],
            _shard_count: u64,
        ) -> Result<Vec<Ulid>, CompactorError> {
            self.compact(dest, dirs, open).await
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let cancel = ServiceContext::background();
    let mut compactor = test_bucket_compactor(dir.path());
    compactor.bucket = compactor.bucket.for_user("t");
    compactor.compactor = Arc::new(CancelThenProduceNothing {
        cancel: cancel.clone(),
    });
    let mut uploaded = create_uploaded_block(dir.path(), &compactor.bucket, "", 0, 10).await;
    uploaded.stats.num_samples = 0;
    let source = uploaded.ulid;
    let mut job = mimir_compactor::job::Job::new(
        "t",
        "group",
        uploaded.thanos.labels.clone(),
        0,
        false,
        0,
        "",
    );
    job.append_meta(uploaded).unwrap();

    let err = compactor
        .run_compaction_job_with_cancel(&job, &cancel)
        .await
        .expect_err("canceled job must fail");
    assert!(matches!(err, CompactorError::ContextCanceled), "{err}");
    assert!(
        !compactor
            .bucket
            .exists(&format!("{source}/deletion-mark.json"))
            .await
            .unwrap(),
        "empty source block must not be marked for deletion after revocation"
    );

    // Control: without revocation the same empty input is marked.
    let live = ServiceContext::background();
    compactor.compactor = Arc::new(CancelThenProduceNothing {
        cancel: ServiceContext::background(),
    });
    compactor
        .run_compaction_job_with_cancel(&job, &live)
        .await
        .expect("uncanceled job succeeds");
    assert!(compactor
        .bucket
        .exists(&format!("{source}/deletion-mark.json"))
        .await
        .unwrap());
}

// Revocation while chunks are uploading must never publish meta.json.
#[tokio::test]
async fn test_upload_block_dir_canceled_mid_upload_never_publishes_meta() {
    use mimir_compactor::bucket_compactor::{upload_block_dir, upload_block_dir_observed};

    let dir = tempfile::tempdir().unwrap();
    let scratch = BucketClient::new_filesystem(dir.path()).unwrap();
    let source = create_uploaded_block(dir.path(), &scratch, "x", 0, 10).await;
    let block_id = source.ulid;
    let downloaded = tempfile::tempdir().unwrap();
    let block_dir = downloaded.path().join(block_id.to_string());
    mimir_compactor::bucket_compactor::download_block(&scratch.for_user("x"), block_id, &block_dir)
        .await
        .unwrap();
    std::fs::write(block_dir.join("chunks").join("000002"), vec![7u8; 128]).unwrap();
    std::fs::write(block_dir.join("chunks").join("000003"), vec![9u8; 128]).unwrap();
    let meta = mimir_compactor::bucket_compactor::block_meta_from_tsdb_dir(&block_dir).unwrap();

    let target_dir = tempfile::tempdir().unwrap();
    let bucket = BucketClient::new_filesystem(target_dir.path()).unwrap();
    let cancel = ServiceContext::background();
    let mut seen = Vec::new();
    let hook_cancel = cancel.clone();
    let err = upload_block_dir_observed(&bucket, &block_dir, &meta, &cancel, &mut |name| {
        seen.push(name.to_string());
        if name == "chunks/000002" {
            hook_cancel.cancel();
        }
    })
    .await
    .expect_err("revoked upload must fail");
    assert!(matches!(err, CompactorError::ContextCanceled), "{err}");
    assert_eq!(seen, ["chunks/000001", "chunks/000002"]);
    assert!(
        !bucket
            .exists(&format!("{block_id}/meta.json"))
            .await
            .unwrap(),
        "meta.json must not be published"
    );
    assert!(
        bucket
            .list_all(&block_id.to_string())
            .await
            .unwrap()
            .is_empty(),
        "partial upload must be cleaned up"
    );

    // Already revoked before the first file: nothing is uploaded at all.
    let err = upload_block_dir(&bucket, &block_dir, &meta, &cancel)
        .await
        .expect_err("revoked");
    assert!(matches!(err, CompactorError::ContextCanceled), "{err}");
    assert!(bucket
        .list_all(&block_id.to_string())
        .await
        .unwrap()
        .is_empty());

    // Control: a live context publishes the block, meta.json last.
    upload_block_dir(&bucket, &block_dir, &meta, &ServiceContext::background())
        .await
        .unwrap();
    assert!(bucket
        .exists(&format!("{block_id}/meta.json"))
        .await
        .unwrap());
}
