//! AssignJob wire statuses (Go `pkg/blockbuilder/scheduler/scheduler.go` AssignJob): the queue
//! error is passed through (an empty queue is `codes.Unknown`), and an unfinished observation is
//! `FailedPrecondition`.

use std::sync::Arc;
use std::time::Duration;

use mimir_blockbuilder::config::BlockBuilderSchedulerConfig;
use mimir_blockbuilder::scheduler::{
    new_scheduler, new_scheduler_metrics, BlockBuilderScheduler, JobQueue, NoOpJobCreationPolicy,
    ObservationState,
};
use mimir_blockbuilder::schedulerpb::{AssignJobRequest, BlockBuilderSchedulerServer};
use mimir_common::logging::{LogLevel, Logger};

struct NoopLogger;

impl Logger for NoopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

fn scheduler() -> Arc<BlockBuilderScheduler> {
    new_scheduler(
        BlockBuilderSchedulerConfig::default(),
        Arc::new(NoopLogger),
        None,
    )
    .unwrap()
}

fn assign_request() -> tonic::Request<AssignJobRequest> {
    tonic::Request::new(AssignJobRequest {
        worker_id: "w0".into(),
    })
}

#[tokio::test]
async fn assign_job_during_observation_is_failed_precondition() {
    let sched = scheduler();
    for state in [ObservationState::Observing, ObservationState::Transitioning] {
        *sched.observation_state.lock() = state;
        let status = BlockBuilderSchedulerServer::assign_job(sched.as_ref(), assign_request())
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(status.message(), "observation period not complete");
    }
}

#[tokio::test]
async fn assign_job_with_empty_queue_is_unknown_no_job_available() {
    let sched = scheduler();
    *sched.observation_state.lock() = ObservationState::Complete;
    *sched.jobs.lock() = Some(Arc::new(JobQueue::new(
        Duration::from_secs(3600),
        Arc::new(NoOpJobCreationPolicy),
        2,
        new_scheduler_metrics(None, false, 1),
    )));
    let status = BlockBuilderSchedulerServer::assign_job(sched.as_ref(), assign_request())
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unknown);
    assert_eq!(status.message(), "no job available");
}
