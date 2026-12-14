use std::sync::Arc;
use std::time::Duration;

use mimir_blockbuilder::config::BlockBuilderSchedulerConfig;
use mimir_blockbuilder::scheduler::{
    new_scheduler, new_scheduler_metrics, BlockBuilderScheduler, JobQueue, NoOpJobCreationPolicy,
    ObservationState, ERR_OBSERVATION_TRANSITIONING,
};
use mimir_blockbuilder::schedulerpb::JobSpec;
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

fn spec() -> JobSpec {
    JobSpec {
        topic: "ingest".into(),
        partition: 0,
        start_offset: 10,
        end_offset: 20,
        offset_ranges: Default::default(),
    }
}

fn install_assigned_job(sched: &BlockBuilderScheduler) -> mimir_blockbuilder::schedulerpb::JobKey {
    let queue = JobQueue::new(
        Duration::from_secs(3600),
        Arc::new(NoOpJobCreationPolicy),
        2,
        new_scheduler_metrics(None, false, 1),
    );
    queue.add("job1", spec()).unwrap();
    let (key, _) = queue.assign("w0").unwrap();
    *sched.jobs.lock() = Some(Arc::new(queue));
    key
}

#[test]
fn update_job_during_transition_is_rejected_not_recorded() {
    let sched = scheduler();
    *sched.observation_state.lock() = ObservationState::Transitioning;
    let key = mimir_blockbuilder::schedulerpb::JobKey {
        id: "job1".into(),
        epoch: 1,
    };
    let err = sched.update_job(key, "w0", false, spec()).unwrap_err();
    assert_eq!(err, ERR_OBSERVATION_TRANSITIONING);
    assert!(sched.observations.lock().is_empty());
}

#[test]
fn update_job_while_observing_is_recorded() {
    let sched = scheduler();
    let key = mimir_blockbuilder::schedulerpb::JobKey {
        id: "job1".into(),
        epoch: 1,
    };
    sched.update_job(key, "w0", false, spec()).unwrap();
    assert_eq!(sched.observations.lock().len(), 1);
    assert!(!sched.observation_complete_locked());
}

#[test]
fn assign_job_requires_complete_observation() {
    let sched = scheduler();
    for state in [ObservationState::Observing, ObservationState::Transitioning] {
        *sched.observation_state.lock() = state;
        let err = sched.assign_job("w0").unwrap_err();
        assert_eq!(err.to_string(), "observation period not complete");
    }
}

#[tokio::test]
async fn update_job_wait_blocks_until_transition_completes_then_renews_lease() {
    let sched = scheduler();
    let key = install_assigned_job(&sched);
    *sched.observation_state.lock() = ObservationState::Transitioning;

    let waiter = {
        let sched = sched.clone();
        let key = key.clone();
        tokio::spawn(async move { sched.update_job_wait(key, "w0", false, spec()).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    assert!(sched.observations.lock().is_empty());

    *sched.observation_state.lock() = ObservationState::Complete;
    sched.observation_notify.notify_waiters();

    let result = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, Ok(()));
    assert!(sched.observations.lock().is_empty());
}

#[tokio::test]
async fn update_job_wait_resumes_when_transition_is_abandoned() {
    let sched = scheduler();
    *sched.observation_state.lock() = ObservationState::Transitioning;
    let key = mimir_blockbuilder::schedulerpb::JobKey {
        id: "job1".into(),
        epoch: 1,
    };

    let waiter = {
        let sched = sched.clone();
        tokio::spawn(async move { sched.update_job_wait(key, "w0", false, spec()).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());

    *sched.observation_state.lock() = ObservationState::Observing;
    sched.observation_notify.notify_waiters();

    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(sched.observations.lock().len(), 1);
}
