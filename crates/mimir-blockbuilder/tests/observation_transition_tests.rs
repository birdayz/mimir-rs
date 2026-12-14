use std::sync::Arc;
use std::time::Duration;

use mimir_blockbuilder::config::BlockBuilderSchedulerConfig;
use mimir_blockbuilder::scheduler::{
    new_scheduler, new_scheduler_metrics, BlockBuilderScheduler, JobQueue, NoOpJobCreationPolicy,
    ObservationState, ERR_OBSERVATION_TRANSITIONING,
};
use mimir_blockbuilder::schedulerpb::{
    BlockBuilderSchedulerServer, JobKey, JobSpec, UpdateJobRequest,
};
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::ServiceContext;
use mimir_storage::ingest::KafkaClient;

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

fn blackhole_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::mem::forget(stream.unwrap());
        }
    });
    addr
}

fn update_request(key: JobKey) -> tonic::Request<UpdateJobRequest> {
    tonic::Request::new(UpdateJobRequest {
        key: Some(key),
        worker_id: "w0".into(),
        spec: Some(spec()),
        complete: false,
    })
}

#[tokio::test]
async fn worker_rpc_during_abandoned_transition_waits_then_is_recorded_and_state_is_restored() {
    let sched = scheduler();
    *sched.admin_clients.lock() = vec![Arc::new(
        KafkaClient::new(
            vec![blackhole_addr()],
            "observation-transition-test",
            "",
            Duration::from_secs(2),
            Duration::from_secs(60),
        )
        .unwrap(),
    )];
    let key = install_assigned_job(&sched);
    let jobs_before = sched.jobs_queue().unwrap();

    let transition = {
        let sched = sched.clone();
        tokio::spawn(async move {
            sched
                .complete_observation_mode(&ServiceContext::background())
                .await
        })
    };
    let started = std::time::Instant::now();
    while *sched.observation_state.lock() != ObservationState::Transitioning
        || Arc::ptr_eq(&sched.jobs_queue().unwrap(), &jobs_before)
    {
        assert!(started.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let rpc = {
        let sched = sched.clone();
        let request = update_request(key.clone());
        tokio::spawn(async move {
            BlockBuilderSchedulerServer::update_job(sched.as_ref(), request).await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!rpc.is_finished());
    assert!(sched.observations.lock().is_empty());

    transition.abort();
    assert!(transition.await.unwrap_err().is_cancelled());

    tokio::time::timeout(Duration::from_secs(5), rpc)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(*sched.observation_state.lock(), ObservationState::Observing);
    assert!(Arc::ptr_eq(&sched.jobs_queue().unwrap(), &jobs_before));
    let observations = sched.observations.lock();
    let observed = observations.get("job1").unwrap();
    assert_eq!(observed.worker_id, "w0");
    assert_eq!(observed.key, key);
    assert!(!observed.complete);
}
