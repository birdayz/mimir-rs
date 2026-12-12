//! Ported from github.com/grafana/mimir/pkg/blockbuilder/schedulerpb/client_test.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use mimir_blockbuilder::schedulerpb::{
    AssignJobRequest, AssignJobResponse, JobKey, JobSpec, SchedulerClient, SchedulerClientImpl,
    SchedulerServiceClient, UpdateJobRequest, UpdateJobResponse,
};

#[derive(Clone, Default)]
struct MockScheduler {
    inner: Arc<Mutex<MockState>>,
}

#[derive(Default)]
struct MockState {
    jobs: Vec<(JobKey, JobSpec)>,
    current_job: usize,
    assign_calls: usize,
    updates: Vec<UpdateJobRequest>,
}

#[async_trait::async_trait]
impl SchedulerServiceClient for MockScheduler {
    async fn assign_job(&self, _req: AssignJobRequest) -> Result<AssignJobResponse, tonic::Status> {
        let mut state = self.inner.lock();
        state.assign_calls += 1;
        if state.current_job >= state.jobs.len() {
            return Err(tonic::Status::unavailable("no jobs available"));
        }
        let (key, spec) = state.jobs[state.current_job].clone();
        state.current_job += 1;
        Ok(AssignJobResponse {
            key: Some(key),
            spec: Some(spec),
        })
    }

    async fn update_job(&self, req: UpdateJobRequest) -> Result<UpdateJobResponse, tonic::Status> {
        self.inner.lock().updates.push(req);
        Ok(UpdateJobResponse {})
    }
}

fn new_client(
    mock: MockScheduler,
    update_interval: Duration,
    max_update_age: Duration,
) -> SchedulerClientImpl<MockScheduler> {
    SchedulerClientImpl::new("worker1".into(), mock, update_interval, max_update_age).unwrap()
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestGetJob
#[tokio::test]
async fn test_get_job() {
    let mock = MockScheduler::default();
    mock.inner.lock().jobs = vec![(
        JobKey {
            id: "foo/983/585".into(),
            epoch: 4523,
        },
        JobSpec {
            topic: "foo".into(),
            partition: 983,
            start_offset: 585,
            ..Default::default()
        },
    )];
    let cli = new_client(
        mock.clone(),
        Duration::from_secs(300),
        Duration::from_secs(1200),
    );
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let (key, spec) = cli.get_job(&rx).await.unwrap();
    assert_eq!(key, mock.inner.lock().jobs[0].0);
    assert_eq!(spec, mock.inner.lock().jobs[0].1);
    assert_eq!(mock.inner.lock().assign_calls, 1);
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestSendUpdates
#[tokio::test]
async fn test_send_updates() {
    let mock = MockScheduler::default();
    mock.inner.lock().jobs = vec![
        (
            JobKey {
                id: "foo/983/585".into(),
                epoch: 4523,
            },
            JobSpec {
                topic: "foo".into(),
                partition: 983,
                start_offset: 585,
                ..Default::default()
            },
        ),
        (
            JobKey {
                id: "foo/4/92842".into(),
                epoch: 4524,
            },
            JobSpec {
                topic: "foo".into(),
                partition: 4,
                start_offset: 92842,
                ..Default::default()
            },
        ),
    ];
    let cli = new_client(
        mock.clone(),
        Duration::from_secs(300),
        Duration::from_secs(360000),
    );
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let (k, _) = cli.get_job(&rx).await.unwrap();
    assert!(mock.inner.lock().updates.is_empty());

    cli.send_updates(&rx).await;
    assert_eq!(mock.inner.lock().updates.len(), 1);

    cli.send_updates(&rx).await;
    assert_eq!(mock.inner.lock().updates.len(), 2);

    cli.complete_job(k).await.unwrap();
    cli.get_job(&rx).await.unwrap();

    cli.send_updates(&rx).await;
    let updates = mock.inner.lock().updates.clone();
    assert_eq!(updates.len(), 4);
    assert!(updates.iter().any(|u| u.complete));
    assert_eq!(updates.iter().filter(|u| !u.complete).count(), 3);

    cli.send_updates(&rx).await;
    assert_eq!(mock.inner.lock().updates.len(), 6);
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestFailJob
#[tokio::test]
async fn test_fail_job() {
    let mock = MockScheduler::default();
    mock.inner.lock().jobs = vec![(
        JobKey {
            id: "foo/983/585".into(),
            epoch: 4523,
        },
        JobSpec {
            topic: "foo".into(),
            partition: 983,
            start_offset: 585,
            ..Default::default()
        },
    )];
    let cli = new_client(
        mock.clone(),
        Duration::from_secs(300),
        Duration::from_secs(360000),
    );
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let (k, _) = cli.get_job(&rx).await.unwrap();
    assert!(mock.inner.lock().updates.is_empty());

    cli.fail_job(k).await.unwrap();
    cli.send_updates(&rx).await;
    assert!(mock.inner.lock().updates.is_empty());
    assert!(cli.snapshot().await.is_empty());
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestForget
#[tokio::test]
async fn test_forget() {
    let mock = MockScheduler::default();
    mock.inner.lock().jobs = vec![
        (
            JobKey {
                id: "foo/983/585".into(),
                epoch: 4523,
            },
            JobSpec::default(),
        ),
        (
            JobKey {
                id: "foo/4/92842".into(),
                epoch: 4524,
            },
            JobSpec::default(),
        ),
    ];
    let cli = new_client(
        mock.clone(),
        Duration::from_secs(300),
        Duration::from_secs(1200),
    );
    let (_tx, rx) = tokio::sync::watch::channel(false);
    let (k, _) = cli.get_job(&rx).await.unwrap();
    assert_eq!(cli.snapshot().await.len(), 1);
    let (k2, _) = cli.get_job(&rx).await.unwrap();
    assert_eq!(cli.snapshot().await.len(), 2);

    cli.complete_job(k.clone()).await.unwrap();
    cli.forget_old_jobs().await;
    assert_eq!(cli.snapshot().await.len(), 2);

    assert!(cli.set_forget_time_for_test(&k, Instant::now() - Duration::from_secs(60)));
    cli.forget_old_jobs().await;
    assert_eq!(cli.snapshot().await.len(), 1);

    cli.complete_job(k2.clone()).await.unwrap();
    assert!(cli.set_forget_time_for_test(&k2, Instant::now() - Duration::from_secs(60)));
    cli.forget_old_jobs().await;
    assert_eq!(cli.snapshot().await.len(), 0);
    cli.forget_old_jobs().await;
    assert_eq!(cli.snapshot().await.len(), 0);
}

#[allow(dead_code)]
fn _assert_map_type(_: HashMap<JobKey, (JobSpec, bool, Option<Instant>)>) {}
