//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/jobs_test.go

use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_blockbuilder::scheduler::{
    is_already_exists, is_bad_epoch, is_creation_disallowed, is_no_job_available, is_not_assigned,
    is_not_found, job_id_for_spec, JobCreationPolicy, JobQueue, LimitPerPartitionJobCreationPolicy,
    NoOpJobCreationPolicy,
};
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use prometheus::Registry;

#[derive(Clone, Debug, PartialEq, Eq)]
struct TestSpec {
    topic: String,
    commit_rec_ts: i64,
}

fn test_metrics() -> mimir_blockbuilder::scheduler::SchedulerMetrics {
    let reg = Registry::new();
    mimir_blockbuilder::scheduler::new_scheduler_metrics(Some(&reg), false, 1)
}

fn queue<T: Clone + Send + Sync + 'static>() -> JobQueue<T> {
    JobQueue::new(
        Duration::from_secs(988 * 3600),
        Arc::new(NoOpJobCreationPolicy),
        2,
        test_metrics(),
    )
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestAssign
#[test]
fn test_assign() {
    let s = queue::<TestSpec>();
    let err = s.assign("w0").unwrap_err();
    assert!(is_no_job_available(&err));
    assert_eq!(err.to_string(), "no job available");

    s.add(
        "job1",
        TestSpec {
            topic: "hello".into(),
            commit_rec_ts: 1,
        },
    )
    .unwrap();
    let (key, spec) = s.assign("w0").unwrap();
    assert_eq!(key.id, "job1");
    assert_eq!(spec.topic, "hello");
    assert_eq!(s.job(&key.id).unwrap().assignee, "w0");

    let err = s.assign("w0").unwrap_err();
    assert!(is_no_job_available(&err));

    s.add(
        "job2",
        TestSpec {
            topic: "hello2".into(),
            commit_rec_ts: 2,
        },
    )
    .unwrap();
    let (key, spec) = s.assign("w0").unwrap();
    assert!(!key.id.is_empty());
    assert_eq!(spec.topic, "hello2");
    assert_eq!(s.job(&key.id).unwrap().assignee, "w0");
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestAssignComplete
#[test]
fn test_assign_complete() {
    let s = queue::<TestSpec>();
    let err = s
        .complete_job(
            &JobKey {
                id: "rando job".into(),
                epoch: 965,
            },
            "w0",
        )
        .unwrap_err();
    assert!(is_not_found(&err));

    s.add(
        "job1",
        TestSpec {
            topic: "hello".into(),
            commit_rec_ts: 1,
        },
    )
    .unwrap();
    let (key, _) = s.assign("w0").unwrap();
    assert_eq!(s.job(&key.id).unwrap().assignee, "w0");

    let err = s
        .complete_job(
            &JobKey {
                id: "rando job".into(),
                epoch: 64,
            },
            "w0",
        )
        .unwrap_err();
    assert!(is_not_found(&err));
    let err = s.complete_job(&key, "rando worker").unwrap_err();
    assert!(is_not_assigned(&err));
    let err = s
        .complete_job(
            &JobKey {
                id: key.id.clone(),
                epoch: 9999,
            },
            "w0",
        )
        .unwrap_err();
    assert!(is_bad_epoch(&err));

    s.complete_job(&key, "w0").unwrap();
    let err = s.complete_job(&key, "w0").unwrap_err();
    assert!(is_not_found(&err));
    assert!(s.assign("w0").is_err());
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestLease
#[test]
fn test_lease() {
    let s = queue::<TestSpec>();
    s.add(
        "job1",
        TestSpec {
            topic: "hello".into(),
            commit_rec_ts: 1,
        },
    )
    .unwrap();
    let (key, _) = s.assign("w0").unwrap();
    let job = s.job(&key.id).unwrap();
    assert_eq!(job.assignee, "w0");

    s.set_lease_expiry_for_test(&key.id, Instant::now() - Duration::from_secs(60));
    s.clear_expired_leases();

    let (key2, spec2) = s.assign("w1").unwrap();
    assert_eq!(key2.id, key.id);
    assert_eq!(spec2, job.spec);
    let job2 = s.job(&key2.id).unwrap();
    assert_eq!(job2.assignee, "w1");

    let prev = job2.lease_expiry;
    s.renew_lease(&key2, "w1").unwrap();
    assert!(s.job(&key2.id).unwrap().lease_expiry > prev);
    assert!(is_not_assigned(&s.renew_lease(&key2, "w0").unwrap_err()));
    assert!(is_not_found(
        &s.renew_lease(
            &JobKey {
                id: "job_404".into(),
                epoch: 1
            },
            "w0"
        )
        .unwrap_err()
    ));
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestPersistentFailure
#[test]
fn test_persistent_failure() {
    let reg = Registry::new();
    let metrics = mimir_blockbuilder::scheduler::new_scheduler_metrics(Some(&reg), false, 1);
    let s = JobQueue::new(
        Duration::from_secs(988 * 3600),
        Arc::new(NoOpJobCreationPolicy),
        2,
        metrics,
    );
    s.add(
        "job1",
        TestSpec {
            topic: "hello".into(),
            commit_rec_ts: 1,
        },
    )
    .unwrap();
    let (key, spec) = s.assign("w0").unwrap();
    let job = s.job(&key.id).unwrap();
    assert_eq!(job.assignee, "w0");

    for _ in 0..5 {
        s.set_lease_expiry_for_test(&key.id, Instant::now() - Duration::from_secs(60));
        s.clear_expired_leases();
        let (k, s2) = s.assign("w0").unwrap();
        assert_eq!(k.id, key.id);
        assert_eq!(s2, spec);
    }

    let families = reg.gather();
    let metric = families
        .iter()
        .find(|m| m.get_name() == "cortex_blockbuilder_scheduler_persistent_job_failures_total")
        .unwrap();
    assert_eq!(metric.get_metric()[0].get_counter().get_value(), 3.0);
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestImportJob
#[test]
fn test_import_job() {
    let s = queue::<TestSpec>();
    let spec = TestSpec {
        topic: "hello".into(),
        commit_rec_ts: 1,
    };
    s.import_job(
        JobKey {
            id: "job1".into(),
            epoch: 122,
        },
        "w0",
        spec.clone(),
    )
    .unwrap();
    s.import_job(
        JobKey {
            id: "job1".into(),
            epoch: 123,
        },
        "w2",
        spec.clone(),
    )
    .unwrap();
    assert!(is_bad_epoch(
        &s.import_job(
            JobKey {
                id: "job1".into(),
                epoch: 122
            },
            "w0",
            spec.clone()
        )
        .unwrap_err()
    ));
    assert!(is_bad_epoch(
        &s.import_job(
            JobKey {
                id: "job1".into(),
                epoch: 60
            },
            "w98",
            spec.clone()
        )
        .unwrap_err()
    ));
    assert!(is_not_assigned(
        &s.import_job(
            JobKey {
                id: "job1".into(),
                epoch: 123
            },
            "w512",
            spec.clone()
        )
        .unwrap_err()
    ));
    s.import_job(
        JobKey {
            id: "job1".into(),
            epoch: 123,
        },
        "w2",
        spec.clone(),
    )
    .unwrap();

    let job = s.job("job1").unwrap();
    assert_eq!(
        job.key,
        JobKey {
            id: "job1".into(),
            epoch: 123
        }
    );
    assert_eq!(job.spec, spec);
    assert_eq!(job.assignee, "w2");
}

struct AllowNone;

impl<T> JobCreationPolicy<T> for AllowNone {
    fn can_create_job(&self, _key: &JobKey, _spec: &T, _existing: &[&T]) -> Result<(), String> {
        Err("allowNoneJobCreationPolicy".into())
    }
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestJobCreationPolicies
#[test]
fn test_job_creation_policies() {
    let s = queue::<TestSpec>();
    s.add(
        "job1",
        TestSpec {
            topic: "topic1".into(),
            commit_rec_ts: 0,
        },
    )
    .unwrap();
    s.add(
        "job2",
        TestSpec {
            topic: "topic2".into(),
            commit_rec_ts: 0,
        },
    )
    .unwrap();
    assert!(s.job("job1").is_some());
    assert!(s.job("job2").is_some());

    let s = queue::<TestSpec>();
    s.set_creation_policy(Arc::new(AllowNone));
    assert!(is_creation_disallowed(
        &s.add(
            "job1",
            TestSpec {
                topic: "topic1".into(),
                commit_rec_ts: 0
            }
        )
        .unwrap_err()
    ));
    assert!(is_creation_disallowed(
        &s.add(
            "job2",
            TestSpec {
                topic: "topic2".into(),
                commit_rec_ts: 0
            }
        )
        .unwrap_err()
    ));
    assert!(s.job("job1").is_none());
    assert!(s.job("job2").is_none());
}

// Upstream: pkg/blockbuilder/scheduler/jobs_test.go::TestJobIDForSpec
#[test]
fn test_job_id_for_spec() {
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 3,
        start_offset: 42,
        ..Default::default()
    };
    assert_eq!(job_id_for_spec(false, &spec), "ingest/3/42");

    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 3,
        offset_ranges: std::collections::HashMap::from([
            (
                2,
                OffsetRange {
                    start_offset: 20,
                    end_offset: 30,
                },
            ),
            (
                0,
                OffsetRange {
                    start_offset: 5,
                    end_offset: 9,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 10,
                    end_offset: 15,
                },
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(job_id_for_spec(true, &spec), "ingest/3/0:5-1:10-2:20");
}

#[test]
fn test_limit_per_partition_policy() {
    let policy = LimitPerPartitionJobCreationPolicy { partition_limit: 1 };
    let spec = JobSpec {
        topic: "t".into(),
        partition: 1,
        ..Default::default()
    };
    assert!(policy
        .can_create_job(&JobKey::default(), &spec, &[])
        .is_ok());
    let other = spec.clone();
    assert!(policy
        .can_create_job(&JobKey::default(), &spec, &[&other])
        .is_err());
    let _ = is_already_exists;
}
