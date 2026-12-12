//! Ports of scheduler/scheduler_test.go (update schedule, flush, enqueue, limits).

mod common;

use std::collections::HashMap;

use common::*;
use mimir_blockbuilder::scheduler::*;
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_common::services::ServiceContext;

fn test_spec(topic: &str, partition: i32, start: i64, end: i64) -> JobSpec {
    JobSpec {
        topic: topic.into(),
        partition,
        start_offset: start,
        end_offset: end,
        offset_ranges: HashMap::new(),
    }
}

fn compartment_spec(partition: i32, ranges: &[(i32, i64, i64)]) -> JobSpec {
    JobSpec {
        topic: "ingest".into(),
        partition,
        offset_ranges: ranges
            .iter()
            .map(|(c, s, e)| {
                (
                    *c,
                    OffsetRange {
                        start_offset: *s,
                        end_offset: *e,
                    },
                )
            })
            .collect(),
        ..Default::default()
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestLimitNPolicy
#[test]
fn test_limit_n_policy() {
    use mimir_blockbuilder::scheduler::jobs::JobCreationPolicy;
    let allow1 = LimitPerPartitionJobCreationPolicy { partition_limit: 1 };
    let key = JobKey::default();
    let spec = |p| test_spec("topic", p, 0, 0);
    assert!(allow1.can_create_job(&key, &spec(0), &[]).is_ok());
    assert!(allow1.can_create_job(&key, &spec(0), &[&spec(1)]).is_ok());
    assert!(allow1.can_create_job(&key, &spec(1), &[&spec(1)]).is_err());
    assert!(allow1
        .can_create_job(&key, &spec(1), &[&spec(2), &spec(3), &spec(3)])
        .is_ok());

    let allow2 = LimitPerPartitionJobCreationPolicy { partition_limit: 2 };
    assert!(allow2
        .can_create_job(&key, &spec(1), &[&spec(2), &spec(3)])
        .is_ok());
    assert!(allow2
        .can_create_job(&key, &spec(1), &[&spec(1), &spec(2)])
        .is_ok());
    assert!(allow2
        .can_create_job(&key, &spec(1), &[&spec(1), &spec(1)])
        .is_err());
    assert!(allow2
        .can_create_job(&key, &spec(1), &[&spec(1), &spec(1), &spec(1)])
        .is_err());
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestLimitNPolicyShortCircuits
#[test]
fn test_limit_n_policy_short_circuits() {
    use mimir_blockbuilder::scheduler::jobs::JobCreationPolicy;
    let policy = LimitPerPartitionJobCreationPolicy { partition_limit: 2 };
    let spec = test_spec("topic", 0, 0, 0);
    let matching = [test_spec("topic", 0, 0, 0), test_spec("topic", 0, 0, 0)];
    let refs: Vec<&JobSpec> = matching.iter().collect();
    assert!(policy
        .can_create_job(&JobKey::default(), &spec, &refs)
        .is_err());
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs
#[test]
fn test_enqueue_pending_jobs() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(4, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    sched.cfg.write().unwrap().max_jobs_per_partition = 1;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    let part = 1;
    for (start, end) in [(10, 20), (20, 30), (30, 40)] {
        add_pending_job(&sched, test_spec("ingest", part, start, end));
    }

    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        3
    );
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        2
    );
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        2
    );

    let (key, spec) = jobs(&sched).assign("worker1").unwrap();
    assert_eq!(key.id, "ingest/1/10");
    assert_eq!(spec, test_spec("ingest", part, 10, 20));

    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        2
    );

    jobs(&sched).complete_job(&key, "worker1").unwrap();
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        1
    );
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_Unlimited
#[test]
fn test_enqueue_pending_jobs_unlimited() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    let part = 1;
    for (start, end) in [(10, 20), (20, 30), (30, 40)] {
        add_pending_job(&sched, test_spec("ingest", part, start, end));
    }
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        3
    );
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_CommitRace
#[test]
fn test_enqueue_pending_jobs_commit_race() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    let part = 1;
    init_commits(&sched, part, &[(0, 20)]);
    add_pending_job(&sched, test_spec("ingest", part, 10, 20));

    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        1
    );
    assert_eq!(job_count(&sched), 0);
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
    assert_eq!(job_count(&sched), 0);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_CommitRace_MultiCluster
#[test]
fn test_enqueue_pending_jobs_commit_race_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });

    init_commits(&sched, 2, &[(0, 20), (1, 15)]);
    add_pending_job(&sched, compartment_spec(2, &[(0, 10, 20), (1, 5, 15)]));
    sched.enqueue_pending_jobs();
    assert_eq!(sched.get_partition_state("ingest", 2).pending_jobs.len(), 0);
    assert_eq!(job_count(&sched), 0);

    init_commits(&sched, 1, &[(0, 20), (1, 5)]);
    add_pending_job(&sched, compartment_spec(1, &[(0, 10, 20), (1, 5, 15)]));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sched.enqueue_pending_jobs();
    }));
    assert!(result.is_err());
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_StartupRace
#[test]
fn test_enqueue_pending_jobs_startup_race() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    let part = 1;
    add_pending_job(&sched, test_spec("ingest", part, 10, 30));
    init_commits(&sched, part, &[(0, 20)]);

    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        1
    );
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
    assert_eq!(job_count(&sched), 1);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_GapDetection
#[test]
fn test_enqueue_pending_jobs_gap_detection() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    let part = 1;
    for (start, end) in [(0, 30), (30, 40), (40, 50)] {
        add_pending_job(&sched, test_spec("ingest", part, start, end));
    }

    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        3
    );
    assert!(sched.get_partition_state("ingest", part).planned_empty(0));
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
    assert_eq!(job_count(&sched), 3);
    assert_eq!(
        sched.get_partition_state("ingest", part).planned_offset(0),
        50
    );
    require_gaps(&sched.metrics, 0, 0);

    add_pending_job(&sched, test_spec("ingest", part, 60, 70));
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
    assert_eq!(job_count(&sched), 4);
    assert_eq!(
        sched.get_partition_state("ingest", part).planned_offset(0),
        70
    );
    require_gaps(&sched.metrics, 1, 0);

    add_pending_job(&sched, test_spec("ingest", part, 70, 80));
    add_pending_job(&sched, test_spec("ingest", part, 100, 110));
    add_pending_job(&sched, test_spec("ingest", part, 110, 120));
    sched.enqueue_pending_jobs();
    assert_eq!(
        sched.get_partition_state("ingest", part).pending_jobs.len(),
        0
    );
    assert_eq!(job_count(&sched), 7);
    assert_eq!(
        sched.get_partition_state("ingest", part).planned_offset(0),
        120
    );
    require_gaps(&sched.metrics, 2, 0);

    let mut expected_start = 0;
    let mut commit_gaps = 0;
    loop {
        let (key, spec) = match sched.assign_job("w0") {
            Ok(v) => v,
            Err(err) if is_no_job_available(&err) => break,
            Err(err) => panic!("{err}"),
        };
        sched.update_job(key, "w0", true, spec.clone()).unwrap();
        if spec.start_offset != expected_start {
            commit_gaps += 1;
        }
        expected_start = spec.end_offset;
        require_gaps(&sched.metrics, 2, commit_gaps);
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_EnqueuePendingJobs_GapDetection_MultiCluster
#[test]
fn test_enqueue_pending_jobs_gap_detection_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });

    add_pending_job(
        &sched,
        compartment_spec(0, &[(0, 0, 30), (1, 0, 100), (2, 0, 10)]),
    );
    add_pending_job(
        &sched,
        compartment_spec(0, &[(0, 30, 40), (1, 100, 200), (2, 10, 20)]),
    );
    sched.enqueue_pending_jobs();
    assert_eq!(job_count(&sched), 2);
    let p0 = sched.get_partition_state("ingest", 0);
    assert_eq!(p0.planned_offset(0), 40);
    assert_eq!(p0.planned_offset(1), 200);
    assert_eq!(p0.planned_offset(2), 20);
    require_gaps(&sched.metrics, 0, 0);

    add_pending_job(
        &sched,
        compartment_spec(1, &[(0, 0, 30), (1, 0, 100), (2, 0, 10)]),
    );
    add_pending_job(
        &sched,
        compartment_spec(1, &[(0, 30, 40), (1, 150, 200), (2, 10, 20)]),
    );
    sched.enqueue_pending_jobs();
    assert_eq!(job_count(&sched), 4);
    let p1 = sched.get_partition_state("ingest", 1);
    assert_eq!(p1.planned_offset(0), 40);
    assert_eq!(p1.planned_offset(1), 200);
    assert_eq!(p1.planned_offset(2), 20);
    require_gaps(&sched.metrics, 1, 0);

    add_pending_job(
        &sched,
        compartment_spec(2, &[(0, 0, 30), (1, 0, 100), (2, 0, 10)]),
    );
    add_pending_job(
        &sched,
        compartment_spec(2, &[(0, 50, 60), (1, 150, 200), (2, 30, 40)]),
    );
    sched.enqueue_pending_jobs();
    assert_eq!(job_count(&sched), 6);
    require_gaps(&sched.metrics, 4, 0);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestBlockBuilderScheduler_NoCommit_NoGap
#[test]
fn test_no_commit_no_gap() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let part = 1;
    let ps = sched.get_partition_state("ingest", part);
    assert!(ps.planned_empty(0));
    assert!(ps.committed_empty(0));
    let mut ps = ps;

    ps.offsets[0].planned.advance(
        "myjob5",
        OffsetRange {
            start_offset: 10,
            end_offset: 20,
        },
    );
    require_gaps(&sched.metrics, 0, 0);
    ps.offsets[0].committed.advance(
        "myjob5",
        OffsetRange {
            start_offset: 10,
            end_offset: 20,
        },
    );
    require_gaps(&sched.metrics, 0, 0);

    ps.offsets[0].planned.advance(
        "myjob7",
        OffsetRange {
            start_offset: 40,
            end_offset: 50,
        },
    );
    require_gaps(&sched.metrics, 1, 0);
    ps.offsets[0].committed.advance(
        "myjob7",
        OffsetRange {
            start_offset: 40,
            end_offset: 50,
        },
    );
    require_gaps(&sched.metrics, 1, 1);
}
