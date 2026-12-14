#![allow(non_snake_case)]

//! Ports of pkg/compactor/scheduler/job_tracker_test.go.

use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use mimir_compactor::scheduler::job::{
    CompactionJob, TrackedCompactionJob, TrackedPlanJob, INFINITE_LEASES, PLAN_JOB_ID,
};
use mimir_compactor::scheduler::job_tracker::{JobTracker, MockClock};
use mimir_compactor::scheduler::lane_policy::{Lane, LanePolicy, SimpleLanePolicy};
use mimir_compactor::scheduler::metrics::new_scheduler_metrics;
use mimir_compactor::scheduler::persistence::{
    JobPersister, NopJobPersister, PersistenceError, TrackedJob,
};
use prometheus::proto::MetricFamily;
use prometheus::Registry;

fn at(hour: u64, minute: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs((hour * 3600 + minute * 60) + 86_400)
}

fn new_test_job_tracker(clock: Arc<MockClock>) -> (Arc<JobTracker>, Registry) {
    let registry = Registry::new();
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&registry), lane_policy.clone());
    let tracker = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "test",
        clock,
        lane_policy,
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("test"),
    ));
    (tracker, registry)
}

fn new_compaction(
    id: &str,
    order: u32,
    bytes: u64,
    creation_time: SystemTime,
) -> TrackedCompactionJob {
    TrackedCompactionJob::new(
        id,
        CompactionJob::new(Vec::new(), false),
        order,
        bytes,
        creation_time,
    )
}

fn new_split(id: &str, order: u32, bytes: u64, creation_time: SystemTime) -> TrackedCompactionJob {
    TrackedCompactionJob::new(
        id,
        CompactionJob::new(Vec::new(), true),
        order,
        bytes,
        creation_time,
    )
}

fn find_family(registry: &Registry, name: &str) -> Option<MetricFamily> {
    registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == name)
}

fn metric_with_labels(registry: &Registry, name: &str, labels: &[(&str, &str)]) -> f64 {
    let Some(family) = find_family(registry, name) else {
        return 0.0;
    };
    for metric in family.get_metric() {
        let matched = labels.iter().all(|(key, value)| {
            metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == *key && label.get_value() == *value)
        });
        if matched {
            return metric.get_gauge().get_value();
        }
    }
    0.0
}

fn counter_value(registry: &Registry, name: &str) -> f64 {
    find_family(registry, name)
        .and_then(|family| {
            let metrics = family.get_metric();
            metrics
                .first()
                .map(|metric| metric.get_counter().get_value())
        })
        .unwrap_or(0.0)
}

fn assert_tracker_bytes(registry: &Registry, split_bytes: f64, merge_bytes: f64, message: &str) {
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
            &[("compaction_type", "split"), ("lane", "compaction")],
        ),
        split_bytes,
        "{message}"
    );
    assert_eq!(
        metric_with_labels(
            registry,
            "cortex_compactor_scheduler_incomplete_compaction_jobs_bytes",
            &[("compaction_type", "merge"), ("lane", "compaction")],
        ),
        merge_bytes,
        "{message}"
    );
}

#[derive(Default)]
struct RecordingJobPersister {
    written: parking_lot::Mutex<Vec<(String, Weak<dyn TrackedJob>)>>,
}

impl RecordingJobPersister {
    fn latest(&self, id: &str) -> Weak<dyn TrackedJob> {
        self.written
            .lock()
            .iter()
            .rev()
            .find(|(written_id, _)| written_id == id)
            .map(|(_, weak)| weak.clone())
            .unwrap_or_else(|| panic!("job {id} was never persisted"))
    }

    fn record(&self, job: &Arc<dyn TrackedJob>) {
        self.written
            .lock()
            .push((job.id().to_owned(), Arc::downgrade(job)));
    }
}

impl JobPersister for RecordingJobPersister {
    fn drop(&mut self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn drop_tenant(&self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_job(&self, job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        self.record(&job);
        Ok(())
    }

    fn delete_job(&self, _job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_and_delete_jobs(
        &self,
        writes: &[Arc<dyn TrackedJob>],
        _deletes: &[Arc<dyn TrackedJob>],
    ) -> Result<(), PersistenceError> {
        for job in writes {
            self.record(job);
        }
        Ok(())
    }
}

fn new_recording_tracker(
    clock: Arc<MockClock>,
    max_leases: usize,
) -> (JobTracker, Arc<RecordingJobPersister>) {
    let registry = Registry::new();
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&registry), lane_policy.clone());
    let persister = Arc::new(RecordingJobPersister::default());
    let tracker = JobTracker::new(
        persister.clone(),
        "test",
        clock,
        lane_policy,
        max_leases,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("test"),
    );
    (tracker, persister)
}

struct ErrJobPersister;

impl JobPersister for ErrJobPersister {
    fn drop(&mut self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn drop_tenant(&self) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_job(&self, _job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn delete_job(&self, _job: Arc<dyn TrackedJob>) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn write_and_delete_jobs(
        &self,
        _writes: &[Arc<dyn TrackedJob>],
        _deletes: &[Arc<dyn TrackedJob>],
    ) -> Result<(), PersistenceError> {
        Err(PersistenceError::Message("write failed".into()))
    }
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_Maintenance_Planning
#[test]
fn TestJobTracker_Maintenance_Planning() {
    let lease_duration = Duration::from_secs(60);
    let planning_interval = Duration::from_secs(3600);
    let compaction_wait_period = Duration::from_secs(15 * 60);

    struct Case {
        name: &'static str,
        setup: Option<fn(&JobTracker)>,
        now: SystemTime,
        expected_plan: bool,
        expected_transition: bool,
        complete_plan_time: Option<SystemTime>,
    }

    let cases = [
        Case {
            name: "plans when there is no pending plan",
            setup: None,
            now: at(3, 0),
            expected_plan: true,
            expected_transition: true,
            complete_plan_time: None,
        },
        Case {
            name: "skips when there is a pending plan",
            setup: Some(|tracker| {
                tracker.recover_from(Vec::new(), Some(TrackedPlanJob::new(SystemTime::now())));
            }),
            now: at(3, 0),
            expected_plan: false,
            expected_transition: false,
            complete_plan_time: None,
        },
        Case {
            name: "skips within compaction wait period",
            setup: None,
            now: at(4, 14),
            expected_plan: false,
            expected_transition: false,
            complete_plan_time: Some(at(3, 30)),
        },
        Case {
            name: "plans after compaction wait period",
            setup: None,
            now: at(4, 15),
            expected_plan: true,
            expected_transition: true,
            complete_plan_time: Some(at(3, 30)),
        },
        Case {
            name: "plan lane transitions even when compaction lane already pending",
            setup: Some(|tracker| {
                tracker.recover_from(
                    vec![new_compaction("compactionId", 1, 0, SystemTime::now())],
                    None,
                );
            }),
            now: at(3, 0),
            expected_plan: true,
            expected_transition: true,
            complete_plan_time: None,
        },
    ];

    for case in cases {
        let clock = Arc::new(MockClock::new(case.now));
        let (tracker, _) = new_test_job_tracker(clock);
        if let Some(setup) = case.setup {
            setup(&tracker);
        }
        if case.complete_plan_time.is_some() {
            tracker.set_complete_plan_time_for_test(case.complete_plan_time);
        }
        let transitions = tracker
            .maintenance(
                lease_duration,
                false,
                true,
                planning_interval,
                compaction_wait_period,
            )
            .unwrap();
        if case.expected_plan {
            assert!(
                tracker.get_job_for_test(PLAN_JOB_ID).is_some(),
                "{}",
                case.name
            );
            assert_eq!(
                !transitions.is_empty(),
                case.expected_transition,
                "{}",
                case.name
            );
            assert!(
                tracker.completion_state_for_test().1.is_none(),
                "{}",
                case.name
            );
        } else {
            assert!(transitions.is_empty(), "{}", case.name);
        }
    }

    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&Registry::new()), lane_policy.clone());
    let tracker = Arc::new(JobTracker::new(
        Arc::new(ErrJobPersister),
        "test",
        Arc::new(MockClock::new(at(3, 0))),
        lane_policy,
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("test"),
    ));
    let error = tracker
        .maintenance(
            lease_duration,
            false,
            true,
            planning_interval,
            compaction_wait_period,
        )
        .unwrap_err();
    assert!(!error.to_string().is_empty());
    assert!(tracker.get_job_for_test(PLAN_JOB_ID).is_none());

    let transitions = tracker
        .maintenance(
            lease_duration,
            false,
            false,
            planning_interval,
            compaction_wait_period,
        )
        .unwrap();
    assert!(transitions.is_empty());
    assert!(tracker.get_job_for_test(PLAN_JOB_ID).is_none());

    let plan_interval = Duration::from_secs(30 * 60);
    let wait_period = Duration::from_secs(25 * 60);
    let clock = Arc::new(MockClock::new(at(2, 25)));
    let (tracker, _) = new_test_job_tracker(clock);
    tracker.set_complete_plan_time_for_test(Some(at(2, 3)));
    let transitions = tracker
        .maintenance(lease_duration, false, true, plan_interval, wait_period)
        .unwrap();
    assert!(!transitions.is_empty());
    assert!(tracker.get_job_for_test(PLAN_JOB_ID).is_some());
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_recoverFrom
#[test]
fn TestJobTracker_recoverFrom() {
    let available = |id: &str, order: u32| new_compaction(id, order, 0, at(1, 0));
    let leased = |id: &str, order: u32, status_time: SystemTime| {
        let job = new_compaction(id, order, 0, at(1, 0));
        job.mark_leased(status_time);
        job
    };
    let complete = |id: &str| {
        let job = new_compaction(id, 0, 0, at(1, 0));
        job.mark_complete(at(2, 0));
        job
    };
    let leased_plan = |status_time: SystemTime| {
        let job = TrackedPlanJob::new(at(1, 0));
        job.mark_leased(status_time);
        job
    };
    let complete_plan = |status_time: SystemTime| {
        let job = TrackedPlanJob::new(at(1, 0));
        job.mark_complete(status_time);
        job
    };

    struct Case {
        name: &'static str,
        compactions: Vec<TrackedCompactionJob>,
        plan: Option<TrackedPlanJob>,
        pending: Vec<&'static str>,
        active: Vec<&'static str>,
        complete: Vec<&'static str>,
        plan_leased: bool,
        plan_time: Option<SystemTime>,
    }

    let cases = vec![
        Case {
            name: "no jobs",
            compactions: vec![],
            plan: None,
            pending: vec![],
            active: vec![],
            complete: vec![],
            plan_leased: false,
            plan_time: None,
        },
        Case {
            name: "available plan job goes to pending",
            compactions: vec![],
            plan: Some(TrackedPlanJob::new(at(1, 0))),
            pending: vec!["p"],
            active: vec![],
            complete: vec![],
            plan_leased: false,
            plan_time: None,
        },
        Case {
            name: "leased plan job goes to active",
            compactions: vec![],
            plan: Some(leased_plan(at(2, 0))),
            pending: vec![],
            active: vec!["p"],
            complete: vec![],
            plan_leased: true,
            plan_time: None,
        },
        Case {
            name: "complete plan job recovers completion time",
            compactions: vec![],
            plan: Some(complete_plan(at(2, 0))),
            pending: vec![],
            active: vec![],
            complete: vec![],
            plan_leased: false,
            plan_time: Some(at(2, 0)),
        },
        Case {
            name: "compaction jobs distributed by status",
            compactions: vec![
                available("aa", 1),
                leased("bb", 2, at(3, 0)),
                complete("cc"),
            ],
            plan: None,
            pending: vec!["aa"],
            active: vec!["bb"],
            complete: vec!["cc"],
            plan_leased: false,
            plan_time: None,
        },
        Case {
            name: "pending jobs sorted by order",
            compactions: vec![available("cc", 3), available("aa", 1), available("bb", 2)],
            plan: None,
            pending: vec!["aa", "bb", "cc"],
            active: vec![],
            complete: vec![],
            plan_leased: false,
            plan_time: None,
        },
        Case {
            name: "active jobs sorted by status time",
            compactions: vec![
                leased("cc", 1, at(3, 0)),
                leased("aa", 2, at(1, 0)),
                leased("bb", 3, at(2, 0)),
            ],
            plan: None,
            pending: vec![],
            active: vec!["aa", "bb", "cc"],
            complete: vec![],
            plan_leased: false,
            plan_time: None,
        },
    ];

    for case in cases {
        let clock = Arc::new(MockClock::new(at(1, 0)));
        let (tracker, _) = new_test_job_tracker(clock);
        tracker.recover_from(case.compactions, case.plan);
        let (pending, active, complete) = tracker.tracked_jobs_for_test();
        assert_eq!(pending, case.pending, "{}", case.name);
        assert_eq!(active, case.active, "{}", case.name);
        assert_eq!(complete, case.complete, "{}", case.name);
        let (plan_leased, plan_time) = tracker.completion_state_for_test();
        assert_eq!(plan_leased, case.plan_leased, "{}", case.name);
        assert_eq!(plan_time, case.plan_time, "{}", case.name);
        assert_eq!(
            tracker.incomplete_job_count(),
            case.pending.len() + case.active.len(),
            "{}",
            case.name
        );
    }
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_ByteTracking
#[test]
fn TestJobTracker_ByteTracking() {
    let clock = Arc::new(MockClock::new(at(1, 0)));
    let (tracker, registry) = new_test_job_tracker(clock.clone());
    tracker.recover_from(
        vec![
            new_split("split-job", 1, 100, clock.now()),
            new_compaction("merge-job", 2, 200, clock.now()),
        ],
        None,
    );
    assert_tracker_bytes(&registry, 100.0, 200.0, "both jobs pending after recovery");

    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    let lease = lease.unwrap();
    assert_tracker_bytes(
        &registry,
        100.0,
        200.0,
        "split job leased (still incomplete)",
    );

    let key = lease.key.unwrap();
    let (canceled, _) = tracker.cancel_lease(&key.id, key.epoch, false).unwrap();
    assert!(canceled);
    assert_tracker_bytes(
        &registry,
        100.0,
        200.0,
        "split job revived to pending (bytes unchanged)",
    );

    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    let lease = lease.unwrap();
    let key = lease.key.unwrap();
    let (removed, _) = tracker.remove(&key.id, key.epoch, true).unwrap();
    assert!(removed);
    assert_tracker_bytes(&registry, 0.0, 200.0, "split job complete");

    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    let lease = lease.unwrap();
    let key = lease.key.unwrap();
    let (removed, _) = tracker.remove(&key.id, key.epoch, true).unwrap();
    assert!(removed);
    assert_tracker_bytes(&registry, 0.0, 0.0, "merge job complete");
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_PlanJobTracking
#[test]
fn TestJobTracker_PlanJobTracking() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, registry) = new_test_job_tracker(clock);
    let assert_plan_location = |pending: f64, active: f64, message: &str| {
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_pending_jobs",
                &[("job_type", "compaction")]
            ),
            0.0,
            "{message}"
        );
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_pending_jobs",
                &[("job_type", "plan")]
            ),
            pending,
            "{message}"
        );
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_active_jobs",
                &[("job_type", "compaction")]
            ),
            0.0,
            "{message}"
        );
        assert_eq!(
            metric_with_labels(
                &registry,
                "cortex_compactor_scheduler_active_jobs",
                &[("job_type", "plan")]
            ),
            active,
            "{message}"
        );
    };

    assert_plan_location(0.0, 0.0, "no plan jobs yet");
    tracker
        .maintenance(
            Duration::from_secs(60),
            false,
            true,
            Duration::from_secs(3600),
            Duration::ZERO,
        )
        .unwrap();
    assert_plan_location(1.0, 0.0, "plan job pending");

    let (lease, _) = tracker.lease(Lane::Plan).unwrap();
    let lease = lease.unwrap();
    assert_eq!(lease.key.as_ref().unwrap().id, PLAN_JOB_ID);
    assert_plan_location(0.0, 1.0, "plan job active");

    let key = lease.key.unwrap();
    let (canceled, _) = tracker.cancel_lease(&key.id, key.epoch, false).unwrap();
    assert!(canceled);
    assert_plan_location(1.0, 0.0, "plan job revived to pending");

    let (lease, _) = tracker.lease(Lane::Plan).unwrap();
    let lease = lease.unwrap();
    let key = lease.key.unwrap();
    let (removed, _) = tracker.remove(&key.id, key.epoch, true).unwrap();
    assert!(removed);
    assert_plan_location(0.0, 0.0, "plan job complete");
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_Cleanup
#[test]
fn TestJobTracker_Cleanup() {
    let clock = Arc::new(MockClock::new(at(1, 0)));
    let registry = Registry::new();
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&registry), lane_policy.clone());
    let jt1 = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "tenant1",
        clock.clone(),
        lane_policy.clone(),
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("tenant1"),
    ));
    let jt2 = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "tenant2",
        clock.clone(),
        lane_policy,
        INFINITE_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("tenant2"),
    ));

    jt1.recover_from(vec![new_split("split-job", 1, 100, clock.now())], None);
    jt2.recover_from(vec![new_compaction("merge-job", 1, 200, clock.now())], None);
    assert_tracker_bytes(
        &registry,
        100.0,
        200.0,
        "both tenants contributing before cleanup",
    );

    clock.set(at(3, 0));
    jt1.maintenance(
        Duration::from_secs(60),
        false,
        true,
        Duration::from_secs(3600),
        Duration::ZERO,
    )
    .unwrap();
    jt2.maintenance(
        Duration::from_secs(60),
        false,
        true,
        Duration::from_secs(3600),
        Duration::ZERO,
    )
    .unwrap();
    let _ = jt1.lease(Lane::Plan).unwrap();
    let _ = jt1.lease(Lane::Compaction).unwrap();

    assert_eq!(
        metric_with_labels(
            &registry,
            "cortex_compactor_scheduler_pending_jobs",
            &[("job_type", "compaction")]
        ),
        1.0,
        "tenant1 active, tenant2 pending"
    );
    assert_eq!(
        metric_with_labels(
            &registry,
            "cortex_compactor_scheduler_pending_jobs",
            &[("job_type", "plan")]
        ),
        1.0,
        "tenant1 active, tenant2 pending"
    );
    assert_eq!(
        metric_with_labels(
            &registry,
            "cortex_compactor_scheduler_active_jobs",
            &[("job_type", "compaction")]
        ),
        1.0,
        "tenant1 active, tenant2 pending"
    );
    assert_eq!(
        metric_with_labels(
            &registry,
            "cortex_compactor_scheduler_active_jobs",
            &[("job_type", "plan")]
        ),
        1.0,
        "tenant1 active, tenant2 pending"
    );

    jt1.cleanup_metrics();
    assert_tracker_bytes(&registry, 0.0, 200.0, "only tenant1 bytes removed");
    assert_eq!(
        metric_with_labels(
            &registry,
            "cortex_compactor_scheduler_pending_jobs_by_user",
            &[("user", "tenant2")]
        ),
        2.0,
        "only tenant2 pending jobs remain"
    );
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_CancelLease_PlanJobAlwaysRevives
#[test]
fn TestJobTracker_CancelLease_PlanJobAlwaysRevives() {
    const MAX_LEASES: usize = 2;
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
    let metrics = new_scheduler_metrics(Some(&Registry::new()), lane_policy.clone());
    let tracker = Arc::new(JobTracker::new(
        Arc::new(NopJobPersister),
        "test",
        clock,
        lane_policy,
        MAX_LEASES,
        INFINITE_LEASES,
        metrics.new_tracker_metrics_for_tenant("test"),
    ));
    tracker
        .maintenance(
            Duration::from_secs(60),
            false,
            true,
            Duration::from_secs(3600),
            Duration::from_secs(15 * 60),
        )
        .unwrap();

    for _ in 0..MAX_LEASES + 1 {
        let (job, _) = tracker.lease(Lane::Plan).unwrap();
        let job = job.unwrap();
        let key = job.key.unwrap();
        let (canceled, _) = tracker.cancel_lease(&key.id, key.epoch, false).unwrap();
        assert!(canceled, "plan job should always be leaseable");
    }
}

// Upstream: pkg/compactor/scheduler/job_tracker_test.go::TestJobTracker_CancelLease_Interrupted
#[test]
fn TestJobTracker_CancelLease_Interrupted() {
    struct Case {
        name: &'static str,
        plan_job: bool,
        max_leases: usize,
        threshold: usize,
        interrupted: Vec<bool>,
        expected_dropped: bool,
        expected_repeated_failures: f64,
    }

    let cases = vec![
        Case {
            name: "interrupted reassigns never count or drop",
            plan_job: false,
            max_leases: 1,
            threshold: 1,
            interrupted: vec![true, true],
            expected_dropped: false,
            expected_repeated_failures: 0.0,
        },
        Case {
            name: "plan jobs never report interrupted reassigns",
            plan_job: true,
            max_leases: 0,
            threshold: 1,
            interrupted: vec![true, true],
            expected_dropped: false,
            expected_repeated_failures: 0.0,
        },
        Case {
            name: "uninterrupted reassigns drop after maxLeases and report",
            plan_job: false,
            max_leases: 2,
            threshold: 1,
            interrupted: vec![false, true, false],
            expected_dropped: true,
            expected_repeated_failures: 1.0,
        },
    ];

    for case in cases {
        let clock = Arc::new(MockClock::new(at(3, 0)));
        let lane_policy: Arc<dyn LanePolicy> = Arc::new(SimpleLanePolicy::new());
        let registry = Registry::new();
        let metrics = new_scheduler_metrics(Some(&registry), lane_policy.clone());
        let tracker = Arc::new(JobTracker::new(
            Arc::new(NopJobPersister),
            "test",
            clock.clone(),
            lane_policy,
            case.max_leases,
            case.threshold,
            metrics.new_tracker_metrics_for_tenant("test"),
        ));
        let lane = if case.plan_job {
            tracker
                .maintenance(
                    Duration::from_secs(60),
                    false,
                    true,
                    Duration::from_secs(3600),
                    Duration::from_secs(15 * 60),
                )
                .unwrap();
            Lane::Plan
        } else {
            tracker.recover_from(vec![new_compaction("merge-job", 1, 100, clock.now())], None);
            Lane::Compaction
        };

        for interrupted in case.interrupted {
            let (lease, _) = tracker.lease(lane).unwrap();
            let lease = lease.unwrap();
            let key = lease.key.unwrap();
            let (canceled, _) = tracker
                .cancel_lease(&key.id, key.epoch, interrupted)
                .unwrap();
            assert!(canceled, "{}", case.name);
        }

        let (lease, _) = tracker.lease(lane).unwrap();
        assert_eq!(lease.is_none(), case.expected_dropped, "{}", case.name);
        assert_eq!(
            counter_value(
                &registry,
                "cortex_compactor_scheduler_repeated_job_failures_total"
            ),
            case.expected_repeated_failures,
            "{}",
            case.name
        );
    }
}

fn create_plan(tracker: &JobTracker) {
    tracker
        .maintenance(
            Duration::from_secs(60),
            false,
            true,
            Duration::from_secs(3600),
            Duration::ZERO,
        )
        .unwrap();
}

fn lease_plan_epoch(tracker: &JobTracker) -> i64 {
    let (lease, _) = tracker.lease(Lane::Plan).unwrap();
    lease.unwrap().key.unwrap().epoch
}

fn offer_jobs(
    tracker: &JobTracker,
    plan_epoch: i64,
    ids: &[&str],
    now: SystemTime,
) -> Vec<(String, i64, Weak<TrackedCompactionJob>)> {
    let jobs: Vec<Arc<TrackedCompactionJob>> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| Arc::new(new_compaction(id, i as u32, 100, now)))
        .collect();
    let handles = jobs
        .iter()
        .map(|job| (job.id().to_owned(), job.epoch(), Arc::downgrade(job)))
        .collect();
    let result = tracker.offer_compaction_jobs(jobs, plan_epoch).unwrap();
    assert_eq!(result.accepted, ids.len());
    handles
}

#[test]
fn TestJobTracker_PendingJobsAreFreedOnRemoveComplete() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, _registry) = new_test_job_tracker(clock.clone());
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    let handles = offer_jobs(&tracker, epoch, &["job-a", "job-b"], clock.now());
    for (id, epoch, weak) in &handles {
        assert!(weak.strong_count() > 0, "{id} tracked while pending");
        let (removed, _) = tracker.remove(id, *epoch, true).unwrap();
        assert!(removed);
        assert_eq!(weak.strong_count(), 0, "{id} leaked after complete");
    }
}

#[test]
fn TestJobTracker_PendingJobsAreFreedOnRemoveAbandon() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, _registry) = new_test_job_tracker(clock.clone());
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    let handles = offer_jobs(&tracker, epoch, &["job-a"], clock.now());
    let (id, job_epoch, weak) = &handles[0];
    assert!(weak.strong_count() > 0);
    let (removed, _) = tracker.remove(id, *job_epoch, false).unwrap();
    assert!(removed);
    assert_eq!(weak.strong_count(), 0, "abandoned job leaked");
}

#[test]
fn TestJobTracker_JobsAreFreedOnCompleteWhilePlanIsLeased() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, persister) = new_recording_tracker(clock.clone(), INFINITE_LEASES);
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    let handles = offer_jobs(&tracker, epoch, &["job-a", "job-b"], clock.now());

    clock.set(at(6, 0));
    create_plan(&tracker);
    let plan_epoch = lease_plan_epoch(&tracker);

    let (id, job_epoch, weak) = &handles[0];
    let (removed, _) = tracker.remove(id, *job_epoch, true).unwrap();
    assert!(removed);
    assert_eq!(weak.strong_count(), 0, "completed job leaked");
    let completed = persister.latest(id);
    assert!(
        completed.strong_count() > 0,
        "completed copy is retained while the plan is leased"
    );

    let (removed, _) = tracker.remove(PLAN_JOB_ID, plan_epoch, true).unwrap();
    assert!(removed);
    assert_eq!(
        completed.strong_count(),
        0,
        "completed copy leaked after the plan was removed"
    );
    let (_, _, weak_b) = &handles[1];
    assert!(weak_b.strong_count() > 0, "untouched pending job is still tracked");
}

#[test]
fn TestJobTracker_StalePendingJobsAreFreedWhenReplacedByOffer() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, _registry) = new_test_job_tracker(clock.clone());
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    let first = offer_jobs(&tracker, epoch, &["job-a", "job-b"], clock.now());
    assert!(first.iter().all(|(_, _, weak)| weak.strong_count() > 0));

    clock.set(at(6, 0));
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    let second = offer_jobs(&tracker, epoch, &["job-c"], clock.now());

    for (id, _, weak) in &first {
        assert_eq!(weak.strong_count(), 0, "stale pending {id} leaked");
    }
    assert!(second[0].2.strong_count() > 0);
}

#[test]
fn TestJobTracker_JobsAreFreedWhenExpiredOverMaxLeases() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, persister) = new_recording_tracker(clock.clone(), 1);
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    offer_jobs(&tracker, epoch, &["job-a"], clock.now());
    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    assert!(lease.is_some());
    let leased = persister.latest("job-a");
    assert!(leased.strong_count() > 0, "leased copy is tracked");

    clock.set(at(4, 0));
    tracker
        .maintenance(Duration::from_secs(60), true, false, Duration::from_secs(3600), Duration::ZERO)
        .unwrap();
    assert_eq!(leased.strong_count(), 0, "expired leased copy leaked");
    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    assert!(lease.is_none(), "job over max leases must be dropped");
}

#[test]
fn TestJobTracker_JobsAreFreedWhenCancelLeaseOutOfRetries() {
    let clock = Arc::new(MockClock::new(at(3, 0)));
    let (tracker, persister) = new_recording_tracker(clock.clone(), 1);
    create_plan(&tracker);
    let epoch = lease_plan_epoch(&tracker);
    offer_jobs(&tracker, epoch, &["job-a"], clock.now());
    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    let key = lease.unwrap().key.unwrap();
    let leased = persister.latest("job-a");
    assert!(leased.strong_count() > 0, "leased copy is tracked");
    let (canceled, _) = tracker.cancel_lease(&key.id, key.epoch, false).unwrap();
    assert!(canceled);
    assert_eq!(leased.strong_count(), 0, "dropped leased copy leaked");
    let (lease, _) = tracker.lease(Lane::Compaction).unwrap();
    assert!(lease.is_none());
}
