//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/partition_state_test.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use mimir_blockbuilder::scheduler::{
    new_partition_state, new_scheduler_metrics, new_single_cluster_offsets, OffsetTime,
    PartitionState, SpecBeyond, OFFSET_EMPTY,
};
use mimir_blockbuilder::schedulerpb::{JobSpec, OffsetRange};
use prometheus::Registry;

fn at(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2025, 3, 1, h, m, 0).unwrap()
}

fn new_ps(topic: &str, partition: i32, num_clusters: usize, compartments: bool) -> PartitionState {
    let reg = Registry::new();
    let metrics = new_scheduler_metrics(Some(&reg), compartments, num_clusters);
    new_partition_state(
        topic,
        partition,
        num_clusters,
        compartments,
        Arc::new(metrics),
    )
}

fn spec(topic: &str, partition: i32, start: i64, end: i64) -> JobSpec {
    JobSpec {
        topic: topic.into(),
        partition,
        start_offset: start,
        end_offset: end,
        offset_ranges: HashMap::new(),
    }
}

fn ranges(entries: &[(i32, i64, i64)]) -> JobSpec {
    JobSpec {
        topic: "topic".into(),
        partition: 0,
        offset_ranges: entries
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

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState
#[test]
fn test_partition_state() {
    let mut pt = new_ps("topic", 0, 1, false);
    let sz = Duration::from_secs(3600);
    let z = at(10, 1) + chrono::Duration::seconds(10);

    pt.update_end_offset(0, 100);
    assert!(pt
        .update_time(at(10, 1) + chrono::Duration::seconds(10), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 200);
    let job = pt
        .update_time(at(11, 1) + chrono::Duration::seconds(10), sz)
        .unwrap();
    assert_eq!(job, Some(spec("topic", 0, 100, 200)));

    pt.update_end_offset(0, 201);
    assert!(pt
        .update_time(at(11, 1) + chrono::Duration::seconds(10), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 202);
    assert!(pt
        .update_time(at(11, 2) + chrono::Duration::seconds(10), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 203);
    assert!(pt
        .update_time(at(11, 3) + chrono::Duration::seconds(10), sz)
        .unwrap()
        .is_none());

    pt.update_end_offset(0, 300);
    let job = pt.update_time(z + chrono::Duration::hours(2), sz).unwrap();
    assert_eq!(job, Some(spec("topic", 0, 200, 300)));

    pt.update_end_offset(0, 300);
    let err = pt
        .update_time(z - chrono::Duration::hours(2), sz)
        .unwrap_err();
    assert!(err.contains("time went backwards"));
    assert!(err.contains("[300,300)"));
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_TerminallyDormantPartition
#[test]
fn test_partition_state_terminally_dormant_partition() {
    let mut pt = new_ps("topic", 0, 1, false);
    let sz = Duration::from_secs(3600);
    let mut z = at(10, 1) + chrono::Duration::seconds(10);
    for _ in 0..1000 {
        z += chrono::Duration::minutes(7);
        pt.update_end_offset(0, 0);
        assert!(pt.update_time(z, sz).unwrap().is_none());
    }
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_PartitionBecomesInactive
#[test]
fn test_partition_state_partition_becomes_inactive() {
    let mut pt = new_ps("topic", 0, 1, false);
    let sz = Duration::from_secs(3600);

    pt.update_end_offset(0, 10);
    assert!(pt
        .update_time(at(10, 1) + chrono::Duration::seconds(10), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 11);
    assert!(pt
        .update_time(at(10, 1) + chrono::Duration::seconds(11), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 12);
    assert!(pt
        .update_time(at(10, 1) + chrono::Duration::seconds(12), sz)
        .unwrap()
        .is_none());
    pt.update_end_offset(0, 12);
    assert!(pt
        .update_time(at(10, 1) + chrono::Duration::seconds(13), sz)
        .unwrap()
        .is_none());

    pt.update_end_offset(0, 12);
    let job = pt.update_time(at(11, 1), sz).unwrap();
    assert_eq!(job, Some(spec("topic", 0, 10, 12)));

    pt.update_end_offset(0, 12);
    assert!(pt.update_time(at(11, 2), sz).unwrap().is_none());
    pt.update_end_offset(0, 12);
    assert!(pt.update_time(at(11, 3), sz).unwrap().is_none());
    pt.update_end_offset(0, 12);
    assert!(pt.update_time(at(12, 1), sz).unwrap().is_none());
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_MultipleOffsetsBeforeTimeUpdate
#[test]
fn test_partition_state_multiple_offsets_before_time_update() {
    let mut ps = new_ps("topic", 0, 1, false);
    let job_size = Duration::from_secs(3600);
    let ts = at(10, 0);

    ps.update_end_offset(0, 100);
    assert!(ps.update_time(ts, job_size).unwrap().is_none());
    ps.update_end_offset(0, 150);
    ps.update_end_offset(0, 175);
    ps.update_end_offset(0, 200);

    let job = ps
        .update_time(ts + chrono::Duration::hours(1), job_size)
        .unwrap();
    assert_eq!(job, Some(spec("topic", 0, 100, 200)));
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_TimeAdvancesBeforeAnyOffset
#[test]
fn test_partition_state_time_advances_before_any_offset() {
    let mut pt = new_ps("topic", 0, 1, false);
    let sz = Duration::from_secs(3600);
    let z = at(10, 0);
    for i in 0..5 {
        assert!(pt
            .update_time(z + chrono::Duration::hours(i), sz)
            .unwrap()
            .is_none());
    }
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsEmitOffsetRanges
#[test]
fn test_partition_state_compartments_emit_offset_ranges() {
    let mut pt = new_ps("topic", 0, 3, true);
    let sz = Duration::from_secs(3600);
    let base = at(10, 0);

    pt.update_end_offset(0, 100);
    pt.update_end_offset(1, 500);
    assert!(pt.update_time(base, sz).unwrap().is_none());

    pt.update_end_offset(0, 150);
    pt.update_end_offset(1, 600);
    let job = pt
        .update_time(base + chrono::Duration::hours(1), sz)
        .unwrap()
        .unwrap();
    assert_eq!(job.topic, "topic");
    assert_eq!(job.partition, 0);
    assert_eq!(job.start_offset, 0);
    assert_eq!(job.end_offset, 0);
    assert_eq!(
        job.offset_ranges,
        HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 150
                }
            ),
            (
                1,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 600
                }
            ),
        ])
    );

    pt.update_end_offset(0, 175);
    let job = pt
        .update_time(base + chrono::Duration::hours(2), sz)
        .unwrap()
        .unwrap();
    assert_eq!(
        job.offset_ranges,
        HashMap::from([(
            0,
            OffsetRange {
                start_offset: 150,
                end_offset: 175
            }
        )])
    );

    pt.update_end_offset(2, 900);
    pt.update_end_offset(2, 950);
    pt.update_end_offset(0, 200);
    let job = pt
        .update_time(base + chrono::Duration::hours(3), sz)
        .unwrap()
        .unwrap();
    assert_eq!(
        job.offset_ranges,
        HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 175,
                    end_offset: 200
                }
            ),
            (
                2,
                OffsetRange {
                    start_offset: 900,
                    end_offset: 950
                }
            ),
        ])
    );

    let err = pt
        .update_time(base - chrono::Duration::hours(1), sz)
        .unwrap_err();
    assert!(err.starts_with("time went backwards"));
    assert!(err.contains("0:[200,200) 1:[600,600) 2:[950,950)"));
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsTrackOffsetsPerCluster
#[test]
fn test_partition_state_compartments_track_offsets_per_cluster() {
    let mut pt = new_ps("topic", 1, 3, true);
    pt.init_commit(0, 100);
    pt.init_commit(1, 500);
    pt.init_commit(2, 700);
    assert_eq!(pt.committed_offset(0), 100);
    assert_eq!(pt.committed_offset(1), 500);
    assert_eq!(pt.committed_offset(2), 700);
    assert_eq!(pt.planned_offset(0), 100);
    assert_eq!(pt.planned_offset(1), 500);
    assert_eq!(pt.planned_offset(2), 700);

    let spec = ranges(&[(0, 100, 200), (2, 700, 900)]);
    pt.add_planned_job("job1", spec);
    assert_eq!(pt.planned_offset(0), 200);
    assert_eq!(pt.planned_offset(1), 500);
    assert_eq!(pt.planned_offset(2), 900);
    assert_eq!(pt.committed_offset(0), 100);
    assert_eq!(pt.committed_offset(1), 500);
    assert_eq!(pt.committed_offset(2), 700);

    pt.complete_job("job1").unwrap();
    assert_eq!(pt.committed_offset(0), 200);
    assert_eq!(pt.committed_offset(1), 500);
    assert_eq!(pt.committed_offset(2), 900);
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsCommittedBeyondSpec
#[test]
fn test_partition_state_compartments_committed_beyond_spec() {
    let mut pt = new_ps("topic", 1, 4, true);
    pt.init_commit(0, 200);
    pt.init_commit(1, 900);
    pt.init_commit(2, 500);

    assert_eq!(
        pt.committed_beyond_spec(&ranges(&[(0, 100, 200), (1, 800, 900)])),
        SpecBeyond::All
    );
    assert_eq!(
        pt.committed_beyond_spec(&ranges(&[(0, 100, 200), (1, 900, 1000)])),
        SpecBeyond::Some
    );
    assert_eq!(
        pt.committed_beyond_spec(&ranges(&[(0, 200, 300), (1, 900, 1000)])),
        SpecBeyond::None
    );
    assert_eq!(
        pt.committed_beyond_spec(&ranges(&[(3, 0, 50)])),
        SpecBeyond::None
    );
    assert_eq!(
        pt.committed_beyond_spec(&ranges(&[(0, 100, 200), (3, 0, 50)])),
        SpecBeyond::Some
    );
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsPlannedBeyondSpec
#[test]
fn test_partition_state_compartments_planned_beyond_spec() {
    let mut pt = new_ps("topic", 1, 3, true);
    pt.init_commit(0, 100);
    pt.init_commit(1, 500);
    pt.init_commit(2, 700);
    pt.add_planned_job("seed", ranges(&[(0, 100, 200), (1, 500, 900)]));

    let spec = ranges(&[(0, 100, 200), (1, 800, 900)]);
    assert_eq!(pt.planned_beyond_spec(&spec), SpecBeyond::All);
    assert_eq!(pt.committed_beyond_spec(&spec), SpecBeyond::None);
    assert_eq!(
        pt.planned_beyond_spec(&ranges(&[(0, 100, 200), (1, 900, 1000)])),
        SpecBeyond::Some
    );
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsAddPlannedJobPanicsWhenAnyClusterBehind
#[test]
#[should_panic]
fn test_partition_state_compartments_add_planned_job_panics_when_any_cluster_behind() {
    let mut pt = new_ps("topic", 1, 2, true);
    pt.init_commit(0, 100);
    pt.init_commit(1, 500);
    pt.add_planned_job("job1", ranges(&[(0, 100, 200), (1, 500, 600)]));
    pt.add_planned_job("job2", ranges(&[(0, 200, 300), (1, 500, 600)]));
}

fn gap_counts(reg: &Registry) -> (f64, f64) {
    let mut planned = 0.0;
    let mut committed = 0.0;
    for mf in reg.gather() {
        if mf.get_name() == "cortex_blockbuilder_scheduler_job_gap_detected" {
            for m in mf.get_metric() {
                let kind = m
                    .get_label()
                    .iter()
                    .find(|l| l.get_name() == "offset_type")
                    .map(|l| l.get_value())
                    .unwrap_or("");
                let value = m.get_counter().get_value();
                match kind {
                    "planned" => planned = value,
                    "committed" => committed = value,
                    _ => {}
                }
            }
        }
    }
    (planned, committed)
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsNoInducedGaps
#[test]
fn test_partition_state_compartments_no_induced_gaps() {
    let reg = Registry::new();
    let metrics = new_scheduler_metrics(Some(&reg), true, 2);
    let mut pt = new_partition_state("topic", 0, 2, true, Arc::new(metrics));
    let sz = Duration::from_secs(3600);
    let base = at(10, 0);
    let mut job_num = 0;
    let mut cross_bucket = |pt: &mut PartitionState, bucket: DateTime<Utc>| {
        if let Some(job) = pt.update_time(bucket, sz).unwrap() {
            job_num += 1;
            let id = format!("job-{job_num}");
            pt.add_planned_job(&id, job);
            pt.complete_job(&id).unwrap();
        }
    };

    pt.update_end_offset(0, 100);
    pt.update_end_offset(1, 500);
    cross_bucket(&mut pt, base);
    pt.update_end_offset(0, 150);
    pt.update_end_offset(1, 600);
    cross_bucket(&mut pt, base + chrono::Duration::hours(1));
    pt.update_end_offset(0, 175);
    cross_bucket(&mut pt, base + chrono::Duration::hours(2));
    pt.update_end_offset(1, 700);
    cross_bucket(&mut pt, base + chrono::Duration::hours(3));
    pt.update_end_offset(0, 200);
    pt.update_end_offset(1, 800);
    cross_bucket(&mut pt, base + chrono::Duration::hours(4));

    assert_eq!(gap_counts(&reg), (0.0, 0.0));
    assert_eq!(pt.committed_offset(0), 200);
    assert_eq!(pt.committed_offset(1), 800);
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_CompartmentsDetectPerClusterGap
#[test]
fn test_partition_state_compartments_detect_per_cluster_gap() {
    let reg = Registry::new();
    let metrics = new_scheduler_metrics(Some(&reg), true, 3);
    let mut pt = new_partition_state("topic", 0, 3, true, Arc::new(metrics));
    pt.init_commit(0, 100);
    pt.init_commit(1, 500);
    pt.init_commit(2, 900);

    let contiguous = ranges(&[(0, 100, 150), (1, 500, 550)]);
    assert!(pt.planned_valid_next_spec(&contiguous));
    pt.add_planned_job("job1", contiguous);
    assert_eq!(gap_counts(&reg), (0.0, 0.0));

    let gapped = ranges(&[(0, 150, 200), (1, 600, 650)]);
    assert!(!pt.planned_valid_next_spec(&gapped));
    pt.add_planned_job("job2", gapped);
    assert_eq!(gap_counts(&reg), (1.0, 0.0));

    let multi_gap = ranges(&[(1, 700, 750), (2, 1000, 1050)]);
    assert!(!pt.planned_valid_next_spec(&multi_gap));
    pt.add_planned_job("job3", multi_gap);
    assert_eq!(gap_counts(&reg), (3.0, 0.0));
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestPartitionState_ParallelJobs
#[test]
fn test_partition_state_parallel_jobs() {
    let mut ps = new_ps("ingest", 1, 1, false);
    ps.init_commit(0, 100);
    ps.add_planned_job("job1", spec("ingest", 1, 100, 200));
    ps.add_planned_job("job3", spec("ingest", 1, 300, 400));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ps.add_planned_job("job2", spec("ingest", 1, 200, 300));
    }));
    assert!(result.is_err());
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestNewSingleClusterOffsets
#[test]
fn test_new_single_cluster_offsets() {
    let reg = Registry::new();
    let metrics = Arc::new(new_scheduler_metrics(Some(&reg), false, 1));
    let mut offsets = new_single_cluster_offsets(metrics);
    assert_eq!(offsets.start_offset, OFFSET_EMPTY);
    assert_eq!(offsets.end_offset, OFFSET_EMPTY);
    assert!(offsets.committed.empty());
    assert!(offsets.planned.empty());

    offsets.update_end_offset(100);
    assert_eq!(offsets.start_offset, 100);
    assert_eq!(offsets.end_offset, 100);
    offsets.update_end_offset(200);
    assert_eq!(offsets.start_offset, 100);
    assert_eq!(offsets.end_offset, 200);
    offsets.update_end_offset(200);
    assert_eq!(offsets.end_offset, 200);
}

// Upstream: pkg/blockbuilder/scheduler/partition_state_test.go::TestReplayOffsetsAtStartup
#[test]
fn test_replay_offsets_at_startup() {
    let ot = |offset: i64, time: DateTime<Utc>| OffsetTime { offset, time };
    struct Case {
        name: &'static str,
        num_clusters: usize,
        per_cluster: Vec<Vec<OffsetTime>>,
        expected_jobs: Vec<Vec<(i32, i64, i64)>>,
        expected_bucket: Option<DateTime<Utc>>,
        expected_open: Vec<(i64, i64)>,
    }
    let cases = vec![
        Case {
            name: "single cluster",
            num_clusters: 1,
            per_cluster: vec![vec![
                ot(100, at(10, 7)),
                ot(200, at(11, 7)),
                ot(250, at(13, 0)),
            ]],
            expected_jobs: vec![vec![(0, 100, 200)], vec![(0, 200, 250)]],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250)],
        },
        Case {
            name: "empty buckets",
            num_clusters: 2,
            per_cluster: vec![
                vec![
                    ot(100, at(10, 7)),
                    ot(150, at(10, 40)),
                    ot(200, at(13, 7)),
                    ot(250, at(13, 40)),
                    ot(300, at(14, 0)),
                ],
                vec![
                    ot(1000, at(10, 7)),
                    ot(1150, at(10, 40)),
                    ot(1200, at(13, 7)),
                    ot(1250, at(13, 40)),
                    ot(1300, at(14, 0)),
                ],
            ],
            expected_jobs: vec![
                vec![(0, 100, 200), (1, 1000, 1200)],
                vec![(0, 200, 300), (1, 1200, 1300)],
            ],
            expected_bucket: Some(at(14, 0)),
            expected_open: vec![(300, 300), (1300, 1300)],
        },
        Case {
            name: "carries end across empty buckets",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(100, at(10, 0)), ot(400, at(13, 0))],
                vec![ot(1000, at(10, 0)), ot(1400, at(13, 0))],
            ],
            expected_jobs: vec![vec![(0, 100, 400), (1, 1000, 1400)]],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(400, 400), (1400, 1400)],
        },
        Case {
            name: "non-monotonic times",
            num_clusters: 2,
            per_cluster: vec![
                vec![
                    ot(100, at(10, 7)),
                    ot(200, at(11, 7)),
                    ot(300, at(10, 30)),
                    ot(400, at(12, 7)),
                    ot(500, at(13, 0)),
                ],
                vec![
                    ot(1000, at(10, 7)),
                    ot(1100, at(12, 7)),
                    ot(1200, at(11, 30)),
                    ot(1300, at(13, 0)),
                ],
            ],
            expected_jobs: vec![
                vec![(0, 100, 200), (1, 1000, 1100)],
                vec![(0, 200, 400)],
                vec![(0, 400, 500), (1, 1100, 1300)],
            ],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(500, 500), (1300, 1300)],
        },
        Case {
            name: "staggered clusters",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(100, at(10, 7)), ot(200, at(11, 7)), ot(250, at(13, 0))],
                vec![
                    ot(1000, at(11, 7)),
                    ot(1100, at(12, 7)),
                    ot(1150, at(13, 0)),
                ],
            ],
            expected_jobs: vec![
                vec![(0, 100, 200)],
                vec![(0, 200, 250), (1, 1000, 1100)],
                vec![(1, 1100, 1150)],
            ],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250), (1150, 1150)],
        },
        Case {
            name: "three clusters",
            num_clusters: 3,
            per_cluster: vec![
                vec![ot(100, at(10, 7)), ot(200, at(11, 7)), ot(250, at(13, 0))],
                vec![
                    ot(1000, at(11, 7)),
                    ot(1100, at(12, 7)),
                    ot(1150, at(13, 0)),
                ],
                vec![
                    ot(5000, at(10, 7)),
                    ot(5100, at(10, 40)),
                    ot(5150, at(13, 0)),
                ],
            ],
            expected_jobs: vec![
                vec![(0, 100, 200), (2, 5000, 5150)],
                vec![(0, 200, 250), (1, 1000, 1100)],
                vec![(1, 1100, 1150)],
            ],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250), (1150, 1150), (5150, 5150)],
        },
        Case {
            name: "leaves in-progress bucket open",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(100, at(10, 7)), ot(200, at(12, 7)), ot(300, at(12, 45))],
                vec![
                    ot(1000, at(10, 7)),
                    ot(1100, at(12, 7)),
                    ot(1150, at(12, 45)),
                ],
            ],
            expected_jobs: vec![vec![(0, 100, 200), (1, 1000, 1100)]],
            expected_bucket: Some(at(12, 0)),
            expected_open: vec![(200, 300), (1100, 1150)],
        },
        Case {
            name: "different final times",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(100, at(10, 7)), ot(200, at(12, 7)), ot(250, at(13, 0))],
                vec![
                    ot(1000, at(10, 7)),
                    ot(1100, at(12, 7)),
                    ot(1150, at(13, 20)),
                ],
            ],
            expected_jobs: vec![
                vec![(0, 100, 200), (1, 1000, 1100)],
                vec![(0, 200, 250), (1, 1100, 1150)],
            ],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250), (1150, 1150)],
        },
        Case {
            name: "one cluster ends later",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(100, at(10, 7)), ot(250, at(13, 0))],
                vec![ot(1000, at(10, 7)), ot(1150, at(14, 20))],
            ],
            expected_jobs: vec![vec![(0, 100, 250), (1, 1000, 1150)]],
            expected_bucket: Some(at(14, 0)),
            expected_open: vec![(250, 250), (1150, 1150)],
        },
        Case {
            name: "single end seed cluster",
            num_clusters: 2,
            per_cluster: vec![
                vec![ot(250, at(13, 0))],
                vec![
                    ot(1000, at(10, 7)),
                    ot(1100, at(11, 7)),
                    ot(1150, at(13, 20)),
                ],
            ],
            expected_jobs: vec![vec![(1, 1000, 1100)], vec![(1, 1100, 1150)]],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250), (1150, 1150)],
        },
        Case {
            name: "single end seed only",
            num_clusters: 1,
            per_cluster: vec![vec![ot(250, at(13, 0))]],
            expected_jobs: vec![],
            expected_bucket: Some(at(13, 0)),
            expected_open: vec![(250, 250)],
        },
        Case {
            name: "no offsets",
            num_clusters: 2,
            per_cluster: vec![vec![], vec![]],
            expected_jobs: vec![],
            expected_bucket: None,
            expected_open: vec![(OFFSET_EMPTY, OFFSET_EMPTY), (OFFSET_EMPTY, OFFSET_EMPTY)],
        },
    ];

    for case in cases {
        let mut ps = new_ps("topic", 0, case.num_clusters, true);
        ps.replay_offsets_at_startup(&case.per_cluster, Duration::from_secs(3600));
        assert_eq!(
            ps.pending_jobs.len(),
            case.expected_jobs.len(),
            "{}",
            case.name
        );
        for (i, want) in case.expected_jobs.iter().enumerate() {
            let mut got: Vec<(i32, i64, i64)> = ps.pending_jobs[i]
                .offset_ranges
                .iter()
                .map(|(c, r)| (*c, r.start_offset, r.end_offset))
                .collect();
            got.sort();
            let mut want = want.clone();
            want.sort();
            assert_eq!(&got, &want, "{} job {i}", case.name);
        }
        assert_eq!(ps.job_bucket, case.expected_bucket, "{} bucket", case.name);
        for (cluster_id, want) in case.expected_open.iter().enumerate() {
            assert_eq!(
                ps.offsets[cluster_id].start_offset, want.0,
                "{} cluster {cluster_id}",
                case.name
            );
            assert_eq!(
                ps.offsets[cluster_id].end_offset, want.1,
                "{} cluster {cluster_id}",
                case.name
            );
        }
    }
}
