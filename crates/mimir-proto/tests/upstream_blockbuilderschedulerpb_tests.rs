//! Ported upstream tests for `pkg/blockbuilder/schedulerpb`.

use std::collections::HashMap;

use mimir_proto::blockbuilderschedulerpb::{
    AssignJobRequest, AssignJobResponse, BlockBuilderSchedulerClientImpl, JobKey, JobSpec,
    OffsetRange, SchedulerClient, SchedulerService, UpdateJobRequest,
};

fn spec(topic: &str, partition: i32, start_offset: i64) -> JobSpec {
    JobSpec {
        topic: topic.to_string(),
        partition,
        start_offset,
        end_offset: 0,
        offset_ranges: HashMap::new(),
    }
}

#[derive(Default)]
struct MockScheduler {
    jobs: Vec<(JobKey, JobSpec)>,
    current_job: usize,
    assign_calls: usize,
    updates: Vec<UpdateJobRequest>,
}

impl SchedulerService for MockScheduler {
    fn assign_job(&mut self, _request: &AssignJobRequest) -> Result<AssignJobResponse, String> {
        self.assign_calls += 1;
        let Some((key, spec)) = self.jobs.get(self.current_job).cloned() else {
            return Err("no jobs available".to_string());
        };
        self.current_job += 1;
        Ok(AssignJobResponse {
            key: Some(key),
            spec: Some(spec),
        })
    }

    fn update_job(&mut self, request: &UpdateJobRequest) -> Result<(), String> {
        self.updates.push(request.clone());
        Ok(())
    }

    fn updates(&self) -> &[UpdateJobRequest] {
        &self.updates
    }
}

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_Ranges
#[test]
fn upstream_blockbuilderschedulerpb_test_job_spec_ranges() {
    let explicit = JobSpec {
        offset_ranges: HashMap::from([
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
    assert_eq!(explicit.ranges(), explicit.offset_ranges);

    let derived = JobSpec {
        start_offset: 42,
        end_offset: 100,
        ..Default::default()
    };
    assert_eq!(
        derived.ranges(),
        HashMap::from([(
            0,
            OffsetRange {
                start_offset: 42,
                end_offset: 100
            }
        )])
    );
}

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_RangesString
#[test]
fn upstream_blockbuilderschedulerpb_test_job_spec_ranges_string() {
    let single = JobSpec {
        start_offset: 42,
        end_offset: 100,
        ..Default::default()
    };
    assert_eq!(single.ranges_string(), "[42,100)");

    let compartment = JobSpec {
        offset_ranges: HashMap::from([
            (
                1,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 700,
                },
            ),
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
        ]),
        ..Default::default()
    };
    assert_eq!(compartment.ranges_string(), "0:[100,200) 1:[500,700)");
}

// Upstream: pkg/blockbuilder/schedulerpb/custom_test.go::TestJobSpec_Validate
#[test]
fn upstream_blockbuilderschedulerpb_test_job_spec_validate() {
    const NUM_COMPARTMENTS: usize = 4;
    let explicit = JobSpec {
        offset_ranges: HashMap::from([(
            0,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    let valid = JobSpec {
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 1,
                    end_offset: 5,
                },
            ),
            (
                3,
                OffsetRange {
                    start_offset: 2,
                    end_offset: 8,
                },
            ),
        ]),
        ..Default::default()
    };
    let invalid_id = JobSpec {
        offset_ranges: HashMap::from([(
            NUM_COMPARTMENTS as i32,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    let negative_id = JobSpec {
        offset_ranges: HashMap::from([(
            -1,
            OffsetRange {
                start_offset: 1,
                end_offset: 5,
            },
        )]),
        ..Default::default()
    };
    let empty_ranges = JobSpec {
        offset_ranges: HashMap::new(),
        ..Default::default()
    };

    let cases = [
        (
            JobSpec {
                start_offset: 1,
                end_offset: 5,
                ..Default::default()
            },
            false,
            None,
        ),
        (
            explicit.clone(),
            false,
            Some("offset_ranges should not be set"),
        ),
        (valid, true, None),
        (
            JobSpec {
                start_offset: 1,
                end_offset: 5,
                offset_ranges: HashMap::from([(
                    0,
                    OffsetRange {
                        start_offset: 1,
                        end_offset: 5,
                    },
                )]),
                ..Default::default()
            },
            true,
            Some("start/end_offsets should not be set"),
        ),
        (invalid_id, true, Some("invalid compartment id")),
        (negative_id, true, Some("invalid compartment id")),
        (
            empty_ranges,
            true,
            Some("offset_ranges should not be empty when compartments is enabled"),
        ),
    ];

    for (spec, compartments_enabled, expected) in cases {
        let result = spec.validate(compartments_enabled, NUM_COMPARTMENTS);
        match expected {
            None => assert!(result.is_ok(), "{result:?}"),
            Some(message) => assert!(
                result.as_ref().is_err_and(|err| err.contains(message)),
                "expected {message:?}, got {result:?}"
            ),
        }
    }
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestGetJob
#[test]
fn upstream_blockbuilderschedulerpb_test_get_job() {
    let key = JobKey {
        id: "foo/983/585".to_string(),
        epoch: 4523,
    };
    let job_spec = spec("foo", 983, 585);
    let mut scheduler = MockScheduler::default();
    scheduler.jobs.push((key.clone(), job_spec.clone()));

    let mut client = BlockBuilderSchedulerClientImpl::new(
        "worker1",
        scheduler,
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(1200),
    )
    .unwrap();
    let (got_key, got_spec) = client.get_job().unwrap();
    assert_eq!(got_key, key);
    assert_eq!(got_spec, job_spec);
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestSendUpdates
#[test]
fn upstream_blockbuilderschedulerpb_test_send_updates() {
    let key1 = JobKey {
        id: "foo/983/585".to_string(),
        epoch: 4523,
    };
    let key2 = JobKey {
        id: "foo/4/92842".to_string(),
        epoch: 4524,
    };
    let spec1 = spec("foo", 983, 585);
    let spec2 = spec("foo", 4, 92842);
    let mut scheduler = MockScheduler::default();
    scheduler.jobs.push((key1.clone(), spec1.clone()));
    scheduler.jobs.push((key2.clone(), spec2.clone()));

    let mut client = BlockBuilderSchedulerClientImpl::new(
        "worker1",
        scheduler,
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(360000),
    )
    .unwrap();

    let (k, _, ()) = (client.get_job().unwrap().0, (), ());
    client.send_updates();
    assert_eq!(client.updates().len(), 1);

    client.send_updates();
    assert_eq!(client.updates().len(), 2);

    client.complete_job(&k).unwrap();
    let _ = client.get_job().unwrap();
    client.send_updates();
    assert_eq!(client.updates().len(), 4);
    assert!(client
        .updates()
        .iter()
        .any(|u| u.complete && u.key.as_ref() == Some(&key1)));
    assert!(client
        .updates()
        .iter()
        .any(|u| !u.complete && u.key.as_ref() == Some(&key2)));

    client.send_updates();
    assert_eq!(client.updates().len(), 6);
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestFailJob
#[test]
fn upstream_blockbuilderschedulerpb_test_fail_job() {
    let key = JobKey {
        id: "foo/983/585".to_string(),
        epoch: 4523,
    };
    let job_spec = spec("foo", 983, 585);
    let mut scheduler = MockScheduler::default();
    scheduler.jobs.push((key.clone(), job_spec));

    let mut client = BlockBuilderSchedulerClientImpl::new(
        "worker1",
        scheduler,
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(360000),
    )
    .unwrap();
    let (k, _) = client.get_job().unwrap();
    client.send_updates();
    assert_eq!(client.updates().len(), 1);

    client.fail_job(&k).unwrap();
    client.send_updates();
    assert_eq!(
        client.updates().len(),
        1,
        "failed job should not be present in updates"
    );
    assert_eq!(client.job_count(), 0, "failed job should be expunged");
}

// Upstream: pkg/blockbuilder/schedulerpb/client_test.go::TestForget
#[test]
fn upstream_blockbuilderschedulerpb_test_forget() {
    let key1 = JobKey {
        id: "foo/983/585".to_string(),
        epoch: 4523,
    };
    let key2 = JobKey {
        id: "foo/4/92842".to_string(),
        epoch: 4524,
    };
    let mut scheduler = MockScheduler::default();
    scheduler.jobs.push((key1.clone(), spec("foo", 983, 585)));
    scheduler.jobs.push((key2.clone(), spec("foo", 4, 92842)));

    let mut client = BlockBuilderSchedulerClientImpl::new(
        "worker1",
        scheduler,
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(1200),
    )
    .unwrap();
    let (k1, _) = client.get_job().unwrap();
    assert_eq!(client.job_count(), 1);
    let (k2, _) = client.get_job().unwrap();
    assert_eq!(client.job_count(), 2);

    client
        .complete_job_with_forget_time(&k1, i64::MAX / 4)
        .unwrap();
    client.forget_old_jobs();
    assert_eq!(client.job_count(), 2, "no eligible jobs purged");

    client.complete_job_with_forget_time(&k1, 1).unwrap();
    client.forget_old_jobs();
    assert_eq!(client.job_count(), 1);

    client.complete_job_with_forget_time(&k2, 1).unwrap();
    client.forget_old_jobs();
    assert_eq!(client.job_count(), 0);

    client.forget_old_jobs();
    assert_eq!(client.job_count(), 0);
}
