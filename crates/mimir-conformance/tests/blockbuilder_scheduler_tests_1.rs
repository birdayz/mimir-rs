#![allow(
    clippy::await_holding_lock,
    clippy::needless_range_loop,
    clippy::unnecessary_cast
)]

//! Ports of scheduler/scheduler_test.go (service, startup, and assignment tests).

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use mimir_blockbuilder::scheduler::*;
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_common::services::{
    start_and_await_running, stop_and_await_terminated, Service, ServiceContext,
};

async fn start(sched: &BlockBuilderScheduler) {
    start_and_await_running(ServiceContext::background(), sched)
        .await
        .unwrap();
}

async fn stop(sched: &BlockBuilderScheduler) {
    stop_and_await_terminated(ServiceContext::background(), sched)
        .await
        .unwrap();
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestService
#[test]
fn test_service() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(4, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    sched.cfg.write().unwrap().scheduling_interval = mimir_config::GoDuration::from_millis(5);
    sched.cfg.write().unwrap().enqueue_interval = mimir_config::GoDuration::from_millis(5);
    sched.cfg.write().unwrap().startup_observe_time = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().job_lease_expiry = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_secs(60);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(1);
    sched.cfg.write().unwrap().job_size = mimir_config::GoDuration::from_millis(3);
    let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let updates_cb = updates.clone();
    *sched.on_schedule_updated.lock() = Box::new(move || {
        updates_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    mimir_common::block_on_for_tests(async {
        start(&sched).await;
        wait_until(|| sched.observation_complete_locked()).await;
        for i in 0..4i32 {
            for n in 0..(10 * i) {
                let before = updates.load(std::sync::atomic::Ordering::SeqCst);
                wait_until(|| updates.load(std::sync::atomic::Ordering::SeqCst) > before).await;
                produce_async(
                    sched.admin_clients.lock().first().unwrap(),
                    "ingest",
                    i,
                    chrono::Utc::now().timestamp_millis(),
                    format!("value-{i}-{n}").as_bytes(),
                )
                .await;
            }
        }
        wait_until(|| job_count(&sched) > 0).await;
        let (key, spec) = sched.assign_job("w0").unwrap();
        sched.update_job(key, "w0", true, spec.clone()).unwrap();
        eprintln!("before flush");
        sched.flush_offsets_to_kafka().await.unwrap();
        eprintln!("after flush");
        let committed = fetch_committed(
            sched.admin_clients.lock().first().unwrap(),
            &sched.cfg.read().unwrap().consumer_group,
            &sched.cfg.read().unwrap().kafka.topic,
        )
        .await
        .unwrap();
        assert_eq!(committed.get(&spec.partition), Some(&spec.end_offset));
        stop(&sched).await;
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestService_MultiCluster
#[test]
fn test_service_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(4, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().scheduling_interval = mimir_config::GoDuration::from_millis(5);
    sched.cfg.write().unwrap().enqueue_interval = mimir_config::GoDuration::from_millis(5);
    sched.cfg.write().unwrap().startup_observe_time = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().job_lease_expiry = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_secs(60);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(1);
    sched.cfg.write().unwrap().job_size = mimir_config::GoDuration::from_millis(3);
    let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let updates_cb = updates.clone();
    *sched.on_schedule_updated.lock() = Box::new(move || {
        updates_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    mimir_common::block_on_for_tests(async {
        start(&sched).await;
        wait_until(|| sched.observation_complete_locked()).await;
        let counts = [[0, 10, 20, 30], [0, 40, 50, 60], [0, 70, 80, 90]];
        let max_count = 90;
        for n in 0..max_count {
            let before = updates.load(std::sync::atomic::Ordering::SeqCst);
            wait_until(|| updates.load(std::sync::atomic::Ordering::SeqCst) > before).await;
            for (cluster, by_partition) in counts.iter().enumerate() {
                for (partition, count) in by_partition.iter().enumerate() {
                    if n < *count {
                        let clients = sched.admin_clients.lock().clone();
                        produce_async(
                            &clients[cluster],
                            "ingest",
                            partition as i32,
                            chrono::Utc::now().timestamp_millis(),
                            format!("value-{partition}-{n}").as_bytes(),
                        )
                        .await;
                    }
                }
            }
        }
        let mut attempts = 0;
        loop {
            while let Ok((key, spec)) = sched.assign_job("w0") {
                sched.update_job(key, "w0", true, spec).unwrap();
            }
            sched.flush_offsets_to_kafka().await.unwrap();
            let done = counts.iter().enumerate().all(|(cluster, by_partition)| {
                by_partition.iter().enumerate().all(|(partition, count)| {
                    *count == 0
                        || sched
                            .get_partition_state("ingest", partition as i32)
                            .committed_offset(cluster)
                            == *count as i64
                })
            });
            if done {
                break;
            }
            attempts += 1;
            assert!(attempts < 1000, "commits did not converge");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop(&sched).await;
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestServiceStopsCleanlyDuringStartupObservation
#[test]
fn test_service_stops_cleanly_during_startup_observation() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(4, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    sched.cfg.write().unwrap().startup_observe_time = mimir_config::GoDuration::from_hours(1);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_secs(60);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(1);
    mimir_common::block_on_for_tests(async {
        start(&sched).await;
        stop(&sched).await;
        assert!(sched.failure_case().is_none());
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestServiceFailsWhenConsumptionOffsetProbingFails
#[test]
fn test_service_fails_when_consumption_offset_probing_fails() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    set_admin_client(&sched, "127.0.0.1:1");
    sched.cfg.write().unwrap().startup_observe_time = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_secs(60);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(1);
    let ctx = ServiceContext::background();
    mimir_common::block_on_for_tests(async {
        sched.start_async(ctx.clone()).await.unwrap();
        let err = sched.await_terminated_ctx(ctx).await.unwrap_err();
        assert!(err.to_string().contains("fetch committed offsets"), "{err}");
        assert!(sched
            .failure_case()
            .unwrap()
            .to_string()
            .contains("fetch committed offsets"));
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestServiceExitsCleanlyWhenListOffsetsCanceledDuringStartup
#[test]
fn test_service_exits_cleanly_when_list_offsets_canceled_during_startup() {
    // A broker that accepts connections but never answers keeps ListOffsets in flight.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::mem::forget(stream.unwrap());
        }
    });
    let (sched, _reg) = new_test_scheduler(&addr);
    set_admin_client(&sched, &addr);
    sched.cfg.write().unwrap().startup_observe_time = mimir_config::GoDuration::from_millis(10);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_secs(60);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(1);
    mimir_common::block_on_for_tests(async {
        start(&sched).await;
        stop(&sched).await;
        assert!(sched.failure_case().is_none());
    });
    drop(handle);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestStartup
#[test]
fn test_startup() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    init_commits(&sched, 64, &[(0, 1000)]);
    init_commits(&sched, 65, &[(0, 256)]);
    init_commits(&sched, 66, &[(0, 57)]);

    let err = sched.assign_job("w0").unwrap_err();
    assert!(err.to_string().contains("observation period not complete"));

    let j1 = JobSpec {
        topic: "ingest".into(),
        partition: 64,
        start_offset: 1000,
        end_offset: 1100,
        ..Default::default()
    };
    let j2 = JobSpec {
        topic: "ingest".into(),
        partition: 65,
        start_offset: 256,
        end_offset: 300,
        ..Default::default()
    };
    let j3 = JobSpec {
        topic: "ingest".into(),
        partition: 66,
        start_offset: 57,
        end_offset: 100,
        ..Default::default()
    };
    let k1 = JobKey {
        id: "ingest/64/1000".into(),
        epoch: 10,
    };
    let k2 = JobKey {
        id: "ingest/65/256".into(),
        epoch: 11,
    };
    let k3 = JobKey {
        id: "ingest/66/57".into(),
        epoch: 12,
    };

    mimir_common::block_on_for_tests(async {
        sched
            .update_job(k1.clone(), "w0", false, j1.clone())
            .unwrap();
        sched
            .update_job(k2.clone(), "w0", true, j2.clone())
            .unwrap();
        for _ in 0..3 {
            sched
                .update_job(k3.clone(), "w0", false, j3.clone())
                .unwrap();
        }
        sched
            .update_job(k3.clone(), "w0", true, j3.clone())
            .unwrap();
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();

        sched
            .update_job(k1.clone(), "w0", false, j1.clone())
            .unwrap();
        sched
            .update_job(k2.clone(), "w0", true, j2.clone())
            .unwrap();
        sched
            .update_job(k3.clone(), "w0", true, j3.clone())
            .unwrap();
        assert!(job_exists(&sched, &k1.id));

        sched
            .update_job(k1.clone(), "w0", true, j1.clone())
            .unwrap();
        sched
            .update_job(k2.clone(), "w0", true, j2.clone())
            .unwrap();
        sched
            .update_job(k3.clone(), "w0", true, j3.clone())
            .unwrap();
        assert!(is_no_job_available(&sched.assign_job("w0").unwrap_err()));

        jobs(&sched)
            .add(
                "ingest/65/300",
                JobSpec {
                    topic: "ingest".into(),
                    partition: 65,
                    start_offset: 300,
                    end_offset: 400,
                    ..Default::default()
                },
            )
            .unwrap();
        let (key, spec) = sched.assign_job("w0").unwrap();
        assert_ne!(spec, JobSpec::default());
        assert_eq!(key.id, "ingest/65/300");
    });
    require_gaps(&sched.metrics, 0, 0);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestStartup_MultiCluster
#[test]
fn test_startup_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    init_commits(&sched, 64, &[(0, 1000), (1, 5000), (2, 30)]);
    init_commits(&sched, 65, &[(0, 256), (2, 88)]);
    init_commits(&sched, 66, &[(1, 57)]);

    assert!(sched
        .assign_job("w0")
        .unwrap_err()
        .to_string()
        .contains("observation period not complete"));

    let j1 = observed_job(
        10,
        JobSpec {
            topic: "ingest".into(),
            partition: 64,
            offset_ranges: HashMap::from([
                (
                    0,
                    OffsetRange {
                        start_offset: 1000,
                        end_offset: 1100,
                    },
                ),
                (
                    1,
                    OffsetRange {
                        start_offset: 5000,
                        end_offset: 5200,
                    },
                ),
                (
                    2,
                    OffsetRange {
                        start_offset: 30,
                        end_offset: 90,
                    },
                ),
            ]),
            ..Default::default()
        },
    );
    let j2 = observed_job(
        11,
        JobSpec {
            topic: "ingest".into(),
            partition: 65,
            offset_ranges: HashMap::from([
                (
                    0,
                    OffsetRange {
                        start_offset: 256,
                        end_offset: 300,
                    },
                ),
                (
                    2,
                    OffsetRange {
                        start_offset: 88,
                        end_offset: 100,
                    },
                ),
            ]),
            ..Default::default()
        },
    );
    let j3 = observed_job(
        12,
        JobSpec {
            topic: "ingest".into(),
            partition: 66,
            offset_ranges: HashMap::from([(
                1,
                OffsetRange {
                    start_offset: 57,
                    end_offset: 100,
                },
            )]),
            ..Default::default()
        },
    );

    mimir_common::block_on_for_tests(async {
        sched
            .update_job(j1.key.clone(), "w0", false, j1.spec.clone())
            .unwrap();
        sched
            .update_job(j2.key.clone(), "w0", true, j2.spec.clone())
            .unwrap();
        for _ in 0..3 {
            sched
                .update_job(j3.key.clone(), "w0", false, j3.spec.clone())
                .unwrap();
        }
        sched
            .update_job(j3.key.clone(), "w0", true, j3.spec.clone())
            .unwrap();
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();

        sched
            .update_job(j1.key.clone(), "w0", false, j1.spec.clone())
            .unwrap();
        sched
            .update_job(j2.key.clone(), "w0", true, j2.spec.clone())
            .unwrap();
        sched
            .update_job(j3.key.clone(), "w0", true, j3.spec.clone())
            .unwrap();
        assert!(job_exists(&sched, &j1.key.id));

        sched
            .update_job(j1.key.clone(), "w0", true, j1.spec.clone())
            .unwrap();
        sched
            .update_job(j2.key.clone(), "w0", true, j2.spec.clone())
            .unwrap();
        sched
            .update_job(j3.key.clone(), "w0", true, j3.spec.clone())
            .unwrap();

        require_offsets(&sched, 64, &[(0, 1100), (1, 5200), (2, 90)]);
        require_offsets(&sched, 65, &[(0, 300), (2, 100)]);
        require_offsets(&sched, 66, &[(1, 100)]);
        assert!(is_no_job_available(&sched.assign_job("w0").unwrap_err()));
    });
    require_gaps(&sched.metrics, 0, 0);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestStartup_MultiCluster_GapOnOneCluster
#[test]
fn test_startup_multi_cluster_gap_on_one_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);

    let job_a = observed_job(
        10,
        JobSpec {
            topic: "ingest".into(),
            partition: 64,
            offset_ranges: HashMap::from([
                (
                    0,
                    OffsetRange {
                        start_offset: 100,
                        end_offset: 200,
                    },
                ),
                (
                    1,
                    OffsetRange {
                        start_offset: 100,
                        end_offset: 200,
                    },
                ),
            ]),
            ..Default::default()
        },
    );
    let job_b = observed_job(
        11,
        JobSpec {
            topic: "ingest".into(),
            partition: 64,
            offset_ranges: HashMap::from([
                (
                    0,
                    OffsetRange {
                        start_offset: 250,
                        end_offset: 300,
                    },
                ),
                (
                    1,
                    OffsetRange {
                        start_offset: 200,
                        end_offset: 300,
                    },
                ),
            ]),
            ..Default::default()
        },
    );
    let job_c = observed_job(
        12,
        JobSpec {
            topic: "ingest".into(),
            partition: 64,
            offset_ranges: HashMap::from([
                (
                    0,
                    OffsetRange {
                        start_offset: 300,
                        end_offset: 400,
                    },
                ),
                (
                    1,
                    OffsetRange {
                        start_offset: 300,
                        end_offset: 400,
                    },
                ),
            ]),
            ..Default::default()
        },
    );
    mimir_common::block_on_for_tests(async {
        sched
            .update_job(job_a.key.clone(), "w0", false, job_a.spec.clone())
            .unwrap();
        sched
            .update_job(job_b.key.clone(), "w1", false, job_b.spec.clone())
            .unwrap();
        sched
            .update_job(job_c.key.clone(), "w2", false, job_c.spec.clone())
            .unwrap();
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
    });
    assert!(job_exists(&sched, &job_a.key.id), "jobA should be imported");
    assert!(
        !job_exists(&sched, &job_b.key.id),
        "jobB should be skipped due to its gap on cluster 0"
    );
    assert!(
        !job_exists(&sched, &job_c.key.id),
        "jobC should be skipped because it's after the gap"
    );
    let ps = sched.get_partition_state("ingest", 64);
    assert_eq!(ps.planned_offset(0), 200);
    assert_eq!(ps.planned_offset(1), 200);
    assert!(ps.planned_empty(2));
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestStartup_MultiCluster_PartiallyFlushedCommit
#[test]
fn test_startup_multi_cluster_partially_flushed_commit() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched_a, _reg) = must_multi_cluster_scheduler(&addrs);
    init_commits(&sched_a, 0, &[(0, 100), (1, 100), (2, 50)]);

    let job_j = JobSpec {
        topic: "ingest".into(),
        partition: 0,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
            (
                2,
                OffsetRange {
                    start_offset: 50,
                    end_offset: 150,
                },
            ),
        ]),
        ..Default::default()
    };
    let mut key_j = JobKey::default();
    let mut spec_j = JobSpec::default();
    mimir_common::block_on_for_tests(async {
        sched_a
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        sched_a.flush_offsets_to_kafka().await.unwrap();
        add_pending_job(&sched_a, job_j.clone());
        sched_a.enqueue_pending_jobs();
        let (key, spec) = sched_a.assign_job("w0").unwrap();
        assert_eq!(spec, job_j);
        key_j = key;
        spec_j = spec;
        sched_a
            .update_job(key_j.clone(), "w0", true, spec_j.clone())
            .unwrap();
        sched_a.flush_offsets_to_kafka().await.unwrap();
        // Simulate a cluster whose commit failed: restore the old commit on cluster 1.
        let client = sched_a.admin_clients.lock()[1].clone();
        client
            .commit_offset(
                &sched_a.cfg.read().unwrap().consumer_group,
                "ingest",
                0,
                100,
            )
            .await
            .unwrap();

        let (sched_b, _reg_b) = must_multi_cluster_scheduler(&addrs);
        sched_b
            .load_initial_committed_offsets(&ServiceContext::background())
            .await
            .unwrap();
        require_offsets(&sched_b, 0, &[(0, 200), (1, 100), (2, 150)]);

        let mut complete = observed_job(key_j.epoch, job_j.clone());
        complete.complete = true;
        sched_b
            .update_job(complete.key.clone(), "w0", true, complete.spec.clone())
            .unwrap();
        let job_k = observed_job(
            key_j.epoch + 1,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                offset_ranges: HashMap::from([
                    (
                        0,
                        OffsetRange {
                            start_offset: 200,
                            end_offset: 300,
                        },
                    ),
                    (
                        1,
                        OffsetRange {
                            start_offset: 200,
                            end_offset: 300,
                        },
                    ),
                    (
                        2,
                        OffsetRange {
                            start_offset: 150,
                            end_offset: 250,
                        },
                    ),
                ]),
                ..Default::default()
            },
        );
        sched_b
            .update_job(job_k.key.clone(), "w1", false, job_k.spec.clone())
            .unwrap();
        sched_b
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        assert!(!job_exists(&sched_b, &key_j.id));
        assert!(!job_exists(&sched_b, &job_k.key.id));
        let p_b = sched_b.get_partition_state("ingest", 0);
        assert_eq!(p_b.planned_offset(0), 200);
        assert_eq!(p_b.planned_offset(1), 100);
        assert_eq!(p_b.planned_offset(2), 150);
        require_offsets(&sched_b, 0, &[(0, 200), (1, 100), (2, 150)]);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestCompleteObservationMode_ResumesFromImportedPlan
#[test]
fn test_complete_observation_mode_resumes_from_imported_plan() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    sched.cfg.write().unwrap().job_size = mimir_config::GoDuration::from_hours(1);
    sched.cfg.write().unwrap().max_scan_age = mimir_config::GoDuration::from_hours(24);
    sched.cfg.write().unwrap().lookback_on_no_commit = mimir_config::GoDuration::from_hours(24);

    let record_time = chrono::Utc::now() - chrono::Duration::hours(2);
    mimir_common::block_on_for_tests(async {
        for (cluster, client) in sched.admin_clients.lock().iter().enumerate() {
            for _ in 0..[10, 8, 6][cluster] {
                produce_async(
                    client,
                    "ingest",
                    0,
                    record_time.timestamp_millis(),
                    b"value",
                )
                .await;
            }
        }
        let observed = observed_job(
            10,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                offset_ranges: HashMap::from([
                    (
                        0,
                        OffsetRange {
                            start_offset: 0,
                            end_offset: 10,
                        },
                    ),
                    (
                        1,
                        OffsetRange {
                            start_offset: 0,
                            end_offset: 5,
                        },
                    ),
                ]),
                ..Default::default()
            },
        );
        sched
            .update_job(observed.key.clone(), "w0", false, observed.spec.clone())
            .unwrap();
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        sched.enqueue_pending_jobs();

        assert!(job_exists(&sched, &observed.key.id));
        let new_spec = job_spec(&sched, "ingest/0/1:5-2:0").unwrap();
        assert_eq!(
            new_spec.offset_ranges,
            HashMap::from([
                (
                    1,
                    OffsetRange {
                        start_offset: 5,
                        end_offset: 8
                    }
                ),
                (
                    2,
                    OffsetRange {
                        start_offset: 0,
                        end_offset: 6
                    }
                ),
            ])
        );
        assert_eq!(job_count(&sched), 2);
        let ps = sched.get_partition_state("ingest", 0);
        assert_eq!(ps.planned_offset(0), 10);
        assert_eq!(ps.planned_offset(1), 8);
        assert_eq!(ps.planned_offset(2), 6);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestAssignJobSkipsObsoleteOffsets
#[test]
fn test_assign_job_skips_obsolete_offsets() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let s1 = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        start_offset: 256,
        end_offset: 9111,
        ..Default::default()
    };
    let s2 = JobSpec {
        topic: "ingest".into(),
        partition: 2,
        start_offset: 50,
        end_offset: 128,
        ..Default::default()
    };
    let s3 = JobSpec {
        topic: "ingest".into(),
        partition: 2,
        start_offset: 700,
        end_offset: 900,
        ..Default::default()
    };
    let jobs = jobs(&sched);
    jobs.add("ingest/1/256", s1.clone()).unwrap();
    jobs.add("ingest/2/50", s2.clone()).unwrap();
    jobs.add("ingest/2/700", s3.clone()).unwrap();
    assert_eq!(jobs.count(), 3);
    init_commits(&sched, 1, &[(0, 256)]);
    init_commits(&sched, 2, &[(0, 500)]);
    assert_eq!(jobs.count(), 3);

    let mut assigned = Vec::new();
    while let Ok((_, spec)) = sched.assign_job("big-time-worker-64") {
        assigned.push(spec);
    }
    assigned.sort_by_key(|spec| (spec.partition, spec.start_offset));
    let mut expected = vec![s1, s3];
    expected.sort_by_key(|spec| (spec.partition, spec.start_offset));
    assert_eq!(assigned, expected);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestAssignJobSkipsObsoleteOffsets_PriorScheduler
#[test]
fn test_assign_job_skips_obsolete_offsets_prior_scheduler() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let s1 = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        start_offset: 256,
        end_offset: 9111,
        ..Default::default()
    };
    jobs(&sched).add("ingest/1/256", s1.clone()).unwrap();
    assert_eq!(job_count(&sched), 1);
    init_commits(&sched, 1, &[(0, 5000)]);
    assert_eq!(job_count(&sched), 1);
    let assigned = assign_all_jobs(&sched, "big-time-worker-64");
    assert_eq!(assigned, vec![s1]);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestAssignJobSkipsObsoleteOffsets_MultiCluster
#[test]
fn test_assign_job_skips_obsolete_offsets_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();

    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let s1 = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 300,
                    end_offset: 400,
                },
            ),
            (
                2,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 600,
                },
            ),
        ]),
        ..Default::default()
    };
    jobs(&sched).add(&job_id_for_spec(true, &s1), s1).unwrap();
    init_commits(&sched, 1, &[(0, 200), (1, 400), (2, 600)]);
    assert!(assign_all_jobs(&sched, "w0").is_empty());

    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    sched.cfg.write().unwrap().max_jobs_per_partition = 0;
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let s2 = JobSpec {
        topic: "ingest".into(),
        partition: 2,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 300,
                    end_offset: 400,
                },
            ),
            (
                2,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 600,
                },
            ),
        ]),
        ..Default::default()
    };
    jobs(&sched).add(&job_id_for_spec(true, &s2), s2).unwrap();
    init_commits(&sched, 2, &[(0, 200), (1, 300), (2, 500)]);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = sched.assign_job("w0");
    }));
    assert!(result.is_err());
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateJobPanicsOnPartiallyConsumed_MultiCluster
#[test]
fn test_update_job_panics_on_partially_consumed_multi_cluster() {
    let brokers: Vec<_> = (0..3)
        .map(|_| SpawnedKfakeBroker::spawn(&kfake_request(3, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 2,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 200,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 300,
                    end_offset: 400,
                },
            ),
            (
                2,
                OffsetRange {
                    start_offset: 500,
                    end_offset: 600,
                },
            ),
        ]),
        ..Default::default()
    };
    init_commits(&sched, 2, &[(0, 200), (1, 300), (2, 500)]);
    let key = JobKey {
        id: job_id_for_spec(true, &spec),
        epoch: 0,
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = sched.update_job(key, "w0", false, spec);
    }));
    assert!(result.is_err());
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestObservations
#[test]
fn test_observations() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(10, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    init_commits(&sched, 1, &[(0, 5000)]);
    init_commits(&sched, 2, &[(0, 800)]);
    init_commits(&sched, 3, &[(0, 974)]);
    init_commits(&sched, 4, &[(0, 500)]);
    init_commits(&sched, 5, &[(0, 12000)]);
    init_commits(&sched, 8, &[(0, 1000)]);
    init_commits(&sched, 9, &[(0, 1000)]);

    sched.reset_jobs_for_test(Duration::from_secs(988 * 3600), 2);
    sched.finalize_observations();
    assert_eq!(job_count(&sched), 0, "No observations, no jobs");

    #[derive(Clone)]
    struct Obs {
        key: JobKey,
        spec: JobSpec,
        worker: &'static str,
        complete: bool,
        startup_err: Option<&'static str>,
        normal_err: Option<&'static str>,
    }
    let mut client_data: Vec<Obs> = Vec::new();
    let mut mk = |complete,
                  worker,
                  partition,
                  id: &'static str,
                  epoch,
                  start,
                  end,
                  startup_err,
                  normal_err| {
        client_data.push(Obs {
            key: JobKey {
                id: id.into(),
                epoch,
            },
            spec: JobSpec {
                topic: "ingest".into(),
                partition,
                start_offset: start,
                end_offset: end,
                ..Default::default()
            },
            worker,
            complete,
            startup_err,
            normal_err,
        });
    };
    mk(false, "w0", 1, "ingest/1/5000", 10, 5000, 6000, None, None);
    mk(true, "w0", 2, "ingest/2/400", 3, 400, 800, None, None);
    mk(true, "w0", 2, "ingest/2/800", 4, 800, 1000, None, None);
    mk(true, "w0", 2, "ingest/2/1000", 5, 1000, 1200, None, None);
    mk(true, "w0", 2, "ingest/2/1200", 11, 1200, 1400, None, None);
    mk(false, "w0", 2, "ingest/2/1400", 12, 1400, 1600, None, None);
    mk(true, "w0", 4, "ingest/4/500", 15, 500, 600, None, None);
    mk(true, "w1", 4, "ingest/4/600", 16, 600, 700, None, None);
    mk(true, "w2", 4, "ingest/4/700", 17, 700, 800, None, None);
    mk(true, "w3", 4, "ingest/4/800", 18, 800, 900, None, None);
    mk(
        true,
        "w99",
        4,
        "ingest/4/600",
        6,
        600,
        700,
        Some("maybe"),
        Some("maybe"),
    );
    mk(
        false,
        "w100",
        5,
        "ingest/5/12000",
        30,
        12000,
        13000,
        Some("maybe"),
        Some("bad epoch"),
    );
    mk(
        false,
        "w101",
        5,
        "ingest/5/12000",
        31,
        12000,
        13000,
        Some("maybe"),
        Some("bad epoch"),
    );
    mk(
        false,
        "w102",
        5,
        "ingest/5/12000",
        32,
        12000,
        13000,
        Some("maybe"),
        Some("bad epoch"),
    );
    mk(
        false,
        "w103",
        5,
        "ingest/5/12000",
        33,
        12000,
        13000,
        Some("maybe"),
        Some("bad epoch"),
    );
    mk(
        false,
        "w104",
        5,
        "ingest/5/12000",
        34,
        12000,
        13000,
        None,
        None,
    );
    mk(true, "w0", 6, "ingest/6/500", 48, 500, 600, None, None);
    mk(
        false,
        "w1",
        7,
        "ingest/7/92874",
        52,
        92874,
        93874,
        None,
        None,
    );
    mk(true, "w0", 8, "ingest/8/1000", 53, 1000, 1100, None, None);
    mk(true, "w1", 8, "ingest/8/1100", 54, 1100, 1200, None, None);
    mk(true, "w2", 8, "ingest/8/1200", 55, 1200, 1300, None, None);
    mk(true, "w4", 8, "ingest/8/1400", 57, 1400, 1500, None, None);
    mk(true, "w5", 8, "ingest/8/1500", 58, 1500, 1600, None, None);
    mk(true, "w6", 8, "ingest/8/1600", 59, 1600, 1700, None, None);
    mk(true, "w0", 9, "ingest/9/1000", 60, 1000, 1100, None, None);
    mk(true, "w1", 9, "ingest/9/1100", 61, 1100, 1200, None, None);
    mk(true, "w2", 9, "ingest/9/1200", 62, 1200, 1300, None, None);
    mk(
        false,
        "w4",
        9,
        "ingest/9/1400",
        64,
        1400,
        1500,
        None,
        Some("job not found"),
    );

    let verify_commits = |sched: &BlockBuilderScheduler| {
        require_offsets(sched, 1, &[(0, 5000)]);
        require_offsets(sched, 2, &[(0, 1400)]);
        require_offsets(sched, 3, &[(0, 974)]);
        require_offsets(sched, 4, &[(0, 900)]);
        require_offsets(sched, 5, &[(0, 12000)]);
        require_offsets(sched, 6, &[(0, 600)]);
        require_offsets(sched, 7, &[]);
        require_offsets(sched, 8, &[(0, 1300)]);
        require_offsets(sched, 9, &[(0, 1300)]);
    };

    let send_updates = |sched: &BlockBuilderScheduler| {
        for i in 0..10 {
            let mut data = client_data.clone();
            let mut seed = i as u64;
            for j in (1..data.len()).rev() {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                data.swap(j, (seed as usize) % (j + 1));
            }
            for c in data {
                let err = sched.update_job(c.key, c.worker, c.complete, c.spec);
                let expected = if sched.observation_complete_locked() {
                    c.normal_err
                } else {
                    c.startup_err
                };
                match expected {
                    Some("maybe") => {
                        assert!(
                            err.is_ok() || err.as_ref().is_err_and(|e| e.contains("bad epoch"))
                        );
                    }
                    Some(msg) => assert!(err.as_ref().is_err_and(|e| e.contains(msg))),
                    None => assert!(err.is_ok()),
                }
            }
        }
    };

    send_updates(&sched);
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        verify_commits(&sched);
        let offs = sched
            .init_single_cluster_consumption_offsets(
                &ServiceContext::background(),
                0,
                sched.admin_clients.lock().first().unwrap(),
                "ingest",
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let mut expected = vec![
            partition_offsets(0, 0, 0, 0),
            partition_offsets(1, 0, 6000, 0),
            partition_offsets(2, 0, 1600, 0),
            partition_offsets(3, 0, 974, 0),
            partition_offsets(4, 0, 900, 0),
            partition_offsets(5, 0, 13000, 0),
            partition_offsets(6, 0, 600, 0),
            partition_offsets(7, 0, 93874, 0),
            partition_offsets(8, 0, 1300, 0),
            partition_offsets(9, 0, 1300, 0),
        ];
        expected.sort_by_key(|po| po.partition);
        let mut actual: Vec<_> = offs
            .into_iter()
            .map(|po| partition_offsets(po.partition, 0, po.resume, 0))
            .collect();
        actual.sort_by_key(|po| po.partition);
        assert_eq!(actual, expected);
        assert_eq!(job_count(&sched), 4);
        assert_eq!(
            sched.metrics.startup_jobs_skipped.get(),
            4.0,
            "3 jobs after ingest/8's gap and 1 after ingest/9's"
        );
        send_updates(&sched);
        verify_commits(&sched);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestOffsetMovement
#[test]
fn test_offset_movement() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    init_commits(&sched, 1, &[(0, 5000)]);
    mimir_common::block_on_for_tests(complete_observation(&sched));
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        start_offset: 5000,
        end_offset: 6000,
        ..Default::default()
    };
    let jobs = jobs(&sched);
    jobs.add("ingest/1/5524", spec.clone()).unwrap();
    sched.with_partition_state("ingest", 1, |ps| {
        ps.add_planned_job("ingest/1/5524", spec.clone())
    });
    let (key, _) = jobs.assign("w0").unwrap();
    sched
        .update_job(key.clone(), "w0", false, spec.clone())
        .unwrap();
    require_offsets(&sched, 1, &[(0, 5000)]);
    sched
        .update_job(key.clone(), "w0", true, spec.clone())
        .unwrap();
    require_offsets(&sched, 1, &[(0, 6000)]);
    sched.update_job(key, "w0", true, spec).unwrap();
    require_offsets(&sched, 1, &[(0, 6000)]);
    sched.with_partition_state("ingest", 1, |ps| {
        ps.offsets[0].committed.advance(
            "ancient_job",
            OffsetRange {
                start_offset: 1000,
                end_offset: 2000,
            },
        );
    });
    require_offsets(&sched, 1, &[(0, 6000)]);
    sched.with_partition_state("ingest", 2, |ps| {
        ps.offsets[0].committed.advance(
            "ancient_job2",
            OffsetRange {
                start_offset: 6000,
                end_offset: 6222,
            },
        );
    });
    require_offsets(&sched, 2, &[(0, 6222)]);
}
