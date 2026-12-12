#![allow(
    clippy::await_holding_lock,
    clippy::needless_range_loop,
    clippy::unnecessary_cast
)]

//! Ports of scheduler/scheduler_test.go (flush, load, populate, update schedule).

mod common;

use std::collections::HashMap;

use chrono::{TimeZone, Utc};
use common::*;
use mimir_blockbuilder::scheduler::*;
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_common::services::ServiceContext;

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

fn multi_sched(
    partitions: i32,
    clusters: usize,
) -> (
    std::sync::Arc<BlockBuilderScheduler>,
    Vec<common::SpawnedKfakeBroker>,
) {
    let brokers: Vec<_> = (0..clusters)
        .map(|_| common::SpawnedKfakeBroker::spawn(&kfake_request(partitions, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _) = must_multi_cluster_scheduler(&addrs);
    (sched, brokers)
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestKafkaFlush
#[test]
fn test_kafka_flush() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(4, vec![]));
    let (sched, reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        sched.flush_offsets_to_kafka().await.unwrap();
        let committed = fetch_committed(
            sched.admin_clients.lock().first().unwrap(),
            &sched.cfg.read().unwrap().consumer_group,
            &sched.cfg.read().unwrap().kafka.topic,
        )
        .await
        .unwrap();
        assert!(committed.is_empty());
    });

    sched.with_partition_state("ingest", 1, |ps| ps.init_commit(0, 2000));
    mimir_common::block_on_for_tests(async {
        sched.flush_offsets_to_kafka().await.unwrap();
        let committed = fetch_committed(
            sched.admin_clients.lock().first().unwrap(),
            &sched.cfg.read().unwrap().consumer_group,
            &sched.cfg.read().unwrap().kafka.topic,
        )
        .await
        .unwrap();
        assert_eq!(committed.get(&1), Some(&2000));
    });

    sched.with_partition_state("ingest", 2, |ps| ps.init_commit(0, 65535));
    sched.with_partition_state("ingest", 1, |ps| ps.init_commit(0, 4000));
    mimir_common::block_on_for_tests(async {
        sched.flush_offsets_to_kafka().await.unwrap();
        let committed = fetch_committed(
            sched.admin_clients.lock().first().unwrap(),
            &sched.cfg.read().unwrap().consumer_group,
            &sched.cfg.read().unwrap().kafka.topic,
        )
        .await
        .unwrap();
        assert_eq!(committed.get(&1), Some(&4000));
        assert_eq!(committed.get(&2), Some(&65535));
    });
    assert_eq!(
        metric_line(
            &reg,
            "cortex_blockbuilder_scheduler_partition_committed_offset",
            &[("partition", "1")]
        ),
        Some(4000.0)
    );
    assert_eq!(
        metric_line(
            &reg,
            "cortex_blockbuilder_scheduler_partition_committed_offset",
            &[("partition", "2")]
        ),
        Some(65535.0)
    );
    assert_eq!(
        metric_line(
            &reg,
            "cortex_blockbuilder_scheduler_partition_planned_offset",
            &[("partition", "1")]
        ),
        Some(4000.0)
    );
    assert_eq!(
        metric_line(
            &reg,
            "cortex_blockbuilder_scheduler_partition_planned_offset",
            &[("partition", "2")]
        ),
        Some(65535.0)
    );
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestKafkaFlush_MultiCluster
#[test]
fn test_kafka_flush_multi_cluster() {
    let (sched, _brokers) = multi_sched(3, 3);
    init_commits(&sched, 0, &[(0, 100), (1, 900), (2, 300)]);
    init_commits(&sched, 1, &[(0, 55)]);
    init_commits(&sched, 2, &[(2, 77)]);
    mimir_common::block_on_for_tests(async {
        sched.flush_offsets_to_kafka().await.unwrap();
    });
    for (cluster, expected) in [
        (0, vec![(0, 100), (1, 55)]),
        (1, vec![(0, 900)]),
        (2, vec![(0, 300), (2, 77)]),
    ] {
        let client = sched.admin_clients.lock()[cluster].clone();
        let committed = mimir_common::block_on_for_tests(fetch_committed(
            &client,
            &sched.cfg.read().unwrap().consumer_group,
            "ingest",
        ))
        .unwrap();
        for (partition, offset) in expected {
            assert_eq!(
                committed.get(&partition),
                Some(&offset),
                "cluster {cluster}"
            );
        }
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestKafkaFlush_MultiCluster_ClustersFailToCommit
#[test]
fn test_kafka_flush_multi_cluster_clusters_fail_to_commit() {
    let (sched, _brokers) = multi_sched(3, 3);
    sched.admin_clients.lock()[1] = kafka_client("127.0.0.1:1");
    init_commits(&sched, 0, &[(0, 100), (1, 900), (2, 300)]);
    init_commits(&sched, 1, &[(0, 55)]);
    init_commits(&sched, 2, &[(1, 66), (2, 77)]);
    let err = mimir_common::block_on_for_tests(sched.flush_offsets_to_kafka()).unwrap_err();
    assert!(err.contains("write compartment 1"), "{err}");
    assert!(!err.contains("write compartment 0"), "{err}");
    assert!(!err.contains("write compartment 2"), "{err}");

    let committed = mimir_common::block_on_for_tests(fetch_committed(
        &sched.admin_clients.lock()[0],
        &sched.cfg.read().unwrap().consumer_group,
        "ingest",
    ))
    .unwrap();
    assert_eq!(committed.get(&0), Some(&100));
    assert_eq!(committed.get(&1), Some(&55));
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule
#[test]
fn test_update_schedule() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(4, vec![]));
    let (sched, reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        let client = sched.admin_clients.lock()[0].clone();
        client
            .produce(
                "ingest",
                0,
                mimir_storage::ingest::KafkaCompression::None,
                vec![mimir_storage::ingest::ProduceRecord {
                    key: None,
                    value: Some(bytes::Bytes::from_static(b"initial value")),
                    headers: vec![],
                    timestamp_ms: Some(1),
                }],
            )
            .await
            .unwrap();
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        for i in 0..4i32 {
            for n in 0..i {
                client
                    .produce(
                        "ingest",
                        i,
                        mimir_storage::ingest::KafkaCompression::None,
                        vec![mimir_storage::ingest::ProduceRecord {
                            key: None,
                            value: Some(bytes::Bytes::from(format!("value-{i}-{n}"))),
                            headers: vec![],
                            timestamp_ms: Some(1),
                        }],
                    )
                    .await
                    .unwrap();
            }
        }
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
    });
    assert_eq!(
        metric_line(
            &reg,
            "cortex_blockbuilder_scheduler_partition_start_offset",
            &[("partition", "0")]
        ),
        Some(0.0)
    );
    for p in 0..4 {
        let expected = if p == 0 { 1.0 } else { p as f64 };
        assert_eq!(
            metric_line(
                &reg,
                "cortex_blockbuilder_scheduler_partition_end_offset",
                &[("partition", &p.to_string())]
            ),
            Some(expected)
        );
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_ProbeFailure
#[test]
fn test_update_schedule_probe_failure() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        for _ in 0..3 {
            produce_async(
                sched.admin_clients.lock().first().unwrap(),
                "ingest",
                0,
                chrono::Utc::now().timestamp_millis(),
                b"v",
            )
            .await;
        }
        sched.admin_clients.lock()[0] = kafka_client("127.0.0.1:1");
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let ps = sched.get_partition_state("ingest", 0);
        assert_eq!(ps.offsets[0].end_offset, 0);
        assert!(ps.pending_jobs.is_empty());
        sched.admin_clients.lock()[0] = kafka_client(broker.broker_addr());
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let ps = sched.get_partition_state("ingest", 0);
        assert_eq!(ps.offsets[0].end_offset, 3);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_PartitionAddedWhileRunning
#[test]
fn test_update_schedule_partition_added_while_running() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    let broker2 = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        // Simulate a partition added to the topic while running: switch to a broker
        // whose "ingest" topic has an additional partition.
        sched.admin_clients.lock()[0] = kafka_client(broker2.broker_addr());
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let client = sched.admin_clients.lock()[0].clone();
        produce_async(
            &client,
            "ingest",
            1,
            chrono::Utc::now().timestamp_millis(),
            b"value",
        )
        .await;
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        require_jobs_coverage(&sched, 1, 0, 1);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_MultiCluster_PartitionAddedWhileRunning
#[test]
fn test_update_schedule_multi_cluster_partition_added_while_running() {
    // Cluster 0 hosts partitions 0 and 1; cluster 1 hosts only partition 0.
    let broker0 = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let broker1 = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let addrs = vec![
        broker0.broker_addr().to_string(),
        broker1.broker_addr().to_string(),
    ];
    let (sched, _) = must_multi_cluster_scheduler(&addrs);
    mimir_common::block_on_for_tests(async {
        let client0 = sched.admin_clients.lock()[0].clone();
        produce_async(
            &client0,
            "ingest",
            1,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
        produce_async(
            &client0,
            "ingest",
            1,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();

        // Add partition 1 on cluster 1 (simulate CreatePartitions + produce).
        let broker1b = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
        sched.admin_clients.lock()[1] = kafka_client(broker1b.broker_addr());
        let client1 = sched.admin_clients.lock()[1].clone();
        produce_async(
            &client1,
            "ingest",
            1,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
        let err = sched.update_schedule(&ServiceContext::background()).await;
        assert!(err.is_err());
        assert!(err.unwrap_err().contains("write compartment 1"));
        let ps = sched.get_partition_state("ingest", 1);
        assert!(!ps.start_offset_empty(0));
        assert!(ps.start_offset_empty(1));
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_StartupProbeFailed
#[test]
fn test_update_schedule_startup_probe_failed() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    let finder = std::sync::Arc::new(MockOffsetFinder::with_error("probe failed"));
    mimir_common::block_on_for_tests(async {
        produce_async(
            sched.admin_clients.lock().first().unwrap(),
            "ingest",
            0,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
        produce_async(
            sched.admin_clients.lock().first().unwrap(),
            "ingest",
            0,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
        produce_async(
            sched.admin_clients.lock().first().unwrap(),
            "ingest",
            0,
            chrono::Utc::now().timestamp_millis(),
            b"v",
        )
        .await;
    });
    let mut offsets = HashMap::new();
    offsets.insert(0, vec![Some(partition_offsets(0, 0, 0, 3))]);
    run_populate_initial_jobs(&sched, finder, offsets);
    let err =
        mimir_common::block_on_for_tests(sched.update_schedule(&ServiceContext::background()))
            .unwrap_err();
    assert!(err.contains("partition not initialized"), "{err}");
    assert!(sched.get_partition_state("ingest", 0).start_offset_empty(0));
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_MultiCluster
#[test]
fn test_update_schedule_multi_cluster() {
    let (sched, _brokers) = multi_sched(3, 3);
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        let counts = [[3, 1, 4], [5, 9, 2], [6, 7, 8]];
        for (c, by_partition) in counts.iter().enumerate() {
            let client = sched.admin_clients.lock()[c].clone();
            for (p, n) in by_partition.iter().enumerate() {
                for _ in 0..*n {
                    produce_async(
                        &client,
                        "ingest",
                        p as i32,
                        chrono::Utc::now().timestamp_millis(),
                        b"v",
                    )
                    .await;
                }
            }
        }
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
    });
    let expected = [[3, 5, 6], [1, 9, 7], [4, 2, 8]];
    for p in 0..3 {
        let ps = sched.get_partition_state("ingest", p as i32);
        for c in 0..3 {
            assert_eq!(ps.offsets[c].end_offset, expected[p][c], "p{p} c{c}");
        }
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_MultiCluster_OneClusterProbeFails
#[test]
fn test_update_schedule_multi_cluster_one_cluster_probe_fails() {
    let (sched, brokers) = multi_sched(3, 3);
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        let rounds = [
            [[3, 1, 4], [5, 9, 2], [6, 7, 8]],
            [[10, 20, 30], [40, 50, 60], [70, 80, 90]],
        ];
        for round in 0..2 {
            for (c, by_partition) in rounds[round].iter().enumerate() {
                let client = sched.admin_clients.lock()[c].clone();
                for (p, n) in by_partition.iter().enumerate() {
                    for _ in 0..*n {
                        produce_async(
                            &client,
                            "ingest",
                            p as i32,
                            chrono::Utc::now().timestamp_millis(),
                            b"v",
                        )
                        .await;
                    }
                }
            }
            if round == 0 {
                sched
                    .update_schedule(&ServiceContext::background())
                    .await
                    .unwrap();
            }
        }
        for p in 0..3 {
            let mut states = sched.partition_states.lock();
            if let Some(ps) = states.get_mut(&p) {
                ps.job_bucket = ps.job_bucket.map(|b| b - chrono::Duration::hours(2));
            }
        }
        sched.admin_clients.lock()[1] = kafka_client("127.0.0.1:1");
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let expected = [[13, 5, 76], [21, 9, 87], [34, 2, 98]];
        for p in 0..3 {
            let ps = sched.get_partition_state("ingest", p as i32);
            for c in 0..3 {
                assert_eq!(ps.offsets[c].end_offset, expected[p][c], "p{p} c{c}");
            }
        }
        let expected_ranges = [
            vec![(0, 0, 13), (1, 0, 5), (2, 0, 76)],
            vec![(0, 0, 21), (1, 0, 9), (2, 0, 87)],
            vec![(0, 0, 34), (1, 0, 2), (2, 0, 98)],
        ];
        for p in 0..3 {
            let ps = sched.get_partition_state("ingest", p as i32);
            assert_eq!(ps.pending_jobs.len(), 1);
            let mut got: Vec<(i32, i64, i64)> = ps.pending_jobs[0]
                .offset_ranges
                .iter()
                .map(|(c, r)| (*c, r.start_offset, r.end_offset))
                .collect();
            got.sort();
            assert_eq!(got, expected_ranges[p]);
        }
        sched.admin_clients.lock()[1] = kafka_client(brokers[1].broker_addr());
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let expected = [[13, 45, 76], [21, 59, 87], [34, 62, 98]];
        for p in 0..3 {
            let ps = sched.get_partition_state("ingest", p as i32);
            for c in 0..3 {
                assert_eq!(ps.offsets[c].end_offset, expected[p][c], "p{p} c{c}");
            }
        }
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateSchedule_MultiCluster_AllClusterProbesFail
#[test]
fn test_update_schedule_multi_cluster_all_cluster_probes_fail() {
    let (sched, brokers) = multi_sched(3, 3);
    mimir_common::block_on_for_tests(async {
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        let counts = [[3, 1, 4], [5, 9, 2], [6, 7, 8]];
        for (c, by_partition) in counts.iter().enumerate() {
            let client = sched.admin_clients.lock()[c].clone();
            for (p, n) in by_partition.iter().enumerate() {
                for _ in 0..*n {
                    produce_async(
                        &client,
                        "ingest",
                        p as i32,
                        chrono::Utc::now().timestamp_millis(),
                        b"v",
                    )
                    .await;
                }
            }
        }
        for c in 0..3 {
            sched.admin_clients.lock()[c] = kafka_client("127.0.0.1:1");
        }
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        for p in 0..3 {
            let ps = sched.get_partition_state("ingest", p as i32);
            for c in 0..3 {
                assert_eq!(ps.offsets[c].end_offset, 0);
            }
            assert!(ps.pending_jobs.is_empty());
        }
        for c in 0..3 {
            sched.admin_clients.lock()[c] = kafka_client(brokers[c].broker_addr());
        }
        sched
            .update_schedule(&ServiceContext::background())
            .await
            .unwrap();
        let expected = [[3, 5, 6], [1, 9, 7], [4, 2, 8]];
        for p in 0..3 {
            let ps = sched.get_partition_state("ingest", p as i32);
            for c in 0..3 {
                assert_eq!(ps.offsets[c].end_offset, expected[p][c]);
            }
        }
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestPopulateInitialJobs_MultiCluster
#[test]
fn test_populate_initial_jobs_multi_cluster() {
    let (sched, _brokers) = multi_sched(3, 3);
    let record_time = Utc.with_ymd_and_hms(2025, 3, 1, 10, 30, 0).unwrap();
    let ranges: HashMap<i32, HashMap<i32, OffsetRange>> = HashMap::from([
        (
            0,
            HashMap::from([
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
                        start_offset: 500,
                        end_offset: 700,
                    },
                ),
                (
                    2,
                    OffsetRange {
                        start_offset: 900,
                        end_offset: 910,
                    },
                ),
            ]),
        ),
        (
            1,
            HashMap::from([
                (
                    1,
                    OffsetRange {
                        start_offset: 710,
                        end_offset: 720,
                    },
                ),
                (
                    2,
                    OffsetRange {
                        start_offset: 920,
                        end_offset: 930,
                    },
                ),
            ]),
        ),
        (
            2,
            HashMap::from([(
                2,
                OffsetRange {
                    start_offset: 940,
                    end_offset: 950,
                },
            )]),
        ),
    ]);
    let (offsets_by_partition, stores) = build_populate_inputs(3, record_time, ranges.clone());
    let scanner = new_offset_scanner(
        stores,
        "ingest".into(),
        Utc.with_ymd_and_hms(2025, 3, 1, 11, 0, 0).unwrap(),
        std::time::Duration::from_secs(3600),
        std::time::Duration::from_secs(3600),
        sched.metrics.probe_record_time_delta.clone(),
    );
    mimir_common::block_on_for_tests(async {
        sched
            .populate_initial_jobs(
                &ServiceContext::background(),
                &offsets_by_partition,
                &scanner,
            )
            .await;
    });
    for (partition, expected) in ranges {
        let ps = sched.get_partition_state("ingest", partition);
        assert_eq!(ps.pending_jobs.len(), 1, "partition {partition}");
        assert_eq!(
            ps.pending_jobs[0].offset_ranges, expected,
            "partition {partition}"
        );
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestInitConsumptionOffsets_PartitionOnSubsetOfClusters
#[test]
fn test_init_consumption_offsets_partition_on_subset_of_clusters() {
    let brokers: Vec<_> = [3, 1, 2]
        .into_iter()
        .map(|partitions| SpawnedKfakeBroker::spawn(&kfake_request(partitions, vec![])))
        .collect();
    let addrs: Vec<String> = brokers
        .iter()
        .map(|b| b.broker_addr().to_string())
        .collect();
    let (sched, _reg) = must_multi_cluster_scheduler(&addrs);
    mimir_common::block_on_for_tests(async {
        let c0 = sched.admin_clients.lock()[0].clone();
        let c1 = sched.admin_clients.lock()[1].clone();
        let c2 = sched.admin_clients.lock()[2].clone();
        for (client, partitions) in [(&c0, 3), (&c1, 1), (&c2, 2)] {
            for p in 0..partitions {
                produce_async(
                    client,
                    "ingest",
                    p,
                    chrono::Utc::now().timestamp_millis(),
                    b"v",
                )
                .await;
            }
        }
        let offs = sched
            .init_consumption_offsets(
                &ServiceContext::background(),
                chrono::Utc::now() - chrono::Duration::minutes(1),
            )
            .await
            .unwrap();
        assert_eq!(offs.len(), 3);
        assert_eq!(offs[&0].len(), 3);
        assert!(offs[&1][0].is_some());
        assert!(offs[&1][1].is_none());
        assert!(offs[&1][2].is_some());
        assert!(offs[&2][0].is_some());
        assert!(offs[&2][1].is_none());
        assert!(offs[&2][2].is_none());
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestLoadInitialCommittedOffsets
#[test]
fn test_load_initial_committed_offsets() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(3, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        let client = sched.admin_clients.lock()[0].clone();
        client.create_topics(&["other-topic"], 1, 1).await.unwrap();
        let group = sched.cfg.read().unwrap().consumer_group.clone();
        commit_offset(&client, &group, "ingest", 0, 42).await;
        commit_offset(&client, &group, "ingest", 1, 64).await;
        commit_offset(&client, &group, "other-topic", 0, 99).await;
        sched
            .load_initial_committed_offsets(&ServiceContext::background())
            .await
            .unwrap();
    });
    require_offsets(&sched, 0, &[(0, 42)]);
    require_offsets(&sched, 1, &[(0, 64)]);
    assert_eq!(sched.partition_states.lock().len(), 2);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestLoadInitialCommittedOffsets_MultiCluster
#[test]
fn test_load_initial_committed_offsets_multi_cluster() {
    let (sched, _brokers) = multi_sched(3, 3);
    mimir_common::block_on_for_tests(async {
        let group = sched.cfg.read().unwrap().consumer_group.clone();
        for (cluster, offsets) in [
            (0, vec![(0, 42), (1, 64), (2, 11)]),
            (1, vec![(0, 1000), (1, 7)]),
            (2, vec![(0, 5), (2, 88)]),
        ] {
            let client = sched.admin_clients.lock()[cluster].clone();
            for (partition, offset) in offsets {
                commit_offset(&client, &group, "ingest", partition, offset).await;
            }
        }
        let client1 = sched.admin_clients.lock()[1].clone();
        client1.create_topics(&["other-topic"], 1, 1).await.unwrap();
        commit_offset(&client1, &group, "other-topic", 0, 99).await;
        sched
            .load_initial_committed_offsets(&ServiceContext::background())
            .await
            .unwrap();
    });
    require_offsets(&sched, 0, &[(0, 42), (1, 1000), (2, 5)]);
    require_offsets(&sched, 1, &[(0, 64), (1, 7)]);
    require_offsets(&sched, 2, &[(0, 11), (2, 88)]);
    assert_eq!(sched.partition_states.lock().len(), 3);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestLoadInitialCommittedOffsets_MultiCluster_OneClusterFails
#[test]
fn test_load_initial_committed_offsets_multi_cluster_one_cluster_fails() {
    let (sched, _brokers) = multi_sched(3, 3);
    sched.admin_clients.lock()[1] = kafka_client("127.0.0.1:1");
    let err = mimir_common::block_on_for_tests(
        sched.load_initial_committed_offsets(&ServiceContext::background()),
    )
    .unwrap_err();
    assert!(err.contains("write compartment 1"), "{err}");
    assert!(err.contains("fetch committed offsets"), "{err}");
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestFetchCommittedOffsets_IgnoresForeignTopics
#[test]
fn test_fetch_committed_offsets_ignores_foreign_topics() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        let client = sched.admin_clients.lock()[0].clone();
        client.create_topics(&["other-topic"], 1, 1).await.unwrap();
        let group = sched.cfg.read().unwrap().consumer_group.clone();
        commit_offset(&client, &group, "ingest", 0, 42).await;
        commit_offset(&client, &group, "other-topic", 0, 99).await;
        let got = fetch_committed(&client, &group, "ingest").await.unwrap();
        assert_eq!(got.get(&0), Some(&42));
        assert_eq!(got.len(), 1);
    });
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestUpdateJob_ValidatesSpec
#[test]
fn test_update_job_validates_spec() {
    let cases = [
        (
            false,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                start_offset: 5,
                end_offset: 10,
                ..Default::default()
            },
            true,
        ),
        (
            false,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                offset_ranges: HashMap::from([(
                    1,
                    OffsetRange {
                        start_offset: 5,
                        end_offset: 10,
                    },
                )]),
                ..Default::default()
            },
            false,
        ),
        (
            true,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                offset_ranges: HashMap::from([
                    (
                        0,
                        OffsetRange {
                            start_offset: 5,
                            end_offset: 10,
                        },
                    ),
                    (
                        1,
                        OffsetRange {
                            start_offset: 7,
                            end_offset: 12,
                        },
                    ),
                ]),
                ..Default::default()
            },
            true,
        ),
        (
            true,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                offset_ranges: HashMap::from([(
                    5,
                    OffsetRange {
                        start_offset: 5,
                        end_offset: 10,
                    },
                )]),
                ..Default::default()
            },
            false,
        ),
        (
            true,
            JobSpec {
                topic: "ingest".into(),
                partition: 0,
                start_offset: 5,
                end_offset: 10,
                ..Default::default()
            },
            false,
        ),
    ];
    for (compartments, spec, ok) in cases {
        let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
        let (sched, _) = if compartments {
            let brokers = vec![
                broker.broker_addr().to_string(),
                broker.broker_addr().to_string(),
            ];
            must_multi_cluster_scheduler(&brokers)
        } else {
            new_test_scheduler(broker.broker_addr())
        };
        let result = mimir_common::block_on_for_tests(async {
            mimir_blockbuilder::schedulerpb::BlockBuilderSchedulerServer::update_job(
                &*sched,
                tonic::Request::new(mimir_blockbuilder::schedulerpb::UpdateJobRequest {
                    key: Some(JobKey {
                        id: "job/0/1".into(),
                        epoch: 1,
                    }),
                    worker_id: "w0".into(),
                    spec: Some(spec),
                    complete: false,
                }),
            )
            .await
        });
        if ok {
            assert!(result.is_ok(), "{result:?}");
        } else {
            let status = result.unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
        }
    }
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestPopulateInitialJobs_GroupedByPartition
#[test]
fn test_populate_initial_jobs_grouped_by_partition() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let record_time = Utc.with_ymd_and_hms(2025, 3, 1, 10, 30, 0).unwrap();
    let finder = std::sync::Arc::new(MockOffsetFinder::new(
        vec![offset_time(100, record_time)],
        200,
    ));
    let mut offsets = HashMap::new();
    offsets.insert(0, vec![Some(partition_offsets(0, 100, 100, 200))]);
    offsets.insert(1, vec![Some(partition_offsets(1, 500, 700, 700))]);
    run_populate_initial_jobs(&sched, finder, offsets);
    let ps0 = sched.get_partition_state("ingest", 0);
    assert_eq!(ps0.pending_jobs.len(), 1);
    assert_eq!(ps0.pending_jobs[0].start_offset, 100);
    assert_eq!(ps0.pending_jobs[0].end_offset, 200);
    let ps1 = sched.get_partition_state("ingest", 1);
    assert_eq!(ps1.pending_jobs.len(), 0);
    assert_eq!(ps1.offsets[0].end_offset, 700);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestPopulateInitialJobs_NilClusterEntry
#[test]
fn test_populate_initial_jobs_nil_cluster_entry() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let finder = std::sync::Arc::new(MockOffsetFinder::new(vec![], 0));
    let mut offsets = HashMap::new();
    offsets.insert(0, vec![None]);
    run_populate_initial_jobs(&sched, finder, offsets);
    let ps = sched.get_partition_state("ingest", 0);
    assert_eq!(ps.pending_jobs.len(), 0);
    assert_eq!(ps.offsets[0].end_offset, -1);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestPopulateInitialJobs_ProbeErrorIsolation
#[test]
fn test_populate_initial_jobs_probe_error_isolation() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let finder = std::sync::Arc::new(MockOffsetFinder::with_error("probe failed"));
    let mut offsets = HashMap::new();
    offsets.insert(0, vec![Some(partition_offsets(0, 100, 100, 200))]);
    offsets.insert(1, vec![Some(partition_offsets(1, 500, 700, 700))]);
    run_populate_initial_jobs(&sched, finder, offsets);
    let ps0 = sched.get_partition_state("ingest", 0);
    assert_eq!(ps0.pending_jobs.len(), 0);
    assert_eq!(ps0.offsets[0].end_offset, -1);
    let ps1 = sched.get_partition_state("ingest", 1);
    assert_eq!(ps1.offsets[0].end_offset, 700);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestCompartmentError
#[test]
fn test_compartment_error() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    assert_eq!(sched.compartment_error(0, "boom".into()), "boom");
    let (sched, _brokers) = multi_sched(1, 2);
    let err = sched.compartment_error(1, "boom".into());
    assert!(err.contains("write compartment 1"));
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestPopulateInitialJobs_ProbeTimesReused
#[test]
fn test_populate_initial_jobs_probe_times_reused() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let finder = std::sync::Arc::new(MockOffsetFinder::new(
        vec![
            offset_time(100, Utc.with_ymd_and_hms(2025, 3, 1, 10, 0, 0).unwrap()),
            offset_time(200, Utc.with_ymd_and_hms(2025, 3, 1, 10, 0, 0).unwrap()),
            offset_time(300, Utc.with_ymd_and_hms(2025, 3, 1, 10, 0, 0).unwrap()),
        ],
        1000,
    ));
    let mut offsets = HashMap::new();
    for p in 0..4 {
        offsets.insert(p, vec![Some(partition_offsets(p, 100, 100, 1000))]);
    }
    run_populate_initial_jobs(&sched, finder.clone(), offsets);
    assert_eq!(finder.distinct_times.lock().len(), 4);
}

// Upstream: pkg/blockbuilder/scheduler/scheduler_test.go::TestStartupToRegularModeJobProduction
#[test]
fn test_startup_to_regular_mode_job_production() {
    let (sched, _reg) = new_test_scheduler("127.0.0.1:1");
    let record_time = Utc.with_ymd_and_hms(2025, 3, 1, 10, 30, 0).unwrap();
    let finder = std::sync::Arc::new(MockOffsetFinder::new(
        vec![offset_time(100, record_time)],
        200,
    ));
    let mut offsets = HashMap::new();
    offsets.insert(0, vec![Some(partition_offsets(0, 100, 100, 200))]);
    run_populate_initial_jobs(&sched, finder, offsets);
    let ps = sched.get_partition_state("ingest", 0);
    assert!(!ps.pending_jobs.is_empty());
    let _ = compartment_spec;
}
