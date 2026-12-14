#![allow(clippy::field_reassign_with_default)]

//! Ported from github.com/grafana/mimir/pkg/blockbuilder/blockbuilder_test.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_blockbuilder::blockbuilder::{BlockBuilder, SchedulerClientTrait};
use mimir_blockbuilder::config::{BlockBuilderConfig, CompartmentsConfig, WriteCompartmentConfig};
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_common::services::{start_and_await_running, stop_and_await_terminated, ServiceContext};
use mimir_config::{GoDuration, KafkaConfig, LimitsConfig, Overrides, StringSliceCSV};
use parking_lot::Mutex;

mod common;
use common::*;

#[derive(Clone)]
struct MockJob {
    key: JobKey,
    spec: JobSpec,
}

#[derive(Default)]
struct MockState {
    jobs: Vec<MockJob>,
    complete_calls: Vec<JobKey>,
    fail_calls: Vec<JobKey>,
    closed: bool,
    service_ctx: Option<tokio::sync::watch::Receiver<bool>>,
}

#[derive(Clone, Default)]
struct MockScheduler {
    state: Arc<Mutex<MockState>>,
}

impl MockScheduler {
    fn add_job(&self, key: JobKey, spec: JobSpec) {
        self.state.lock().jobs.push(MockJob { key, spec });
    }

    fn complete_count(&self) -> usize {
        self.state.lock().complete_calls.len()
    }
}

#[async_trait::async_trait]
impl SchedulerClientTrait for MockScheduler {
    async fn run(&self, _ctx: tokio::sync::watch::Receiver<bool>) {}
    async fn close(&self) {
        self.state.lock().closed = true;
    }
    async fn get_job(
        &self,
        ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String> {
        self.state.lock().service_ctx = Some(ctx.clone());
        loop {
            {
                let mut state = self.state.lock();
                if !state.jobs.is_empty() {
                    let job = state.jobs.remove(0);
                    return Ok((job.key, job.spec));
                }
            }
            let mut ctx = ctx.clone();
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                _ = ctx.changed() => {
                    if *ctx.borrow() { return Err("context canceled".into()); }
                }
            }
        }
    }
    async fn complete_job(&self, key: JobKey) -> Result<(), String> {
        self.state.lock().complete_calls.push(key);
        Ok(())
    }
    async fn fail_job(&self, key: JobKey) -> Result<(), String> {
        self.state.lock().fail_calls.push(key);
        Ok(())
    }
}

fn test_config(data_dir: &str, bucket_dir: &str, kafka_addr: &str) -> BlockBuilderConfig {
    let mut cfg = BlockBuilderConfig::default();
    cfg.instance_id = "block-builder-0".into();
    cfg.data_dir = data_dir.into();
    cfg.kafka = KafkaConfig {
        address: StringSliceCSV(vec![kafka_addr.to_string()]),
        topic: "ingest".into(),
        fetch_max_wait: GoDuration::from_millis(10),
        ..Default::default()
    };
    cfg.blocks_storage.bucket.backend_cfg.backend = "filesystem".into();
    cfg.blocks_storage.bucket.backend_cfg.filesystem.dir = bucket_dir.into();
    cfg
}

fn produce_records(
    topic: &str,
    partition: i32,
    tenant: &str,
    timestamp_ms: i64,
    req: &mimir_proto::cortexpb::WriteRequest,
) -> Vec<mimir_storage::ingest::ProduceRecord> {
    let serializer = mimir_storage::ingest::RecordSerializer::from_i64(0).unwrap();
    let (records, _) = serializer
        .to_records(topic, partition, tenant, req, 16 * 1024 * 1024)
        .unwrap();
    records
        .into_iter()
        .map(|r| mimir_storage::ingest::ProduceRecord {
            key: Some(r.key),
            value: Some(r.value),
            headers: r.headers,
            timestamp_ms: Some(timestamp_ms),
        })
        .collect()
}

fn produce_record(
    client: &mimir_storage::ingest::KafkaClient,
    topic: &str,
    partition: i32,
    tenant: &str,
    timestamp_ms: i64,
    req: &mimir_proto::cortexpb::WriteRequest,
) {
    let records = produce_records(topic, partition, tenant, timestamp_ms, req);
    mimir_common::block_on_for_tests(client.produce(
        topic,
        partition,
        mimir_storage::ingest::KafkaCompression::None,
        records,
    ))
    .unwrap();
}

async fn produce_record_async(
    client: &mimir_storage::ingest::KafkaClient,
    tenant: &str,
    timestamp_ms: i64,
) {
    let records = produce_records(
        "ingest",
        1,
        tenant,
        timestamp_ms,
        &write_request(&[(timestamp_ms - 60_000, 1.0)]),
    );
    client
        .produce(
            "ingest",
            1,
            mimir_storage::ingest::KafkaCompression::None,
            records,
        )
        .await
        .unwrap();
}

fn write_request(samples: &[(i64, f64)]) -> mimir_proto::cortexpb::WriteRequest {
    mimir_proto::cortexpb::WriteRequest {
        timeseries: vec![mimir_proto::cortexpb::TimeSeries {
            labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                "__name__", "foo",
            )],
            samples: samples
                .iter()
                .map(|(ts, v)| mimir_proto::cortexpb::Sample {
                    value: *v,
                    timestamp_ms: *ts,
                })
                .collect(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

// Upstream: pkg/blockbuilder/blockbuilder_test.go::TestBlockBuilder
#[test]
fn test_block_builder() {
    let tenants = ["1", "2", "3"];
    let cases = [
        ("first offset till somewhere in between", 0, 3 * 6),
        ("somewhere in between till last offset", 3 * 6, 3 * 10),
        ("somewhere in between to somewhere in between", 3 * 3, 3 * 6),
        ("entire partition", 0, 3 * 10),
        ("single record", 3 * 5, 3 * 5 + 1),
    ];
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    for (name, start, end) in cases {
        let data_dir = tempfile::tempdir().unwrap();
        let bucket_dir = tempfile::tempdir().unwrap();
        let cfg = test_config(
            &data_dir.path().to_string_lossy(),
            &bucket_dir.path().to_string_lossy(),
            broker.broker_addr(),
        );
        let client = mimir_storage::ingest::KafkaClient::new(
            vec![broker.broker_addr().to_string()],
            "test-producer",
            "",
            Duration::from_secs(2),
            Duration::from_secs(10),
        )
        .unwrap();
        let mut expected_tenants = [false; 3];
        let mut offset = 0i64;
        let mut rec_time = chrono::Utc::now().timestamp_millis() - 3_600_000;
        for _ in 0..10 {
            for (tenant_idx, tenant) in tenants.iter().enumerate() {
                let ts = rec_time - 60_000;
                produce_record(
                    &client,
                    "ingest",
                    1,
                    tenant,
                    rec_time,
                    &write_request(&[(ts, 1.0)]),
                );
                if offset >= start && offset < end {
                    expected_tenants[tenant_idx] = true;
                }
                offset += 1;
            }
            rec_time += 600_000;
        }

        let scheduler = MockScheduler::default();
        scheduler.add_job(
            JobKey {
                id: "test-job-4898".into(),
                epoch: 90000,
            },
            JobSpec {
                topic: "ingest".into(),
                partition: 1,
                start_offset: start,
                end_offset: end,
                offset_ranges: HashMap::new(),
            },
        );
        let builder = BlockBuilder::new_with_scheduler_client(
            cfg,
            Arc::new(Overrides::new(LimitsConfig::default())),
            Some(&prometheus::Registry::new()),
            Arc::new(scheduler.clone()),
        )
        .unwrap();
        let ctx = ServiceContext::background();
        mimir_common::block_on_for_tests(async {
            start_and_await_running(ctx.clone(), builder.as_ref())
                .await
                .unwrap();
            for _ in 0..500 {
                if scheduler.complete_count() > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if scheduler.complete_count() == 0 {
                eprintln!(
                    "{name}: complete=0 fail={:?}",
                    scheduler.state.lock().fail_calls
                );
            }
            assert!(scheduler.complete_count() > 0, "{name}");
            stop_and_await_terminated(ctx, builder.as_ref())
                .await
                .unwrap();
        });
        for (tenant, expected) in tenants.iter().zip(expected_tenants) {
            let tenant_dir = bucket_dir.path().join(tenant);
            assert_eq!(
                tenant_dir.exists(),
                expected,
                "{name}: unexpected tenant dir state for {tenant}"
            );
        }
    }
}

// Upstream: pkg/blockbuilder/blockbuilder_test.go::TestBlockBuilder_WipeOutDataDirOnStart
#[test]
fn test_block_builder_wipe_out_data_dir_on_start() {
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let cfg = test_config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        broker.broker_addr(),
    );
    std::fs::write(data_dir.path().join("block"), b"stale").unwrap();
    let scheduler = MockScheduler::default();
    let builder = BlockBuilder::new_with_scheduler_client(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        Some(&prometheus::Registry::new()),
        Arc::new(scheduler),
    )
    .unwrap();
    let ctx = ServiceContext::background();
    mimir_common::block_on_for_tests(async {
        start_and_await_running(ctx.clone(), builder.as_ref())
            .await
            .unwrap();
        let entries: Vec<_> = std::fs::read_dir(data_dir.path())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(entries.is_empty());
        stop_and_await_terminated(ctx, builder.as_ref())
            .await
            .unwrap();
    });
}

// Upstream: pkg/blockbuilder/blockbuilder_test.go::TestConsumeJob_MultipleWriteCompartments
#[test]
fn test_consume_job_multiple_write_compartments() {
    let broker_a = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let broker_b = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        broker_a.broker_addr(),
    );
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        read: Default::default(),
        write: WriteCompartmentConfig {
            num_compartments: 2,
        },
    };
    cfg.kafka.address = StringSliceCSV(vec![
        broker_a.broker_addr().to_string(),
        broker_b.broker_addr().to_string(),
    ]);
    let scheduler = MockScheduler::default();
    let builder = BlockBuilder::new_with_scheduler_client(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        Some(&prometheus::Registry::new()),
        Arc::new(scheduler),
    )
    .unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    for (addr, base) in [
        (broker_a.broker_addr(), now - 6_000_000),
        (broker_b.broker_addr(), now - 5_400_000),
    ] {
        let client = mimir_storage::ingest::KafkaClient::new(
            vec![addr.to_string()],
            "producer",
            "",
            Duration::from_secs(2),
            Duration::from_secs(10),
        )
        .unwrap();
        for round in 0..5 {
            for tenant in ["1", "2", "3"] {
                let ts = base + round * 1_200_000;
                produce_record(
                    &client,
                    "ingest",
                    1,
                    tenant,
                    ts,
                    &write_request(&[(ts, 1.0)]),
                );
            }
        }
    }
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 0,
                    end_offset: 15,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 0,
                    end_offset: 15,
                },
            ),
        ]),
        ..Default::default()
    };
    mimir_common::block_on_for_tests(async {
        builder
            .consume_job(
                &JobKey {
                    id: "test-job-multi-cluster".into(),
                    epoch: 1,
                },
                &spec,
            )
            .await
            .unwrap();
    });
    for tenant in ["1", "2", "3"] {
        assert!(bucket_dir.path().join(tenant).exists(), "tenant {tenant}");
    }
}

// Upstream: pkg/blockbuilder/blockbuilder_test.go::TestConsumeJob_FailsWhenAClusterFetchFails
#[test]
fn test_consume_job_fails_when_a_cluster_fetch_fails() {
    let broker_a = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let broker_b = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        broker_a.broker_addr(),
    );
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        read: Default::default(),
        write: WriteCompartmentConfig {
            num_compartments: 2,
        },
    };
    cfg.kafka.address = StringSliceCSV(vec![
        broker_a.broker_addr().to_string(),
        broker_b.broker_addr().to_string(),
    ]);
    let builder = BlockBuilder::new_with_scheduler_client(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        Some(&prometheus::Registry::new()),
        Arc::new(MockScheduler::default()),
    )
    .unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    for addr in [broker_a.broker_addr(), broker_b.broker_addr()] {
        let client = mimir_storage::ingest::KafkaClient::new(
            vec![addr.to_string()],
            "producer",
            "",
            Duration::from_secs(2),
            Duration::from_secs(10),
        )
        .unwrap();
        for tenant in ["1", "2"] {
            produce_record(
                &client,
                "ingest",
                1,
                tenant,
                now,
                &write_request(&[(now, 1.0)]),
            );
        }
    }
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 1,
        offset_ranges: HashMap::from([
            (
                0,
                OffsetRange {
                    start_offset: 0,
                    end_offset: 2,
                },
            ),
            (
                1,
                OffsetRange {
                    start_offset: 100,
                    end_offset: 102,
                },
            ),
        ]),
        ..Default::default()
    };
    let err = mimir_common::block_on_for_tests(async {
        builder
            .consume_job(
                &JobKey {
                    id: "fetch-fail".into(),
                    epoch: 1,
                },
                &spec,
            )
            .await
    })
    .unwrap_err();
    assert!(err.contains("kafka cluster 1"), "{err}");
}

// Upstream: pkg/blockbuilder/blockbuilder_test.go::TestConsumeJob_RejectsCompartmentSpecWhenCompartmentsDisabled
#[test]
fn test_consume_job_rejects_compartment_spec_when_compartments_disabled() {
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let cfg = test_config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        broker.broker_addr(),
    );
    let builder = BlockBuilder::new_with_scheduler_client(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        Some(&prometheus::Registry::new()),
        Arc::new(MockScheduler::default()),
    )
    .unwrap();
    let spec = JobSpec {
        topic: "ingest".into(),
        partition: 0,
        offset_ranges: HashMap::from([(
            0,
            OffsetRange {
                start_offset: 0,
                end_offset: 1,
            },
        )]),
        ..Default::default()
    };
    let err = mimir_common::block_on_for_tests(async {
        builder
            .consume_job(
                &JobKey {
                    id: "mismatch".into(),
                    epoch: 1,
                },
                &spec,
            )
            .await
    })
    .unwrap_err();
    assert!(err.contains("offset_ranges should not be set"), "{err}");
}

struct ShutdownJobHarness {
    _broker: SpawnedKfakeBroker,
    _data_dir: tempfile::TempDir,
    bucket_dir: tempfile::TempDir,
    producer: mimir_storage::ingest::KafkaClient,
    scheduler: MockScheduler,
    builder: Arc<BlockBuilder>,
}

fn shutdown_job_harness(no_progress_timeout: Duration) -> ShutdownJobHarness {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let cfg = test_config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        broker.broker_addr(),
    );
    let producer = mimir_storage::ingest::KafkaClient::new(
        vec![broker.broker_addr().to_string()],
        "test-producer",
        "",
        Duration::from_secs(2),
        Duration::from_secs(10),
    )
    .unwrap();
    let scheduler = MockScheduler::default();
    let builder = BlockBuilder::new_with_shutdown_no_progress_timeout(
        cfg,
        Arc::new(Overrides::new(LimitsConfig::default())),
        Some(&prometheus::Registry::new()),
        Arc::new(scheduler.clone()),
        no_progress_timeout,
    )
    .unwrap();
    ShutdownJobHarness {
        _broker: broker,
        _data_dir: data_dir,
        bucket_dir,
        producer,
        scheduler,
        builder,
    }
}

async fn hold_job_in_flight_then_request_stop(
    h: &ShutdownJobHarness,
    ctx: &ServiceContext,
) -> tokio::task::JoinHandle<Result<(), mimir_common::services::ServiceError>> {
    let now = chrono::Utc::now().timestamp_millis();
    produce_record_async(&h.producer, "1", now).await;
    start_and_await_running(ctx.clone(), h.builder.as_ref())
        .await
        .unwrap();
    h.scheduler.add_job(
        JobKey {
            id: "in-flight".into(),
            epoch: 1,
        },
        JobSpec {
            topic: "ingest".into(),
            partition: 1,
            start_offset: 0,
            end_offset: 2,
            offset_ranges: HashMap::new(),
        },
    );
    for _ in 0..500 {
        if h.scheduler.state.lock().jobs.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.scheduler.complete_count(), 0);
    assert!(h.scheduler.state.lock().fail_calls.is_empty());

    let stop = {
        let builder = h.builder.clone();
        let ctx = ctx.clone();
        tokio::spawn(async move { stop_and_await_terminated(ctx, builder.as_ref()).await })
    };
    let mut service_ctx = h.scheduler.state.lock().service_ctx.clone().unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        service_ctx.wait_for(|canceled| *canceled),
    )
    .await
    .unwrap()
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!stop.is_finished());
    assert_eq!(h.scheduler.complete_count(), 0);
    assert!(h.scheduler.state.lock().fail_calls.is_empty());
    stop
}

#[test]
fn test_job_in_flight_at_shutdown_completes_when_it_progresses() {
    let h = shutdown_job_harness(Duration::from_secs(5));
    let ctx = ServiceContext::background();
    mimir_common::block_on_for_tests(async {
        let stop = hold_job_in_flight_then_request_stop(&h, &ctx).await;
        produce_record_async(&h.producer, "2", chrono::Utc::now().timestamp_millis()).await;
        tokio::time::timeout(Duration::from_secs(30), stop)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });
    assert_eq!(h.scheduler.complete_count(), 1);
    assert!(h.scheduler.state.lock().fail_calls.is_empty());
    assert!(h.bucket_dir.path().join("1").exists());
    assert!(h.bucket_dir.path().join("2").exists());
}

#[test]
fn test_job_in_flight_at_shutdown_is_failed_when_its_end_is_never_reached() {
    let h = shutdown_job_harness(Duration::from_secs(1));
    let ctx = ServiceContext::background();
    mimir_common::block_on_for_tests(async {
        let stop = hold_job_in_flight_then_request_stop(&h, &ctx).await;
        tokio::time::timeout(Duration::from_secs(30), stop)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    });
    assert_eq!(h.scheduler.complete_count(), 0);
    assert_eq!(h.scheduler.state.lock().fail_calls.len(), 1);
}
