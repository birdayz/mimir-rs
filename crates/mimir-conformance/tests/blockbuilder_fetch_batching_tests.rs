#![allow(clippy::field_reassign_with_default)]

//! Regression tests for the block-builder's Kafka fetch batching.
//!
//! Go (pkg/blockbuilder/blockbuilder.go consumePartitionSection) hands every poll, up to 50 MB, to
//! one `PusherConsumer.Consume`, i.e. one appender. A job whose records span several of our
//! fetches must therefore still be appended as one batch.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_blockbuilder::blockbuilder::{BlockBuilder, SchedulerClientTrait};
use mimir_blockbuilder::config::{BlockBuilderConfig, CompartmentsConfig, WriteCompartmentConfig};
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_config::{GoDuration, KafkaConfig, LimitsConfig, ModelDuration, Overrides, StringSliceCSV};

mod common;
use common::*;

struct NoScheduler;

#[async_trait::async_trait]
impl SchedulerClientTrait for NoScheduler {
    async fn run(&self, _ctx: tokio::sync::watch::Receiver<bool>) {}
    async fn close(&self) {}
    async fn get_job(
        &self,
        _ctx: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(JobKey, JobSpec), String> {
        Err("context canceled".into())
    }
    async fn complete_job(&self, _key: JobKey) -> Result<(), String> {
        Ok(())
    }
    async fn fail_job(&self, _key: JobKey) -> Result<(), String> {
        Ok(())
    }
}

const BASE_MS: i64 = 1_699_999_200_000;
const RECORDS: i64 = 6;
const SAMPLES_PER_RECORD: i64 = 60;
const RECORD_SPACING_S: i64 = 20 * 60;

fn config(data_dir: &str, bucket_dir: &str, addrs: &[&str]) -> BlockBuilderConfig {
    let mut cfg = BlockBuilderConfig::default();
    cfg.instance_id = "block-builder-0".into();
    cfg.data_dir = data_dir.into();
    cfg.kafka = KafkaConfig {
        address: StringSliceCSV(addrs.iter().map(|a| a.to_string()).collect()),
        topic: "ingest".into(),
        fetch_max_wait: GoDuration::from_millis(10),
        ..Default::default()
    };
    cfg.blocks_storage.bucket.backend_cfg.backend = "filesystem".into();
    cfg.blocks_storage.bucket.backend_cfg.filesystem.dir = bucket_dir.into();
    cfg
}

fn limits() -> Arc<Overrides> {
    Arc::new(Overrides::new(LimitsConfig {
        out_of_order_time_window: ModelDuration::from_mins(60),
        ..Default::default()
    }))
}

fn producer(addr: &str) -> mimir_storage::ingest::KafkaClient {
    mimir_storage::ingest::KafkaClient::new(
        vec![addr.to_string()],
        "producer",
        "",
        Duration::from_secs(2),
        Duration::from_secs(10),
    )
    .unwrap()
}

/// Produces `RECORDS` newest-first requests as separate producer batches. Record `i` carries
/// samples 20 minutes older than record `i - 1`. With a 60 minute out-of-order window the newest
/// four records (100, 80, 60 and 40 minutes) fit when appended together; the 20 and 0 minute ones
/// are older than the window and are discarded. Committing once per fetch instead changes the
/// outcome (181 stored, 179 discarded), so the exact counts pin the batching.
async fn produce_newest_first(
    client: &mimir_storage::ingest::KafkaClient,
    partition: i32,
    ts0: i64,
    series: &str,
) {
    for i in 0..RECORDS {
        let start_s = (RECORDS - 1 - i) * RECORD_SPACING_S;
        let req = mimir_proto::cortexpb::WriteRequest {
            timeseries: vec![mimir_proto::cortexpb::TimeSeries {
                labels: vec![mimir_proto::cortexpb::LabelPair::from_strs(
                    "__name__",
                    series,
                )],
                samples: (start_s..start_s + SAMPLES_PER_RECORD)
                    .map(|s| mimir_proto::cortexpb::Sample {
                        value: s as f64,
                        timestamp_ms: BASE_MS + s * 1000,
                    })
                    .collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let serializer = mimir_storage::ingest::RecordSerializer::from_i64(0).unwrap();
        let (records, _) = serializer
            .to_records("ingest", partition, "tenant", &req, 16 * 1024 * 1024)
            .unwrap();
        let records = records
            .into_iter()
            .map(|r| mimir_storage::ingest::ProduceRecord {
                key: Some(r.key),
                value: Some(r.value),
                headers: r.headers,
                timestamp_ms: Some(ts0 + i),
            })
            .collect();
        client
            .produce(
                "ingest",
                partition,
                mimir_storage::ingest::KafkaCompression::None,
                records,
            )
            .await
            .unwrap();
    }
}

fn stored_samples(bucket_dir: &std::path::Path, tenant: &str) -> u64 {
    let mut total = 0;
    for entry in std::fs::read_dir(bucket_dir.join(tenant)).unwrap() {
        let meta = entry.unwrap().path().join("meta.json");
        if !meta.exists() {
            continue;
        }
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(meta).unwrap()).unwrap();
        total += v["stats"]["numSamples"].as_u64().unwrap_or(0);
    }
    total
}

fn discarded_samples(reg: &prometheus::Registry) -> f64 {
    reg.gather()
        .iter()
        .filter(|f| f.get_name() == "cortex_blockbuilder_tsdb_process_samples_discarded_total")
        .flat_map(|f| f.get_metric())
        .map(|m| m.get_counter().get_value())
        .sum()
}

fn records_processing_observations(reg: &prometheus::Registry) -> u64 {
    reg.gather()
        .iter()
        .filter(|f| {
            f.get_name() == "cortex_ingest_storage_reader_records_processing_time_seconds"
        })
        .flat_map(|f| f.get_metric())
        .map(|m| m.get_histogram().get_sample_count())
        .sum()
}

const KEPT_RECORDS: i64 = 4;

fn expected_stored(series: i64) -> u64 {
    (series * KEPT_RECORDS * SAMPLES_PER_RECORD) as u64
}

fn expected_discarded(series: i64) -> f64 {
    (series * (RECORDS - KEPT_RECORDS) * SAMPLES_PER_RECORD) as f64
}

// A single-range job is fed to the PusherConsumer continuously, whatever the Kafka fetch size.
#[test]
fn single_range_job_spanning_many_fetches_is_one_append() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let reg = prometheus::Registry::new();
    let builder = BlockBuilder::new_with_scheduler_client(
        config(
            &data_dir.path().to_string_lossy(),
            &bucket_dir.path().to_string_lossy(),
            &[broker.broker_addr()],
        ),
        limits(),
        Some(&reg),
        Arc::new(NoScheduler),
    )
    .unwrap();
    // One byte: the broker returns a single record batch per fetch, so the job needs 6 fetches.
    builder.set_fetch_max_bytes(1);
    mimir_common::block_on_for_tests(async {
        produce_newest_first(&producer(broker.broker_addr()), 1, 1_000, "ooo_series").await;
        builder
            .consume_job(
                &JobKey {
                    id: "single-range".into(),
                    epoch: 1,
                },
                &JobSpec {
                    topic: "ingest".into(),
                    partition: 1,
                    start_offset: 0,
                    end_offset: RECORDS,
                    offset_ranges: HashMap::new(),
                },
            )
            .await
            .unwrap();
    });
    assert_eq!(discarded_samples(&reg), expected_discarded(1));
    assert_eq!(stored_samples(bucket_dir.path(), "tenant"), expected_stored(1));
    // The job's records went through one `PusherConsumer.consume` on the block-builder's registry,
    // i.e. all six fetches were a single batch.
    assert_eq!(records_processing_observations(&reg), 1);
}

// Same for a merged job: the 1000-record merge batch (here the final partial one) is one append.
#[test]
fn merged_job_spanning_many_fetches_is_one_append() {
    // Compartment N reads from the address with `<write-compartment-id>` replaced by N.
    let broker_a = SpawnedKfakeBroker::spawn_with_port(&kfake_request(2, vec![]), Some(31880));
    let broker_b = SpawnedKfakeBroker::spawn_with_port(&kfake_request(2, vec![]), Some(31881));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let reg = prometheus::Registry::new();
    let mut cfg = config(
        &data_dir.path().to_string_lossy(),
        &bucket_dir.path().to_string_lossy(),
        &["127.0.0.1:3188<write-compartment-id>"],
    );
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        read: Default::default(),
        write: WriteCompartmentConfig {
            num_compartments: 2,
        },
    };
    let builder = BlockBuilder::new_with_scheduler_client(cfg, limits(), Some(&reg), Arc::new(NoScheduler))
        .unwrap();
    builder.set_fetch_max_bytes(1);
    mimir_common::block_on_for_tests(async {
        // Cluster A's records all sort before cluster B's, so the merge keeps each cluster's
        // newest-first order and the whole job is one merged batch.
        produce_newest_first(&producer(broker_a.broker_addr()), 1, 1_000, "series_a").await;
        produce_newest_first(&producer(broker_b.broker_addr()), 1, 2_000, "series_b").await;
        builder
            .consume_job(
                &JobKey {
                    id: "merged".into(),
                    epoch: 1,
                },
                &JobSpec {
                    topic: "ingest".into(),
                    partition: 1,
                    offset_ranges: HashMap::from([
                        (
                            0,
                            OffsetRange {
                                start_offset: 0,
                                end_offset: RECORDS,
                            },
                        ),
                        (
                            1,
                            OffsetRange {
                                start_offset: 0,
                                end_offset: RECORDS,
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    });
    assert_eq!(discarded_samples(&reg), expected_discarded(2));
    assert_eq!(stored_samples(bucket_dir.path(), "tenant"), expected_stored(2));
}
