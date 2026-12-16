#![allow(clippy::field_reassign_with_default)]

//! Regression tests for the block-builder's Kafka poll batching.
//!
//! Go (pkg/blockbuilder/blockbuilder.go consumePartitionSection) hands every `PollFetches` result
//! to its own `PusherConsumer.Consume`, i.e. one appender and commit per poll, and consumes a lone
//! nonempty compartment range directly (pkg/blockbuilder/multi_cluster_merge.go). Only two or more
//! active ranges go through the 1,000-record timestamp merge. The kfake broker (Go `kfake`) serves
//! one record batch per fetch when the fetch cap is one byte, so the number of polls is the number
//! of records, and each poll's outcome follows from the head's out-of-order window.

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
/// outcome, so the exact counts pin the batching.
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

const POLL_TIMEOUT: Duration = Duration::from_secs(120);

struct Outcome {
    stored: u64,
    discarded: f64,
    consumes: u64,
}

fn new_builder(
    cfg: BlockBuilderConfig,
    reg: &prometheus::Registry,
    fetch_max_bytes: Option<i32>,
) -> Arc<BlockBuilder> {
    let builder =
        BlockBuilder::new_with_scheduler_client(cfg, limits(), Some(reg), Arc::new(NoScheduler))
            .unwrap();
    if let Some(bytes) = fetch_max_bytes {
        builder.set_fetch_max_bytes(bytes);
    }
    builder
}

async fn run_job(builder: &BlockBuilder, id: &str, spec: JobSpec) {
    tokio::time::timeout(
        POLL_TIMEOUT,
        builder.consume_job(
            &JobKey {
                id: id.into(),
                epoch: 1,
            },
            &spec,
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("job {id} made no progress within {POLL_TIMEOUT:?}"))
    .unwrap();
}

fn single_range_outcome(fetch_max_bytes: Option<i32>) -> Outcome {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(2, vec![]));
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let reg = prometheus::Registry::new();
    let builder = new_builder(
        config(
            &data_dir.path().to_string_lossy(),
            &bucket_dir.path().to_string_lossy(),
            &[broker.broker_addr()],
        ),
        &reg,
        fetch_max_bytes,
    );
    mimir_common::block_on_for_tests(async {
        produce_newest_first(&producer(broker.broker_addr()), 1, 1_000, "ooo_series").await;
        run_job(
            &builder,
            "single-range",
            JobSpec {
                topic: "ingest".into(),
                partition: 1,
                start_offset: 0,
                end_offset: RECORDS,
                offset_ranges: HashMap::new(),
            },
        )
        .await;
    });
    Outcome {
        stored: stored_samples(bucket_dir.path(), "tenant"),
        discarded: discarded_samples(&reg),
        consumes: records_processing_observations(&reg),
    }
}

// One poll holding the whole job is one Consume and one commit.
#[test]
fn single_range_job_in_one_poll_is_one_consume() {
    let out = single_range_outcome(None);
    assert_eq!(out.consumes, 1);
    assert_eq!(out.discarded, expected_discarded(1));
    assert_eq!(out.stored, expected_stored(1));
}

// A fetch cap of one byte makes the broker return a single record batch per poll. Each poll is its
// own Consume and its own head commit, so the older records of later polls land behind the commit
// of the newest one and are not buffered into a shared appender.
#[test]
fn single_range_job_consumes_every_poll_separately() {
    let one_poll = single_range_outcome(None);
    let polls = single_range_outcome(Some(1));
    assert_eq!(polls.consumes, RECORDS as u64);
    assert_eq!(polls.stored + polls.discarded as u64, one_poll.stored + one_poll.discarded as u64);
    assert_ne!(polls.stored, one_poll.stored);
}

fn free_compartment_prefix() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    // Each write compartment N listens on `<prefix>N`; 32000..32700 stays clear of the
    // conformance port pool (15000..32000) and of the ephemeral range.
    static NEXT_OFFSET: AtomicU16 = AtomicU16::new(0);
    const PREFIX_LOW: u16 = 3200;
    const PREFIX_SPAN: u16 = 70;
    let offset = NEXT_OFFSET.fetch_add(1, Ordering::Relaxed);
    let start = (std::process::id() as u16).wrapping_add(offset) % PREFIX_SPAN;
    for step in 0..PREFIX_SPAN {
        let prefix = PREFIX_LOW + (start + step) % PREFIX_SPAN;
        let base = prefix * 10;
        let a = std::net::TcpListener::bind(("127.0.0.1", base));
        let b = std::net::TcpListener::bind(("127.0.0.1", base + 1));
        if a.is_ok() && b.is_ok() {
            return prefix;
        }
    }
    panic!("no free consecutive compartment broker ports in 32000..32700");
}

fn compartments_config(data_dir: &std::path::Path, bucket_dir: &std::path::Path, prefix: u16) -> BlockBuilderConfig {
    let mut cfg = config(
        &data_dir.to_string_lossy(),
        &bucket_dir.to_string_lossy(),
        &[&format!("127.0.0.1:{prefix}<write-compartment-id>")],
    );
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        read: Default::default(),
        write: WriteCompartmentConfig {
            num_compartments: 2,
        },
    };
    cfg
}

fn compartment_brokers(prefix: u16) -> [SpawnedKfakeBroker; 2] {
    let spawn = |id: u16| {
        SpawnedKfakeBroker::spawn_with_port(&kfake_request(2, vec![]), Some(prefix * 10 + id))
    };
    [spawn(0), spawn(1)]
}

fn range(start_offset: i64, end_offset: i64) -> OffsetRange {
    OffsetRange {
        start_offset,
        end_offset,
    }
}

// Go consumeMultiCluster: with a single nonempty range (here cluster 1; cluster 0 is empty) the
// range is consumed directly on its own cluster, one Consume per poll, not through the merge.
#[test]
fn single_active_compartment_is_consumed_directly_per_poll() {
    let prefix = free_compartment_prefix();
    let brokers = compartment_brokers(prefix);
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let reg = prometheus::Registry::new();
    let builder = new_builder(
        compartments_config(data_dir.path(), bucket_dir.path(), prefix),
        &reg,
        Some(1),
    );
    mimir_common::block_on_for_tests(async {
        produce_newest_first(&producer(brokers[1].broker_addr()), 1, 1_000, "series_b").await;
        run_job(
            &builder,
            "single-compartment",
            JobSpec {
                topic: "ingest".into(),
                partition: 1,
                offset_ranges: HashMap::from([(0, range(0, 0)), (1, range(0, RECORDS))]),
                ..Default::default()
            },
        )
        .await;
    });
    assert_eq!(records_processing_observations(&reg), RECORDS as u64);
    let reference = single_range_outcome(Some(1));
    assert_eq!(stored_samples(bucket_dir.path(), "tenant"), reference.stored);
    assert_eq!(discarded_samples(&reg), reference.discarded);
}

// Two active compartments go through the timestamp merge: records are batched (here the final
// partial 1,000-record batch holds all twelve), whatever the fetch size.
#[test]
fn merged_job_batches_records_independent_of_fetch_size() {
    let prefix = free_compartment_prefix();
    let brokers = compartment_brokers(prefix);
    let data_dir = tempfile::tempdir().unwrap();
    let bucket_dir = tempfile::tempdir().unwrap();
    let reg = prometheus::Registry::new();
    let builder = new_builder(
        compartments_config(data_dir.path(), bucket_dir.path(), prefix),
        &reg,
        Some(1),
    );
    mimir_common::block_on_for_tests(async {
        // Cluster A's records all sort before cluster B's, so the merge keeps each cluster's
        // newest-first order and the whole job is one merged batch.
        produce_newest_first(&producer(brokers[0].broker_addr()), 1, 1_000, "series_a").await;
        produce_newest_first(&producer(brokers[1].broker_addr()), 1, 2_000, "series_b").await;
        run_job(
            &builder,
            "merged",
            JobSpec {
                topic: "ingest".into(),
                partition: 1,
                offset_ranges: HashMap::from([(0, range(0, RECORDS)), (1, range(0, RECORDS))]),
                ..Default::default()
            },
        )
        .await;
    });
    assert_eq!(records_processing_observations(&reg), 1);
    assert_eq!(discarded_samples(&reg), expected_discarded(2));
    assert_eq!(stored_samples(bucket_dir.path(), "tenant"), expected_stored(2));
}
