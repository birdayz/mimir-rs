//! Shared test helpers for the block-builder scheduler ports.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use mimir_blockbuilder::config::{
    BlockBuilderSchedulerConfig, CompartmentsConfig, WriteCompartmentConfig,
};
use mimir_blockbuilder::scheduler::{
    new_scheduler, new_single_cluster_offsets, scan_probe_times, BlockBuilderScheduler,
    Observation, OffsetScanner, OffsetStore, OffsetTime, PartitionOffsets, SchedulerMetrics,
};
use mimir_blockbuilder::schedulerpb::{JobKey, JobSpec, OffsetRange};
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::services::{Service, ServiceContext, ServiceError, State};
use mimir_config::{GoDuration, KafkaConfig, StringSliceCSV};
use mimir_storage::ingest::{KafkaClient, ProduceRecord};
use prometheus::Registry;
use serde::{Deserialize, Serialize};

pub struct NoopLogger;

impl Logger for NoopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

pub fn logger() -> Arc<dyn Logger> {
    Arc::new(NoopLogger)
}

pub fn utc(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32, ms: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(y, m, d, hh, mm, ss).single().unwrap() + chrono::Duration::milliseconds(ms)
}

pub fn scheduler_config(addr: &str) -> BlockBuilderSchedulerConfig {
    BlockBuilderSchedulerConfig {
        kafka: KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest".to_string(),
            fetch_max_wait: GoDuration::from_millis(10),
            ..Default::default()
        },
        consumer_group: "test-builder".to_string(),
        scheduling_interval: GoDuration::from_secs(3_600_000),
        job_size: GoDuration::from_hours(1),
        max_jobs_per_partition: 1,
        ..Default::default()
    }
}

pub fn new_test_scheduler(addr: &str) -> (Arc<BlockBuilderScheduler>, Arc<Registry>) {
    let reg = Arc::new(Registry::new());
    let sched = new_scheduler(scheduler_config(addr), logger(), Some(&reg)).unwrap();
    (sched, reg)
}

pub fn must_multi_cluster_scheduler(
    brokers: &[String],
) -> (Arc<BlockBuilderScheduler>, Arc<Registry>) {
    let mut cfg = scheduler_config("localhost:1009<write-compartment-id>");
    cfg.compartments = CompartmentsConfig {
        enabled: true,
        write: WriteCompartmentConfig {
            num_compartments: brokers.len() as i64,
        },
        ..Default::default()
    };
    let reg = Arc::new(Registry::new());
    let sched = new_scheduler(cfg, logger(), Some(&reg)).unwrap();
    *sched.admin_clients.lock() = brokers.iter().map(|addr| kafka_client(addr)).collect();
    (sched, reg)
}

pub fn kafka_client(addr: &str) -> Arc<KafkaClient> {
    Arc::new(
        KafkaClient::new(
            vec![addr.to_string()],
            "block-builder-scheduler-test",
            "",
            Duration::from_secs(2),
            Duration::from_secs(10),
        )
        .unwrap(),
    )
}

pub fn set_admin_client(sched: &BlockBuilderScheduler, addr: &str) {
    *sched.admin_clients.lock() = vec![kafka_client(addr)];
}

pub fn set_admin_client_at(sched: &BlockBuilderScheduler, cluster: usize, addr: &str) {
    let mut clients = sched.admin_clients.lock();
    if clients.len() <= cluster {
        clients.resize_with(cluster + 1, || kafka_client(addr));
    }
    clients[cluster] = kafka_client(addr);
}

/// A broker address that accepts connections but never responds.
pub fn blackhole_addr() -> (String, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = std::thread::spawn(move || {
        for stream in listener.incoming() {
            std::mem::forget(stream.unwrap());
        }
    });
    (addr, handle)
}

pub async fn create_topic(client: &Arc<KafkaClient>, topic: &str, partitions: i32) {
    client.create_topics(&[topic], partitions, 1).await.unwrap();
}

pub async fn commit_offset(
    client: &Arc<KafkaClient>,
    group: &str,
    topic: &str,
    partition: i32,
    offset: i64,
) {
    client
        .commit_offset(group, topic, partition, offset)
        .await
        .unwrap();
}

pub fn require_jobs_coverage(sched: &BlockBuilderScheduler, partition: i32, start: i64, end: i64) {
    let mut state = sched.get_partition_state("ingest", partition);
    let mut specs = state.pending_jobs.clone();
    let job_size = sched.cfg.read().unwrap().job_size;
    let job_size = Duration::from_nanos(job_size.as_nanos().max(0) as u64);
    let next_bucket = chrono::Utc::now() + chrono::Duration::from_std(job_size).unwrap();
    if let Some(job) = state.update_time(next_bucket, job_size).unwrap() {
        specs.push(job);
    }
    assert!(
        !specs.is_empty(),
        "the partition's records should be cut into jobs"
    );
    let mut next = start;
    for spec in specs {
        assert_eq!(next, spec.start_offset, "jobs should cover without gaps");
        next = spec.end_offset;
    }
    assert_eq!(next, end, "jobs should cover up to the end offset");
}

pub async fn produce_async(
    client: &KafkaClient,
    topic: &str,
    partition: i32,
    timestamp_ms: i64,
    value: &[u8],
) {
    client
        .produce(
            topic,
            partition,
            mimir_storage::ingest::KafkaCompression::None,
            vec![ProduceRecord {
                key: None,
                value: Some(bytes::Bytes::copy_from_slice(value)),
                headers: Vec::new(),
                timestamp_ms: Some(timestamp_ms),
            }],
        )
        .await
        .unwrap();
}

pub fn init_commits(sched: &BlockBuilderScheduler, partition: i32, offsets: &[(usize, i64)]) {
    let mut states = sched.partition_states.lock();
    let ps = states.entry(partition).or_insert_with(|| {
        mimir_blockbuilder::scheduler::PartitionState::new(
            "ingest",
            partition,
            sched.cfg.read().unwrap().num_clusters(),
            sched.cfg.read().unwrap().compartments.enabled,
            Arc::new(sched.metrics.clone()),
        )
    });
    for (cluster, offset) in offsets {
        ps.init_commit(*cluster, *offset);
    }
}

pub fn require_offsets(sched: &BlockBuilderScheduler, partition: i32, expected: &[(usize, i64)]) {
    let states = sched.partition_states.lock();
    let ps = states.get(&partition).unwrap();
    let actual: Vec<(usize, i64)> = (0..ps.offsets.len())
        .filter_map(|cluster| {
            (!ps.committed_empty(cluster)).then_some((cluster, ps.committed_offset(cluster)))
        })
        .collect();
    assert_eq!(actual, expected);
}

pub fn require_end_offsets(
    sched: &BlockBuilderScheduler,
    partition: i32,
    expected: &[(usize, i64)],
) {
    let states = sched.partition_states.lock();
    let ps = states.get(&partition).unwrap();
    let actual: Vec<(usize, i64)> = ps
        .offsets
        .iter()
        .enumerate()
        .map(|(cluster, offsets)| (cluster, offsets.end_offset))
        .collect();
    assert_eq!(actual, expected);
}

pub fn observed_job(epoch: i64, spec: JobSpec) -> Observation {
    Observation {
        key: JobKey {
            id: mimir_blockbuilder::scheduler::job_id_for_spec(true, &spec),
            epoch,
        },
        spec,
        worker_id: "w0".to_string(),
        complete: false,
    }
}

pub fn add_pending_job(sched: &BlockBuilderScheduler, spec: JobSpec) {
    let mut states = sched.partition_states.lock();
    let ps = states.entry(spec.partition).or_insert_with(|| {
        mimir_blockbuilder::scheduler::PartitionState::new(
            "ingest",
            spec.partition,
            sched.cfg.read().unwrap().num_clusters(),
            sched.cfg.read().unwrap().compartments.enabled,
            Arc::new(sched.metrics.clone()),
        )
    });
    ps.add_pending_job(spec);
}

pub fn assign_all_jobs(sched: &BlockBuilderScheduler, worker_id: &str) -> Vec<JobSpec> {
    let mut out = Vec::new();
    loop {
        match sched.assign_job(worker_id) {
            Ok((_, spec)) => out.push(spec),
            Err(err) if mimir_blockbuilder::scheduler::is_no_job_available(&err) => return out,
            Err(err) => panic!("assign job: {err}"),
        }
    }
}

pub fn require_gaps(metrics: &SchedulerMetrics, planned: i64, committed: i64) {
    assert_eq!(
        metrics
            .job_gap_detected
            .with_label_values(&["planned"])
            .get() as i64,
        planned
    );
    assert_eq!(
        metrics
            .job_gap_detected
            .with_label_values(&["committed"])
            .get() as i64,
        committed
    );
}

pub fn partition_offsets(partition: i32, start: i64, resume: i64, end: i64) -> PartitionOffsets {
    PartitionOffsets {
        partition,
        start,
        resume,
        end,
    }
}

pub fn offset_time(offset: i64, time: DateTime<Utc>) -> OffsetTime {
    OffsetTime { offset, time }
}

pub fn scanner_with(
    finder: Arc<dyn OffsetStore>,
    topic: &str,
    end_time: DateTime<Utc>,
    job_size: Duration,
    max_scan_age: Duration,
) -> OffsetScanner {
    mimir_blockbuilder::scheduler::new_offset_scanner(
        vec![finder],
        topic.to_string(),
        end_time,
        job_size,
        max_scan_age,
        prometheus::Histogram::with_opts(prometheus::HistogramOpts::new(
            "test_probe_delta_seconds",
            "test",
        ))
        .unwrap(),
    )
}

pub fn run_populate_initial_jobs(
    sched: &BlockBuilderScheduler,
    finder: Arc<dyn OffsetStore>,
    offsets_by_partition: HashMap<i32, Vec<Option<PartitionOffsets>>>,
) {
    let end_time = Utc.with_ymd_and_hms(2025, 3, 1, 11, 0, 0).unwrap();
    let scanner = mimir_blockbuilder::scheduler::new_offset_scanner(
        vec![finder],
        "ingest".to_string(),
        end_time,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        sched.metrics.probe_record_time_delta.clone(),
    );
    let ctx = ServiceContext::background();
    mimir_common::block_on_for_tests(sched.populate_initial_jobs(
        &ctx,
        &offsets_by_partition,
        &scanner,
    ));
}

pub fn scan_times(
    end: DateTime<Utc>,
    job_size: Duration,
    min: DateTime<Utc>,
) -> Vec<DateTime<Utc>> {
    scan_probe_times(end, job_size, min)
}

pub async fn start_service_async(sched: &BlockBuilderScheduler) -> Result<(), ServiceError> {
    let ctx = ServiceContext::background();
    sched.start_async(ctx.clone()).await?;
    sched.await_running_ctx(ctx).await
}

pub async fn stop_service_async(sched: &BlockBuilderScheduler) -> Result<(), ServiceError> {
    let ctx = ServiceContext::background();
    sched.stop_async();
    sched.await_terminated_ctx(ctx).await
}

pub fn service_state(sched: &BlockBuilderScheduler) -> State {
    sched.state()
}

pub async fn wait_until<F: FnMut() -> bool>(mut f: F) {
    for _ in 0..1000 {
        if f() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("condition not met");
}

pub struct PartitionedOffsetFinder {
    pub by_partition: HashMap<i32, Arc<MockOffsetFinder>>,
}

#[async_trait::async_trait]
impl OffsetStore for PartitionedOffsetFinder {
    async fn offset_after_time(
        &self,
        ctx: &ServiceContext,
        topic: &str,
        partition: i32,
        t: DateTime<Utc>,
    ) -> Result<(i64, DateTime<Utc>, bool), String> {
        let finder = self
            .by_partition
            .get(&partition)
            .ok_or_else(|| format!("unexpected probe for partition {partition}"))?;
        finder.offset_after_time(ctx, topic, partition, t).await
    }
}

#[allow(clippy::type_complexity)]
pub fn build_populate_inputs(
    num_clusters: usize,
    record_time: DateTime<Utc>,
    ranges: HashMap<i32, HashMap<i32, OffsetRange>>,
) -> (
    HashMap<i32, Vec<Option<PartitionOffsets>>>,
    Vec<Arc<dyn OffsetStore>>,
) {
    let mut offsets_by_partition = HashMap::new();
    let mut finders: Vec<Arc<PartitionedOffsetFinder>> = (0..num_clusters)
        .map(|_| {
            Arc::new(PartitionedOffsetFinder {
                by_partition: HashMap::new(),
            })
        })
        .collect();
    for (partition, by_cluster) in ranges {
        let mut slots = vec![None; num_clusters];
        for (cluster_id, r) in by_cluster {
            slots[cluster_id as usize] = Some(partition_offsets(
                partition,
                r.start_offset,
                r.start_offset,
                r.end_offset,
            ));
            let finder = Arc::new(MockOffsetFinder::new(
                vec![offset_time(r.start_offset, record_time)],
                r.end_offset,
            ));
            Arc::get_mut(&mut finders[cluster_id as usize])
                .unwrap()
                .by_partition
                .insert(partition, finder);
        }
        offsets_by_partition.insert(partition, slots);
    }
    let stores = finders
        .into_iter()
        .map(|f| f as Arc<dyn OffsetStore>)
        .collect();
    (offsets_by_partition, stores)
}

/// Mock offset finder matching Go's mockOffsetFinder.
pub struct MockOffsetFinder {
    pub offsets: Vec<OffsetTime>,
    pub end: i64,
    pub err: Option<String>,
    pub distinct_times: parking_lot::Mutex<Vec<DateTime<Utc>>>,
}

impl MockOffsetFinder {
    pub fn new(offsets: Vec<OffsetTime>, end: i64) -> Self {
        Self {
            offsets,
            end,
            err: None,
            distinct_times: parking_lot::Mutex::new(Vec::new()),
        }
    }

    pub fn with_error(err: &str) -> Self {
        Self {
            offsets: Vec::new(),
            end: 0,
            err: Some(err.to_string()),
            distinct_times: parking_lot::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl OffsetStore for MockOffsetFinder {
    async fn offset_after_time(
        &self,
        _ctx: &ServiceContext,
        _topic: &str,
        _partition: i32,
        t: DateTime<Utc>,
    ) -> Result<(i64, DateTime<Utc>, bool), String> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        let mut distinct = self.distinct_times.lock();
        if !distinct.contains(&t) {
            distinct.push(t);
        }
        let mut mint: Option<DateTime<Utc>> = None;
        let mut off = -1;
        for pair in &self.offsets {
            if pair.time > t && mint.is_none_or(|m| m > pair.time) {
                mint = Some(pair.time);
                off = pair.offset;
            }
        }
        match mint {
            None => Ok((self.end, DateTime::<Utc>::UNIX_EPOCH, true)),
            Some(mint) => Ok((off, mint, false)),
        }
    }
}

pub fn single_cluster_offsets(
    metrics: Arc<SchedulerMetrics>,
) -> mimir_blockbuilder::scheduler::SingleClusterOffsets {
    new_single_cluster_offsets(metrics)
}

pub fn jobs(
    sched: &BlockBuilderScheduler,
) -> Arc<mimir_blockbuilder::scheduler::JobQueue<JobSpec>> {
    sched.jobs_queue().expect("job queue initialized")
}

pub fn job_exists(sched: &BlockBuilderScheduler, id: &str) -> bool {
    sched
        .jobs_queue()
        .is_some_and(|jobs| jobs.job(id).is_some())
}

pub fn job_spec(sched: &BlockBuilderScheduler, id: &str) -> Option<JobSpec> {
    sched
        .jobs_queue()
        .and_then(|jobs| jobs.job(id).map(|j| j.spec))
}

pub fn job_count(sched: &BlockBuilderScheduler) -> usize {
    sched.jobs_queue().map(|jobs| jobs.count()).unwrap_or(0)
}

pub async fn complete_observation(sched: &BlockBuilderScheduler) {
    sched
        .complete_observation_mode(&ServiceContext::background())
        .await
        .unwrap();
}

pub async fn flush_offsets(sched: &BlockBuilderScheduler) -> Result<(), String> {
    sched.flush_offsets_to_kafka().await
}

pub async fn fetch_committed(
    client: &Arc<KafkaClient>,
    group: &str,
    topic: &str,
) -> Result<HashMap<i32, i64>, String> {
    mimir_blockbuilder::scheduler::fetch_committed_offsets(client, group, topic).await
}

pub fn gather_metric(reg: &Registry, name: &str) -> String {
    use prometheus::Encoder;
    let mut buf = Vec::new();
    let encoder = prometheus::TextEncoder::new();
    let families: Vec<_> = reg
        .gather()
        .into_iter()
        .filter(|family| family.get_name() == name)
        .collect();
    encoder.encode(&families, &mut buf).unwrap();
    String::from_utf8(buf).unwrap()
}

pub fn metric_line(reg: &Registry, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    for family in reg.gather() {
        if family.get_name() != name {
            continue;
        }
        for metric in family.get_metric() {
            let matches = labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == *key && label.get_value() == *value)
            });
            if matches {
                return Some(match family.get_field_type() {
                    prometheus::proto::MetricType::COUNTER => metric.get_counter().get_value(),
                    prometheus::proto::MetricType::GAUGE => metric.get_gauge().get_value(),
                    prometheus::proto::MetricType::HISTOGRAM => {
                        metric.get_histogram().get_sample_sum()
                    }
                    _ => 0.0,
                });
            }
        }
    }
    None
}

// --- kfake-broker (go-oracle) ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KfakeRecordInput {
    pub partition: i32,
    pub tenant: String,
    pub version: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    pub write_request: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KfakeBrokerRequest {
    pub topic: String,
    pub partitions: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
    #[serde(default)]
    pub records: Vec<KfakeRecordInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KfakePartitionOffset {
    pub partition: i32,
    pub start_offset: i64,
    pub end_offset: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KfakeBrokerReady {
    pub broker_addr: String,
    pub topic: String,
    #[serde(default)]
    pub offsets: Vec<KfakePartitionOffset>,
}

fn workspace_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .unwrap()
        .to_path_buf()
}

fn ensure_go_oracle_built() -> std::path::PathBuf {
    let bin = workspace_root().join("target/go-oracle");
    if bin.exists() {
        return bin;
    }
    let status = Command::new(workspace_root().join("scripts/build-go-oracle.sh"))
        .current_dir(workspace_root())
        .status()
        .unwrap();
    assert!(status.success(), "build go-oracle failed");
    bin
}

pub struct SpawnedKfakeBroker {
    child: Child,
    stdin: Option<ChildStdin>,
    pub ready: KfakeBrokerReady,
}

impl SpawnedKfakeBroker {
    pub fn spawn(req: &KfakeBrokerRequest) -> Self {
        Self::spawn_with_port(req, None)
    }

    pub fn spawn_with_port(req: &KfakeBrokerRequest, port: Option<u16>) -> Self {
        let bin = ensure_go_oracle_built();
        let mut value = serde_json::to_value(req).unwrap();
        if let (Some(port), Some(obj)) = (port, value.as_object_mut()) {
            obj.insert("port".to_string(), serde_json::Value::from(port));
        }
        let mut payload = serde_json::to_vec(&value).unwrap();
        payload.push(b'\n');

        let mut child = Command::new(&bin)
            .arg("kfake-broker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(&payload).unwrap();
        stdin.flush().unwrap();

        let stdout = child.stdout.take().unwrap();
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        if n == 0 {
            let mut stderr = String::new();
            if let Some(mut s) = child.stderr.take() {
                let _ = s.read_to_string(&mut stderr);
            }
            let status = child.wait().unwrap();
            panic!(
                "go-oracle kfake-broker exited before ready ({status}): {}",
                stderr.trim()
            );
        }
        let ready: KfakeBrokerReady = serde_json::from_str(&line).unwrap();
        Self {
            child,
            stdin: Some(stdin),
            ready,
        }
    }

    pub fn broker_addr(&self) -> &str {
        &self.ready.broker_addr
    }

    pub fn offsets(&self) -> &[KfakePartitionOffset] {
        &self.ready.offsets
    }
}

impl Drop for SpawnedKfakeBroker {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.child.wait();
    }
}

pub fn kfake_request(partitions: i32, records: Vec<(i32, i64)>) -> KfakeBrokerRequest {
    KfakeBrokerRequest {
        topic: "ingest".to_string(),
        partitions,
        compression: None,
        records: records
            .into_iter()
            .map(|(partition, ts)| KfakeRecordInput {
                partition,
                tenant: "tenant".to_string(),
                version: 2,
                compression: None,
                write_request: serde_json::json!({
                    "source": "API",
                    "timeseries": [{
                        "labels": [
                            {"name": "__name__", "value": "test_metric"},
                            {"name": "tenant", "value": "tenant"}
                        ],
                        "samples": [{"timestamp_ms": ts, "value": 1.0}],
                        "exemplars": [],
                        "histograms": []
                    }],
                    "metadata": []
                }),
            })
            .collect(),
    }
}
