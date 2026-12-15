//! Regression tests for the distributor audit findings P0-1, P0-2, P1-2, P1-4 and P1-6.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_common::errors::{ContextError, ErrorCause, ErrorWithStatus};
use mimir_config::{
    CostAttributionLabel, CostAttributionTrackerConfig, KafkaConfig, LimitsConfig,
    ReactiveLimiterConfig,
};
use mimir_distributor::costattribution::{Manager, DEFAULT_TRACKER_NAME};
use mimir_distributor::distributor::{
    FnPushPool, IngesterPushClient, PartitionWriteRequestOwned, PartitionWriter, PushDeadline,
};
use mimir_distributor::distributor_test_support::{
    prepare, prepare_ingest_storage_query, MockCall, Prepared, PrepConfig,
};
use mimir_distributor::errors::{
    wrap_deadline_exceeded_push_error, wrap_ingester_push_error, wrap_partitions_push_error_arc,
    ReplicasDidNotMatchError, TooManyClustersError,
};
use mimir_distributor::ha_tracker::{HaTracker, HaTrackerError};
use mimir_distributor::partition_writer::KafkaPartitionWriter;
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest, WriteResponse};
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};
use mimir_storage::ingest::{
    KafkaProducer, KafkaProducerClient, ProducerError, Writer, WriterOptions, WriterRecord,
};
use prometheus::Registry;

const USER: &str = "user";

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn series(pairs: &[(&str, &str)], ts_ms: i64) -> TimeSeries {
    TimeSeries {
        labels: pairs
            .iter()
            .map(|(n, v)| LabelPair::from_strs(n, v))
            .collect(),
        samples: vec![Sample {
            value: 1.0,
            timestamp_ms: ts_ms,
        }],
        ..Default::default()
    }
}

fn ha_series(cluster: &str, replica: &str, tag: &str) -> TimeSeries {
    series(
        &[
            ("__name__", "ha_metric"),
            ("cluster", cluster),
            ("__replica__", replica),
            ("tag", tag),
        ],
        now_ms(),
    )
}

fn req_of(series: Vec<TimeSeries>) -> WriteRequest {
    WriteRequest {
        timeseries: series,
        ..Default::default()
    }
}

fn pushed_series(p: &Prepared) -> Vec<TimeSeries> {
    let mut out = Vec::new();
    for ing in &p.ingesters {
        let calls: Vec<MockCall> = ing.calls.lock().expect("calls").clone();
        for call in calls {
            if call.name == "Push" {
                if let Some(req) = call.req {
                    out.extend(req.timeseries);
                }
            }
        }
    }
    out
}

fn label<'a>(ts: &'a TimeSeries, name: &str) -> Option<&'a str> {
    ts.labels
        .iter()
        .find(|l| l.name_str().ok() == Some(name))
        .and_then(|l| l.value_str().ok())
}

fn find_by_tag<'a>(all: &'a [TimeSeries], tag: &str) -> Vec<&'a TimeSeries> {
    all.iter().filter(|ts| label(ts, "tag") == Some(tag)).collect()
}

fn cause(err: &ErrorWithStatus) -> Option<ErrorCause> {
    err.details.map(|d| d.cause)
}

struct TestTracker {
    max_clusters: usize,
    elected: Mutex<HashMap<String, String>>,
}

impl TestTracker {
    fn new(max_clusters: usize) -> Arc<Self> {
        Arc::new(Self {
            max_clusters,
            elected: Mutex::new(HashMap::new()),
        })
    }
}

#[async_trait::async_trait]
impl HaTracker for TestTracker {
    async fn check_replica(
        &self,
        _user: &str,
        cluster: &str,
        replica: &str,
        _now_ms: i64,
        _sample_time_ms: i64,
    ) -> Result<(), HaTrackerError> {
        let mut elected = self.elected.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = elected.get(cluster) {
            if current == replica {
                return Ok(());
            }
            return Err(HaTrackerError::ReplicasDidNotMatch(
                ReplicasDidNotMatchError::new(replica, current.clone()),
            ));
        }
        if elected.len() >= self.max_clusters {
            return Err(HaTrackerError::TooManyClusters(TooManyClustersError::new(
                self.max_clusters as i64,
            )));
        }
        elected.insert(cluster.to_string(), replica.to_string());
        Ok(())
    }

    fn max_label_value_length(&self, _user: &str) -> i64 {
        2048
    }
}

fn ha_prepared(
    accept: bool,
    per_sample: bool,
    max_clusters: usize,
    happy_ingesters: usize,
) -> Prepared {
    let limits = LimitsConfig {
        accept_ha_samples: accept,
        ha_tracker_per_sample_dedupe: per_sample,
        ..LimitsConfig::default()
    };
    prepare(PrepConfig {
        limits,
        happy_ingesters,
        ha_tracker: Some(TestTracker::new(max_clusters)),
        ..Default::default()
    })
    .remove(0)
}

#[tokio::test]
async fn p0_1_accept_ha_samples_disabled_skips_dedupe() {
    let p = ha_prepared(false, false, 1, 1);
    let req = req_of(vec![
        ha_series("a", "r1", "x"),
        ha_series("a", "r2", "y"),
    ]);
    p.distributor
        .push_request(USER, req)
        .await
        .expect("push must be accepted untouched");
    let pushed = pushed_series(&p);
    assert_eq!(pushed.len(), 2);
    for ts in &pushed {
        assert!(label(ts, "__replica__").is_some(), "replica label stripped");
    }
}

#[tokio::test]
async fn p0_1_accept_ha_samples_enabled_runs_dedupe() {
    let p = ha_prepared(true, false, 1, 1);
    p.distributor
        .push_request(USER, req_of(vec![ha_series("a", "r1", "x")]))
        .await
        .expect("elected replica accepted");
    let err = p
        .distributor
        .push_request(USER, req_of(vec![ha_series("a", "r2", "y")]))
        .await
        .expect_err("non-elected replica deduped");
    assert_eq!(err.http_status, Some(202));
    assert_eq!(cause(&err), Some(ErrorCause::ReplicasDidNotMatch));
    let pushed = pushed_series(&p);
    assert_eq!(pushed.len(), 1);
    assert!(label(&pushed[0], "__replica__").is_none());
}

#[tokio::test]
async fn p0_2_per_sample_accepted_series_pushed_with_dedupe_error() {
    let p = ha_prepared(true, true, 2, 1);
    p.distributor
        .push_request(
            USER,
            req_of(vec![ha_series("a", "ra", "first"), ha_series("b", "rb", "first")]),
        )
        .await
        .expect("election");
    let err = p
        .distributor
        .push_request(
            USER,
            req_of(vec![
                ha_series("a", "ra", "second"),
                ha_series("b", "rb2", "second"),
            ]),
        )
        .await
        .expect_err("dedupe error expected");
    assert_eq!(err.http_status, Some(202));
    assert_eq!(cause(&err), Some(ErrorCause::ReplicasDidNotMatch));
    let pushed = pushed_series(&p);
    let second = find_by_tag(&pushed, "second");
    assert_eq!(second.len(), 1);
    assert_eq!(label(second[0], "cluster"), Some("a"));
    assert!(label(second[0], "__replica__").is_none());
}

#[tokio::test]
async fn p0_2_per_sample_accepted_series_pushed_with_too_many_clusters() {
    let p = ha_prepared(true, true, 1, 1);
    p.distributor
        .push_request(USER, req_of(vec![ha_series("a", "ra", "first")]))
        .await
        .expect("election");
    let err = p
        .distributor
        .push_request(
            USER,
            req_of(vec![
                ha_series("a", "ra", "second"),
                ha_series("c", "rc", "second"),
            ]),
        )
        .await
        .expect_err("too many clusters expected");
    assert_eq!(err.http_status, Some(400));
    assert_eq!(cause(&err), Some(ErrorCause::TooManyClusters));
    let pushed = pushed_series(&p);
    let second = find_by_tag(&pushed, "second");
    assert_eq!(second.len(), 1);
    assert_eq!(label(second[0], "cluster"), Some("a"));
}

#[tokio::test]
async fn p0_2_backend_push_error_wins_over_dedupe_error() {
    let p = ha_prepared(true, true, 2, 1);
    p.distributor
        .push_request(
            USER,
            req_of(vec![ha_series("a", "ra", "first"), ha_series("b", "rb", "first")]),
        )
        .await
        .expect("election must succeed");
    assert_eq!(find_by_tag(&pushed_series(&p), "first").len(), 2);

    p.ingesters[0].happy.store(false, std::sync::atomic::Ordering::SeqCst);
    let err = p
        .distributor
        .push_request(
            USER,
            req_of(vec![
                ha_series("a", "ra", "second"),
                ha_series("b", "rb2", "second"),
            ]),
        )
        .await
        .expect_err("backend error expected");
    let reached_backend = pushed_series(&p);
    let second = find_by_tag(&reached_backend, "second");
    assert_eq!(second.len(), 1, "the accepted primary must reach the failing backend");
    assert_eq!(label(second[0], "cluster"), Some("a"));
    assert_ne!(err.http_status, Some(202));
    assert_ne!(cause(&err), Some(ErrorCause::ReplicasDidNotMatch));
    assert!(
        err.message.contains("Fail"),
        "error must identify the injected backend failure: {}",
        err.message
    );
}

#[tokio::test]
async fn p0_2_nothing_accepted_returns_dedupe_error_without_push() {
    let p = ha_prepared(true, true, 2, 1);
    p.distributor
        .push_request(
            USER,
            req_of(vec![ha_series("a", "ra", "first"), ha_series("b", "rb", "first")]),
        )
        .await
        .expect("election");
    let before = pushed_series(&p).len();
    let err = p
        .distributor
        .push_request(
            USER,
            req_of(vec![
                ha_series("a", "ra2", "second"),
                ha_series("b", "rb2", "second"),
            ]),
        )
        .await
        .expect_err("dedupe error expected");
    assert_eq!(err.http_status, Some(202));
    assert_eq!(pushed_series(&p).len(), before);
}

fn reactive_prepared() -> (Prepared, Registry) {
    let p = prepare(PrepConfig {
        configure: Some(Box::new(|cfg| {
            cfg.reactive_limiter = ReactiveLimiterConfig {
                enabled: true,
                min_limit: 1,
                max_limit: 1,
                initial_limit: 1,
                initial_rejection_factor: 0.0,
                max_rejection_factor: 0.0,
                ..ReactiveLimiterConfig::default()
            };
        })),
        ..Default::default()
    })
    .remove(0);
    let reg = p.registry.clone();
    (p, reg)
}

fn metric_sum(reg: &Registry, name: &str, filter: &[(&str, &str)]) -> Option<f64> {
    let mut found = false;
    let mut sum = 0.0;
    for mf in reg.gather() {
        if mf.get_name() != name {
            continue;
        }
        for m in mf.get_metric() {
            let ok = filter.iter().all(|(k, v)| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == *k && l.get_value() == *v)
            });
            if !ok {
                continue;
            }
            found = true;
            sum += if m.has_counter() {
                m.get_counter().get_value()
            } else {
                m.get_gauge().get_value()
            };
        }
    }
    found.then_some(sum)
}

struct GateClient {
    block_next: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl GateClient {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            block_next: std::sync::atomic::AtomicBool::new(true),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        })
    }
}

impl IngesterPushClient for GateClient {
    fn push<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a WriteRequest,
        _metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        Box::pin(async move {
            if self
                .block_next
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(WriteResponse::default())
        })
    }
}

fn gated(p: &mut Prepared) -> Arc<GateClient> {
    let gate = GateClient::new();
    let client: Arc<dyn IngesterPushClient> = gate.clone();
    p.distributor.ingester_pool = Arc::new(FnPushPool(
        move |_: &mimir_proto::ringpb::InstanceDesc| Ok(Arc::clone(&client)),
    ));
    gate
}

async fn within<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), fut)
        .await
        .expect("test step must complete")
}

fn inflight(p: &Prepared) -> (i64, i64) {
    (
        p.distributor
            .inflight_push_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        p.distributor
            .inflight_push_requests_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
    )
}

#[tokio::test]
async fn p1_4_reactive_limiter_metrics_registered_and_enforced() {
    let (mut p, reg) = reactive_prepared();
    let gate = gated(&mut p);
    let limiter = p
        .distributor
        .reactive_limiter
        .clone()
        .expect("reactive limiter enabled");
    for name in [
        "cortex_distributor_reactive_limiter_inflight_limit",
        "cortex_distributor_reactive_limiter_inflight_requests",
        "cortex_distributor_reactive_limiter_queued_requests",
    ] {
        assert!(metric_sum(&reg, name, &[]).is_some(), "{name} not registered");
    }
    assert!(limiter.can_acquire_permit());

    let req = req_of(vec![series(&[("__name__", "m")], now_ms())]);
    let distributor = p.distributor.clone();
    let first_req = req.clone();
    let first = tokio::spawn(async move { distributor.push_request(USER, first_req).await });
    within(gate.entered.notified()).await;

    assert_eq!(inflight(&p).0, 1);
    assert!(
        limiter.try_acquire_permit().is_none(),
        "the admitted push must own the only permit"
    );
    let err = within(p.distributor.push_request(USER, req.clone()))
        .await
        .expect_err("limiter must reject while the first push holds the permit");
    assert_eq!(cause(&err), Some(ErrorCause::InstanceLimit));
    assert_eq!(
        metric_sum(
            &reg,
            "cortex_distributor_instance_rejected_requests_total",
            &[("reason", "distributor_max_inflight_push_requests")]
        ),
        Some(1.0)
    );
    assert_eq!(inflight(&p).0, 1, "the rejected push must not leak a count");

    gate.release.notify_one();
    within(first).await.expect("join").expect("first push succeeds");
    assert_eq!(inflight(&p), (0, 0));
    assert!(
        limiter.try_acquire_permit().is_some(),
        "permit must be released when the push finishes"
    );
    drop(limiter);
    within(p.distributor.push_request(USER, req.clone()))
        .await
        .expect("readmitted once the permit is free");

    p.ingesters[0].happy.store(false, std::sync::atomic::Ordering::SeqCst);
    let real: Arc<dyn IngesterPushClient> = p.ingesters[0].clone();
    p.distributor.ingester_pool = Arc::new(FnPushPool(
        move |_: &mimir_proto::ringpb::InstanceDesc| Ok(Arc::clone(&real)),
    ));
    within(p.distributor.push_request(USER, req.clone()))
        .await
        .expect_err("backend failure");
    assert_eq!(inflight(&p), (0, 0));
    let limiter = p.distributor.reactive_limiter.clone().expect("limiter");
    assert!(
        limiter.try_acquire_permit().is_some(),
        "a failed push must also give its permit back"
    );
}

#[tokio::test]
async fn p1_4_cancelling_a_queued_push_releases_its_inflight_accounting() {
    let mut p = prepare(PrepConfig {
        configure: Some(Box::new(|cfg| {
            cfg.reactive_limiter = ReactiveLimiterConfig {
                enabled: true,
                min_limit: 1,
                max_limit: 1,
                initial_limit: 1,
                initial_rejection_factor: 2.0,
                max_rejection_factor: 3.0,
                ..ReactiveLimiterConfig::default()
            };
        })),
        ..Default::default()
    })
    .remove(0);
    let gate = gated(&mut p);
    let limiter = p.distributor.reactive_limiter.clone().expect("limiter");
    let req = req_of(vec![series(&[("__name__", "m")], now_ms())]);

    let distributor = p.distributor.clone();
    let first_req = req.clone();
    let first = tokio::spawn(async move { distributor.push_request(USER, first_req).await });
    within(gate.entered.notified()).await;
    let baseline = inflight(&p);
    assert_eq!(baseline.0, 1);
    assert!(baseline.1 > 0);

    let distributor = p.distributor.clone();
    let queued = tokio::spawn(async move { distributor.push_request(USER, req).await });
    within(async {
        while limiter.metrics().queued_requests == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(inflight(&p).0, 2, "the queued push is accounted before it waits");

    queued.abort();
    let joined = within(queued).await;
    assert!(joined.expect_err("aborted").is_cancelled());
    assert_eq!(
        inflight(&p),
        baseline,
        "an aborted queued push must give back its request count and bytes"
    );

    gate.release.notify_one();
    within(first).await.expect("join").expect("first push succeeds");
    assert_eq!(inflight(&p), (0, 0));
}

#[test]
fn p1_4_invalid_reactive_limiter_config_is_a_startup_error() {
    let cfg = mimir_distributor::distributor::Config {
        reactive_limiter: ReactiveLimiterConfig {
            enabled: true,
            min_limit: 10,
            max_limit: 2,
            ..ReactiveLimiterConfig::default()
        },
        ..Default::default()
    };
    let err = cfg
        .validate(&LimitsConfig::default(), false, 1)
        .expect_err("min_limit above max_limit must be rejected");
    assert!(err.contains("min_limit"), "{err}");

    let p = prepare(PrepConfig::default()).remove(0);
    let err = mimir_distributor::distributor::Distributor::builder(
        cfg,
        p.distributor.limits.clone(),
        p.distributor.ingesters_ring.clone(),
        p.distributor.ingester_pool.clone(),
    )
    .try_build()
    .err()
    .expect("builder must refuse an invalid enabled limiter");
    assert!(err.contains("min_limit"), "{err}");
}

fn attribution_limits() -> LimitsConfig {
    let mut trackers = BTreeMap::new();
    trackers.insert(
        DEFAULT_TRACKER_NAME.to_string(),
        CostAttributionTrackerConfig {
            labels: vec![CostAttributionLabel {
                input: "team".to_string(),
                output: "my_team".to_string(),
            }],
            internal: false,
        },
    );
    LimitsConfig {
        cost_attribution_trackers: trackers,
        max_cost_attribution_cardinality: 100,
        ..LimitsConfig::default()
    }
}

fn attributed(limits: LimitsConfig) -> (Prepared, Registry) {
    let mut p = prepare(PrepConfig {
        limits,
        ..Default::default()
    })
    .remove(0);
    let ca_reg = Registry::new();
    let mgr = Manager::new(
        Duration::from_secs(10),
        (*p.distributor.limits).clone(),
        None,
        &ca_reg,
    )
    .expect("manager");
    p.distributor.cost_attribution = Some(mgr);
    (p, ca_reg)
}

#[tokio::test]
async fn p1_6_received_samples_attributed() {
    let (p, ca_reg) = attributed(attribution_limits());
    p.distributor
        .push_request(USER, req_of(vec![series(&[("__name__", "m"), ("team", "a")], now_ms())]))
        .await
        .expect("push");
    assert_eq!(
        metric_sum(
            &ca_reg,
            "cortex_distributor_received_attributed_samples_total",
            &[("my_team", "a")]
        ),
        Some(1.0)
    );
}

#[tokio::test]
async fn p1_6_validation_discards_attributed_except_duplicate_timestamp() {
    let (p, ca_reg) = attributed(attribution_limits());
    let too_new = now_ms() + 24 * 3600 * 1000;
    let _ = p
        .distributor
        .push_request(USER, req_of(vec![series(&[("__name__", "m"), ("team", "b")], too_new)]))
        .await;
    let discarded = metric_sum(
        &ca_reg,
        "cortex_discarded_attributed_samples_total",
        &[("my_team", "b")],
    )
    .unwrap_or(0.0);
    assert!(discarded >= 1.0, "discarded sample must be attributed");

    let t = now_ms();
    let mut dup = series(&[("__name__", "m"), ("team", "c")], t);
    dup.samples.push(Sample {
        value: 2.0,
        timestamp_ms: t,
    });
    let _ = p.distributor.push_request(USER, req_of(vec![dup])).await;
    assert_eq!(
        metric_sum(
            &ca_reg,
            "cortex_discarded_attributed_samples_total",
            &[("my_team", "c"), ("reason", "sample_duplicate_timestamp")]
        )
        .unwrap_or(0.0),
        0.0
    );
}

#[tokio::test]
async fn p1_6_rate_limited_samples_attributed() {
    let limits = LimitsConfig {
        ingestion_rate: 1.0,
        ingestion_burst_size: 1,
        ..attribution_limits()
    };
    let (p, ca_reg) = attributed(limits);
    let t = now_ms();
    let mut ts = series(&[("__name__", "m"), ("team", "d")], t);
    for i in 1..5 {
        ts.samples.push(Sample {
            value: i as f64,
            timestamp_ms: t + i,
        });
    }
    let err = p
        .distributor
        .push_request(USER, req_of(vec![ts]))
        .await
        .expect_err("rate limited");
    assert_eq!(cause(&err), Some(ErrorCause::IngestionRateLimited));
    assert_eq!(
        metric_sum(
            &ca_reg,
            "cortex_discarded_attributed_samples_total",
            &[("my_team", "d"), ("reason", "rate_limited")]
        ),
        Some(5.0)
    );
}

fn assert_timeout_near(p: &Prepared, expected: Duration) {
    let timeout = p
        .partition_writer
        .timeouts()
        .last()
        .copied()
        .flatten()
        .expect("partition write carries a timeout");
    assert!(
        timeout <= expected && timeout + Duration::from_millis(500) >= expected,
        "{timeout:?} must be the remaining budget of {expected:?}"
    );
}

#[tokio::test]
async fn p1_2_partition_write_timeout_follows_migration_config() {
    let mut p = prepare_ingest_storage_query(PrepConfig::default()).remove(0);
    let req = req_of(vec![series(&[("__name__", "m")], now_ms())]);
    let remote_timeout = p.distributor.cfg.remote_timeout;
    p.distributor
        .push_request(USER, req.clone())
        .await
        .expect("push");
    assert_timeout_near(&p, remote_timeout);

    p.distributor.cfg.ingest_storage_max_wait_time = Duration::from_secs(7);
    p.distributor
        .push_request(USER, req.clone())
        .await
        .expect("push");
    assert_timeout_near(&p, Duration::from_secs(7));

    p.distributor.cfg.ingest_storage_send_to_ingesters = false;
    p.distributor
        .push_request(USER, req)
        .await
        .expect("push");
    assert_timeout_near(&p, remote_timeout);
}

struct NeverAckBroker;

impl KafkaProducerClient for NeverAckBroker {
    fn produce(
        &self,
        _record: WriterRecord,
        _on_done: Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>,
    ) {
    }
    fn buffered_produce_bytes(&self) -> i64 {
        0
    }
    fn buffered_produce_records(&self) -> i64 {
        0
    }
    fn close(&self) {}
}

#[tokio::test]
async fn p1_2_kafka_partition_writer_enforces_deadline() {
    let producer = KafkaProducer::new(Arc::new(NeverAckBroker), 0, None);
    let kafka_cfg = KafkaConfig {
        address: mimir_config::StringSliceCSV(vec!["127.0.0.1:9".into()]),
        topic: "ingest".into(),
        ..Default::default()
    };
    let writer = Writer::new(kafka_cfg, None, WriterOptions::default())
        .expect("writer")
        .with_producer(producer);
    let kafka = KafkaPartitionWriter::new(Arc::new(writer));
    let requests = vec![PartitionWriteRequestOwned {
        partition_id: 0,
        write_request: req_of(vec![series(&[("__name__", "m")], now_ms())]),
        raw_timeseries: Vec::new(),
    }];
    let res = tokio::time::timeout(
        Duration::from_secs(10),
        kafka.write_partitions("ingest", USER, requests, Some(Duration::from_millis(50))),
    )
    .await
    .expect("writer must honour the deadline");
    let err = res.expect_err("deadline expected");
    assert!(mimir_common::errors::error_has_context_error(
        err.as_ref(),
        ContextError::DeadlineExceeded
    ));

    let p = prepare(PrepConfig::default()).remove(0);
    let wrapped = wrap_deadline_exceeded_push_error(Box::new(wrap_partitions_push_error_arc(err)));
    let status = p.distributor.handle_push_error(wrapped.as_ref());
    assert_eq!(status.ctx_err, Some(ContextError::DeadlineExceeded));
}

#[test]
fn p1_2_wrap_ingester_push_error_keeps_context_errors() {
    let wrapped = wrap_ingester_push_error(&ContextError::DeadlineExceeded, "ingester-0");
    assert!(mimir_common::errors::error_has_context_error(
        wrapped.as_ref(),
        ContextError::DeadlineExceeded
    ));
    assert!(wrapped.to_string().contains("ingester-0"));
    let wrapped = wrap_ingester_push_error(&ContextError::Canceled, "ingester-0");
    assert!(mimir_common::errors::error_has_context_error(
        wrapped.as_ref(),
        ContextError::Canceled
    ));
}

struct DeadlineRecordingClient(Arc<Mutex<Vec<Option<tokio::time::Instant>>>>);

impl IngesterPushClient for DeadlineRecordingClient {
    fn push<'a>(
        &'a self,
        ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a WriteRequest,
        _metadata: &'a tonic::metadata::MetadataMap,
    ) -> futures::future::BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        let deadline = ctx.value::<PushDeadline, PushDeadline>().map(|d| d.0);
        self.0.lock().expect("deadlines").push(deadline);
        Box::pin(async { Ok(WriteResponse::default()) })
    }
}

#[tokio::test]
async fn p1_2_ingester_push_carries_push_deadline() {
    let mut p = prepare(PrepConfig::default()).remove(0);
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let client: Arc<dyn IngesterPushClient> =
        Arc::new(DeadlineRecordingClient(Arc::clone(&recorded)));
    p.distributor.ingester_pool = Arc::new(FnPushPool(
        move |_: &mimir_proto::ringpb::InstanceDesc| Ok(Arc::clone(&client)),
    ));
    let remote_timeout = p.distributor.cfg.remote_timeout;
    let before = tokio::time::Instant::now();
    p.distributor
        .push_request(USER, req_of(vec![series(&[("__name__", "m")], now_ms())]))
        .await
        .expect("push");
    let after = tokio::time::Instant::now();
    let deadlines = recorded.lock().expect("deadlines").clone();
    assert!(!deadlines.is_empty());
    for d in deadlines {
        let d = d.expect("PushDeadline attached to the ring context");
        assert!(d >= before + remote_timeout && d <= after + remote_timeout);
    }
}

fn label_set(ts: &TimeSeries) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = ts
        .labels
        .iter()
        .map(|l| {
            (
                l.name_str().unwrap_or_default().to_string(),
                l.value_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    out.sort();
    out
}

fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = items
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn p0_1_ha_dedupe_counters_are_the_registered_ones_and_cleaned_per_tenant() {
    for per_sample in [false, true] {
        let p = ha_prepared(true, per_sample, 1, 1);
        let reg = p.registry.clone();
        p.distributor
            .push_request(USER, req_of(vec![ha_series("a", "r1", "x")]))
            .await
            .expect("elected replica accepted");
        p.distributor
            .push_request(USER, req_of(vec![ha_series("a", "r2", "y")]))
            .await
            .expect_err("secondary replica deduped");
        assert_eq!(
            metric_sum(
                &reg,
                "cortex_distributor_deduped_samples_total",
                &[("user", USER), ("cluster", "a")]
            ),
            Some(1.0),
            "per_sample={per_sample}"
        );

        p.distributor
            .push_request(USER, req_of(vec![series(&[("__name__", "plain")], now_ms())]))
            .await
            .expect("non-HA sample accepted");
        assert_eq!(
            metric_sum(
                &reg,
                "cortex_distributor_non_ha_samples_received_total",
                &[("user", USER)]
            ),
            Some(1.0),
            "per_sample={per_sample}"
        );

        p.distributor
            .push_request(USER, req_of(vec![ha_series("c", "rc", "z")]))
            .await
            .expect_err("second cluster rejected");
        assert_eq!(
            metric_sum(
                &reg,
                "cortex_discarded_samples_total",
                &[("user", USER), ("reason", "too_many_ha_clusters")]
            ),
            Some(1.0),
            "per_sample={per_sample}"
        );

        p.distributor.cleanup_inactive_user(USER);
        for (name, extra) in [
            ("cortex_distributor_deduped_samples_total", ("reason", "")),
            ("cortex_distributor_non_ha_samples_received_total", ("reason", "")),
            ("cortex_discarded_samples_total", ("reason", "too_many_ha_clusters")),
        ] {
            let filter: Vec<(&str, &str)> = if extra.1.is_empty() {
                vec![("user", USER)]
            } else {
                vec![("user", USER), extra]
            };
            assert_eq!(
                metric_sum(&reg, name, &filter),
                None,
                "{name} must be removed with the tenant (per_sample={per_sample})"
            );
        }
    }
}

#[tokio::test]
async fn p0_1_disabled_tracker_still_strips_the_replica_label() {
    for per_sample in [false, true] {
        let limits = LimitsConfig {
            accept_ha_samples: true,
            ha_tracker_per_sample_dedupe: per_sample,
            ..LimitsConfig::default()
        };
        let p = prepare(PrepConfig {
            limits,
            ..Default::default()
        })
        .remove(0);
        p.distributor
            .push_request(
                USER,
                req_of(vec![ha_series("a", "r1", "x"), ha_series("a", "r2", "y")]),
            )
            .await
            .expect("both replicas accepted without an election");
        let pushed = pushed_series(&p);
        assert_eq!(pushed.len(), 2, "per_sample={per_sample}");
        for ts in &pushed {
            assert!(
                label(ts, "__replica__").is_none(),
                "replica label must be stripped (per_sample={per_sample})"
            );
            assert_eq!(label(ts, "cluster"), Some("a"));
        }
    }
}

struct StaggeredPool {
    deadlines: Arc<Mutex<Vec<Option<tokio::time::Instant>>>>,
}

impl mimir_distributor::distributor::IngesterPushPool for StaggeredPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a mimir_proto::ringpb::InstanceDesc,
    ) -> futures::future::BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>> {
        let index: u64 = instance
            .id
            .rsplit('-')
            .next()
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        let client: Arc<dyn IngesterPushClient> =
            Arc::new(DeadlineRecordingClient(Arc::clone(&self.deadlines)));
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(index * 250)).await;
            Ok(client)
        })
    }
}

#[tokio::test]
async fn p1_2_backend_callbacks_share_one_remote_deadline() {
    let mut p = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    })
    .remove(0);
    let recorded = Arc::new(Mutex::new(Vec::new()));
    p.distributor.ingester_pool = Arc::new(StaggeredPool {
        deadlines: Arc::clone(&recorded),
    });
    let remote_timeout = p.distributor.cfg.remote_timeout;
    let before = tokio::time::Instant::now();
    p.distributor
        .push_request(USER, req_of(vec![series(&[("__name__", "m")], now_ms())]))
        .await
        .expect("push");
    within(async {
        while recorded.lock().expect("deadlines").len() < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let deadlines: Vec<tokio::time::Instant> = recorded
        .lock()
        .expect("deadlines")
        .iter()
        .map(|d| d.expect("PushDeadline attached"))
        .collect();
    assert!(
        deadlines.windows(2).all(|w| w[0] == w[1]),
        "late callbacks must not restart the remote timeout: {deadlines:?}"
    );
    assert!(deadlines[0] <= before + Duration::from_millis(250) + remote_timeout);
}

#[tokio::test]
async fn p1_2_lazy_deadline_is_shared_and_shrinks() {
    let deadline = mimir_distributor::distributor::LazyDeadline::new(Duration::from_secs(5));
    let clone = deadline.clone();
    let first = deadline.instant();
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(clone.instant(), first);
    assert!(clone.remaining() <= Duration::from_secs(5) - Duration::from_millis(50));
    let expired = mimir_distributor::distributor::LazyDeadline::new(Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert_eq!(expired.remaining(), Duration::ZERO);
}

fn relabel_limits(scheme: mimir_config::NameValidationScheme) -> LimitsConfig {
    LimitsConfig {
        name_validation_scheme: scheme,
        metric_relabel_configs: vec![mimir_config::MetricRelabelConfig {
            source_labels: vec!["a".to_string()],
            regex: Some("(.*)".to_string()),
            target_label: Some("$1".to_string()),
            replacement: Some("x".to_string()),
            ..mimir_config::MetricRelabelConfig::default()
        }],
        ..LimitsConfig::default()
    }
}

#[tokio::test]
async fn relabel_target_validation_follows_the_tenant_name_scheme_on_push() {
    let input = || {
        req_of(vec![series(
            &[("__name__", "m"), ("a", "bad-name")],
            now_ms(),
        )])
    };

    let utf8 = prepare(PrepConfig {
        limits: relabel_limits(mimir_config::NameValidationScheme::Utf8),
        ..Default::default()
    })
    .remove(0);
    utf8.distributor
        .push_request(USER, input())
        .await
        .expect("utf8 push");
    let pushed = pushed_series(&utf8);
    assert_eq!(pushed.len(), 1);
    assert_eq!(
        label_set(&pushed[0]),
        pairs(&[("__name__", "m"), ("a", "bad-name"), ("bad-name", "x")])
    );

    let legacy = prepare(PrepConfig {
        limits: relabel_limits(mimir_config::NameValidationScheme::Legacy),
        ..Default::default()
    })
    .remove(0);
    legacy
        .distributor
        .push_request(USER, input())
        .await
        .expect("legacy push");
    let pushed = pushed_series(&legacy);
    assert_eq!(pushed.len(), 1);
    assert_eq!(
        label_set(&pushed[0]),
        pairs(&[("__name__", "m"), ("a", "bad-name")])
    );
}
