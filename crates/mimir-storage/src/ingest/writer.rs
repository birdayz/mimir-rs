//! Kafka ingest_storage producer/writer client.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/ingest/writer.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mimir_common::errors::DISTRIBUTOR_MAX_WRITE_REQUEST_DATA_ITEM_SIZE;
use mimir_common::native_histogram::{
    HistogramOpts as NativeHistogramOpts, HistogramVec as NativeHistogramVec, SingleHistogram,
    DEF_BUCKETS,
};
use mimir_config::KafkaConfig;
use mimir_proto::cortexpb;
use mimir_proto::prost::Message;
use mimir_proto::zerocopy::BorrowedWriteRequest;
use parking_lot::RwLock;
use prometheus::{Counter, Histogram, HistogramOpts, Opts, Registry};
use thiserror::Error;

use kafka_protocol::error::ResponseError;

use super::compression::KafkaCompression;
use super::kafka_client::{KafkaClient, KafkaClientError, PartitionProduceBatch, ProduceRecord};
use super::util::{create_topics, IngestKafkaClient, SampledOnlyPropagator};
use super::version::{
    RecordCodecError, RecordSerializer, RecordVersion, SerializedKafkaRecord,
    MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT,
};
use super::writer_client::{
    KafkaProducer, KafkaWriterClientOptions, ProduceContext, ProduceResult, ProducerError,
    WriterRecord, WRITER_METRICS_PREFIX,
};

pub const DEFAULT_MAX_INFLIGHT_PRODUCE_REQUESTS: usize = 20;

pub fn err_write_request_data_item_too_large_msg() -> String {
    DISTRIBUTOR_MAX_WRITE_REQUEST_DATA_ITEM_SIZE.message(&format!(
        "the write request contains a timeseries or metadata item which is larger that the maximum allowed size of {MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT} bytes"
    ))
}

struct PartitionList<'a>(&'a [i32]);

impl std::fmt::Display for PartitionList<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[")?;
        for (i, partition) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(" ")?;
            }
            write!(f, "{partition}")?;
        }
        f.write_str("]")
    }
}

#[derive(Debug, Error)]
pub enum WriterError {
    #[error("kafka client error: {0}")]
    Kafka(#[from] KafkaClientError),
    #[error("record codec error: {0}")]
    Codec(#[from] RecordCodecError),
    #[error("compression config error: {0}")]
    Compression(#[from] anyhow::Error),
    #[error("{}", err_write_request_data_item_too_large_msg())]
    WriteRequestDataItemTooLarge,
    #[error("the Kafka writer client is not in the running state")]
    NotRunning,
    #[error("failed to write to partitions {}: {source}", PartitionList(.partitions))]
    FailedPartitions {
        partitions: Vec<i32>,
        source: ProducerError,
    },
    #[error("auto-create topics error: {0}")]
    AutoCreateTopics(String),
}

#[derive(Clone)]
pub struct WriterMetrics {
    pub latency: NativeHistogramVec,
    pub sent_bytes_total: Counter,
    pub input_bytes_total: Counter,
    pub records_per_request: Histogram,
    pub serialize_duration: SingleHistogram,
}

impl WriterMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        let latency = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                "cortex_ingest_storage_writer_latency_seconds",
                "Latency to write an incoming request to Kafka partitions.",
            )
            .buckets(DEF_BUCKETS.to_vec())
            .native(1.1, 100, Duration::from_secs(3600)),
            &["outcome"],
        )
        .expect("valid metric");
        let sent_bytes_total = Counter::with_opts(Opts::new(
            "cortex_ingest_storage_writer_sent_bytes_total",
            "Total number of bytes produced to the Kafka backend.",
        ))
        .expect("valid metric");
        let input_bytes_total = Counter::with_opts(Opts::new(
            "cortex_ingest_storage_writer_input_bytes_total",
            "Total number of bytes in write requests before conversion to the Kafka record format.",
        ))
        .expect("valid metric");
        let mut rpr_opts = HistogramOpts::new(
            "cortex_ingest_storage_writer_records_per_write_request",
            "The number of records a single per-partition write request has been split into.",
        );
        rpr_opts.buckets = prometheus::exponential_buckets(1.0, 2.0, 8).expect("valid buckets");
        let records_per_request = Histogram::with_opts(rpr_opts).expect("valid metric");
        let serialize_duration = SingleHistogram::new(
            NativeHistogramOpts::new(
                "cortex_ingest_storage_writer_serialize_duration_seconds",
                "Time spent serializing an incoming request to Kafka records.",
            )
            .buckets(DEF_BUCKETS.to_vec())
            .native(1.1, 100, Duration::from_secs(3600)),
        )
        .expect("valid metric");

        if let Some(reg) = registry {
            let _ = reg.register(Box::new(latency.clone()));
            let _ = reg.register(Box::new(sent_bytes_total.clone()));
            let _ = reg.register(Box::new(input_bytes_total.clone()));
            let _ = reg.register(Box::new(records_per_request.clone()));
            let _ = reg.register(Box::new(serialize_duration.clone()));
        }

        Self {
            latency,
            sent_bytes_total,
            input_bytes_total,
            records_per_request,
            serialize_duration,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PartitionWriteRequest<'a> {
    pub partition_id: i32,
    pub write_request: &'a cortexpb::WriteRequest,
}

pub struct PartitionWriteRequestWithRaw<'a> {
    pub partition_id: i32,
    pub write_request: &'a cortexpb::WriteRequest,
    pub raw_timeseries: Option<&'a [Option<Bytes>]>,
}

/// Produces `cortexpb::WriteRequest`s to Kafka using record format v0, v1, or v2 and the
/// configured Kafka batch compression codec.
pub struct IngestWriter {
    client: Arc<KafkaClient>,
    serializer: RecordSerializer,
    compression: KafkaCompression,
    max_record_size_bytes: usize,
    write_timeout: Duration,
    metrics: WriterMetrics,
}

#[doc(hidden)]
pub fn ingest_writer_retriable_err(err: &KafkaClientError) -> bool {
    match err {
        KafkaClientError::Broker(resp) => super::kgo_retry::is_retriable_response_error(*resp),
        KafkaClientError::Io(_)
        | KafkaClientError::RequestTimeout(_)
        | KafkaClientError::ConnectTimeout { .. }
        | KafkaClientError::ChosenBrokerDead
        | KafkaClientError::ConnectionClosed
        | KafkaClientError::UnknownController(_)
        | KafkaClientError::UnknownBroker => true,
        _ => false,
    }
}

impl IngestWriter {
    pub fn from_config(
        cfg: &KafkaConfig,
        registry: Option<&Registry>,
    ) -> Result<Self, WriterError> {
        let client = Arc::new(
            IngestKafkaClient::from_config_for_producer(cfg, None)?.into_inner(),
        );
        let version = RecordVersion::from_i64(cfg.producer_record_version)?;
        let compression: KafkaCompression = if cfg.producer_compression.trim().is_empty() {
            KafkaCompression::Snappy
        } else {
            cfg.producer_compression.parse()?
        };
        let max_record_size_bytes = if cfg.producer_max_record_size_bytes <= 0 {
            MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT
        } else {
            cfg.producer_max_record_size_bytes as usize
        };
        let raw_wt = Duration::from_nanos(cfg.write_timeout.as_nanos().max(0) as u64);
        let write_timeout = if raw_wt.is_zero() {
            Duration::from_secs(10)
        } else {
            raw_wt
        };
        let mut w = Self::with_client(
            client,
            version,
            compression,
            max_record_size_bytes,
            registry,
        );
        w.write_timeout = write_timeout;
        Ok(w)
    }

    pub fn with_client(
        client: Arc<KafkaClient>,
        version: RecordVersion,
        compression: KafkaCompression,
        max_record_size_bytes: usize,
        registry: Option<&Registry>,
    ) -> Self {
        let pt = client.produce_timeout();
        let write_timeout = if pt.is_zero() {
            Duration::from_secs(10)
        } else {
            pt
        };
        Self {
            client,
            serializer: RecordSerializer::new(version),
            compression,
            max_record_size_bytes,
            write_timeout,
            metrics: WriterMetrics::new(registry),
        }
    }

    pub fn compression(&self) -> KafkaCompression {
        self.compression
    }

    pub fn write_timeout(&self) -> Duration {
        self.write_timeout
    }

    pub fn kafka_client(&self) -> &Arc<KafkaClient> {
        &self.client
    }

    /// Serializes and produces `req` synchronously to `(topic, partition_id)`, returning the
    /// assigned base offset of the produced batch.
    pub async fn write_sync(
        &self,
        topic: &str,
        partition_id: i32,
        user_id: &str,
        req: &cortexpb::WriteRequest,
    ) -> Result<i64, WriterError> {
        let res = self
            .multi_write_sync(
                topic,
                user_id,
                &[PartitionWriteRequest {
                    partition_id,
                    write_request: req,
                }],
            )
            .await?;
        Ok(res.into_iter().next().map(|(_, off)| off).unwrap_or(-1))
    }

    /// Serializes and produces multiple partition requests, returning `(partition_id, base_offset)` pairs.
    pub async fn multi_write_sync(
        &self,
        topic: &str,
        user_id: &str,
        partition_requests: &[PartitionWriteRequest<'_>],
    ) -> Result<Vec<(i32, i64)>, WriterError> {
        let start = Instant::now();
        let mut by_partition: HashMap<i32, Vec<ProduceRecord>> = HashMap::new();
        type PartitionSpanEntries =
            Vec<(mimir_common::tracing::TraceContext, Option<[u8; 8]>, u64)>;
        let mut partition_spans: HashMap<i32, PartitionSpanEntries> = HashMap::new();
        let mut input_bytes = 0usize;
        let mut sent_bytes = 0usize;
        let active_tc = mimir_common::tracing::current_trace_context()
            .filter(mimir_common::tracing::TraceContext::is_sampled);
        let rt = mimir_common::tracing::global_tracing();

        for pr in partition_requests {
            let (recs, orig_size) = self.serializer.to_records(
                topic,
                pr.partition_id,
                user_id,
                pr.write_request,
                self.max_record_size_bytes,
            )?;
            if recs.is_empty() {
                continue;
            }
            self.metrics.records_per_request.observe(recs.len() as f64);
            input_bytes += orig_size;
            let entry = by_partition.entry(pr.partition_id).or_default();
            let start_ns = if active_tc.is_some()
                && rt.is_some_and(|r| r.enabled && r.exporter.is_some())
            {
                mimir_common::tracing::now_unix_nanos()
            } else {
                0
            };
            for mut r in recs {
                if let Some(ref tc) = active_tc {
                    r.headers.retain(|(k, _)| {
                        !k.eq_ignore_ascii_case("traceparent")
                            && !k.eq_ignore_ascii_case("tracestate")
                    });
                    let (prod_ctx, parent_span_id, tracing_enabled) =
                        mimir_common::tracing::start_kafka_sampled_span_context_with_runtime(
                            rt, tc,
                        );
                    SampledOnlyPropagator.inject_trace_context(Some(&prod_ctx), &mut r.headers);
                    if tracing_enabled && rt.is_some_and(|r| r.exporter.is_some()) {
                        partition_spans
                            .entry(pr.partition_id)
                            .or_default()
                            .push((prod_ctx, parent_span_id, start_ns));
                    }
                }
                sent_bytes += r.value.len();
                entry.push(ProduceRecord {
                    key: Some(r.key),
                    value: Some(r.value),
                    headers: r.headers,
                    timestamp_ms: None,
                });
            }
        }
        self.metrics
            .serialize_duration
            .observe(start.elapsed().as_secs_f64());

        if by_partition.is_empty() {
            return Ok(Vec::new());
        }

        use futures::future::BoxFuture;
        use futures::stream::{FuturesUnordered, StreamExt};

        struct PendingPartition {
            pid: i32,
            recs: Vec<ProduceRecord>,
            first_acked_offset: Option<i64>,
            last_err: Option<KafkaClientError>,
            retry_backoff: Duration,
        }

        let initial_pending: Vec<PendingPartition> = by_partition
            .into_iter()
            .map(|(pid, recs)| PendingPartition {
                pid,
                recs,
                first_acked_offset: None,
                last_err: None,
                retry_backoff: Duration::from_millis(25),
            })
            .collect();

        let mut results: Vec<Result<(i32, i64), (i32, WriterError)>> =
            Vec::with_capacity(initial_pending.len());
        let deadline = tokio::time::Instant::from_std(start + self.write_timeout);

        enum TaskOutcome {
            Produce {
                settled: Vec<Result<(i32, i64), (i32, WriterError)>>,
                retry_warm: Vec<PendingPartition>,
                retry_meta: Vec<PendingPartition>,
                retry_unknown: Vec<PendingPartition>,
            },
            Ready {
                settled: Vec<Result<(i32, i64), (i32, WriterError)>>,
                ready: Vec<PendingPartition>,
                allow_unknown_leader: bool,
            },
        }

        fn err_needs_meta_refresh(e: &KafkaClientError) -> bool {
            matches!(
                e,
                KafkaClientError::Broker(
                    ResponseError::NotLeaderOrFollower
                        | ResponseError::LeaderNotAvailable
                        | ResponseError::UnknownTopicOrPartition
                        | ResponseError::BrokerNotAvailable
                        | ResponseError::ReplicaNotAvailable
                        | ResponseError::FencedLeaderEpoch
                        | ResponseError::UnknownLeaderEpoch
                        | ResponseError::NotController
                ) | KafkaClientError::Io(_)
                    | KafkaClientError::ConnectionClosed
                    | KafkaClientError::ChosenBrokerDead
                    | KafkaClientError::ConnectTimeout { .. }
                    | KafkaClientError::RequestTimeout(_)
                    | KafkaClientError::UnknownBroker
                    | KafkaClientError::FirstReadEof(_)
            )
        }

        let client_arc = Arc::clone(&self.client);
        let write_timeout = self.write_timeout;
        let compression = self.compression;
        let topic_owned = topic.to_string();

        let spawn_broker_group = |leader: Option<i32>,
                                  group: Vec<PendingPartition>|
         -> BoxFuture<'static, TaskOutcome> {
            let client = Arc::clone(&client_arc);
            let topic_str = topic_owned.clone();
            Box::pin(async move {
                let mut settled = Vec::new();
                if start.elapsed() >= write_timeout {
                    for p in group {
                        settled.push(Err((
                            p.pid,
                            WriterError::Kafka(
                                p.last_err
                                    .unwrap_or(KafkaClientError::RequestTimeout(write_timeout)),
                            ),
                        )));
                    }
                    return TaskOutcome::Produce {
                        settled,
                        retry_warm: Vec::new(),
                        retry_meta: Vec::new(),
                        retry_unknown: Vec::new(),
                    };
                }

                let batches: Vec<PartitionProduceBatch> = group
                    .iter()
                    .map(|p| PartitionProduceBatch {
                        topic: topic_str.clone(),
                        partition: p.pid,
                        compression,
                        records: p.recs.clone(),
                    })
                    .collect();
                let deadlines = vec![Some(deadline); batches.len()];
                // Single-attempt, leader-pinned, detailed produce:
                // - preserves acknowledged split prefixes so retries never duplicate committed chunks,
                // - returns immediately on broker response so a moved/stalled sibling never consumes
                //   a healthy sibling's retry budget.
                let outcomes = client
                    .produce_multi_on_leader_once_detailed(leader, batches, deadlines, None)
                    .await;

                let mut retry_warm = Vec::new();
                let mut retry_meta = Vec::new();
                let mut retry_unknown = Vec::new();
                for (mut p, outcome) in group.into_iter().zip(outcomes) {
                    if let Some(first) = outcome.acked_chunks.first() {
                        p.first_acked_offset.get_or_insert(first.base_offset);
                    }
                    if outcome.unacked_start > 0 {
                        let drain_n = outcome.unacked_start.min(p.recs.len());
                        p.recs.drain(..drain_n);
                    }
                    match outcome.err {
                        None => {
                            settled.push(Ok((p.pid, p.first_acked_offset.unwrap_or(0))));
                        }
                        Some(_) if p.recs.is_empty() => {
                            settled.push(Ok((p.pid, p.first_acked_offset.unwrap_or(0))));
                        }
                        Some(KafkaClientError::Broker(ResponseError::MessageTooLarge)) => {
                            settled.push(Err((p.pid, WriterError::WriteRequestDataItemTooLarge)));
                        }
                        Some(KafkaClientError::Broker(ResponseError::UnknownTopicOrPartition)) => {
                            p.last_err = Some(KafkaClientError::Broker(
                                ResponseError::UnknownTopicOrPartition,
                            ));
                            let unknown_limit = write_timeout.min(Duration::from_secs(2));
                            if start.elapsed() >= unknown_limit {
                                settled.push(Err((
                                    p.pid,
                                    WriterError::Kafka(p.last_err.unwrap_or(
                                        KafkaClientError::RequestTimeout(write_timeout),
                                    )),
                                )));
                            } else {
                                retry_unknown.push(p);
                            }
                        }
                        Some(e) if ingest_writer_retriable_err(&e) => {
                            if start.elapsed() >= write_timeout {
                                settled.push(Err((p.pid, WriterError::Kafka(e))));
                            } else {
                                let needs_meta = err_needs_meta_refresh(&e)
                                    || client
                                        .cached_partition_leader_node(&topic_str, p.pid)
                                        .is_none();
                                p.last_err = Some(e);
                                p.retry_backoff = Duration::from_millis(25);
                                if needs_meta {
                                    retry_meta.push(p);
                                } else {
                                    retry_warm.push(p);
                                }
                            }
                        }
                        Some(e) => settled.push(Err((p.pid, WriterError::Kafka(e)))),
                    }
                }
                TaskOutcome::Produce {
                    settled,
                    retry_warm,
                    retry_meta,
                    retry_unknown,
                }
            })
        };

        let spawn_warm_backoff = |group: Vec<PendingPartition>| -> BoxFuture<'static, TaskOutcome> {
            Box::pin(async move {
                let remaining = write_timeout.saturating_sub(start.elapsed());
                if remaining.is_zero() {
                    let settled = group
                        .into_iter()
                        .map(|p| {
                            Err((
                                p.pid,
                                WriterError::Kafka(
                                    p.last_err
                                        .unwrap_or(KafkaClientError::RequestTimeout(write_timeout)),
                                ),
                            ))
                        })
                        .collect();
                    return TaskOutcome::Ready {
                        settled,
                        ready: Vec::new(),
                        allow_unknown_leader: false,
                    };
                }
                tokio::time::sleep(Duration::from_millis(25).min(remaining)).await;
                TaskOutcome::Ready {
                    settled: Vec::new(),
                    ready: group,
                    allow_unknown_leader: false,
                }
            })
        };

        let spawn_meta_refresh = |group: Vec<PendingPartition>,
                                  is_unknown: bool|
         -> BoxFuture<'static, TaskOutcome> {
            let client = Arc::clone(&client_arc);
            let topic_str = topic_owned.clone();
            Box::pin(async move {
                let limit = if is_unknown {
                    write_timeout.min(Duration::from_secs(2))
                } else {
                    write_timeout
                };
                let meta_remaining = limit.saturating_sub(start.elapsed());
                if !meta_remaining.is_zero() {
                    let _ = tokio::time::timeout(
                        meta_remaining,
                        client.refresh_metadata(&[topic_str.as_str()]),
                    )
                    .await;
                }
                if start.elapsed() >= limit {
                    let settled = group
                        .into_iter()
                        .map(|p| {
                            Err((
                                p.pid,
                                WriterError::Kafka(
                                    p.last_err
                                        .unwrap_or(KafkaClientError::RequestTimeout(write_timeout)),
                                ),
                            ))
                        })
                        .collect();
                    return TaskOutcome::Ready {
                        settled,
                        ready: Vec::new(),
                        allow_unknown_leader: true,
                    };
                }
                let mut ready = group;
                if is_unknown {
                    let mut backoff = Duration::from_millis(25);
                    for p in &mut ready {
                        backoff = backoff.max(p.retry_backoff);
                        p.retry_backoff = (p.retry_backoff * 2).min(Duration::from_millis(250));
                    }
                    let rem = limit.saturating_sub(start.elapsed());
                    if !rem.is_zero() {
                        tokio::time::sleep(backoff.min(rem)).await;
                    }
                }
                TaskOutcome::Ready {
                    settled: Vec::new(),
                    ready,
                    allow_unknown_leader: true,
                }
            })
        };

        let dispatch_partitions = |items: Vec<PendingPartition>,
                                   allow_unknown_leader: bool,
                                   tasks: &mut FuturesUnordered<BoxFuture<'static, TaskOutcome>>| {
            let mut by_leader: HashMap<i32, Vec<PendingPartition>> = HashMap::new();
            let mut leader_order: Vec<i32> = Vec::new();
            let mut cold: Vec<PendingPartition> = Vec::new();
            for p in items {
                if let Some(leader) = self.client.cached_partition_leader_node(topic, p.pid) {
                    if !by_leader.contains_key(&leader) {
                        leader_order.push(leader);
                    }
                    by_leader.entry(leader).or_default().push(p);
                } else {
                    cold.push(p);
                }
            }
            for leader in leader_order {
                if let Some(group) = by_leader.remove(&leader) {
                    tasks.push(spawn_broker_group(Some(leader), group));
                }
            }
            if !cold.is_empty() {
                if allow_unknown_leader {
                    tasks.push(spawn_broker_group(None, cold));
                } else {
                    tasks.push(spawn_meta_refresh(cold, false));
                }
            }
        };

        let mut tasks: FuturesUnordered<BoxFuture<'static, TaskOutcome>> = FuturesUnordered::new();
        // Start cached broker groups immediately and resolve only missing leaders concurrently!
        dispatch_partitions(initial_pending, false, &mut tasks);
        while let Some(out) = tasks.next().await {
            match out {
                TaskOutcome::Produce {
                    settled,
                    retry_warm,
                    retry_meta,
                    retry_unknown,
                } => {
                    results.extend(settled);
                    if !retry_warm.is_empty() {
                        tasks.push(spawn_warm_backoff(retry_warm));
                    }
                    if !retry_meta.is_empty() {
                        tasks.push(spawn_meta_refresh(retry_meta, false));
                    }
                    if !retry_unknown.is_empty() {
                        tasks.push(spawn_meta_refresh(retry_unknown, true));
                    }
                }
                TaskOutcome::Ready {
                    settled,
                    ready,
                    allow_unknown_leader,
                } => {
                    results.extend(settled);
                    if !ready.is_empty() {
                        dispatch_partitions(ready, allow_unknown_leader, &mut tasks);
                    }
                }
            }
        }

        if !partition_spans.is_empty() {
            if let Some(rt) = mimir_common::tracing::global_tracing() {
                if rt.exporter.is_some() {
                    let end_ns = mimir_common::tracing::now_unix_nanos();
                    for outcome in &results {
                        let (pid, is_err) = match outcome {
                            Ok((pid, _)) => (*pid, false),
                            Err((pid, _)) => (*pid, true),
                        };
                        if let Some(spans) = partition_spans.remove(&pid) {
                            for (prod_ctx, parent_span_id, start_ns) in spans {
                                mimir_common::tracing::export_span_with_runtime(
                                    rt,
                                    mimir_common::tracing::ExportedSpan {
                                        service_name: rt.service_name.clone(),
                                        trace_id: prod_ctx.trace_id,
                                        span_id: prod_ctx.span_id,
                                        parent_span_id,
                                        name: format!("{topic} publish"),
                                        kind: 4, // OTLP SPAN_KIND_PRODUCER
                                        start_time_unix_nano: start_ns,
                                        end_time_unix_nano: end_ns,
                                        attributes: vec![
                                            mimir_common::tracing::SpanAttribute {
                                                key: "messaging.system".to_string(),
                                                value: mimir_common::tracing::SpanAttrValue::String(
                                                    "kafka".to_string(),
                                                ),
                                            },
                                            mimir_common::tracing::SpanAttribute {
                                                key: "messaging.destination.name".to_string(),
                                                value: mimir_common::tracing::SpanAttrValue::String(
                                                    topic.to_string(),
                                                ),
                                            },
                                            mimir_common::tracing::SpanAttribute {
                                                key: "messaging.kafka.destination.partition"
                                                    .to_string(),
                                                value: mimir_common::tracing::SpanAttrValue::Int(
                                                    pid as i64,
                                                ),
                                            },
                                        ],
                                        status_error: is_err,
                                    },
                                );
                            }
                        }
                    }
                }
            }
        }
        let mut offsets = Vec::with_capacity(results.len());
        let mut failed_partitions = Vec::new();
        let mut first_err: Option<ProducerError> = None;
        let mut has_too_large = false;
        for r in results {
            match r {
                Ok(pair) => offsets.push(pair),
                Err((pid, WriterError::WriteRequestDataItemTooLarge)) => {
                    has_too_large = true;
                    if !failed_partitions.contains(&pid) {
                        failed_partitions.push(pid);
                    }
                }
                Err((pid, e)) => {
                    if first_err.is_none() {
                        first_err = Some(match e {
                            WriterError::Kafka(KafkaClientError::RequestTimeout(_)) => {
                                ProducerError::RecordTimeout
                            }
                            WriterError::Kafka(ke) => ke.into(),
                            other => ProducerError::Other(other.to_string()),
                        });
                    }
                    if !failed_partitions.contains(&pid) {
                        failed_partitions.push(pid);
                    }
                }
            }
        }
        if has_too_large {
            self.metrics
                .latency
                .with_label_values(&["failure"])
                .observe(start.elapsed().as_secs_f64());
            return Err(WriterError::WriteRequestDataItemTooLarge);
        }
        if let Some(source) = first_err {
            self.metrics
                .latency
                .with_label_values(&["failure"])
                .observe(start.elapsed().as_secs_f64());
            return Err(WriterError::FailedPartitions {
                partitions: failed_partitions,
                source,
            });
        }

        self.metrics
            .latency
            .with_label_values(&["success"])
            .observe(start.elapsed().as_secs_f64());
        self.metrics.sent_bytes_total.inc_by(sent_bytes as f64);
        self.metrics.input_bytes_total.inc_by(input_bytes as f64);

        Ok(offsets)
    }
}

// ---------------------------------------------------------------------------
// Full 1:1 Writer Service (ported from writer.go)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct WriterOptions {
    pub auto_create_topics: Option<Vec<String>>,
    pub disable_linger: bool,
    pub max_inflight_produce_requests: Option<usize>,
}

/// Full 1:1 port of `ingest.Writer` in `pkg/storage/ingest/writer.go`, backed by `KafkaProducer`.
pub struct Writer {
    kafka_cfg: KafkaConfig,
    registry: Option<Registry>,
    auto_create_topics: Vec<String>,
    disable_linger: bool,
    max_inflight_override: Option<usize>,
    serializer: RecordSerializer,
    max_record_size_bytes: usize,
    client: RwLock<Option<Arc<KafkaProducer>>>,
    metrics: WriterMetrics,
}

impl Writer {
    pub fn new(
        kafka_cfg: KafkaConfig,
        registry: Option<&Registry>,
        opts: WriterOptions,
    ) -> Result<Self, WriterError> {
        let version = RecordVersion::from_i64(kafka_cfg.producer_record_version)?;
        let max_record_size_bytes = if kafka_cfg.producer_max_record_size_bytes <= 0 {
            MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT
        } else {
            kafka_cfg.producer_max_record_size_bytes as usize
        };
        let auto_create_topics = opts
            .auto_create_topics
            .unwrap_or_else(|| vec![kafka_cfg.topic.clone()]);
        let metrics = WriterMetrics::new(registry);

        Ok(Self {
            kafka_cfg,
            registry: registry.cloned(),
            auto_create_topics,
            disable_linger: opts.disable_linger,
            max_inflight_override: opts.max_inflight_produce_requests,
            serializer: RecordSerializer::new(version),
            max_record_size_bytes,
            client: RwLock::new(None),
            metrics,
        })
    }

    /// Uses an already-built producer instead of connecting to Kafka. Intended
    /// for tests that exercise serialization and error mapping.
    pub fn with_producer(self, producer: Arc<KafkaProducer>) -> Self {
        *self.client.write() = Some(producer);
        self
    }

    pub async fn start(&self) -> Result<(), WriterError> {
        if self.kafka_cfg.auto_create_topic_enabled {
            let topic_refs: Vec<&str> = self.auto_create_topics.iter().map(String::as_str).collect();
            create_topics(&self.kafka_cfg, &topic_refs)
                .await
                .map_err(WriterError::AutoCreateTopics)?;
        }

        let max_inflight = self
            .max_inflight_override
            .unwrap_or(DEFAULT_MAX_INFLIGHT_PRODUCE_REQUESTS)
            .max(1);
        let producer = KafkaProducer::from_config_with_prefix(
            &self.kafka_cfg,
            max_inflight,
            WRITER_METRICS_PREFIX,
            self.registry.as_ref(),
            KafkaWriterClientOptions {
                disable_default_topic: true,
                disable_linger: self.disable_linger,
            },
        )?;
        *self.client.write() = Some(producer);
        Ok(())
    }

    pub fn stop(&self) {
        if let Some(c) = self.client.write().take() {
            c.close();
        }
    }

    pub fn client(&self) -> Option<Arc<KafkaProducer>> {
        self.client.read().clone()
    }

    pub fn metrics(&self) -> &WriterMetrics {
        &self.metrics
    }

    pub async fn write_sync(
        &self,
        ctx: &ProduceContext,
        topic: &str,
        partition_id: i32,
        user_id: &str,
        req: &cortexpb::WriteRequest,
    ) -> Result<(), WriterError> {
        self.multi_write_sync(
            ctx,
            topic,
            user_id,
            &[PartitionWriteRequest {
                partition_id,
                write_request: req,
            }],
        )
        .await
    }

    pub async fn multi_write_sync(
        &self,
        ctx: &ProduceContext,
        topic: &str,
        user_id: &str,
        partition_requests: &[PartitionWriteRequest<'_>],
    ) -> Result<(), WriterError> {
        let with_raw: Vec<PartitionWriteRequestWithRaw<'_>> = partition_requests
            .iter()
            .map(|pr| PartitionWriteRequestWithRaw {
                partition_id: pr.partition_id,
                write_request: pr.write_request,
                raw_timeseries: None,
            })
            .collect();
        self.multi_write_sync_with_raw(ctx, topic, user_id, &with_raw)
            .await
    }

    pub async fn multi_write_sync_with_raw(
        &self,
        ctx: &ProduceContext,
        topic: &str,
        user_id: &str,
        partition_requests: &[PartitionWriteRequestWithRaw<'_>],
    ) -> Result<(), WriterError> {
        let Some(client) = self.client.read().clone() else {
            return Err(WriterError::NotRunning);
        };

        let start_time = Instant::now();
        let mut all_records = Vec::new();
        let mut request_size_bytes = 0usize;

        for pr in partition_requests {
            if is_write_request_empty(pr.write_request) {
                continue;
            }
            let (recs, req_size_bytes) = self.serializer.to_records_with_raw(
                topic,
                pr.partition_id,
                user_id,
                pr.write_request,
                pr.raw_timeseries,
                self.max_record_size_bytes,
            )?;
            self.metrics.records_per_request.observe(recs.len() as f64);
            for r in recs {
                all_records.push(WriterRecord {
                    topic: r.topic,
                    partition: r.partition,
                    key: r.key,
                    value: r.value,
                    headers: r.headers,
                    timestamp_ms: None,
                    offset: 0,
                });
            }
            request_size_bytes += req_size_bytes;
        }
        self.metrics
            .serialize_duration
            .observe(start_time.elapsed().as_secs_f64());

        if all_records.is_empty() {
            return Ok(());
        }

        let total_records = all_records.len();
        let results = client.produce_sync(ctx, all_records).await;

        let (succ_count, succ_bytes) = successful_produce_records_stats(&results);
        if succ_count == total_records {
            self.metrics
                .latency
                .with_label_values(&["success"])
                .observe(start_time.elapsed().as_secs_f64());
            self.metrics.sent_bytes_total.inc_by(succ_bytes as f64);
            self.metrics
                .input_bytes_total
                .inc_by(request_size_bytes as f64);
        } else {
            self.metrics
                .latency
                .with_label_values(&["failure"])
                .observe(start_time.elapsed().as_secs_f64());
        }

        produce_results_err(&results)
    }

    /// Serializes the given partition slices of a borrowed request straight to Kafka records,
    /// without materializing a `cortexpb::WriteRequest`.
    pub fn prepare_borrowed_partitions(
        &self,
        topic: &str,
        user_id: &str,
        req: &BorrowedWriteRequest<'_, '_>,
        slices: &[BorrowedPartitionSlice<'_>],
        initial_metadata_index: usize,
        labels_prevalidated_utf8: bool,
    ) -> Result<PreparedPartitionBatch, WriterError> {
        self.prepare_borrowed_partitions_with_raw(
            topic,
            user_id,
            req,
            slices,
            initial_metadata_index,
            labels_prevalidated_utf8,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_borrowed_partitions_with_raw(
        &self,
        topic: &str,
        user_id: &str,
        req: &BorrowedWriteRequest<'_, '_>,
        slices: &[BorrowedPartitionSlice<'_>],
        initial_metadata_index: usize,
        labels_prevalidated_utf8: bool,
        preserve_raw_rw1: bool,
    ) -> Result<PreparedPartitionBatch, WriterError> {
        let Some(client) = self.client.read().clone() else {
            return Err(WriterError::NotRunning);
        };

        let start_time = Instant::now();
        let mut records = Vec::new();
        let mut request_size_bytes = 0usize;

        for slice in slices {
            if slice.indexes.is_empty() {
                continue;
            }
            let (recs, req_size_bytes) = self.serializer.borrowed_to_records_with_raw(
                topic,
                slice.partition_id,
                user_id,
                req,
                slice.indexes,
                initial_metadata_index,
                self.max_record_size_bytes,
                labels_prevalidated_utf8,
                preserve_raw_rw1,
            )?;
            self.metrics.records_per_request.observe(recs.len() as f64);
            for r in recs {
                records.push(WriterRecord {
                    topic: r.topic,
                    partition: r.partition,
                    key: r.key,
                    value: r.value,
                    headers: r.headers,
                    timestamp_ms: None,
                    offset: 0,
                });
            }
            request_size_bytes += req_size_bytes;
        }
        self.metrics
            .serialize_duration
            .observe(start_time.elapsed().as_secs_f64());

        Ok(PreparedPartitionBatch {
            records,
            request_size_bytes,
            start_time,
            client,
        })
    }

    pub async fn produce_prepared_batch(
        &self,
        ctx: &ProduceContext,
        batch: PreparedPartitionBatch,
    ) -> Result<(), WriterError> {
        let PreparedPartitionBatch {
            records,
            request_size_bytes,
            start_time,
            client,
        } = batch;
        if records.is_empty() {
            return Ok(());
        }

        let total_records = records.len();
        let results = client.produce_sync(ctx, records).await;

        let (succ_count, succ_bytes) = successful_produce_records_stats(&results);
        if succ_count == total_records {
            self.metrics
                .latency
                .with_label_values(&["success"])
                .observe(start_time.elapsed().as_secs_f64());
            self.metrics.sent_bytes_total.inc_by(succ_bytes as f64);
            self.metrics
                .input_bytes_total
                .inc_by(request_size_bytes as f64);
        } else {
            self.metrics
                .latency
                .with_label_values(&["failure"])
                .observe(start_time.elapsed().as_secs_f64());
        }

        produce_results_err(&results)
    }
}

/// A partition's subset of a borrowed write request: indices into the series
/// (`0..initial_metadata_index`) and metadata (`initial_metadata_index..`) items.
#[derive(Debug, Clone, Copy)]
pub struct BorrowedPartitionSlice<'a> {
    pub partition_id: i32,
    pub indexes: &'a [usize],
}

/// Serialized records ready to produce; holds no borrows of the request it came from.
pub struct PreparedPartitionBatch {
    records: Vec<WriterRecord>,
    request_size_bytes: usize,
    start_time: Instant,
    client: Arc<KafkaProducer>,
}

pub fn is_write_request_empty(req: &cortexpb::WriteRequest) -> bool {
    req.timeseries.is_empty() && req.metadata.is_empty() && req.timeseries_rw2.is_empty()
}

pub fn successful_produce_records_stats(results: &[ProduceResult]) -> (usize, usize) {
    let mut count = 0usize;
    let mut size_bytes = 0usize;
    for res in results {
        if res.err.is_none() {
            count += 1;
            size_bytes += res.record.value.len();
        }
    }
    (count, size_bytes)
}

/// Inspects `results` and returns an appropriate `WriterError`.
/// Ported 1:1 from `produceResultsErr` in `pkg/storage/ingest/writer.go`.
pub fn produce_results_err(results: &[ProduceResult]) -> Result<(), WriterError> {
    let mut first_err: Option<&ProducerError> = None;
    let mut failed_partitions: Vec<i32> = Vec::new();

    for res in results {
        let Some(ref err) = res.err else {
            continue;
        };
        if err.is_message_too_large() {
            return Err(WriterError::WriteRequestDataItemTooLarge);
        }
        if first_err.is_none() {
            first_err = Some(err);
        }
        if !failed_partitions.contains(&res.record.partition) {
            failed_partitions.push(res.record.partition);
        }
    }

    match first_err {
        None => Ok(()),
        Some(err) => Err(WriterError::FailedPartitions {
            partitions: failed_partitions,
            source: err.clone(),
        }),
    }
}

/// Marshals a `cortexpb::WriteRequest` into one or more `SerializedKafkaRecord`s using `splitter`.
/// Ported 1:1 from `marshalWriteRequestToRecords` in `pkg/storage/ingest/writer.go`.
pub fn marshal_write_request_to_records<F>(
    topic: &str,
    partition_id: i32,
    tenant_id: &str,
    req: &cortexpb::WriteRequest,
    req_size: usize,
    max_size: usize,
    splitter: F,
) -> Result<Vec<SerializedKafkaRecord>, RecordCodecError>
where
    F: FnOnce(&cortexpb::WriteRequest, usize, usize) -> Vec<cortexpb::WriteRequest>,
{
    let key = Bytes::copy_from_slice(tenant_id.as_bytes());
    if max_size == 0 || req_size <= max_size {
        let mut buf = Vec::with_capacity(req_size);
        req.encode(&mut buf)?;
        return Ok(vec![SerializedKafkaRecord {
            topic: topic.to_owned(),
            partition: partition_id,
            key,
            value: Bytes::from(buf),
            headers: Vec::new(),
        }]);
    }

    let split_reqs = splitter(req, req_size, max_size);
    let mut records = Vec::with_capacity(split_reqs.len());
    for part in split_reqs {
        let mut buf = Vec::with_capacity(part.encoded_len());
        part.encode(&mut buf)?;
        records.push(SerializedKafkaRecord {
            topic: topic.to_owned(),
            partition: partition_id,
            key: key.clone(),
            value: Bytes::from(buf),
            headers: Vec::new(),
        });
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::messages::api_versions_response::{ApiVersion, ApiVersionsResponse};
    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
    };
    use kafka_protocol::messages::produce_response::{
        PartitionProduceResponse, TopicProduceResponse,
    };
    use kafka_protocol::messages::{
        ApiKey, BrokerId, MetadataResponse, ProduceRequest, ProduceResponse, RequestHeader,
        ResponseHeader, TopicName,
    };
    use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
    use mimir_config::types::StringSliceCSV;
    use mimir_config::GoDuration;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn failed_produce_results_match_kgo_and_kerr() {
        for (source, expected) in [
            (ProducerError::RecordTimeout, "records have timed out before they were able to be produced"),
            (ProducerError::MaxBuffered, "the maximum amount of records are buffered, cannot buffer more"),
            (ProducerError::Closed, "client closed"),
            (
                KafkaClientError::Broker(ResponseError::NotLeaderOrFollower).into(),
                "NOT_LEADER_FOR_PARTITION: This server is not the leader for that topic-partition.",
            ),
            (
                KafkaClientError::Broker(ResponseError::Unknown(32767)).into(),
                "UNKNOWN_SERVER_ERROR: The server experienced an unexpected error when processing the request.",
            ),
        ] {
            let results = [2, 0, 2].map(|partition| ProduceResult {
                record: WriterRecord { partition, ..Default::default() },
                err: Some(source.clone()),
            });
            assert_eq!(
                produce_results_err(&results).unwrap_err().to_string(),
                format!("failed to write to partitions [2 0]: {expected}")
            );
        }
    }

    #[test]
    fn ingest_writer_from_config_defaults_compression_to_snappy_and_honors_overhead() {
        let cfg = KafkaConfig {
            address: StringSliceCSV(vec!["127.0.0.1:9092".to_string()]),
            topic: "ingest".to_string(),
            write_timeout: GoDuration::from_millis(250),
            write_timeout_overhead: GoDuration::from_secs(3),
            ..Default::default()
        };
        let w = IngestWriter::from_config(&cfg, None).unwrap();
        assert_eq!(w.compression(), KafkaCompression::Snappy);
        assert_eq!(w.write_timeout(), Duration::from_millis(250));
        assert_eq!(w.kafka_client().request_timeout(), Duration::from_secs(3));

        let mut none_cfg = cfg.clone();
        none_cfg.producer_compression = "none".to_string();
        let w_none = IngestWriter::from_config(&none_cfg, None).unwrap();
        assert_eq!(w_none.compression(), KafkaCompression::None);
    }

    #[tokio::test]
    async fn ingest_writer_retries_and_maps_message_too_large_and_writes_concurrently() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let p0_attempts = Arc::new(AtomicUsize::new(0));
        let p0_srv = Arc::clone(&p0_attempts);
        let produce_frames: Arc<parking_lot::Mutex<Vec<Vec<i32>>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let frames_srv = Arc::clone(&produce_frames);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                let p0_c = Arc::clone(&p0_srv);
                let frames_c = Arc::clone(&frames_srv);
                tokio::spawn(async move {
                    let (mut rd, mut wr) = sock.into_split();
                    loop {
                        let mut len_buf = [0u8; 4];
                        if rd.read_exact(&mut len_buf).await.is_err() {
                            break;
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        let mut payload = vec![0u8; len];
                        if rd.read_exact(&mut payload).await.is_err() {
                            break;
                        }
                        let mut buf = Bytes::from(payload);
                        let key_i16 = i16::from_be_bytes([buf[0], buf[1]]);
                        let ver = i16::from_be_bytes([buf[2], buf[3]]);
                        let api_key = ApiKey::try_from(key_i16).unwrap();
                        let req_hdr =
                            RequestHeader::decode(&mut buf, api_key.request_header_version(ver))
                                .unwrap();
                        let mut out = BytesMut::new();
                        out.put_u32(0);
                        let resp_hdr_ver = if api_key == ApiKey::ApiVersions {
                            0
                        } else {
                            api_key.response_header_version(ver)
                        };
                        let mut resp_hdr = ResponseHeader::default();
                        resp_hdr.correlation_id = req_hdr.correlation_id;
                        resp_hdr.encode(&mut out, resp_hdr_ver).unwrap();

                        match api_key {
                            ApiKey::ApiVersions => {
                                let mut r = ApiVersionsResponse::default();
                                for (k, mn, mx) in [
                                    (ApiKey::ApiVersions as i16, 0, 3),
                                    (ApiKey::Metadata as i16, 0, 12),
                                    (ApiKey::Produce as i16, 3, 9),
                                ] {
                                    let mut av = ApiVersion::default();
                                    av.api_key = k;
                                    av.min_version = mn;
                                    av.max_version = mx;
                                    r.api_keys.push(av);
                                }
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Metadata => {
                                let mut b = MetadataResponseBroker::default();
                                b.node_id = BrokerId(0);
                                b.host = StrBytes::from_static_str("127.0.0.1");
                                b.port = addr.port() as i32;
                                let mut t = MetadataResponseTopic::default();
                                t.name = Some(TopicName(StrBytes::from_static_str("ingest-w")));
                                for pid in 0..3 {
                                    let mut p = MetadataResponsePartition::default();
                                    p.partition_index = pid;
                                    p.leader_id = BrokerId(0);
                                    t.partitions.push(p);
                                }
                                let mut r = MetadataResponse::default();
                                r.brokers = vec![b];
                                r.topics = vec![t];
                                r.encode(&mut out, ver).unwrap();
                            }
                            ApiKey::Produce => {
                                let req = ProduceRequest::decode(&mut buf, ver).unwrap();
                                let mut frame_pids = Vec::new();
                                let mut resp = ProduceResponse::default();
                                for rt in &req.topic_data {
                                    let mut tr = TopicProduceResponse::default();
                                    tr.name = rt.name.clone();
                                    for rp in &rt.partition_data {
                                        frame_pids.push(rp.index);
                                        let mut pr = PartitionProduceResponse::default();
                                        pr.index = rp.index;
                                        if rp.index == 0 {
                                            let n = p0_c.fetch_add(1, Ordering::SeqCst);
                                            if n == 0 {
                                                pr.error_code =
                                                    ResponseError::RequestTimedOut.code();
                                            } else {
                                                pr.error_code = 0;
                                                pr.base_offset = 10;
                                            }
                                        } else if rp.index == 1 {
                                            pr.error_code = 0;
                                            pr.base_offset = 20;
                                        } else {
                                            pr.error_code =
                                                ResponseError::MessageTooLarge.code();
                                        }
                                        tr.partition_responses.push(pr);
                                    }
                                    resp.responses.push(tr);
                                }
                                frame_pids.sort();
                                frames_c.lock().push(frame_pids);
                                resp.encode(&mut out, ver).unwrap();
                            }
                            _ => {}
                        }
                        let frame_len = (out.len() - 4) as u32;
                        out[0..4].copy_from_slice(&frame_len.to_be_bytes());
                        if wr.write_all(&out).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut cfg = KafkaConfig {
            address: StringSliceCSV(vec![addr.to_string()]),
            topic: "ingest-w".to_string(),
            write_timeout: GoDuration::from_secs(2),
            write_timeout_overhead: GoDuration::from_millis(500),
            ..Default::default()
        };
        cfg.dial_timeout = GoDuration::from_secs(2);
        let writer = IngestWriter::from_config(&cfg, None).unwrap();

        let sample_req = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair::from_static("__name__", "m")],
                samples: vec![cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: 1000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut res = writer
            .multi_write_sync(
                "ingest-w",
                "user-1",
                &[
                    PartitionWriteRequest {
                        partition_id: 0,
                        write_request: &sample_req,
                    },
                    PartitionWriteRequest {
                        partition_id: 1,
                        write_request: &sample_req,
                    },
                ],
            )
            .await
            .unwrap();
        res.sort_by_key(|(pid, _)| *pid);
        assert_eq!(res, vec![(0, 10), (1, 20)]);
        assert_eq!(p0_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(
            *produce_frames.lock(),
            vec![vec![0, 1], vec![0]],
            "IngestWriter::multi_write_sync must coalesce [0, 1] initially and retry only [0]"
        );

        let err = writer
            .write_sync("ingest-w", 2, "user-1", &sample_req)
            .await
            .unwrap_err();
        assert!(
            matches!(err, WriterError::WriteRequestDataItemTooLarge),
            "expected WriteRequestDataItemTooLarge, got {err:?}"
        );

        srv.abort();
    }
}
