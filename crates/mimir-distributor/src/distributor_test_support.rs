//! Shared test fixtures for distributor integration tests.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor_test.go
//! (mockIngester and prepare). Other agents may use these helpers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{
    LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest, WriteResponse,
};
use mimir_proto::ingesterpb::{
    ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryResponse, LabelNamesAndValuesRequest,
    LabelNamesAndValuesResponse, LabelNamesRequest, LabelNamesResponse,
    LabelValuesCardinalityRequest, LabelValuesCardinalityResponse, LabelValuesRequest,
    LabelValuesResponse, MetricsForLabelMatchersRequest, MetricsForLabelMatchersResponse,
    MetricsMetadataRequest, MetricsMetadataResponse, QueryRequest, QueryStreamResponse,
    UserStatsRequest, UserStatsResponse, UsersStatsResponse,
};
use mimir_proto::ringpb::{
    Desc, InstanceDesc, InstanceState, OwnerDesc, OwnerState, PartitionRingDesc, PartitionState,
};
use mimir_ring::partition_ring::{InstanceRingReader, PartitionRing, PartitionRingDescExt};
use mimir_ring::ring::replication_strategy::{DefaultReplicationStrategy, ReplicationSet};
use mimir_ring::ring::{Ring, RingError, RingSettings};
use prost::Message;

use crate::distributor::{
    Config, Distributor, DistributorQueryPartitionRing, IngesterPushClient, IngesterPushPool,
    PartitionRing as PartitionRingTrait, PartitionWriteRequestOwned, PartitionWriter, PushRing,
    SharedPushRequest, StaticPartitionRing,
};
use crate::query::{
    DistributorQuery, IngesterClientPool, IngesterQueryClient, QueryConfig, QueryError,
    QueryLimits, QueryRing, ResponseStream, StaticPartitionRings,
};
use mimir_proto::client::streaming::QueryStreamClient;
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};

/// Records every partition write; optionally fails the whole batch.
#[derive(Default)]
pub struct MockPartitionWriter {
    pub writes: Mutex<Vec<(String, String, Vec<PartitionWriteRequestOwned>)>>,
    pub fail: AtomicBool,
    pub error: Mutex<Option<Arc<dyn std::error::Error + Send + Sync>>>,
    pub max_record_size: AtomicUsize,
    pub timeouts: Mutex<Vec<Option<std::time::Duration>>>,
}

impl MockPartitionWriter {
    pub fn set_error(&self, err: Arc<dyn std::error::Error + Send + Sync>) {
        *self.error.lock().expect("partition error") = Some(err);
    }

    pub fn set_max_record_size(&self, max: usize) {
        self.max_record_size.store(max, Ordering::SeqCst);
    }
}

impl MockPartitionWriter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_fail(&self, fail: bool) {
        self.fail.store(fail, Ordering::SeqCst);
    }

    pub fn timeouts(&self) -> Vec<Option<std::time::Duration>> {
        self.timeouts.lock().map(|t| t.clone()).unwrap_or_default()
    }

    pub fn writes(&self) -> Vec<(String, String, Vec<PartitionWriteRequestOwned>)> {
        self.writes.lock().map(|w| w.clone()).unwrap_or_default()
    }
}

impl PartitionWriter for MockPartitionWriter {
    fn write_partitions<'a>(
        &'a self,
        topic: &'a str,
        tenant_id: &'a str,
        requests: Vec<PartitionWriteRequestOwned>,
        timeout: Option<std::time::Duration>,
    ) -> BoxFuture<'a, Result<(), BoxDynError>> {
        self.timeouts
            .lock()
            .expect("partition timeouts")
            .push(timeout);
        let oversized = self.max_record_size.load(Ordering::SeqCst) > 0
            && requests.iter().any(|r| {
                r.write_request.encoded_len() > self.max_record_size.load(Ordering::SeqCst)
            });
        self.writes.lock().expect("partition writes").push((
            topic.to_string(),
            tenant_id.to_string(),
            requests,
        ));
        let fail = self.fail.load(Ordering::SeqCst);
        let error = self.error.lock().expect("partition error").clone();
        Box::pin(async move {
            if let Some(err) = error {
                Err(err)
            } else if oversized {
                Err(
                    Arc::new(mimir_storage::ingest::WriterError::WriteRequestDataItemTooLarge)
                        as BoxDynError,
                )
            } else if fail {
                Err(
                    Arc::new(MockIngesterError("partition write failed".to_string()))
                        as BoxDynError,
                )
            } else {
                Ok(())
            }
        })
    }
}

pub fn partition_ring(num_partitions: i32, owners_per_partition: usize) -> Arc<PartitionRing> {
    let mut desc = PartitionRingDesc::default();
    let now = SystemTime::now();
    for p in 0..num_partitions {
        desc.add_partition(p, PartitionState::PartitionActive, now);
        for o in 0..owners_per_partition {
            let instance_id = format!("ingester-{}", p * 100 + o as i32);
            desc.add_or_update_owner(&instance_id, OwnerState::OwnerActive, p, now);
        }
    }
    PartitionRing::new(desc).expect("partition ring")
}

pub fn partition_ring_desc(num_partitions: i32) -> PartitionRingDesc {
    let mut desc = PartitionRingDesc::default();
    let now = SystemTime::now();
    for p in 0..num_partitions {
        desc.add_partition(p, PartitionState::PartitionActive, now);
        desc.owners.insert(
            format!("ingester-{p}"),
            OwnerDesc {
                owned_partition: p,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
    }
    desc
}

pub fn static_partition_ring(num_partitions: i32, topic: &str) -> Arc<dyn PartitionRingTrait> {
    Arc::new(
        StaticPartitionRing::from_desc(partition_ring_desc(num_partitions), topic)
            .expect("static partition ring"),
    )
}

pub fn label_adapters(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(name, value)| LabelAdapter::new(*name, *value))
        .collect()
}

pub fn label_pairs(pairs: &[(&str, &str)]) -> Vec<LabelPair> {
    pairs
        .iter()
        .map(|(name, value)| LabelPair::from_strs(name, value))
        .collect()
}

pub type ExemplarInput<'a> = (i64, f64, &'a [(&'a str, &'a str)]);
pub type TimeSeriesGenerator = (
    &'static [(&'static str, &'static str)],
    &'static [(i64, f64)],
);

pub fn make_timeseries(
    labels: &[(&str, &str)],
    samples: &[(i64, f64)],
    exemplars: &[ExemplarInput<'_>],
    histograms: &[mimir_proto::cortexpb::Histogram],
) -> TimeSeries {
    TimeSeries {
        labels: label_pairs(labels),
        samples: samples
            .iter()
            .map(|(timestamp_ms, value)| Sample {
                value: *value,
                timestamp_ms: *timestamp_ms,
            })
            .collect(),
        exemplars: exemplars
            .iter()
            .map(
                |(timestamp_ms, value, labels)| mimir_proto::cortexpb::Exemplar {
                    labels: label_pairs(labels),
                    value: *value,
                    timestamp_ms: *timestamp_ms,
                },
            )
            .collect(),
        histograms: histograms.to_vec(),
        created_timestamp: 0,
    }
}

pub fn make_write_request(
    start_timestamp_ms: i64,
    num_series: usize,
    metadata: usize,
    histograms: bool,
    exemplars: bool,
    metric_name: &str,
) -> WriteRequest {
    let mut req = WriteRequest::default();
    for i in 0..num_series {
        let mut ts = make_timeseries(
            &[
                ("__name__", metric_name),
                ("bar", "baz"),
                ("sample", &i.to_string()),
            ],
            &[(start_timestamp_ms + i as i64, i as f64)],
            &[],
            &[],
        );
        if exemplars {
            ts.exemplars.push(mimir_proto::cortexpb::Exemplar {
                labels: label_pairs(&[
                    ("traceID", "123456"),
                    ("foo", "bar"),
                    ("exemplar", &i.to_string()),
                ]),
                value: i as f64,
                timestamp_ms: start_timestamp_ms + i as i64,
            });
        }
        if histograms {
            ts.histograms.push(generate_test_histogram(
                start_timestamp_ms + i as i64,
                i,
                i % 2 == 1,
            ));
        }
        req.timeseries.push(ts);
    }
    for i in 0..metadata {
        req.metadata.push(MetricMetadata {
            r#type: 1,
            metric_family_name: format!("metric_{i}"),
            help: format!("a help for metric_{i}"),
            unit: String::new(),
        });
    }
    req
}

pub fn generate_test_histogram(
    timestamp: i64,
    seed: usize,
    float_histogram: bool,
) -> mimir_proto::cortexpb::Histogram {
    let count = seed as f64 + 1.0;
    mimir_proto::cortexpb::Histogram {
        count: if float_histogram {
            Some(mimir_proto::cortexpb::histogram::Count::CountFloat(count))
        } else {
            Some(mimir_proto::cortexpb::histogram::Count::CountInt(
                seed as u64 + 1,
            ))
        },
        sum: count * 2.0,
        schema: 1,
        zero_threshold: 0.001,
        zero_count: if float_histogram {
            Some(mimir_proto::cortexpb::histogram::ZeroCount::ZeroCountFloat(
                0.0,
            ))
        } else {
            Some(mimir_proto::cortexpb::histogram::ZeroCount::ZeroCountInt(0))
        },
        positive_spans: vec![
            mimir_proto::cortexpb::BucketSpan {
                offset: 0,
                length: 2,
            },
            mimir_proto::cortexpb::BucketSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_deltas: if float_histogram {
            Vec::new()
        } else {
            vec![seed as i64 + 1, 1, -1, 0]
        },
        positive_counts: if float_histogram {
            vec![count]
        } else {
            Vec::new()
        },
        negative_spans: vec![
            mimir_proto::cortexpb::BucketSpan {
                offset: 0,
                length: 2,
            },
            mimir_proto::cortexpb::BucketSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_deltas: if float_histogram {
            Vec::new()
        } else {
            vec![seed as i64 + 1, 1, -1, 0]
        },
        negative_counts: if float_histogram {
            vec![count, count + 1.0, count, count]
        } else {
            Vec::new()
        },
        timestamp,
        custom_values: Vec::new(),
        reset_hint: 0,
    }
}

pub fn mock_write_request(labels: &[LabelAdapter], value: f64, timestamp: i64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: labels.iter().map(LabelPair::from).collect(),
            samples: vec![Sample {
                value,
                timestamp_ms: timestamp,
            }],
            exemplars: Vec::new(),
            histograms: Vec::new(),
            created_timestamp: 0,
        }],
        ..Default::default()
    }
}

pub fn write_request_for_labels(
    labels: &[(&str, &str)],
    samples: usize,
    start_timestamp_ms: i64,
) -> WriteRequest {
    let samples_vec: Vec<(i64, f64)> = (0..samples)
        .map(|i| (start_timestamp_ms + i as i64, i as f64))
        .collect();
    WriteRequest {
        timeseries: vec![make_timeseries(labels, &samples_vec, &[], &[])],
        ..Default::default()
    }
}

#[derive(Debug, Clone)]
pub struct MockCall {
    pub name: String,
    pub user_id: String,
    pub req: Option<WriteRequest>,
}

#[derive(Default)]
pub struct MockIngester {
    pub id: usize,
    pub zone: String,
    pub happy: AtomicBool,
    pub time_out: AtomicBool,
    pub push_delay: Mutex<Duration>,
    pub query_delay: Mutex<Duration>,
    pub timeseries: RwLock<HashMap<u32, TimeSeries>>,
    pub metadata: RwLock<HashMap<u32, Vec<MetricMetadata>>>,
    pub calls: Mutex<Vec<MockCall>>,
    pub shared_requests: Mutex<Vec<Arc<WriteRequest>>>,
    pub push_indexes: Mutex<Vec<Arc<[usize]>>>,
    pub push_metadata: Mutex<Vec<tonic::metadata::MetadataMap>>,
    pub push_sizes: Mutex<Vec<(usize, usize)>>,
    /// Exact `cortexpb.WriteRequest` bytes each push would put on the wire.
    pub wire_bodies: Mutex<Vec<Vec<u8>>>,
    pub soft_push_error: AtomicBool,
    pub user_ids: Mutex<Vec<String>>,
    pub tokens: Mutex<Vec<u32>>,
    pub label_names_stream_response_delay: Mutex<Duration>,
    pub user_stats: RwLock<UserStatsResponse>,
    pub fail_label_values_cardinality: AtomicBool,
    pub fail_user_stats: AtomicBool,
}

impl MockIngester {
    pub fn new(id: usize, zone: &str, happy: bool) -> Arc<Self> {
        Arc::new(Self {
            id,
            zone: zone.to_string(),
            happy: AtomicBool::new(happy),
            ..Default::default()
        })
    }

    pub fn instance_id(&self) -> String {
        if self.zone.is_empty() {
            format!("ingester-{}", self.id)
        } else {
            format!("ingester-{}-{}", self.zone, self.id)
        }
    }

    pub fn address(&self) -> String {
        self.instance_id()
    }

    pub fn set_happy(&self, happy: bool) {
        self.happy.store(happy, Ordering::SeqCst);
    }

    pub fn is_happy(&self) -> bool {
        self.happy.load(Ordering::SeqCst)
    }

    pub fn count_calls(&self, name: &str) -> usize {
        self.calls
            .lock()
            .map(|calls| calls.iter().filter(|call| call.name == name).count())
            .unwrap_or(0)
    }

    pub fn push_user_ids(&self) -> Vec<String> {
        self.user_ids
            .lock()
            .map(|ids| ids.clone())
            .unwrap_or_default()
    }

    pub fn series(&self) -> HashMap<u32, TimeSeries> {
        self.timeseries
            .read()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    pub fn metric_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .series()
            .values()
            .filter_map(|ts| {
                ts.labels
                    .iter()
                    .find(|l| l.name_str().ok() == Some("__name__"))
                    .and_then(|l| l.value_str().ok())
                    .map(str::to_string)
            })
            .collect();
        names.sort();
        names.dedup();
        names
    }

    fn track(&self, name: &str, user_id: &str, req: Option<WriteRequest>) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(MockCall {
                name: name.to_string(),
                user_id: user_id.to_string(),
                req,
            });
        }
    }

    fn push_impl(&self, req: &WriteRequest, org_id: &str) -> Result<WriteResponse, BoxDynError> {
        self.track("Push", org_id, Some(req.clone()));
        if let Ok(mut user_ids) = self.user_ids.lock() {
            user_ids.push(org_id.to_string());
        }
        let delay = self.push_delay.lock().map(|d| *d).unwrap_or_default();
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        if self.time_out.load(Ordering::SeqCst) {
            return Err(Arc::new(
                mimir_common::errors::ContextError::DeadlineExceeded,
            ));
        }
        if !self.is_happy() {
            return Err(Arc::new(MockIngesterError("Fail".to_string())));
        }
        if self.soft_push_error.load(Ordering::SeqCst) {
            return Err(Arc::new(crate::errors::IngesterPushError::new(
                "synthetic soft ingester failure",
                mimir_proto::cortexpb::ErrorCause::BadData,
                true,
                2,
            )));
        }
        let mut timeseries = self.timeseries.write().unwrap_or_else(|e| e.into_inner());
        let mut metadata = self.metadata.write().unwrap_or_else(|e| e.into_inner());
        for series in &req.timeseries {
            let hash = crate::distributor::token_for_labels(org_id, &series.labels);
            timeseries
                .entry(hash)
                .and_modify(|existing| {
                    existing.samples.extend(series.samples.iter().copied());
                    existing
                        .histograms
                        .extend(series.histograms.iter().cloned());
                    existing.exemplars.extend(series.exemplars.iter().cloned());
                })
                .or_insert_with(|| series.clone());
        }
        for m in &req.metadata {
            let hash = crate::distributor::token_for_metadata(org_id, &m.metric_family_name);
            let entries = metadata.entry(hash).or_default();
            if !entries.contains(m) {
                entries.push(m.clone());
            }
        }
        Ok(WriteResponse::default())
    }
}

#[derive(Debug)]
pub struct MockIngesterError(pub String);

impl std::fmt::Display for MockIngesterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for MockIngesterError {}

impl IngesterPushClient for MockIngester {
    fn push<'a>(
        &'a self,
        _ctx: &'a RingContext,
        user_id: &'a str,
        req: &'a WriteRequest,
        _metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        let result = self.push_impl(req, user_id);
        Box::pin(async move { result })
    }

    fn push_shared<'a>(
        &'a self,
        _ctx: &'a RingContext,
        user_id: &'a str,
        req: SharedPushRequest,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        if let Ok(mut shared) = self.shared_requests.lock() {
            shared.push(Arc::clone(&req.request));
        }
        if let Ok(mut recorded) = self.push_metadata.lock() {
            recorded.push(metadata.clone());
        }
        if let Ok(mut indexes) = self.push_indexes.lock() {
            indexes.push(Arc::clone(&req.indexes));
        }
        if let Ok(mut bodies) = self.wire_bodies.lock() {
            bodies.push(prost::Message::encode_to_vec(&req.wire_slice()));
        }
        let request = req.materialize();
        if let Ok(mut sizes) = self.push_sizes.lock() {
            sizes.push((req.serialized_size, request.encoded_len()));
        }
        let result = self.push_impl(&request, user_id);
        Box::pin(async move { result })
    }

    fn push_encoded<'a>(
        &'a self,
        _ctx: &'a RingContext,
        user_id: &'a str,
        body: bytes::Bytes,
        metadata: &'a tonic::metadata::MetadataMap,
    ) -> BoxFuture<'a, Result<WriteResponse, BoxDynError>> {
        if let Ok(mut recorded) = self.push_metadata.lock() {
            recorded.push(metadata.clone());
        }
        if let Ok(mut bodies) = self.wire_bodies.lock() {
            bodies.push(body.to_vec());
        }
        let request = match <WriteRequest as prost::Message>::decode(body.as_ref()) {
            Ok(request) => request,
            Err(err) => {
                let err: BoxDynError = Arc::new(MockIngesterError(err.to_string()));
                return Box::pin(async move { Err(err) });
            }
        };
        if let Ok(mut sizes) = self.push_sizes.lock() {
            sizes.push((body.len(), request.encoded_len()));
        }
        let result = self.push_impl(&request, user_id);
        Box::pin(async move { result })
    }
}

pub struct MockPushPool {
    pub ingesters: Vec<Arc<MockIngester>>,
}

impl IngesterPushPool for MockPushPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterPushClient>, BoxDynError>> {
        let found = self
            .ingesters
            .iter()
            .find(|ingester| ingester.address() == instance.addr)
            .cloned();
        Box::pin(async move {
            match found {
                Some(ingester) => Ok(ingester as Arc<dyn IngesterPushClient>),
                None => Err(Arc::new(MockIngesterError(format!(
                    "ingester with address {} not found",
                    instance.addr
                ))) as BoxDynError),
            }
        })
    }
}

pub struct MockQueryClient {
    pub ingester: Arc<MockIngester>,
}

impl IngesterQueryClient for MockQueryClient {
    fn query_stream<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
        self.ingester.track("QueryStream", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let matchers = crate::distributor_test_support::matchers_from_query_request(&req)?;
            let series =
                crate::distributor_test_support::matching_series(&ingester.series(), &matchers);
            let responses = crate::distributor_test_support::query_stream_responses(&series);
            Ok(
                Box::new(crate::distributor_test_support::VecQueryStream::new(
                    responses,
                )) as Box<dyn QueryStreamClient>,
            )
        })
    }

    fn query_exemplars<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a mimir_proto::ingesterpb::ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, QueryError>> {
        self.ingester.track("QueryExemplars", "", None);
        let ingester = Arc::clone(&self.ingester);
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            Ok(ExemplarQueryResponse {
                timeseries: Vec::new(),
            })
        })
    }

    fn label_values<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, QueryError>> {
        self.ingester.track("LabelValues", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let values = crate::distributor_test_support::label_values(&ingester.series(), &req);
            Ok(LabelValuesResponse {
                label_values: values,
            })
        })
    }

    fn label_names<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, QueryError>> {
        self.ingester.track("LabelNames", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let names = crate::distributor_test_support::label_names(&ingester.series(), &req);
            Ok(LabelNamesResponse { label_names: names })
        })
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<'a, Result<MetricsForLabelMatchersResponse, QueryError>> {
        self.ingester.track("MetricsForLabelMatchers", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let metrics = crate::distributor_test_support::metrics_for_label_matchers(
                &ingester.series(),
                &req,
            )?;
            Ok(MetricsForLabelMatchersResponse { metric: metrics })
        })
    }

    fn metrics_metadata<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, QueryError>> {
        self.ingester.track("MetricsMetadata", "", None);
        let ingester = Arc::clone(&self.ingester);
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let metadata: Vec<_> = ingester
                .metadata
                .read()
                .map(|m| m.values().flatten().cloned().collect())
                .unwrap_or_default();
            Ok(MetricsMetadataResponse { metadata })
        })
    }

    fn label_names_and_values<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, QueryError>>
    {
        self.ingester.track("LabelNamesAndValues", "", None);
        let ingester = Arc::clone(&self.ingester);
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let items = crate::distributor_test_support::label_names_and_values(&ingester.series());
            let delay = ingester
                .label_names_stream_response_delay
                .lock()
                .map(|d| *d)
                .unwrap_or_default();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Ok(Box::new(crate::query::VecResponseStream::new(vec![
                LabelNamesAndValuesResponse { items },
            ])) as Box<dyn ResponseStream<_>>)
        })
    }

    fn label_values_cardinality<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, QueryError>>
    {
        self.ingester.track("LabelValuesCardinality", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy()
                || ingester
                    .fail_label_values_cardinality
                    .load(Ordering::SeqCst)
            {
                return Err(QueryError::message("Fail"));
            }
            let items =
                crate::distributor_test_support::label_values_cardinality(&ingester.series(), &req);
            Ok(Box::new(crate::query::VecResponseStream::new(vec![
                LabelValuesCardinalityResponse { items },
            ])) as Box<dyn ResponseStream<_>>)
        })
    }

    fn active_series<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, QueryError>> {
        self.ingester.track("ActiveSeries", "", None);
        let ingester = Arc::clone(&self.ingester);
        let req = req.clone();
        Box::pin(async move {
            if !ingester.is_happy() {
                return Err(QueryError::message("Fail"));
            }
            let response =
                crate::distributor_test_support::active_series(&ingester.series(), &req)?;
            Ok(
                Box::new(crate::query::VecResponseStream::new(vec![response]))
                    as Box<dyn ResponseStream<_>>,
            )
        })
    }

    fn search_label_names<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a mimir_proto::ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<mimir_proto::ingesterpb::SearchResultBatch>>, QueryError>,
    > {
        Box::pin(async { Ok(Box::new(crate::query::VecResponseStream::new(Vec::new())) as _) })
    }

    fn search_label_values<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a mimir_proto::ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<mimir_proto::ingesterpb::SearchResultBatch>>, QueryError>,
    > {
        Box::pin(async { Ok(Box::new(crate::query::VecResponseStream::new(Vec::new())) as _) })
    }

    fn user_stats<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, QueryError>> {
        self.ingester.track("UserStats", "", None);
        let ingester = Arc::clone(&self.ingester);
        Box::pin(async move {
            if !ingester.is_happy() || ingester.fail_user_stats.load(Ordering::SeqCst) {
                return Err(QueryError::message("Fail"));
            }
            let mut stats = ingester.user_stats.read().map(|s| *s).unwrap_or_default();
            stats.num_series = ingester.series().len() as u64;
            Ok(stats)
        })
    }

    fn all_user_stats<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        _req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, QueryError>> {
        Box::pin(async { Ok(UsersStatsResponse { stats: Vec::new() }) })
    }
}

pub struct MockQueryPool {
    pub ingesters: Vec<Arc<MockIngester>>,
}

impl IngesterClientPool for MockQueryPool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
        let found = self
            .ingesters
            .iter()
            .find(|ingester| ingester.address() == instance.addr)
            .cloned();
        Box::pin(async move {
            match found {
                Some(ingester) => {
                    Ok(Arc::new(MockQueryClient { ingester }) as Arc<dyn IngesterQueryClient>)
                }
                None => Err(QueryError::message(format!(
                    "ingester with address {} not found",
                    instance.addr
                ))),
            }
        })
    }
}

#[derive(Clone)]
pub struct Prepared {
    pub distributor: Distributor,
    pub ingesters: Vec<Arc<MockIngester>>,
    pub registry: prometheus::Registry,
    pub partition_writer: Arc<MockPartitionWriter>,
    pub instance_ring: Arc<dyn InstanceRingReader>,
}

pub fn prepare_ingest_storage(cfg: PrepConfig) -> Vec<Prepared> {
    prepare_with_partition(cfg, 2, 1, true)
}

/// Dual-writes to ingesters so the ingest-storage query path can be exercised
/// against the mock ingester ring.
pub fn prepare_ingest_storage_query(cfg: PrepConfig) -> Vec<Prepared> {
    let mut cfg = cfg;
    cfg.num_ingesters = 1;
    cfg.happy_ingesters = 1;
    let mut prepared = prepare_with_partition(cfg, 1, 1, true);
    for p in &mut prepared {
        p.distributor.cfg.ingest_storage_send_to_ingesters = true;
    }
    prepared
}

pub fn prepare_with_partition(
    cfg: PrepConfig,
    num_partitions: i32,
    _owners_per_partition: usize,
    install_writer: bool,
) -> Vec<Prepared> {
    let mut prepared = prepare(cfg);
    let writer = MockPartitionWriter::new();
    for p in &mut prepared {
        p.distributor.cfg.ingest_storage_enabled = true;
        let owner_ids: Vec<String> = p
            .ingesters
            .iter()
            .map(|ingester| ingester.instance_id())
            .collect();
        let mut desc = PartitionRingDesc::default();
        let now = SystemTime::now();
        for partition in 0..num_partitions {
            desc.add_partition(partition, PartitionState::PartitionActive, now);
            if !owner_ids.is_empty() {
                let owner = &owner_ids[(partition as usize) % owner_ids.len()];
                desc.owners.insert(
                    owner.clone(),
                    OwnerDesc {
                        owned_partition: partition,
                        state: OwnerState::OwnerActive as i32,
                        updated_timestamp: 0,
                    },
                );
            }
        }
        let mut partition_ring = StaticPartitionRing::from_desc(desc, "ingest")
            .expect("partition ring")
            .with_instance_ring(Arc::clone(&p.instance_ring), Duration::from_secs(60));
        partition_ring.instance_ring = Some(Arc::clone(&p.instance_ring));
        let partition_ring: Arc<dyn PartitionRingTrait> = Arc::new(partition_ring);
        p.distributor.partition_ring = Some(Arc::clone(&partition_ring));
        if install_writer {
            p.distributor.partition_writer = Some(Arc::clone(&writer) as Arc<dyn PartitionWriter>);
        }
        p.partition_writer = Arc::clone(&writer);

        let query_limits: Arc<dyn QueryLimits> = p.distributor.limits.clone();
        let mut query = DistributorQuery::new(
            QueryConfig {
                ingest_storage_enabled: true,
                shuffle_sharding_enabled: true,
                ingesters_lookback_period: Duration::from_secs(3600),
                streaming_chunks_per_ingester_series_buffer_size: 128,
                ..QueryConfig::default()
            },
            query_limits,
            Arc::clone(&p.distributor.query.ingesters_ring),
            Arc::clone(&p.distributor.query.client_pool),
        );
        let query_partition_ring = DistributorQueryPartitionRing {
            ring: partition_ring,
            user_id: String::new(),
            shard_size: 0,
            lookback: Duration::from_secs(3600),
        };
        query = query.with_partition_rings(Arc::new(StaticPartitionRings::new(vec![Arc::new(
            query_partition_ring,
        )])));
        p.distributor.query = Arc::new(query);
    }
    prepared
}

pub fn partition_ring_desc_with_owners(
    num_partitions: i32,
    owners_per_partition: usize,
) -> PartitionRingDesc {
    let mut desc = PartitionRingDesc::default();
    let now = SystemTime::now();
    for p in 0..num_partitions {
        desc.add_partition(p, PartitionState::PartitionActive, now);
        for o in 0..owners_per_partition {
            let id = format!("ingester-{}", p * owners_per_partition as i32 + o as i32);
            desc.owners.insert(
                id,
                OwnerDesc {
                    owned_partition: p,
                    state: OwnerState::OwnerActive as i32,
                    updated_timestamp: 0,
                },
            );
        }
    }
    desc
}

pub fn prepare_default_limits() -> LimitsConfig {
    LimitsConfig::default()
}

pub type ConfigureFn = dyn Fn(&mut Config) + Send + Sync;

pub struct PrepConfig {
    pub configure: Option<Box<ConfigureFn>>,
    pub num_ingesters: usize,
    pub happy_ingesters: usize,
    pub num_distributors: usize,
    pub replication_factor: usize,
    pub limits: LimitsConfig,
    pub enable_tracker: bool,
    pub ha_tracker: Option<Arc<dyn crate::ha_tracker::HaTracker>>,
}

impl Default for PrepConfig {
    fn default() -> Self {
        Self {
            num_ingesters: 1,
            happy_ingesters: 1,
            num_distributors: 1,
            replication_factor: 3,
            limits: LimitsConfig::default(),
            configure: None,
            enable_tracker: false,
            ha_tracker: None,
        }
    }
}

pub fn prepare(cfg: PrepConfig) -> Vec<Prepared> {
    let mut ingesters = Vec::new();
    for i in 0..cfg.num_ingesters {
        ingesters.push(MockIngester::new(i, "", i < cfg.happy_ingesters));
    }
    let mut desc = Desc::default();
    for (i, ingester) in ingesters.iter().enumerate() {
        let token = ((u32::MAX as u64 / cfg.num_ingesters.max(1) as u64) * i as u64) as u32;
        ingester
            .tokens
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(token);
        let instance = InstanceDesc {
            id: ingester.instance_id(),
            addr: ingester.address(),
            zone: String::new(),
            timestamp: now_secs(),
            state: InstanceState::Active as i32,
            tokens: vec![token],
            registered_timestamp: now_secs() - 7200,
            ..Default::default()
        };
        desc.ingesters.insert(instance.id.clone(), instance);
    }
    let ring = Ring::from_desc(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: cfg.replication_factor.min(cfg.num_ingesters.max(1)),
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: true,
        },
        desc,
        Arc::new(DefaultReplicationStrategy),
    )
    .unwrap_or_else(|err| panic!("test ring: {err}"));
    let instance_ring: Arc<dyn InstanceRingReader> = ring.clone();
    let mut limits = cfg.limits;
    limits.ingestion_tenant_shard_size = 0;
    let overrides = Arc::new(Overrides::new(limits));
    let mut distributor_cfg = Config {
        shuffle_sharding_enabled: true,
        ingesters_lookback_period: Duration::from_secs(3600),
        streaming_chunks_per_ingester_series_buffer_size: 128,
        ..Config::default()
    };
    if let Some(configure) = &cfg.configure {
        configure(&mut distributor_cfg);
    }
    let registry = prometheus::Registry::new();
    let push_ring: Arc<dyn PushRing> = ring.clone();
    let query_ring: Arc<dyn QueryRing> = Arc::new(crate::query::MimirQueryRing::new(ring.clone()));
    let mut builder = Distributor::builder(
        distributor_cfg,
        overrides,
        push_ring,
        Arc::new(MockPushPool {
            ingesters: ingesters.clone(),
        }),
    );
    builder.reg = Some(registry.clone());
    builder.ha_tracker = cfg.ha_tracker.clone();
    builder.query_ring = Some(query_ring);
    builder.query_client_pool = Some(Arc::new(MockQueryPool {
        ingesters: ingesters.clone(),
    }));
    let num_distributors = cfg.num_distributors.max(1) as u32;
    builder.distributors_ring = Some(Arc::new(crate::distributor::StaticLifecycler::new(
        Arc::new(AtomicU32::new(num_distributors)),
        Arc::new(AtomicU32::new(num_distributors)),
        Arc::new(AtomicU32::new(1)),
    )));
    let _ = cfg.num_distributors;
    vec![Prepared {
        distributor: builder.build(),
        ingesters,
        registry,
        partition_writer: MockPartitionWriter::new(),
        instance_ring,
    }]
}

#[allow(dead_code)]
struct QueryRingFromRing {
    ring: Arc<dyn PushRing>,
}

impl QueryRing for QueryRingFromRing {
    fn get_replication_set_for_operation(
        &self,
        op: mimir_ring::ring::replication_strategy::Operation,
    ) -> Result<ReplicationSet, QueryError> {
        let mut sets = Vec::new();
        let keys = [0u32, u32::MAX / 4, u32::MAX / 2, u32::MAX / 4 * 3, u32::MAX];
        for key in keys {
            if let Ok(set) = self.ring.get_replication_set(key, op) {
                if !sets
                    .iter()
                    .any(|s: &ReplicationSet| s.instances == set.instances)
                {
                    sets.push(set);
                }
            }
        }
        if sets.is_empty() {
            return Err(QueryError::message("no ring instances"));
        }
        Ok(ReplicationSet {
            instances: sets.into_iter().flat_map(|s| s.instances).collect(),
            max_errors: 0,
            max_unavailable_zones: 0,
            zone_awareness_enabled: false,
            partition_id: -1,
        })
    }

    fn get_all_healthy(
        &self,
        op: mimir_ring::ring::replication_strategy::Operation,
    ) -> Result<ReplicationSet, QueryError> {
        self.get_replication_set_for_operation(op)
    }

    fn shuffle_shard(&self, user_id: &str, shard_size: usize) -> Arc<dyn QueryRing> {
        Arc::new(QueryRingFromRing {
            ring: self.ring.clone().shuffle_shard(user_id, shard_size),
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        user_id: &str,
        shard_size: usize,
        _lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn QueryRing> {
        self.shuffle_shard(user_id, shard_size)
    }

    fn replication_factor(&self) -> usize {
        self.ring.replication_factor()
    }

    fn instances_with_tokens_count(&self) -> usize {
        self.ring.instances_count()
    }
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn count_mock_ingesters_called(ingesters: &[Arc<MockIngester>], name: &str) -> usize {
    ingesters
        .iter()
        .filter(|ingester| ingester.count_calls(name) > 0)
        .count()
}

#[allow(dead_code)]
fn _unused(_: AtomicI64, _: AtomicUsize, _: RingError) {}

pub fn matchers_from_query_request(
    req: &QueryRequest,
) -> Result<Vec<mimir_proto::client::compat::PromLabelMatcher>, QueryError> {
    mimir_proto::client::compat::from_query_request(req)
        .map(|(_, _, matchers)| matchers)
        .map_err(QueryError::message)
}

pub fn matches_labels(
    labels: &[LabelPair],
    matchers: &[mimir_proto::client::compat::PromLabelMatcher],
) -> bool {
    let labels: Vec<LabelAdapter> = labels.iter().map(LabelAdapter::from).collect();
    matchers.iter().all(|matcher| {
        let value = labels
            .iter()
            .find(|label| label.name == matcher.name)
            .map(|label| label.value.as_str())
            .unwrap_or("");
        match matcher.match_type {
            mimir_proto::client::compat::PromMatchType::MatchEqual => value == matcher.value,
            mimir_proto::client::compat::PromMatchType::MatchNotEqual => value != matcher.value,
            mimir_proto::client::compat::PromMatchType::MatchRegexp => {
                regex::Regex::new(&format!("^(?:{})$", matcher.value))
                    .map(|re| re.is_match(value))
                    .unwrap_or(false)
            }
            mimir_proto::client::compat::PromMatchType::MatchNotRegexp => {
                regex::Regex::new(&format!("^(?:{})$", matcher.value))
                    .map(|re| !re.is_match(value))
                    .unwrap_or(true)
            }
        }
    })
}

pub fn matching_series(
    timeseries: &HashMap<u32, TimeSeries>,
    matchers: &[mimir_proto::client::compat::PromLabelMatcher],
) -> Vec<TimeSeries> {
    let mut series: Vec<TimeSeries> = timeseries
        .values()
        .filter(|ts| matches_labels(&ts.labels, matchers))
        .cloned()
        .collect();
    series.sort_by_key(|ts| ts.labels.len());
    series
}

pub struct VecQueryStream {
    responses: std::vec::IntoIter<QueryStreamResponse>,
}

impl VecQueryStream {
    pub fn new(responses: Vec<QueryStreamResponse>) -> Self {
        Self {
            responses: responses.into_iter(),
        }
    }
}

#[async_trait::async_trait]
impl QueryStreamClient for VecQueryStream {
    async fn recv(
        &mut self,
    ) -> Result<Option<QueryStreamResponse>, mimir_proto::client::streaming::StreamError> {
        Ok(self.responses.next())
    }

    fn close_send(&mut self) {}
}

pub fn query_stream_responses(series: &[TimeSeries]) -> Vec<QueryStreamResponse> {
    let mut responses = Vec::new();
    for ts in series {
        responses.push(QueryStreamResponse {
            streaming_series: vec![mimir_proto::ingesterpb::QueryStreamSeries {
                labels: ts.labels.clone(),
                chunk_count: 1,
            }],
            is_end_of_series_stream: false,
            streaming_series_chunks: Vec::new(),
        });
        responses.push(QueryStreamResponse {
            streaming_series: Vec::new(),
            is_end_of_series_stream: false,
            streaming_series_chunks: vec![mimir_proto::ingesterpb::QueryStreamSeriesChunks {
                series_index: 0,
                chunks: vec![mimir_proto::ingesterpb::Chunk {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 0,
                    encoding: 0,
                    data: Default::default(),
                }],
            }],
        });
    }
    responses.push(QueryStreamResponse {
        streaming_series: Vec::new(),
        is_end_of_series_stream: true,
        streaming_series_chunks: Vec::new(),
    });
    responses
}

pub fn label_values(
    timeseries: &HashMap<u32, TimeSeries>,
    req: &LabelValuesRequest,
) -> Vec<String> {
    let matchers = req
        .matchers
        .as_ref()
        .and_then(|m| mimir_proto::client::compat::from_label_matchers(&m.matchers).ok())
        .unwrap_or_default();
    let mut values: Vec<String> = timeseries
        .values()
        .filter(|ts| {
            let in_range = ts.samples.iter().any(|s| {
                s.timestamp_ms >= req.start_timestamp_ms && s.timestamp_ms <= req.end_timestamp_ms
            }) || ts.histograms.iter().any(|h| {
                h.timestamp >= req.start_timestamp_ms && h.timestamp <= req.end_timestamp_ms
            });
            in_range && matches_labels(&ts.labels, &matchers)
        })
        .filter_map(|ts| {
            ts.labels
                .iter()
                .find(|l| l.name_str().ok() == Some(req.label_name.as_str()))
                .and_then(|l| l.value_str().ok())
                .map(str::to_string)
        })
        .collect();
    values.sort();
    values.dedup();
    if req.limit > 0 {
        values.truncate(req.limit as usize);
    }
    values
}

pub fn label_names(timeseries: &HashMap<u32, TimeSeries>, req: &LabelNamesRequest) -> Vec<String> {
    let matchers = req
        .matchers
        .as_ref()
        .and_then(|m| mimir_proto::client::compat::from_label_matchers(&m.matchers).ok())
        .unwrap_or_default();
    let mut names: Vec<String> = timeseries
        .values()
        .filter(|ts| matches_labels(&ts.labels, &matchers))
        .flat_map(|ts| {
            ts.labels
                .iter()
                .filter_map(|l| l.name_str().ok().map(str::to_string))
                .collect::<Vec<_>>()
        })
        .collect();
    names.sort();
    names.dedup();
    if req.limit > 0 {
        names.truncate(req.limit as usize);
    }
    names
}

pub fn metrics_for_label_matchers(
    timeseries: &HashMap<u32, TimeSeries>,
    req: &MetricsForLabelMatchersRequest,
) -> Result<Vec<mimir_proto::cortexpb::Metric>, QueryError> {
    let mut metrics = Vec::new();
    for matcher_set in &req.matchers_set {
        let matchers = mimir_proto::client::compat::from_label_matchers(&matcher_set.matchers)
            .map_err(QueryError::message)?;
        for ts in timeseries.values() {
            if matches_labels(&ts.labels, &matchers) {
                let in_range = ts.samples.iter().any(|s| {
                    s.timestamp_ms >= req.start_timestamp_ms
                        && s.timestamp_ms <= req.end_timestamp_ms
                }) || ts.histograms.iter().any(|h| {
                    h.timestamp >= req.start_timestamp_ms && h.timestamp <= req.end_timestamp_ms
                });
                if in_range {
                    metrics.push(mimir_proto::cortexpb::Metric {
                        labels: ts.labels.clone(),
                    });
                }
            }
        }
    }
    if req.limit > 0 {
        metrics.truncate(req.limit as usize);
    }
    Ok(metrics)
}

pub fn label_names_and_values(
    timeseries: &HashMap<u32, TimeSeries>,
) -> Vec<mimir_proto::ingesterpb::LabelValues> {
    let mut by_name: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        std::collections::BTreeMap::new();
    for ts in timeseries.values() {
        for label in &ts.labels {
            if let (Ok(name), Ok(value)) = (label.name_str(), label.value_str()) {
                by_name
                    .entry(name.to_string())
                    .or_default()
                    .insert(value.to_string());
            }
        }
    }
    by_name
        .into_iter()
        .map(
            |(label_name, values)| mimir_proto::ingesterpb::LabelValues {
                label_name,
                values: values.into_iter().collect(),
            },
        )
        .collect()
}

pub fn label_values_cardinality(
    timeseries: &HashMap<u32, TimeSeries>,
    req: &LabelValuesCardinalityRequest,
) -> Vec<mimir_proto::ingesterpb::LabelValueSeriesCount> {
    let matchers =
        mimir_proto::client::compat::from_label_matchers(&req.matchers).unwrap_or_default();
    let mut result = Vec::new();
    for label_name in &req.label_names {
        let mut counts: HashMap<String, u64> = HashMap::new();
        for ts in timeseries.values() {
            if !matches_labels(&ts.labels, &matchers) {
                continue;
            }
            for label in &ts.labels {
                if label.name_str().ok() == Some(label_name.as_str()) {
                    if let Ok(value) = label.value_str() {
                        *counts.entry(value.to_string()).or_default() += 1;
                    }
                }
            }
        }
        result.push(mimir_proto::ingesterpb::LabelValueSeriesCount {
            label_name: label_name.clone(),
            label_value_series: counts,
        });
    }
    result
}

pub fn active_series(
    timeseries: &HashMap<u32, TimeSeries>,
    req: &ActiveSeriesRequest,
) -> Result<ActiveSeriesResponse, QueryError> {
    let matchers = mimir_proto::client::compat::from_label_matchers(&req.matchers)
        .map_err(QueryError::message)?;
    let metrics = timeseries
        .values()
        .filter(|ts| matches_labels(&ts.labels, &matchers))
        .map(|ts| mimir_proto::cortexpb::Metric {
            labels: ts.labels.clone(),
        })
        .collect();
    Ok(ActiveSeriesResponse {
        metric: metrics,
        bucket_count: Vec::new(),
    })
}

#[allow(dead_code)]
fn _ensure_unused(_: WriteRequest, _: QueryRequest) {}
