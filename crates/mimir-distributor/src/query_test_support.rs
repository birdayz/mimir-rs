// Shared support for query.rs ports of the upstream distributor query tests.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use futures::FutureExt;
use mimir_distributor::query::{
    merge_exemplar_query_responses, merge_series_chunk_streams, CombinedQueryStreamResponse,
    DistributorQuery, IngesterClientPool, IngesterQueryClient, IngesterQueryResult, QueryConfig,
    QueryContext, QueryLimits, QueryMetrics, QueryPartitionRing, QueryPartitionRingSet,
    QueryRing, ResponseStream, SeriesChunksStream, StaticPartitionRings, VecResponseStream,
};
use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
use mimir_proto::client::streaming::{
    MemoryConsumptionTracker, QueryLimiter, QueryStreamClient, SeriesChunksStreamReader,
    SeriesDeduplicatorMetrics, StreamError,
};
use mimir_proto::cortexpb::{Exemplar, LabelPair, TimeSeries};
use mimir_proto::ingesterpb::{
    ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryRequest, ExemplarQueryResponse,
    LabelMatcher, LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest,
    LabelNamesResponse, LabelValuesCardinalityRequest, LabelValuesCardinalityResponse,
    LabelValuesRequest, LabelValuesResponse, MatchType, MetricsForLabelMatchersRequest,
    MetricsForLabelMatchersResponse, MetricsMetadataRequest, MetricsMetadataResponse,
    QueryRequest, QueryStreamResponse, SearchResultBatch, UserStatsRequest, UserStatsResponse,
    UsersStatsResponse,
};
use mimir_proto::ringpb::{InstanceDesc, InstanceState, OwnerDesc, OwnerState, PartitionDesc, PartitionRingDesc, PartitionState};
use mimir_ring::partition_ring::{
    PartitionInstanceRing, PartitionRing, PartitionRingDescExt, StaticPartitionRingReader,
};
use mimir_ring::ring::replication_set::DoUntilQuorumConfig;
use mimir_ring::ring::replication_set_tracker::BoxDynError;
use mimir_ring::ring::replication_strategy::{DefaultReplicationStrategy, ReplicationSet};
use mimir_ring::ring::{Ring, RingSettings};
use prometheus::core::Metric;
use prometheus::{Histogram, HistogramOpts, Registry};
use prost::Message;
use tokio::sync::{watch, Mutex as AsyncMutex};

const METRIC_NAME: &str = "__name__";

fn matcher(name: &str, value: &str) -> PromLabelMatcher {
    PromLabelMatcher::must_new(PromMatchType::MatchEqual, name, value)
}

fn name_matcher(value: &str) -> PromLabelMatcher {
    matcher(METRIC_NAME, value)
}

fn labels(pairs: &[(&str, &str)]) -> Vec<LabelPair> {
    pairs
        .iter()
        .map(|(name, value)| LabelPair::from_strs(name, value))
        .collect()
}

fn prom_labels(pairs: &[(&str, &str)]) -> mimir_proto::compat::PromLabels {
    mimir_proto::compat::PromLabels::from_strings(
        &pairs
            .iter()
            .flat_map(|(name, value)| [*name, *value])
            .collect::<Vec<_>>(),
    )
}

fn exemplar(labels_pairs: &[(&str, &str)], timestamp_ms: i64, value: f64) -> Exemplar {
    Exemplar {
        labels: labels(labels_pairs),
        value,
        timestamp_ms,
    }
}

fn timeseries(labels_pairs: &[(&str, &str)], exemplars: Vec<Exemplar>) -> TimeSeries {
    TimeSeries {
        labels: labels(labels_pairs),
        exemplars,
        ..Default::default()
    }
}

#[derive(Clone, Debug, Default)]
struct Limits {
    ingestion_shard_size: usize,
    partition_shard_size: usize,
    query_ingesters_within: Duration,
}

impl QueryLimits for Limits {
    fn ingestion_tenant_shard_size(&self, _user_id: &str) -> usize {
        self.ingestion_shard_size
    }
    fn ingestion_partitions_tenant_shard_size(&self, _user_id: &str) -> usize {
        self.partition_shard_size
    }
    fn query_ingesters_within(&self, _user_id: &str) -> Duration {
        self.query_ingesters_within
    }
    fn label_names_and_values_results_max_size_bytes(&self, _user_id: &str) -> usize {
        0
    }
    fn label_values_max_cardinality_label_names_per_request(&self, _user_id: &str) -> usize {
        0
    }
    fn active_series_results_max_size_bytes(&self, _user_id: &str) -> usize {
        0
    }
}

struct TestRing {
    replication_sets: Vec<ReplicationSet>,
    replication_factor: usize,
    instances: usize,
    shard_size: usize,
    lookback: Duration,
}

impl QueryRing for TestRing {
    fn get_replication_set_for_operation(
        &self,
        _op: mimir_ring::ring::replication_strategy::Operation,
    ) -> Result<ReplicationSet, mimir_distributor::query::QueryError> {
        Ok(self.replication_sets[0].clone())
    }

    fn get_all_healthy(
        &self,
        _op: mimir_ring::ring::replication_strategy::Operation,
    ) -> Result<ReplicationSet, mimir_distributor::query::QueryError> {
        Ok(self.replication_sets[0].clone())
    }

    fn shuffle_shard(&self, _user_id: &str, shard_size: usize) -> Arc<dyn QueryRing> {
        Arc::new(TestRing {
            shard_size,
            ..self.clone()
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        _user_id: &str,
        shard_size: usize,
        lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn QueryRing> {
        Arc::new(TestRing {
            shard_size,
            lookback,
            ..self.clone()
        })
    }

    fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    fn instances_with_tokens_count(&self) -> usize {
        self.instances
    }
}

impl Clone for TestRing {
    fn clone(&self) -> Self {
        Self {
            replication_sets: self.replication_sets.clone(),
            replication_factor: self.replication_factor,
            instances: self.instances,
            shard_size: self.shard_size,
            lookback: self.lookback,
        }
    }
}

struct TestPartitionRing {
    sets: Vec<ReplicationSet>,
    active_partitions: usize,
    partitions: usize,
    shard_size: usize,
    lookback: Duration,
}

impl QueryPartitionRing for TestPartitionRing {
    fn get_replication_sets_for_operation(
        &self,
        _op: mimir_ring::ring::replication_strategy::Operation,
    ) -> Result<Vec<ReplicationSet>, mimir_distributor::query::QueryError> {
        Ok(self.sets.clone())
    }

    fn shuffle_shard(&self, _user_id: &str, shard_size: usize) -> Arc<dyn QueryPartitionRing> {
        Arc::new(Self {
            shard_size,
            ..self.clone()
        })
    }

    fn shuffle_shard_with_lookback(
        &self,
        _user_id: &str,
        shard_size: usize,
        lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn QueryPartitionRing> {
        Arc::new(Self {
            shard_size,
            lookback,
            ..self.clone()
        })
    }

    fn shuffle_shard_size(&self, size: usize) -> usize {
        if size == 0 || size > self.active_partitions {
            self.active_partitions
        } else {
            size
        }
    }

    fn partitions_count(&self) -> usize {
        self.partitions
    }

    fn active_partitions_count(&self) -> usize {
        self.active_partitions
    }
}

impl Clone for TestPartitionRing {
    fn clone(&self) -> Self {
        Self {
            sets: self.sets.clone(),
            active_partitions: self.active_partitions,
            partitions: self.partitions,
            shard_size: self.shard_size,
            lookback: self.lookback,
        }
    }
}

#[derive(Clone)]
struct MockIngester {
    state: Arc<Mutex<MockIngesterState>>,
}

#[derive(Clone, Debug)]
struct MockIngesterState {
    query_stream_responses: Vec<QueryStreamResponse>,
    query_stream_calls: usize,
    query_stream_error: Option<String>,
    happy: bool,
    query_exemplars_response: ExemplarQueryResponse,
    metrics_metadata_response: MetricsMetadataResponse,
    label_names_response: LabelNamesResponse,
}

impl Default for MockIngesterState {
    fn default() -> Self {
        Self {
            query_stream_responses: Vec::new(),
            query_stream_calls: 0,
            query_stream_error: None,
            happy: true,
            query_exemplars_response: ExemplarQueryResponse::default(),
            metrics_metadata_response: MetricsMetadataResponse::default(),
            label_names_response: LabelNamesResponse::default(),
        }
    }
}

struct MockStream {
    responses: std::vec::IntoIter<QueryStreamResponse>,
}

#[mimir_proto::tonic::async_trait]
impl QueryStreamClient for MockStream {
    async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, StreamError> {
        Ok(self.responses.next())
    }

    fn close_send(&mut self) {}
}


fn label_value<'a>(labels: &'a [LabelPair], name: &str) -> &'a str {
    labels
        .iter()
        .find(|l| l.name_str() == Ok(name))
        .and_then(|l| l.value_str().ok())
        .unwrap_or("")
}

fn matcher_matches(matcher: &LabelMatcher, labels: &[LabelPair]) -> bool {
    let value = label_value(labels, &matcher.name);
    match MatchType::try_from(matcher.r#type) {
        Ok(MatchType::Equal) => value == matcher.value,
        Ok(MatchType::NotEqual) => value != matcher.value,
        Ok(MatchType::RegexMatch) => regex::Regex::new(&format!("^(?:{})$", matcher.value))
            .map(|re| re.is_match(value))
            .unwrap_or(false),
        Ok(MatchType::RegexNoMatch) => regex::Regex::new(&format!("^(?:{})$", matcher.value))
            .map(|re| !re.is_match(value))
            .unwrap_or(false),
        Err(_) => false,
    }
}

fn labels_match(matchers: &[LabelMatcher], labels: &[LabelPair]) -> bool {
    matchers.iter().all(|m| matcher_matches(m, labels))
}

fn label_pairs_cmp(a: &[LabelPair], b: &[LabelPair]) -> std::cmp::Ordering {
    let a: Vec<(&str, &str)> = a
        .iter()
        .map(|l| (l.name_str().unwrap_or(""), l.value_str().unwrap_or("")))
        .collect();
    let b: Vec<(&str, &str)> = b
        .iter()
        .map(|l| (l.name_str().unwrap_or(""), l.value_str().unwrap_or("")))
        .collect();
    a.cmp(&b)
}

fn filter_query_stream_responses(
    responses: &[QueryStreamResponse],
    matchers: &[LabelMatcher],
) -> Vec<QueryStreamResponse> {
    let mut chunks_by_series = HashMap::new();
    for resp in responses {
        for chunk in &resp.streaming_series_chunks {
            chunks_by_series.insert(chunk.series_index, chunk.chunks.clone());
        }
    }
    let mut selected: Vec<(Vec<LabelPair>, i64)> = Vec::new();
    for resp in responses {
        for series in &resp.streaming_series {
            if matchers.is_empty() || labels_match(matchers, &series.labels) {
                selected.push((series.labels.clone(), series.chunk_count));
            }
        }
    }
    let mut indexed: Vec<(Vec<LabelPair>, i64, u64)> = selected
        .into_iter()
        .enumerate()
        .map(|(idx, (labels, chunk_count))| (labels, chunk_count, idx as u64))
        .collect();
    indexed.sort_by(|a, b| label_pairs_cmp(&a.0, &b.0));

    let mut out = Vec::new();
    let mut chunk_responses = Vec::new();
    for (new_index, (labels, chunk_count, old_index)) in indexed.into_iter().enumerate() {
        out.push(QueryStreamResponse {
            streaming_series: vec![mimir_proto::ingesterpb::QueryStreamSeries {
                labels,
                chunk_count,
            }],
            ..Default::default()
        });
        chunk_responses.push(QueryStreamResponse {
            streaming_series_chunks: vec![mimir_proto::ingesterpb::QueryStreamSeriesChunks {
                series_index: new_index as u64,
                chunks: chunks_by_series.remove(&old_index).unwrap_or_default(),
            }],
            ..Default::default()
        });
    }
    out.push(QueryStreamResponse {
        is_end_of_series_stream: true,
        ..Default::default()
    });
    out.extend(chunk_responses);
    out
}

impl MockIngester {
    fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(MockIngesterState::default())),
        }
    }

    fn with_series(series: &[(&str, &str)]) -> Self {
        let ing = Self::new();
        let mut responses = Vec::new();
        let mut chunks = Vec::new();
        for (idx, (name, value)) in series.iter().enumerate() {
            responses.push(QueryStreamResponse {
                streaming_series: vec![mimir_proto::ingesterpb::QueryStreamSeries {
                    labels: labels(&[(METRIC_NAME, name), ("bar", "baz"), ("sample", "0")]),
                    chunk_count: 1,
                }],
                ..Default::default()
            });
            chunks.push(mimir_proto::ingesterpb::QueryStreamSeriesChunks {
                series_index: idx as u64,
                chunks: vec![mimir_proto::ingesterpb::Chunk {
                    start_timestamp_ms: 0,
                    end_timestamp_ms: 0,
                    encoding: 0,
                    data: bytes::Bytes::from_static(b"chunk"),
                }],
            });
        }
        responses.push(QueryStreamResponse {
            is_end_of_series_stream: true,
            ..Default::default()
        });
        responses.push(QueryStreamResponse {
            streaming_series_chunks: chunks,
            ..Default::default()
        });
        ing.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .query_stream_responses = responses;
        ing
    }

    fn calls(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .query_stream_calls
    }
}

impl IngesterQueryClient for MockIngester {
    fn query_stream<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a QueryRequest,
    ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, mimir_distributor::query::QueryError>> {
        let state = self.state.clone();
        async move {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.query_stream_calls += 1;
            if !guard.happy {
                return Err(mimir_distributor::query::QueryError::message(
                    "ingester failed",
                ));
            }
            if let Some(err) = &guard.query_stream_error {
                return Err(mimir_distributor::query::QueryError::message(err.clone()));
            }
            let responses = filter_query_stream_responses(
                &guard.query_stream_responses,
                &_req.matchers,
            );
            let expected = guard
                .query_stream_responses
                .iter()
                .filter(|resp| !resp.is_end_of_series_stream)
                .count() as u64;
            let responses = responses
                .into_iter()
                .map(|mut resp| {
                    for chunk in &mut resp.streaming_series_chunks {
                        chunk.series_index = chunk
                            .series_index
                            .min(expected.saturating_sub(1));
                    }
                    resp
                })
                .collect::<Vec<_>>();
            Ok(Box::new(MockStream {
                responses: responses.into_iter(),
            }) as Box<dyn QueryStreamClient>)
        }
        .boxed()
    }

    fn query_exemplars<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a ExemplarQueryRequest,
    ) -> BoxFuture<'a, Result<ExemplarQueryResponse, mimir_distributor::query::QueryError>> {
        let resp = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .query_exemplars_response
            .clone();
        async move {
            let mut out = ExemplarQueryResponse::default();
            for ts in &resp.timeseries {
                let matches = _req.matchers.is_empty()
                    || _req
                        .matchers
                        .iter()
                        .any(|set| labels_match(&set.matchers, &ts.labels));
                if !matches {
                    continue;
                }
                let exemplars: Vec<_> = ts
                    .exemplars
                    .iter()
                    .filter(|ex| {
                        ex.timestamp_ms >= _req.start_timestamp_ms
                            && ex.timestamp_ms <= _req.end_timestamp_ms
                    })
                    .cloned()
                    .collect();
                if !exemplars.is_empty() {
                    out.timeseries.push(TimeSeries {
                        labels: ts.labels.clone(),
                        exemplars,
                        ..Default::default()
                    });
                }
            }
            out.timeseries
                .sort_by(|a, b| label_pairs_cmp(&a.labels, &b.labels));
            Ok(out)
        }
        .boxed()
    }

    fn label_values<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a LabelValuesRequest,
    ) -> BoxFuture<'a, Result<LabelValuesResponse, mimir_distributor::query::QueryError>> {
        async move { Ok(LabelValuesResponse::default()) }.boxed()
    }

    fn label_names<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a LabelNamesRequest,
    ) -> BoxFuture<'a, Result<LabelNamesResponse, mimir_distributor::query::QueryError>> {
        let resp = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .label_names_response
            .clone();
        async move { Ok(resp) }.boxed()
    }

    fn metrics_for_label_matchers<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a MetricsForLabelMatchersRequest,
    ) -> BoxFuture<
        'a,
        Result<MetricsForLabelMatchersResponse, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(MetricsForLabelMatchersResponse::default()) }.boxed()
    }

    fn metrics_metadata<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a MetricsMetadataRequest,
    ) -> BoxFuture<'a, Result<MetricsMetadataResponse, mimir_distributor::query::QueryError>> {
        let resp = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .metrics_metadata_response
            .clone();
        async move { Ok(resp) }.boxed()
    }

    fn label_names_and_values<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a LabelNamesAndValuesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<LabelNamesAndValuesResponse>>, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(Box::new(VecResponseStream::new(vec![])) as Box<dyn ResponseStream<_>>) }
            .boxed()
    }

    fn label_values_cardinality<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a LabelValuesCardinalityRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<LabelValuesCardinalityResponse>>, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(Box::new(VecResponseStream::new(vec![])) as Box<dyn ResponseStream<_>>) }
            .boxed()
    }

    fn active_series<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a ActiveSeriesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<ActiveSeriesResponse>>, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(Box::new(VecResponseStream::new(vec![])) as Box<dyn ResponseStream<_>>) }
            .boxed()
    }

    fn search_label_names<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a mimir_proto::ingesterpb::SearchLabelNamesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<SearchResultBatch>>, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(Box::new(VecResponseStream::new(vec![])) as Box<dyn ResponseStream<_>>) }
            .boxed()
    }

    fn search_label_values<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a mimir_proto::ingesterpb::SearchLabelValuesRequest,
    ) -> BoxFuture<
        'a,
        Result<Box<dyn ResponseStream<SearchResultBatch>>, mimir_distributor::query::QueryError>,
    > {
        async move { Ok(Box::new(VecResponseStream::new(vec![])) as Box<dyn ResponseStream<_>>) }
            .boxed()
    }

    fn user_stats<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UserStatsResponse, mimir_distributor::query::QueryError>> {
        async move { Ok(UserStatsResponse::default()) }.boxed()
    }

    fn all_user_stats<'a>(
        &'a self,
        _ctx: &'a mimir_ring::ring::replication_set_tracker::RingContext,
        _user_id: &'a str,
        _req: &'a UserStatsRequest,
    ) -> BoxFuture<'a, Result<UsersStatsResponse, mimir_distributor::query::QueryError>> {
        async move { Ok(UsersStatsResponse::default()) }.boxed()
    }
}

struct Pool {
    ingesters: HashMap<String, Arc<dyn IngesterQueryClient>>,
}

impl IngesterClientPool for Pool {
    fn get_client_for_instance<'a>(
        &'a self,
        instance: &'a InstanceDesc,
    ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, mimir_distributor::query::QueryError>>
    {
        let res = self
            .ingesters
            .get(&instance.addr)
            .cloned()
            .ok_or_else(|| mimir_distributor::query::QueryError::message("unknown ingester"));
        async move { res }.boxed()
    }
}

fn instance(addr: &str, zone: &str, state: InstanceState, tokens: Vec<u32>) -> InstanceDesc {
    InstanceDesc {
        addr: addr.to_string(),
        id: addr.to_string(),
        state: state as i32,
        zone: zone.to_string(),
        tokens,
        timestamp: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        registered_timestamp: 0,
        read_only: false,
        read_only_updated_timestamp: 0,
        versions: HashMap::new(),
    }
}

fn test_ring(instances: Vec<InstanceDesc>, replication_factor: usize) -> Arc<Ring> {
    let settings = RingSettings {
        heartbeat_timeout: Duration::from_secs(60),
        replication_factor,
        zone_awareness_enabled: false,
        excluded_zones: Vec::new(),
        subring_cache_disabled: true,
    };
    let mut desc = mimir_proto::ringpb::Desc::default();
    for inst in instances {
        desc.ingesters.insert(inst.id.clone(), inst);
    }
    Ring::from_desc(settings, desc, Arc::new(DefaultReplicationStrategy))
        .unwrap_or_else(|err| panic!("test ring: {err}"))
}

fn partition_desc(id: i32, state: PartitionState, timestamp: i64) -> PartitionDesc {
    let mut desc = PartitionRingDesc::default();
    desc.add_partition(
        id,
        state,
        UNIX_EPOCH + Duration::from_secs(timestamp.max(0) as u64),
    );
    desc.partitions.remove(&id).unwrap_or_default()
}

fn partition_ring_with(partitions: Vec<(i32, PartitionState, i64)>, owners: Vec<(&str, i32)>) -> PartitionRingDesc {
    let mut desc = PartitionRingDesc::default();
    for (id, state, ts) in partitions {
        desc.partitions.insert(id, partition_desc(id, state, ts));
    }
    for (owner, partition) in owners {
        desc.owners.insert(
            owner.to_string(),
            OwnerDesc {
                owned_partition: partition,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
    }
    desc
}

fn query_context() -> QueryContext {
    QueryContext::new("user")
}

async fn with_query_context<F: std::future::Future>(future: F) -> F::Output {
    mimir_proto::client::streaming::with_unlimited_memory_tracker(
        mimir_proto::client::streaming::with_new_series_labels_deduplicator(
            SeriesDeduplicatorMetrics::new(None),
            future,
        ),
    )
    .await
}

fn new_query_metrics() -> QueryMetrics {
    QueryMetrics::new(None)
}

fn query_stream_series_names(resp: &CombinedQueryStreamResponse) -> Vec<String> {
    resp.streaming_series
        .iter()
        .map(|s| {
            s.labels
                .get("__name__")
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

fn query_error_string(err: &mimir_distributor::query::QueryError) -> String {
    err.to_string()
}

