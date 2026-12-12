//! Test support for distributor search integration tests.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::future::{BoxFuture, FutureExt};
use mimir_distributor::distributor_search::{SearchResult, SearchResultSet};
use mimir_distributor::query::{
    DistributorQuery, IngesterQueryClient, QueryConfig, QueryError, QueryLimits, QueryRing,
    ResponseStream, VecResponseStream,
};
use mimir_proto::client::streaming::QueryStreamClient;
use mimir_proto::ingesterpb::{
    self, ActiveSeriesRequest, ActiveSeriesResponse, ExemplarQueryRequest, ExemplarQueryResponse,
    LabelNamesAndValuesRequest, LabelNamesAndValuesResponse, LabelNamesRequest, LabelNamesResponse,
    LabelValuesCardinalityRequest, LabelValuesCardinalityResponse, LabelValuesRequest,
    LabelValuesResponse, MetricsForLabelMatchersRequest, MetricsForLabelMatchersResponse,
    MetricsMetadataRequest, MetricsMetadataResponse, QueryRequest, SearchLabelNamesRequest,
    SearchLabelValuesRequest, SearchResultBatch, UserStatsRequest, UserStatsResponse,
    UsersStatsResponse,
};
use mimir_ring::ring::replication_strategy::{Operation, ReplicationSet};

pub type NamesHook = Arc<
    dyn Fn(&SearchLabelNamesRequest) -> Result<Vec<SearchResultBatch>, QueryError> + Send + Sync,
>;
pub type ValuesHook = Arc<
    dyn Fn(&SearchLabelValuesRequest) -> Result<Vec<SearchResultBatch>, QueryError> + Send + Sync,
>;

#[derive(Clone)]
pub enum TestRing {
    Set(ReplicationSet),
}

impl QueryRing for TestRing {
    fn get_replication_set_for_operation(
        &self,
        _op: Operation,
    ) -> Result<ReplicationSet, QueryError> {
        match self {
            Self::Set(set) => Ok(set.clone()),
        }
    }

    fn get_all_healthy(&self, op: Operation) -> Result<ReplicationSet, QueryError> {
        self.get_replication_set_for_operation(op)
    }

    fn shuffle_shard(&self, _user_id: &str, _shard_size: usize) -> Arc<dyn QueryRing> {
        Arc::new(self.clone())
    }

    fn shuffle_shard_with_lookback(
        &self,
        _user_id: &str,
        _shard_size: usize,
        _lookback: Duration,
        _now: SystemTime,
    ) -> Arc<dyn QueryRing> {
        Arc::new(self.clone())
    }

    fn replication_factor(&self) -> usize {
        match self {
            Self::Set(set) => set.instances.len(),
        }
    }

    fn instances_with_tokens_count(&self) -> usize {
        self.replication_factor()
    }
}

pub struct TestLimits;

impl QueryLimits for TestLimits {
    fn ingestion_tenant_shard_size(&self, _user_id: &str) -> usize {
        0
    }

    fn ingestion_partitions_tenant_shard_size(&self, _user_id: &str) -> usize {
        0
    }

    fn query_ingesters_within(&self, _user_id: &str) -> Duration {
        Duration::ZERO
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

pub struct MockIngester {
    pub names: NamesHook,
    pub values: ValuesHook,
}

impl MockIngester {
    pub fn new(names: NamesHook, values: ValuesHook) -> Self {
        Self { names, values }
    }
}

macro_rules! unsupported_method {
    ($name:ident, $req:ty, $ret:ty) => {
        fn $name<'a>(
            &'a self,
            _ctx: &'a RingContext,
            _user_id: &'a str,
            _req: &'a $req,
        ) -> BoxFuture<'a, Result<$ret, QueryError>> {
            async move { Err(QueryError::message("unsupported in search test client")) }.boxed()
        }
    };
}

use mimir_ring::ring::replication_set_tracker::RingContext;

impl IngesterQueryClient for MockIngester {
    unsupported_method!(query_stream, QueryRequest, Box<dyn QueryStreamClient>);
    unsupported_method!(query_exemplars, ExemplarQueryRequest, ExemplarQueryResponse);
    unsupported_method!(label_values, LabelValuesRequest, LabelValuesResponse);
    unsupported_method!(label_names, LabelNamesRequest, LabelNamesResponse);
    unsupported_method!(
        metrics_for_label_matchers,
        MetricsForLabelMatchersRequest,
        MetricsForLabelMatchersResponse
    );
    unsupported_method!(
        metrics_metadata,
        MetricsMetadataRequest,
        MetricsMetadataResponse
    );
    unsupported_method!(
        label_names_and_values,
        LabelNamesAndValuesRequest,
        Box<dyn ResponseStream<LabelNamesAndValuesResponse>>
    );
    unsupported_method!(
        label_values_cardinality,
        LabelValuesCardinalityRequest,
        Box<dyn ResponseStream<LabelValuesCardinalityResponse>>
    );
    unsupported_method!(
        active_series,
        ActiveSeriesRequest,
        Box<dyn ResponseStream<ActiveSeriesResponse>>
    );

    fn search_label_names<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a SearchLabelNamesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let result = (self.names)(req).map(|batches| {
            Box::new(VecResponseStream::new(batches)) as Box<dyn ResponseStream<SearchResultBatch>>
        });
        async move { result }.boxed()
    }

    fn search_label_values<'a>(
        &'a self,
        _ctx: &'a RingContext,
        _user_id: &'a str,
        req: &'a SearchLabelValuesRequest,
    ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<SearchResultBatch>>, QueryError>> {
        let result = (self.values)(req).map(|batches| {
            Box::new(VecResponseStream::new(batches)) as Box<dyn ResponseStream<SearchResultBatch>>
        });
        async move { result }.boxed()
    }

    unsupported_method!(user_stats, UserStatsRequest, UserStatsResponse);
    unsupported_method!(all_user_stats, UserStatsRequest, UsersStatsResponse);
}

pub fn instance(idx: usize) -> mimir_proto::ringpb::InstanceDesc {
    mimir_proto::ringpb::InstanceDesc {
        id: format!("ingester-{idx}"),
        addr: format!("127.0.0.1:{}", 9000 + idx),
        state: mimir_proto::ringpb::InstanceState::Active as i32,
        ..Default::default()
    }
}

pub fn replication_set(num_instances: usize, max_errors: usize) -> ReplicationSet {
    ReplicationSet {
        instances: (0..num_instances).map(instance).collect(),
        max_errors,
        max_unavailable_zones: 0,
        zone_awareness_enabled: false,
        partition_id: -1,
    }
}

pub fn batch(values: &[(&str, f64)], warnings: &[&str]) -> SearchResultBatch {
    SearchResultBatch {
        results: values
            .iter()
            .map(|(value, score)| ingesterpb::search_result_batch::Result {
                value: (*value).to_string(),
                score: *score,
            })
            .collect(),
        warnings: warnings.iter().map(|w| (*w).to_string()).collect(),
    }
}

pub fn scored_values_batch(values: &[(String, f64)]) -> SearchResultBatch {
    SearchResultBatch {
        results: values
            .iter()
            .map(|(value, score)| ingesterpb::search_result_batch::Result {
                value: value.clone(),
                score: *score,
            })
            .collect(),
        warnings: Vec::new(),
    }
}

pub fn make_distributor(
    ring: TestRing,
    ingesters: Vec<Arc<dyn IngesterQueryClient>>,
) -> DistributorQuery {
    let by_id: HashMap<String, Arc<dyn IngesterQueryClient>> = ingesters
        .into_iter()
        .enumerate()
        .map(|(idx, client)| (format!("ingester-{idx}"), client))
        .collect();
    let pool = mimir_distributor::query::FnClientPool::new(
        move |instance: &mimir_proto::ringpb::InstanceDesc| {
            by_id
                .get(&instance.id)
                .cloned()
                .ok_or_else(|| QueryError::message("missing ingester client"))
        },
    );
    DistributorQuery::new(
        QueryConfig::default(),
        Arc::new(TestLimits),
        Arc::new(ring),
        Arc::new(pool),
    )
}

pub fn names_client(
    f: impl Fn(&SearchLabelNamesRequest) -> Result<Vec<SearchResultBatch>, QueryError>
        + Send
        + Sync
        + 'static,
) -> Arc<dyn IngesterQueryClient> {
    Arc::new(MockIngester::new(Arc::new(f), Arc::new(|_| Ok(Vec::new()))))
}

pub fn values_client(
    f: impl Fn(&SearchLabelValuesRequest) -> Result<Vec<SearchResultBatch>, QueryError>
        + Send
        + Sync
        + 'static,
) -> Arc<dyn IngesterQueryClient> {
    Arc::new(MockIngester::new(Arc::new(|_| Ok(Vec::new())), Arc::new(f)))
}

pub async fn drain(rs: &mut Box<dyn SearchResultSet>) -> Vec<SearchResult> {
    let mut out = Vec::new();
    while rs.next().await {
        out.push(rs.at());
    }
    out
}

pub fn assert_results(got: &[SearchResult], want: &[(&str, f64)]) {
    let want: Vec<SearchResult> = want
        .iter()
        .map(|(value, score)| SearchResult {
            value: (*value).to_string(),
            score: *score,
        })
        .collect();
    assert_eq!(got, want);
}
