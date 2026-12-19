//! Shared test support for blocks-store querier ports.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use mimir_common::compartments::Router;
use mimir_config::CompartmentsConfig;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::storepb::{
    search_result_batch, AggrChunk, Block as PbBlock, Chunk as PbChunk, LabelNamesRequest,
    LabelNamesResponse, LabelValuesRequest, LabelValuesResponse, SearchLabelNamesRequest,
    SearchLabelValuesRequest, SearchResponseHints, SearchResultBatch, SeriesRequest,
    SeriesResponse, SeriesResponseHints, StreamingChunks, StreamingChunksBatch, StreamingSeries,
    StreamingSeriesBatch,
};
use mimir_querier::blocks_consistency_checker::BlocksConsistency;
use mimir_querier::blocks_store_queryable::{
    BlocksFinder, BlocksStoreClient, BlocksStoreCompartment, BlocksStoreLimitsProvider,
    BlocksStoreQuerier, BlocksStoreQueryContext, BlocksStoreQueryable, BlocksStoreSet, QueryError,
    SearchStream, SeriesStream,
};
use mimir_storage::lazyquery::{SearchHints, SearchResult, SearchResultSet, SelectHints};
use mimir_storage::series::{Annotations, Labels, SeriesSet, ValueType};
use mimir_storage::tsdb_blocks::bucketindex::{Block, Blocks, Metadata};
use mimir_storegateway::dynamic_replication::NopDynamicReplication;
use mimir_tsdb::chunkenc::FloatHistogram;
use prometheus::Registry;
use ulid::Ulid;

pub const MIN_T: i64 = 10;
pub const MAX_T: i64 = 20;

pub fn block(id: u64) -> Block {
    Block {
        id: Ulid::from_parts(id, 0),
        ..Block::default()
    }
}

pub fn blocks(ids: &[u64]) -> Blocks {
    Blocks(ids.iter().map(|id| block(*id)).collect())
}

pub fn pb_block(id: Ulid) -> PbBlock {
    PbBlock { id: id.to_string() }
}

pub fn meta() -> Metadata {
    Metadata {
        version: 1,
        updated_at: 0,
    }
}

pub fn hints(ids: &[Ulid]) -> SeriesResponseHints {
    SeriesResponseHints {
        queried_blocks: ids.iter().map(|id| pb_block(*id)).collect(),
    }
}

pub fn hints_response(ids: &[Ulid]) -> SeriesResponse {
    SeriesResponse {
        result: Some(mimir_proto::storepb::series_response::Result::ResponseHints(hints(ids))),
    }
}

pub fn streaming_chunks_estimate(count: u64) -> SeriesResponse {
    SeriesResponse {
        result: Some(
            mimir_proto::storepb::series_response::Result::StreamingChunksEstimate(
                mimir_proto::storepb::StreamingChunksEstimate {
                    estimated_chunk_count: count,
                },
            ),
        ),
    }
}

pub fn end_of_series_stream() -> SeriesResponse {
    SeriesResponse {
        result: Some(
            mimir_proto::storepb::series_response::Result::StreamingSeries(StreamingSeriesBatch {
                series: Vec::new(),
                is_end_of_series_stream: true,
            }),
        ),
    }
}

pub fn label_names_response(names: &[&str], block_ids: &[Ulid]) -> LabelNamesResponse {
    LabelNamesResponse {
        names: names.iter().map(|name| (*name).to_string()).collect(),
        warnings: Vec::new(),
        response_hints: Some(mimir_proto::storepb::LabelNamesResponseHints {
            queried_blocks: block_ids.iter().map(|id| pb_block(*id)).collect(),
        }),
    }
}

pub fn label_values_response(values: &[&str], block_ids: &[Ulid]) -> LabelValuesResponse {
    LabelValuesResponse {
        values: values.iter().map(|value| (*value).to_string()).collect(),
        warnings: Vec::new(),
        response_hints: Some(mimir_proto::storepb::LabelValuesResponseHints {
            queried_blocks: block_ids.iter().map(|id| pb_block(*id)).collect(),
        }),
    }
}

pub fn streaming_series(lbls: &[(&str, &str)], end: bool) -> SeriesResponse {
    SeriesResponse {
        result: Some(
            mimir_proto::storepb::series_response::Result::StreamingSeries(StreamingSeriesBatch {
                series: vec![StreamingSeries {
                    labels: lbls
                        .iter()
                        .map(|(name, value)| LabelAdapter {
                            name: (*name).to_string(),
                            value: (*value).to_string(),
                        })
                        .collect(),
                }],
                is_end_of_series_stream: end,
            }),
        ),
    }
}

pub fn streaming_chunks(series_index: u64, chunks: Vec<AggrChunk>) -> SeriesResponse {
    SeriesResponse {
        result: Some(
            mimir_proto::storepb::series_response::Result::StreamingChunks(StreamingChunksBatch {
                series: vec![StreamingChunks {
                    series_index,
                    chunks,
                }],
            }),
        ),
    }
}

pub fn stats_response(index_bytes: u64) -> SeriesResponse {
    SeriesResponse {
        result: Some(mimir_proto::storepb::series_response::Result::Stats(
            mimir_proto::storepb::Stats {
                fetched_index_bytes: index_bytes,
            },
        )),
    }
}

pub fn xor_chunk(samples: &[(i64, f64)]) -> AggrChunk {
    let mut data =
        mimir_storage::chunk::new_for_encoding(mimir_storage::chunk::Encoding::PrometheusXorChunk)
            .unwrap();
    for &(timestamp, value) in samples {
        data.add(mimir_storage::chunk::SamplePair { timestamp, value })
            .unwrap();
    }
    AggrChunk {
        min_time: samples.first().map(|sample| sample.0).unwrap_or(0),
        max_time: samples.last().map(|sample| sample.0).unwrap_or(0),
        raw: PbChunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
            data: data.marshal().unwrap().into(),
        },
    }
}

pub fn float_histogram_chunk(samples: &[(i64, mimir_tsdb::chunkenc::FloatHistogram)]) -> AggrChunk {
    let mut data = mimir_storage::chunk::new_for_encoding(
        mimir_storage::chunk::Encoding::PrometheusFloatHistogramChunk,
    )
    .unwrap();
    for (timestamp, histogram) in samples {
        data.add_float_histogram(*timestamp, histogram).unwrap();
    }
    AggrChunk {
        min_time: samples.first().map(|sample| sample.0).unwrap_or(0),
        max_time: samples.last().map(|sample| sample.0).unwrap_or(0),
        raw: PbChunk {
            r#type: mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogram as i32,
            data: data.marshal().unwrap().into(),
        },
    }
}

pub fn search_batch(results: &[(&str, f64)], warnings: &[&str]) -> SearchResultBatch {
    SearchResultBatch {
        results: results
            .iter()
            .map(|(value, score)| search_result_batch::Result {
                value: (*value).to_string(),
                score: *score,
            })
            .collect(),
        warnings: warnings
            .iter()
            .map(|warning| (*warning).to_string())
            .collect(),
        response_hints: None,
    }
}

pub fn search_header(block_ids: &[Ulid]) -> SearchResultBatch {
    SearchResultBatch {
        results: Vec::new(),
        warnings: Vec::new(),
        response_hints: Some(SearchResponseHints {
            queried_blocks: block_ids.iter().map(|id| pb_block(*id)).collect(),
        }),
    }
}

pub fn search_header_with_warnings(block_ids: &[Ulid], warnings: &[&str]) -> SearchResultBatch {
    SearchResultBatch {
        warnings: warnings
            .iter()
            .map(|warning| (*warning).to_string())
            .collect(),
        ..search_header(block_ids)
    }
}

pub struct MockFinder {
    pub result: Mutex<Result<(Blocks, Option<Metadata>), String>>,
    pub calls: Mutex<Vec<(String, i64, i64)>>,
}

impl MockFinder {
    pub fn new(result: Result<(Blocks, Option<Metadata>), String>) -> Self {
        Self {
            result: Mutex::new(result),
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl BlocksFinder for MockFinder {
    fn get_blocks(
        &self,
        _ctx: &BlocksStoreQueryContext,
        user_id: &str,
        min_t: i64,
        max_t: i64,
    ) -> Result<(Blocks, Option<Metadata>), QueryError> {
        self.calls
            .lock()
            .unwrap()
            .push((user_id.to_string(), min_t, max_t));
        self.result.lock().unwrap().clone().map_err(QueryError::new)
    }
}

pub enum StoreReply {
    Clients(Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>),
    Err(String),
}

pub struct MockStore {
    pub responses: Mutex<Vec<StoreReply>>,
    pub calls: Mutex<usize>,
}

impl MockStore {
    pub fn new(responses: Vec<StoreReply>) -> Self {
        Self {
            responses: Mutex::new(responses),
            calls: Mutex::new(0),
        }
    }
}

impl BlocksStoreSet for MockStore {
    fn get_clients_for(
        &self,
        _user_id: &str,
        _blocks: &Blocks,
        _exclude: &HashMap<Ulid, Vec<String>>,
    ) -> Result<Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>, QueryError> {
        *self.calls.lock().unwrap() += 1;
        let mut responses = self.responses.lock().unwrap();
        if responses.is_empty() {
            return Err(QueryError::new("not enough mocked results"));
        }
        match responses.remove(0) {
            StoreReply::Clients(clients) => Ok(clients),
            StoreReply::Err(err) => Err(QueryError::new(err)),
        }
    }
}

#[derive(Clone)]
pub struct MockClient {
    pub remote_addr: String,
    pub remote_zone: String,
    pub series: Vec<SeriesResponse>,
    pub series_err: Option<QueryError>,
    pub series_stream_err: Option<QueryError>,
    pub on_series: Option<Arc<dyn Fn() + Send + Sync>>,
    pub on_label_names: Option<Arc<dyn Fn() + Send + Sync>>,
    pub on_label_values: Option<Arc<dyn Fn() + Send + Sync>>,
    pub label_names: LabelNamesResponse,
    pub label_names_err: Option<QueryError>,
    pub label_values: LabelValuesResponse,
    pub label_values_err: Option<QueryError>,
    pub search_names: Vec<SearchResultBatch>,
    pub search_names_err: Option<QueryError>,
    pub search_values: Vec<SearchResultBatch>,
    pub search_values_err: Option<QueryError>,
}

impl Default for MockClient {
    fn default() -> Self {
        Self {
            remote_addr: "1.1.1.1".to_string(),
            remote_zone: String::new(),
            series: Vec::new(),
            series_err: None,
            series_stream_err: None,
            on_series: None,
            on_label_names: None,
            on_label_values: None,
            label_names: LabelNamesResponse::default(),
            label_names_err: None,
            label_values: LabelValuesResponse::default(),
            label_values_err: None,
            search_names: Vec::new(),
            search_names_err: None,
            search_values: Vec::new(),
            search_values_err: None,
        }
    }
}

impl MockClient {
    pub fn new(remote_addr: &str) -> Self {
        Self {
            remote_addr: remote_addr.to_string(),
            ..Self::default()
        }
    }
}

struct VecSeriesStream {
    responses: Vec<SeriesResponse>,
    err: Option<QueryError>,
}

impl SeriesStream for VecSeriesStream {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
        if !self.responses.is_empty() {
            return Ok(Some(self.responses.remove(0)));
        }
        match self.err.take() {
            Some(err) => Err(err),
            None => Ok(None),
        }
    }
}

struct VecSearchStream(Vec<SearchResultBatch>);

impl SearchStream for VecSearchStream {
    fn recv(&mut self) -> Result<Option<SearchResultBatch>, QueryError> {
        if self.0.is_empty() {
            Ok(None)
        } else {
            Ok(Some(self.0.remove(0)))
        }
    }
}

impl BlocksStoreClient for MockClient {
    fn series(
        &self,
        _request: SeriesRequest,
        _context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SeriesStream>, QueryError> {
        if let Some(on_series) = &self.on_series {
            on_series();
        }
        if let Some(err) = &self.series_err {
            return Err(err.clone());
        }
        Ok(Box::new(VecSeriesStream {
            responses: self.series.clone(),
            err: self.series_stream_err.clone(),
        }))
    }

    fn label_names(
        &self,
        _request: LabelNamesRequest,
        _context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, QueryError> {
        if let Some(on_label_names) = &self.on_label_names {
            on_label_names();
        }
        if let Some(err) = &self.label_names_err {
            return Err(err.clone());
        }
        if _context
            .cancellation
            .as_ref()
            .is_some_and(|ctx| ctx.is_cancelled())
        {
            return Err(QueryError::from_error(Arc::new(
                mimir_common::errors::ErrorWithStatus::new(
                    "context canceled",
                    tonic::Code::Cancelled,
                    None,
                )
                .with_ctx_err(mimir_common::errors::ContextError::Canceled),
            )));
        }
        Ok(self.label_names.clone())
    }

    fn label_values(
        &self,
        _request: LabelValuesRequest,
        _context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, QueryError> {
        if let Some(on_label_values) = &self.on_label_values {
            on_label_values();
        }
        if let Some(err) = &self.label_values_err {
            return Err(err.clone());
        }
        if _context
            .cancellation
            .as_ref()
            .is_some_and(|ctx| ctx.is_cancelled())
        {
            return Err(QueryError::from_error(Arc::new(
                mimir_common::errors::ErrorWithStatus::new(
                    "context canceled",
                    tonic::Code::Cancelled,
                    None,
                )
                .with_ctx_err(mimir_common::errors::ContextError::Canceled),
            )));
        }
        Ok(self.label_values.clone())
    }

    fn search_label_names(
        &self,
        _request: SearchLabelNamesRequest,
        _context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        if let Some(err) = &self.search_names_err {
            return Err(err.clone());
        }
        Ok(Box::new(VecSearchStream(self.search_names.clone())))
    }

    fn search_label_values(
        &self,
        _request: SearchLabelValuesRequest,
        _context: mimir_querier::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        if let Some(err) = &self.search_values_err {
            return Err(err.clone());
        }
        Ok(Box::new(VecSearchStream(self.search_values.clone())))
    }

    fn remote_address(&self) -> String {
        self.remote_addr.clone()
    }

    fn remote_zone(&self) -> String {
        self.remote_zone.clone()
    }
}

pub fn store_clients(entries: Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>) -> StoreReply {
    StoreReply::Clients(entries)
}

pub fn ctx() -> BlocksStoreQueryContext {
    BlocksStoreQueryContext::for_tenant("user-1")
}

pub fn ctx_with_limiter(
    max_series: usize,
    max_chunk_bytes: usize,
    max_chunks: usize,
    max_estimated_chunks: usize,
) -> BlocksStoreQueryContext {
    let mut ctx = ctx();
    ctx.query_limiter = Arc::new(mimir_proto::client::streaming::QueryLimiter::new(
        max_series,
        max_chunk_bytes,
        max_chunks,
        max_estimated_chunks,
    ));
    ctx
}

pub fn single_querier(
    finder: Arc<dyn BlocksFinder>,
    stores: Arc<dyn BlocksStoreSet>,
    registry: Option<&Registry>,
) -> BlocksStoreQuerier {
    single_querier_with(finder, stores, registry, std::time::Duration::ZERO)
}

pub fn single_querier_with(
    finder: Arc<dyn BlocksFinder>,
    stores: Arc<dyn BlocksStoreSet>,
    registry: Option<&Registry>,
    query_store_after: std::time::Duration,
) -> BlocksStoreQuerier {
    BlocksStoreQuerier {
        min_t: MIN_T,
        max_t: MAX_T,
        compartments: vec![BlocksStoreCompartment::from_arcs(finder, stores)],
        router: None,
        dynamic_replication: Arc::new(NopDynamicReplication::new(3)),
        metrics: Arc::new(
            mimir_querier::blocks_store_queryable::BlocksStoreQueryableMetrics::new(
                CompartmentsConfig::default(),
                registry,
            ),
        ),
        limits: Arc::new(|_tenant_id: &str| std::time::Duration::ZERO),
        consistency: Arc::new(BlocksConsistency::new(std::time::Duration::ZERO, registry)),
        streaming_chunks_batch_size: 0,
        query_store_after,
        closed: false,
        closed_atomic: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        stream_readers: Arc::new(Mutex::new(Vec::new())),
        cancel: mimir_querier::block_streaming::StreamContext::background(),
    }
}

pub fn queryable(
    finder: Arc<dyn BlocksFinder>,
    stores: Arc<dyn BlocksStoreSet>,
    registry: Option<&Registry>,
) -> Arc<BlocksStoreQueryable> {
    queryable_with(
        finder,
        stores,
        registry,
        CompartmentsConfig::default(),
        std::time::Duration::ZERO,
        Arc::new(|_tenant_id: &str| std::time::Duration::ZERO),
    )
}

pub fn queryable_with(
    finder: Arc<dyn BlocksFinder>,
    stores: Arc<dyn BlocksStoreSet>,
    registry: Option<&Registry>,
    compartments: CompartmentsConfig,
    query_store_after: std::time::Duration,
    limits: Arc<dyn BlocksStoreLimitsProvider>,
) -> Arc<BlocksStoreQueryable> {
    let queryable = BlocksStoreQueryable::new(
        vec![BlocksStoreCompartment::from_arcs(finder, stores)],
        compartments,
        Arc::new(NopDynamicReplication::new(3)),
        Arc::new(BlocksConsistency::new(std::time::Duration::ZERO, registry)),
        limits,
        query_store_after,
        0,
        registry,
    )
    .unwrap();
    Arc::new(queryable)
}

pub fn querier_with_compartments(
    finders: Vec<Arc<dyn BlocksFinder>>,
    stores: Vec<Arc<dyn BlocksStoreSet>>,
    compartments_cfg: CompartmentsConfig,
    registry: Option<&Registry>,
    min_t: i64,
    max_t: i64,
) -> BlocksStoreQuerier {
    let router = compartments_cfg.enabled.then(|| Router::new(finders.len()));
    let compartments = finders
        .into_iter()
        .zip(stores)
        .map(|(finder, stores)| BlocksStoreCompartment::from_arcs(finder, stores))
        .collect();
    BlocksStoreQuerier {
        min_t,
        max_t,
        compartments,
        router,
        dynamic_replication: Arc::new(NopDynamicReplication::new(3)),
        metrics: Arc::new(
            mimir_querier::blocks_store_queryable::BlocksStoreQueryableMetrics::new(
                compartments_cfg,
                registry,
            ),
        ),
        limits: Arc::new(|_tenant_id: &str| std::time::Duration::ZERO),
        consistency: Arc::new(BlocksConsistency::new(std::time::Duration::ZERO, registry)),
        streaming_chunks_batch_size: 0,
        query_store_after: std::time::Duration::ZERO,
        closed: false,
        closed_atomic: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        stream_readers: Arc::new(Mutex::new(Vec::new())),
        cancel: mimir_querier::block_streaming::StreamContext::background(),
    }
}

pub fn metric_counter(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

pub fn metric_histogram(registry: &Registry, name: &str) -> (u64, f64) {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| {
            let histogram = metric.get_histogram();
            (histogram.get_sample_count(), histogram.get_sample_sum())
        })
        .unwrap_or((0, 0.0))
}

pub fn metric_value(registry: &Registry, name: &str) -> f64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| family.get_metric().first())
        .map(|metric| metric.get_counter().get_value())
        .unwrap_or(0.0)
}

pub fn histogram_bucket(registry: &Registry, name: &str, label: &str, value: &str) -> u64 {
    registry
        .gather()
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| {
            family
                .get_metric()
                .iter()
                .find(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|pair| pair.get_name() == label && pair.get_value() == value)
                })
                .map(|metric| metric.get_histogram().get_sample_count())
        })
        .unwrap_or(0)
}

pub struct MetricScope {
    pub metric_count: usize,
    pub scopes: Vec<BTreeMap<String, String>>,
}

pub fn metric_scopes(registry: &Registry, name: &str) -> MetricScope {
    let mut metric_count = 0;
    let mut scopes = Vec::new();
    for family in registry.gather() {
        if family.get_name() != name {
            continue;
        }
        for metric in family.get_metric() {
            metric_count += 1;
            let mut scope = BTreeMap::new();
            for label in metric.get_label() {
                scope.insert(label.get_name().to_string(), label.get_value().to_string());
            }
            scopes.push(scope);
        }
    }
    MetricScope {
        metric_count,
        scopes,
    }
}

pub fn find_metric_by_labels<'a>(
    families: &'a [prometheus::proto::MetricFamily],
    name: &str,
    required: &[(&str, &str)],
) -> Option<&'a prometheus::proto::Metric> {
    families
        .iter()
        .find(|family| family.get_name() == name)
        .and_then(|family| {
            family.get_metric().iter().find(|metric| {
                required.iter().all(|(key, value)| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == *key && label.get_value() == *value)
                })
            })
        })
}

pub fn assert_metric_with_labels(
    registry: &Registry,
    name: &str,
    required: &[(&str, &str)],
    expected: f64,
) {
    let families = registry.gather();
    let Some(metric) = find_metric_by_labels(&families, name, required) else {
        let labels = required
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(",");
        panic!("missing metric {name}{{{labels}}}");
    };
    let actual = if metric.has_counter() {
        metric.get_counter().get_value()
    } else if metric.has_gauge() {
        metric.get_gauge().get_value()
    } else {
        panic!("metric {name} has unsupported type")
    };
    assert_eq!(actual, expected, "metric {name} {required:?}");
}

pub fn search_hints(limit: usize) -> SearchHints {
    SearchHints {
        limit,
        ..SearchHints::default()
    }
}

pub fn collect_series(set: &mut dyn SeriesSet) -> Vec<(Labels, Vec<(i64, f64)>)> {
    let mut out = Vec::new();
    while set.next() {
        let Some(series) = set.at() else { continue };
        let mut iter = series.iterator();
        let mut values = Vec::new();
        loop {
            match iter.next() {
                ValueType::None => break,
                ValueType::Float => values.push(iter.at()),
                _ => break,
            }
        }
        out.push((series.labels(), values));
    }
    out
}

pub fn collect_search(set: &dyn SearchResultSet) -> Vec<SearchResult> {
    let mut out = Vec::new();
    while set.next() {
        out.push(set.at());
    }
    out
}

pub fn search_values(results: &[SearchResult]) -> Vec<&str> {
    results.iter().map(|result| result.value.as_str()).collect()
}

pub fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

pub fn eq(name: &str, value: &str) -> mimir_tsdb::matcher::LabelMatcher {
    mimir_tsdb::matcher::LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, name, value)
        .unwrap()
}

pub fn regex(name: &str, value: &str) -> mimir_tsdb::matcher::LabelMatcher {
    mimir_tsdb::matcher::LabelMatcher::new(mimir_tsdb::matcher::MatchType::RegexMatch, name, value)
        .unwrap()
}

pub fn select_hints() -> SelectHints {
    SelectHints {
        start: MIN_T,
        end: MAX_T,
        ..SelectHints::default()
    }
}

pub fn warning_strings(annotations: &Annotations) -> Vec<String> {
    annotations.as_strings()
}

pub fn mock_querier(
    finder: Arc<dyn BlocksFinder>,
    stores: Arc<dyn BlocksStoreSet>,
    registry: Option<&Registry>,
    min_t: i64,
    max_t: i64,
    query_store_after: std::time::Duration,
    max_labels_query_length: std::time::Duration,
) -> BlocksStoreQuerier {
    let mut q = single_querier_with(finder, stores, registry, query_store_after);
    q.min_t = min_t;
    q.max_t = max_t;
    q.limits = Arc::new(move |_tenant_id: &str| max_labels_query_length);
    q
}

pub fn test_histogram(ts: i64) -> mimir_tsdb::chunkenc::Histogram {
    mimir_tsdb::chunkenc::Histogram {
        count: 12 + 9 * ts.max(0) as u64,
        zero_count: 2 + ts.max(0) as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (ts + 1) as f64,
        schema: 1,
        positive_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![ts + 1, 1, -1, 0],
        negative_spans: vec![
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            },
            mimir_tsdb::chunkenc::HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![ts + 1, 1, -1, 0],
        ..Default::default()
    }
}

pub fn test_float_histogram(ts: i64) -> FloatHistogram {
    let spans = vec![
        mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        },
        mimir_tsdb::chunkenc::HistogramSpan {
            offset: 1,
            length: 2,
        },
    ];
    let buckets = vec![
        (ts + 1) as f64,
        (ts + 2) as f64,
        (ts + 1) as f64,
        (ts + 1) as f64,
    ];
    FloatHistogram {
        count: (12 + 9 * ts) as f64,
        zero_count: (2 + ts) as f64,
        zero_threshold: 0.001,
        sum: 18.4 * (ts + 1) as f64,
        schema: 1,
        positive_spans: spans.clone(),
        negative_spans: spans,
        positive_buckets: buckets.clone(),
        negative_buckets: buckets,
        ..Default::default()
    }
}

pub fn tsdb_float_histogram(h: &mimir_proto::compat::PromFloatHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            1 => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
            2 => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
            3 => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
            _ => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

pub fn tsdb_float_histogram_from_prom(h: &mimir_proto::compat::PromHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            1 => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
            2 => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
            3 => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
            _ => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count as f64,
        count: h.count as f64,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.iter().map(|v| *v as f64).collect(),
        negative_buckets: h.negative_buckets.iter().map(|v| *v as f64).collect(),
        custom_values: h.custom_values.clone(),
    }
}

pub struct StorageSeriesAdapter {
    labels: Labels,
    samples: Vec<mimir_streamingpromql::operators::selectors::StorageSample>,
}

impl mimir_streamingpromql::operators::selectors::StorageSeries for StorageSeriesAdapter {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[mimir_streamingpromql::operators::selectors::StorageSample] {
        &self.samples
    }
}

pub struct StorageSeriesSetAdapter {
    series: Vec<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>>,
    index: Option<usize>,
    err: Option<mimir_streamingpromql::types::Error>,
}

impl StorageSeriesSetAdapter {
    pub fn new(
        series: Vec<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>>,
        err: Option<mimir_streamingpromql::types::Error>,
    ) -> Self {
        Self {
            series,
            index: None,
            err,
        }
    }
}

impl mimir_streamingpromql::operators::selectors::StorageSeriesSet for StorageSeriesSetAdapter {
    fn next(&mut self) -> bool {
        let next = self.index.map_or(0, |index| index + 1);
        if next >= self.series.len() {
            self.index = Some(next);
            return false;
        }
        self.index = Some(next);
        true
    }

    fn at(&self) -> Option<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>> {
        self.index.and_then(|index| self.series.get(index).cloned())
    }

    fn err(&self) -> Option<mimir_streamingpromql::types::Error> {
        self.err.clone()
    }
}

pub fn storage_series_set_from_series_set(
    set: &mut dyn SeriesSet,
) -> Result<Box<dyn mimir_streamingpromql::operators::selectors::StorageSeriesSet>, String> {
    let mut series = Vec::new();
    while set.next() {
        let Some(item) = set.at() else {
            continue;
        };
        let labels = item.labels();
        let mut iter = item.iterator();
        let mut samples = Vec::new();
        loop {
            match iter.next() {
                ValueType::None => break,
                ValueType::Float => {
                    let (t, f) = iter.at();
                    samples.push(
                        mimir_streamingpromql::operators::selectors::StorageSample::Float(
                            mimir_streamingpromql::types::FPoint::new(t, f),
                        ),
                    );
                }
                ValueType::FloatHistogram => {
                    let (t, h) = iter.at_float_histogram();
                    samples.push(
                        mimir_streamingpromql::operators::selectors::StorageSample::Histogram(
                            mimir_streamingpromql::types::HPoint::new(
                                t,
                                Some(Arc::new(tsdb_float_histogram(&h))),
                            ),
                        ),
                    );
                }
                ValueType::Histogram => {
                    let (t, h) = iter.at_histogram();
                    samples.push(
                        mimir_streamingpromql::operators::selectors::StorageSample::Histogram(
                            mimir_streamingpromql::types::HPoint::new(
                                t,
                                Some(Arc::new(tsdb_float_histogram_from_prom(&h))),
                            ),
                        ),
                    );
                }
            }
        }
        if let Some(err) = iter.err() {
            return Err(err.to_string());
        }
        series.push(Arc::new(StorageSeriesAdapter { labels, samples })
            as Arc<
                dyn mimir_streamingpromql::operators::selectors::StorageSeries,
            >);
    }
    if let Some(err) = set.err() {
        return Err(err.to_string());
    }
    Ok(Box::new(StorageSeriesSetAdapter::new(series, None)))
}

#[derive(Clone, Debug, Default)]
pub struct SeriesResponseBuilder {
    series: Vec<Labels>,
    chunks: Vec<Vec<mimir_proto::storepb::AggrChunk>>,
    blocks: Vec<Ulid>,
    index_bytes: u64,
}

impl SeriesResponseBuilder {
    pub fn add_value(mut self, labels: Labels, t: i64, value: f64) -> Self {
        self.series.push(labels);
        self.chunks.push(vec![xor_chunk(&[(t, value)])]);
        self
    }

    pub fn add_samples(mut self, labels: Labels, samples: &[(i64, f64)]) -> Self {
        self.series.push(labels);
        self.chunks.push(vec![xor_chunk(samples)]);
        self
    }

    pub fn add_float_histogram_samples(
        mut self,
        labels: Labels,
        samples: &[(i64, FloatHistogram)],
    ) -> Self {
        self.series.push(labels);
        self.chunks.push(vec![float_histogram_chunk(samples)]);
        self
    }

    pub fn add_chunks(
        mut self,
        labels: Labels,
        chunks: Vec<mimir_proto::storepb::AggrChunk>,
    ) -> Self {
        self.series.push(labels);
        self.chunks.push(chunks);
        self
    }

    pub fn add_blocks(mut self, ids: &[Ulid]) -> Self {
        self.blocks.extend_from_slice(ids);
        self
    }

    pub fn add_fetched_index_bytes(mut self, bytes: u64) -> Self {
        self.index_bytes += bytes;
        self
    }

    pub fn build(self) -> Vec<mimir_proto::storepb::SeriesResponse> {
        let mut estimate = 0;
        let mut series = Vec::new();
        let mut chunks = Vec::new();
        for (index, labels) in self.series.iter().enumerate() {
            let raw = self.chunks.get(index).cloned().unwrap_or_default();
            estimate += raw.len() as u64;
            let pairs: Vec<(&str, &str)> =
                labels.iter().map(|(name, value)| (name, value)).collect();
            series.push(streaming_series(&pairs, false));
            chunks.push(streaming_chunks(index as u64, raw));
        }
        let mut out = vec![hints_response(&self.blocks)];
        out.extend(series);
        out.push(stats_response(self.index_bytes));
        out.push(end_of_series_stream());
        out.push(streaming_chunks_estimate(estimate));
        out.extend(chunks);
        out
    }
}
