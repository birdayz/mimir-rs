//! Ported from github.com/grafana/mimir/pkg/querier/distributor_queryable.go,
//! distributor_queryable_search.go and distributor_queryable_streaming.go

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use mimir_distributor::query::{
    CombinedQueryStreamResponse, QueryError, SharedCombinedQueryStreamResponse,
    SharedStreamingSeries, StreamingSeriesSource,
};
use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
use mimir_proto::client::mimir_util::accumulate_chunks_owned;
use mimir_proto::client::streaming::{
    QueryMetrics, SeriesChunksStreamCancelHandle, SeriesChunksStreamReader,
};
use mimir_proto::compat::{PromLabels, ValidStringLabels};
use mimir_proto::ingesterpb::Chunk;
use mimir_storage::lazyquery::{
    new_empty_search_result_set, new_err_search_result_set, Annotations, Context, LabelHints,
    MetricMetadataFetcher, Querier, Queryable, SearchHints, SearchParams, SearchQuerier,
    SearchResultSet, SelectHints,
};
use mimir_storage::series::{Labels, Series, SeriesSet, StorageError};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use prost::Message;
use tokio::sync::Mutex as AsyncMutex;

use crate::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use crate::querier::{clamp_min_time_signed, should_query_ingesters};
use crate::stats::SafeStats;

pub const ERR_ALREADY_CLOSED: &str = "querier already closed";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MetricMetadata {
    pub metric_type: String,
    pub help: String,
    pub unit: String,
}

#[derive(Clone, Debug, Default)]
pub struct MetricsMetadataRequest {
    pub metric_names: Vec<String>,
    pub metric: String,
    pub limit: i32,
    pub limit_per_metric: i32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScrapeMetadata {
    pub metric_family: String,
    pub metric_type: String,
    pub help: String,
    pub unit: String,
}

pub trait DistributorSearch {
    fn metrics_metadata(
        &self,
        request: &MetricsMetadataRequest,
    ) -> Result<Vec<ScrapeMetadata>, String>;
}

pub trait Distributor {
    fn query_stream(
        &self,
        ctx: &Context,
        query_metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, QueryError>;

    fn query_stream_shared(
        &self,
        ctx: &Context,
        query_metrics: &QueryMetrics,
        from: i64,
        to: i64,
        matchers: &[PromLabelMatcher],
    ) -> Result<SharedCombinedQueryStreamResponse, QueryError> {
        let resp = self.query_stream(ctx, query_metrics, from, to, matchers)?;
        Ok(SharedCombinedQueryStreamResponse {
            streaming_series: resp
                .streaming_series
                .into_iter()
                .map(|s| SharedStreamingSeries {
                    labels: mimir_proto::compat::SharedPromLabels::new(s.labels),
                    sources: s.sources,
                })
                .collect(),
            stream_readers: resp.stream_readers,
        })
    }

    fn metrics_for_label_matchers(
        &self,
        ctx: &Context,
        from: i64,
        through: i64,
        hints: Option<&SelectHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, QueryError>;

    fn label_values(
        &self,
        ctx: &Context,
        from: i64,
        to: i64,
        label_name: &str,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError>;

    fn label_names(
        &self,
        ctx: &Context,
        from: i64,
        to: i64,
        hints: Option<&LabelHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, QueryError>;

    fn query_exemplars(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _matchers: &[Vec<PromLabelMatcher>],
    ) -> Result<Vec<crate::labelaccess::QueryResult>, QueryError> {
        Err(QueryError::message("query exemplars not implemented"))
    }

    #[allow(clippy::too_many_arguments)]
    fn search_label_names(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _params: Option<&SearchParams>,
        _hints: Option<&SearchHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set("search label names not implemented")
    }

    #[allow(clippy::too_many_arguments)]
    fn search_label_values(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _name: &str,
        _params: Option<&SearchParams>,
        _hints: Option<&SearchHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        new_err_search_result_set("search label values not implemented")
    }

    fn metrics_metadata(
        &self,
        _ctx: &Context,
        _request: &MetricsMetadataRequest,
    ) -> Result<Vec<ScrapeMetadata>, QueryError> {
        Err(QueryError::message("metrics metadata not implemented"))
    }
}

pub trait DistributorConfigProvider: Send + Sync {
    fn query_ingesters_within(&self, user_id: &str) -> Duration;
}

impl<F> DistributorConfigProvider for F
where
    F: Fn(&str) -> Duration + Send + Sync,
{
    fn query_ingesters_within(&self, user_id: &str) -> Duration {
        self(user_id)
    }
}

pub struct DistributorQueryable<D> {
    distributor: Arc<D>,
    config_provider: Arc<dyn DistributorConfigProvider>,
    query_metrics: Arc<QueryMetrics>,
    query_stats: Arc<SafeStats>,
}

impl<D> DistributorQueryable<D> {
    pub fn new(
        distributor: D,
        config_provider: Arc<dyn DistributorConfigProvider>,
        query_metrics: Arc<QueryMetrics>,
        query_stats: Arc<SafeStats>,
    ) -> Self {
        Self {
            distributor: Arc::new(distributor),
            config_provider,
            query_metrics,
            query_stats,
        }
    }

    pub fn query_metrics(&self) -> &Arc<QueryMetrics> {
        &self.query_metrics
    }

    pub fn query_stats(&self) -> &Arc<SafeStats> {
        &self.query_stats
    }
}

#[derive(Default)]
struct QuerierState {
    closed: bool,
    stream_readers: Vec<Arc<AsyncMutex<SeriesChunksStreamReader>>>,
    cancel_handles: Vec<SeriesChunksStreamCancelHandle>,
}

fn empty_series_set() -> Box<dyn SeriesSet> {
    Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()))
}

fn err_series_set(err: impl Into<mimir_storage::series::StorageError>) -> Box<dyn SeriesSet> {
    struct ErrSeriesSet(mimir_storage::series::StorageError);

    impl SeriesSet for ErrSeriesSet {
        fn next(&mut self) -> bool {
            false
        }

        fn at(&mut self) -> Option<Arc<dyn Series>> {
            None
        }

        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some(self.0.clone())
        }

        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }

    Box::new(ErrSeriesSet(err.into()))
}

fn labels_from_prom(labels: &PromLabels) -> Result<Labels, StorageError> {
    let valid = ValidStringLabels::try_from_prom_labels(labels).map_err(StorageError::msg)?;
    Ok(Labels::from_valid_stringlabels(valid))
}

fn label_matcher_to_prom(matcher: &LabelMatcher) -> Result<PromLabelMatcher, StorageError> {
    let match_type = match matcher.match_type {
        MatchType::Equal => PromMatchType::MatchEqual,
        MatchType::NotEqual => PromMatchType::MatchNotEqual,
        MatchType::RegexMatch => PromMatchType::MatchRegexp,
        MatchType::RegexNotMatch => PromMatchType::MatchNotRegexp,
    };
    if matches!(
        matcher.match_type,
        MatchType::RegexMatch | MatchType::RegexNotMatch
    ) {
        mimir_tsdb::go_regexp_syntax::check(&matcher.value).map_err(StorageError::new)?;
    }
    Ok(PromLabelMatcher {
        match_type,
        name: matcher.name.clone(),
        value: matcher.value.clone(),
    })
}

fn convert_matchers_to_prom(
    matchers: &[LabelMatcher],
) -> Result<Vec<PromLabelMatcher>, StorageError> {
    matchers.iter().map(label_matcher_to_prom).collect()
}

pub struct DistributorQuerier<D> {
    pub distributor: Arc<D>,
    mint: i64,
    maxt: i64,
    config_provider: Arc<dyn DistributorConfigProvider>,
    query_metrics: Arc<QueryMetrics>,
    query_stats: Arc<SafeStats>,
    state: Arc<Mutex<QuerierState>>,
}

impl<D> DistributorQuerier<D> {
    fn query_ingesters_within(&self, user_id: &str) -> Duration {
        self.config_provider.query_ingesters_within(user_id)
    }

    fn resolved_time_range(
        &self,
        query_ingesters_within: Duration,
        hints: Option<&SelectHints>,
    ) -> (i64, i64) {
        let mut min_t = self.mint;
        let mut max_t = self.maxt;
        if let Some(hints) = hints {
            min_t = hints.start;
            max_t = hints.end;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0);
        let within_ms = query_ingesters_within.as_millis().min(i64::MAX as u128) as i64;
        if within_ms > 0 {
            min_t = clamp_min_time_signed(min_t, now_ms, -within_ms);
        }
        (min_t, max_t)
    }

    fn should_query_ingesters(&self, query_ingesters_within: Duration) -> bool {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0);
        should_query_ingesters(query_ingesters_within, now_ms, self.maxt)
    }
}

impl<D: Distributor + Send + Sync + 'static> Queryable for DistributorQueryable<D> {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(DistributorQuerier {
            distributor: Arc::clone(&self.distributor),
            mint,
            maxt,
            config_provider: Arc::clone(&self.config_provider),
            query_metrics: Arc::clone(&self.query_metrics),
            query_stats: Arc::clone(&self.query_stats),
            state: Arc::new(Mutex::new(QuerierState::default())),
        }))
    }
}

fn labels_to_concrete(labels: &[PromLabels]) -> Box<dyn SeriesSet> {
    let mut series: Vec<Arc<dyn Series>> = Vec::with_capacity(labels.len());
    for labels in labels {
        let tsdb_labels = match labels_from_prom(labels) {
            Ok(l) => l,
            Err(e) => return err_series_set(e),
        };
        series.push(Arc::new(mimir_storage::series::ConcreteSeries::new(
            tsdb_labels,
            Vec::new(),
            Vec::new(),
        )) as Arc<dyn Series>);
    }
    series.sort_by_key(|left| left.labels());
    Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(series))
}

impl<D: Distributor + Send + Sync + 'static> Querier for DistributorQuerier<D> {
    fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
        Some(self)
    }

    fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &Context,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let Some(user_id) = ctx.tenant_id.as_deref() else {
            return err_series_set("no org id");
        };
        let query_ingesters_within = self.query_ingesters_within(user_id);
        if !self.should_query_ingesters(query_ingesters_within) {
            return empty_series_set();
        }
        let (min_t, max_t) = self.resolved_time_range(query_ingesters_within, hints);
        let prom_matchers = match convert_matchers_to_prom(matchers) {
            Ok(matchers) => matchers,
            Err(err) => return err_series_set(err),
        };
        if hints.is_some_and(|hints| hints.func == "series") {
            return match self.distributor.metrics_for_label_matchers(
                ctx,
                min_t,
                max_t,
                hints,
                &prom_matchers,
            ) {
                Ok(labels) => labels_to_concrete(&labels),
                Err(err) => err_series_set(StorageError::new(err)),
            };
        }
        let result = match self.distributor.query_stream_shared(
            ctx,
            &self.query_metrics,
            min_t,
            max_t,
            &prom_matchers,
        ) {
            Ok(result) => result,
            Err(err) => return err_series_set(StorageError::new(err)),
        };
        self.streaming_select(ctx, result)
    }

    fn label_values(
        &self,
        ctx: &Context,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        let Some(user_id) = ctx.tenant_id.as_deref() else {
            return Err(StorageError::new(
                mimir_common::tenant::TenantError::NoOrgID,
            ));
        };
        let query_ingesters_within = self.query_ingesters_within(user_id);
        if !self.should_query_ingesters(query_ingesters_within) {
            return Ok((Vec::new(), Annotations::new()));
        }
        let (min_t, max_t) = self.resolved_time_range(query_ingesters_within, None);
        let prom_matchers = convert_matchers_to_prom(matchers)?;
        let values = self
            .distributor
            .label_values(ctx, min_t, max_t, name, hints, &prom_matchers)
            .map_err(StorageError::new)?;
        Ok((values, Annotations::new()))
    }

    fn label_names(
        &self,
        ctx: &Context,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), StorageError> {
        let Some(user_id) = ctx.tenant_id.as_deref() else {
            return Err(StorageError::new(
                mimir_common::tenant::TenantError::NoOrgID,
            ));
        };
        let query_ingesters_within = self.query_ingesters_within(user_id);
        if !self.should_query_ingesters(query_ingesters_within) {
            return Ok((Vec::new(), Annotations::new()));
        }
        let (min_t, max_t) = self.resolved_time_range(query_ingesters_within, None);
        let prom_matchers = convert_matchers_to_prom(matchers)?;
        let mut values = self
            .distributor
            .label_names(ctx, min_t, max_t, hints, &prom_matchers)
            .map_err(StorageError::new)?;
        if let Some(hints) = hints {
            if hints.limit > 0 && values.len() > hints.limit {
                values.truncate(hints.limit);
            }
        }
        Ok((values, Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.close_shared();
        Ok(())
    }
}

impl<D> DistributorQuerier<D> {
    fn close_shared(&self) {
        let (handles, readers) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            (
                std::mem::take(&mut state.cancel_handles),
                std::mem::take(&mut state.stream_readers),
            )
        };
        for handle in &handles {
            handle.cancel();
        }
        for reader in &readers {
            if let Ok(mut reader) = reader.try_lock() {
                reader.abort();
            }
        }
    }
}

impl<D> Drop for DistributorQuerier<D> {
    fn drop(&mut self) {
        self.close_shared();
    }
}

impl<D> DistributorQuerier<D> {
    /// The QueryIngestersWithin gate of distributorQuerier.SearchLabelNames/SearchLabelValues:
    /// `Ok(None)` short-circuits to an empty set, otherwise the clamped mint.
    fn search_min_time(&self, ctx: &Context) -> Result<Option<i64>, StorageError> {
        let user_id = crate::querier::tenant_id(ctx)?;
        let query_ingesters_within = self.query_ingesters_within(&user_id);
        if !self.should_query_ingesters(query_ingesters_within) {
            return Ok(None);
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0);
        let within_ms = query_ingesters_within.as_millis().min(i64::MAX as u128) as i64;
        Ok(Some(clamp_min_time_signed(self.mint, now_ms, -within_ms)))
    }
}

impl<D: Distributor + Send + Sync + 'static> SearchQuerier for DistributorQuerier<D> {
    fn search_label_names(
        &self,
        ctx: &Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        let mint = match self.search_min_time(ctx) {
            Ok(Some(mint)) => mint,
            Ok(None) => return new_empty_search_result_set(),
            Err(err) => return new_err_search_result_set(err),
        };
        let prom_matchers = match convert_matchers_to_prom(matchers) {
            Ok(matchers) => matchers,
            Err(err) => return new_err_search_result_set(err),
        };
        self.distributor
            .search_label_names(ctx, mint, self.maxt, params, hints, &prom_matchers)
    }

    fn search_label_values(
        &self,
        ctx: &Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        let mint = match self.search_min_time(ctx) {
            Ok(Some(mint)) => mint,
            Ok(None) => return new_empty_search_result_set(),
            Err(err) => return new_err_search_result_set(err),
        };
        let prom_matchers = match convert_matchers_to_prom(matchers) {
            Ok(matchers) => matchers,
            Err(err) => return new_err_search_result_set(err),
        };
        self.distributor.search_label_values(
            ctx,
            mint,
            self.maxt,
            name,
            params,
            hints,
            &prom_matchers,
        )
    }
}

impl<D: Distributor + Send + Sync + 'static> MetricMetadataFetcher for DistributorQuerier<D> {
    /// distributorQuerier.FetchMetricMetadata: matcher sets are ignored, the first record of a
    /// metric family wins.
    fn fetch_metric_metadata(
        &self,
        ctx: &Context,
        names: &[String],
        _matcher_sets: &[Vec<LabelMatcher>],
    ) -> Result<BTreeMap<String, mimir_proto::cortexpb::MetricMetadata>, String> {
        let response = self
            .distributor
            .metrics_metadata(
                ctx,
                &MetricsMetadataRequest {
                    metric_names: names.to_vec(),
                    metric: String::new(),
                    limit: names.len() as i32,
                    limit_per_metric: 1,
                },
            )
            .map_err(|err| err.to_string())?;
        let mut out = BTreeMap::new();
        for m in response {
            if out.contains_key(&m.metric_family) {
                continue;
            }
            out.insert(
                m.metric_family,
                mimir_proto::cortexpb::MetricMetadata {
                    r#type: crate::multi_searcher::metric_type_from_str(&m.metric_type),
                    metric_family_name: String::new(),
                    help: m.help,
                    unit: m.unit,
                },
            );
        }
        Ok(out)
    }
}

/// Converts an ingester wire chunk into a storage chunk, matching
/// `client.FromChunks`.
pub fn chunks_from_wire(
    labels: &Labels,
    chunks: &[Chunk],
) -> Result<Vec<ChunkSlice>, StorageError> {
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        out.push(
            ChunkSlice::from_encoding_id_and_bytes(
                chunk.start_timestamp_ms,
                chunk.end_timestamp_ms,
                chunk.encoding as u8,
                chunk.data.clone(),
            )
            .map_err(StorageError::new)?,
        );
        let _ = labels;
    }
    Ok(out)
}

/// Owned counterpart of [`chunks_from_wire`] that moves the received bytes.
pub fn chunks_from_wire_owned(
    labels: &Labels,
    chunks: Vec<Chunk>,
) -> Result<Vec<ChunkSlice>, StorageError> {
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        out.push(
            ChunkSlice::from_encoding_id_and_bytes(
                chunk.start_timestamp_ms,
                chunk.end_timestamp_ms,
                chunk.encoding as u8,
                chunk.data,
            )
            .map_err(StorageError::new)?,
        );
        let _ = labels;
    }
    Ok(out)
}

/// Converts storage chunks into ingester wire chunks, matching
/// `client.ToChunks`.
pub fn chunks_to_wire(chunks: &[ChunkSlice]) -> Result<Vec<Chunk>, StorageError> {
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        let data = chunk.data.marshal().map_err(StorageError::new)?;
        out.push(Chunk {
            start_timestamp_ms: chunk.from,
            end_timestamp_ms: chunk.through,
            encoding: chunk.data.encoding() as i32,
            data: Bytes::from(data),
        });
    }
    Ok(out)
}

pub struct StreamingChunkSeriesContext {
    pub query_metrics: Arc<QueryMetrics>,
    pub query_stats: Arc<SafeStats>,
}

/// A storage.Series that reads chunks from ingester streams lazily, matching
/// `streamingChunkSeries`.
pub struct StreamingChunkSeries {
    pub labels: Labels,
    pub sources: Vec<StreamingSeriesSource>,
    pub context: Arc<StreamingChunkSeriesContext>,
    pub already_created: std::sync::atomic::AtomicBool,
    pub last_one: bool,
}

impl StreamingChunkSeries {
    pub fn new(
        labels: Labels,
        sources: Vec<StreamingSeriesSource>,
        context: Arc<StreamingChunkSeriesContext>,
    ) -> Self {
        Self {
            labels,
            sources,
            context,
            already_created: std::sync::atomic::AtomicBool::new(false),
            last_one: false,
        }
    }
}

impl Series for StreamingChunkSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn labels_byte_size(&self) -> u64 {
        self.labels.byte_size()
    }

    fn labels_ref(&self) -> Option<&Labels> {
        Some(&self.labels)
    }

    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        if self
            .already_created
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return mimir_storage::series::new_err_iterator(format!(
                "can't create iterator multiple times for the one streaming series ({})",
                self.labels
            ));
        }

        let mut unique_chunks = Vec::new();
        let mut total_chunks = 0usize;
        for source in &self.sources {
            let chunks = match block_on_get_chunks(&source.stream_reader, source.series_index) {
                Ok(chunks) => chunks,
                Err(err) => {
                    return mimir_storage::series::new_err_iterator(err);
                }
            };
            total_chunks += chunks.len();
            if self.sources.len() == 1 {
                unique_chunks = chunks;
            } else {
                unique_chunks = accumulate_chunks_owned(unique_chunks, chunks);
            }
        }

        self.context
            .query_metrics
            .ingester_chunks_total
            .inc_by(total_chunks as f64);
        self.context
            .query_metrics
            .ingester_chunks_deduplicated
            .inc_by((total_chunks - unique_chunks.len()) as f64);
        self.context
            .query_stats
            .add_fetched_chunks(unique_chunks.len() as u64);
        let chunk_bytes: usize = unique_chunks.iter().map(|chunk| chunk.encoded_len()).sum();
        self.context
            .query_stats
            .add_fetched_chunk_bytes(chunk_bytes as u64);

        let chunks = match chunks_from_wire_owned(&self.labels, unique_chunks) {
            Ok(chunks) => chunks,
            Err(err) => return mimir_storage::series::new_err_iterator(err),
        };
        new_chunk_merge_iterator_owned(Labels::default(), chunks)
    }
}

fn block_on_get_chunks(
    reader: &Arc<AsyncMutex<SeriesChunksStreamReader>>,
    series_index: u64,
) -> Result<Vec<Chunk>, mimir_storage::series::StorageError> {
    if let Ok(mut guard) = reader.try_lock() {
        let mut fut = std::pin::pin!(guard.get_chunks(series_index));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        if let std::task::Poll::Ready(res) = std::future::Future::poll(fut.as_mut(), &mut cx) {
            return res.map_err(StorageError::new);
        }
        // Not buffered yet: keep driving the same future so nothing is lost.
        return match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| futures::executor::block_on(fut))
                    .map_err(StorageError::new)
            }
            Ok(_) => std::thread::scope(|scope| {
                scope
                    .spawn(|| futures::executor::block_on(fut))
                    .join()
                    .map_err(|_| "stream reader thread panicked".to_string())?
                    .map_err(StorageError::new)
            }),
            Err(_) => futures::executor::block_on(fut).map_err(StorageError::new),
        };
    }
    let reader = Arc::clone(reader);
    let run = move || {
        let mut reader = reader.blocking_lock();
        futures::executor::block_on(reader.get_chunks(series_index))
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            // A multi-thread runtime can hand this worker to the blocking pool.
            tokio::task::block_in_place(run).map_err(StorageError::new)
        }
        Ok(_) => {
            // `block_in_place` panics on a current-thread runtime, and driving
            // that runtime from this synchronous iterator would deadlock. Run
            // on a dedicated helper thread instead of blocking the runtime.
            std::thread::spawn(run)
                .join()
                .map_err(|_| "stream reader thread panicked".to_string())?
                .map_err(StorageError::new)
        }
        Err(_) => run().map_err(StorageError::new),
    }
}

impl<D> DistributorQuerier<D> {
    fn streaming_select(
        &self,
        ctx: &Context,
        result: SharedCombinedQueryStreamResponse,
    ) -> Box<dyn SeriesSet> {
        let query_stats = crate::query_context::query_stats(&ctx.propagation)
            .unwrap_or_else(|| Arc::clone(&self.query_stats));
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                drop(state);
                for reader in &result.stream_readers {
                    if let Ok(mut reader) = reader.try_lock() {
                        reader.abort();
                    }
                }
                return err_series_set(ERR_ALREADY_CLOSED);
            }
            for reader in &result.stream_readers {
                if let Ok(reader) = reader.try_lock() {
                    state.cancel_handles.push(reader.cancel_handle());
                }
            }
            state
                .stream_readers
                .extend(result.stream_readers.iter().cloned());
        }
        query_stats.add_fetched_series(result.streaming_series.len() as u64);
        let context = Arc::new(StreamingChunkSeriesContext {
            query_metrics: Arc::clone(&self.query_metrics),
            query_stats,
        });
        let mut series: Vec<Arc<dyn Series>> = Vec::with_capacity(result.streaming_series.len());
        let last = result.streaming_series.len().saturating_sub(1);
        for (idx, streaming) in result.streaming_series.into_iter().enumerate() {
            let raw = match streaming.labels.try_valid_stringlabels() {
                Ok(l) => l,
                Err(e) => return err_series_set(e),
            };
            let labels = Labels::from_valid_stringlabels(raw);
            series.push(Arc::new(StreamingChunkSeries {
                labels,
                sources: streaming.sources,
                context: Arc::clone(&context),
                already_created: std::sync::atomic::AtomicBool::new(false),
                last_one: idx == last,
            }));
        }
        Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(series))
    }
}

pub struct DistributorExemplarQueryable<D> {
    distributor: Arc<D>,
}

impl<D> DistributorExemplarQueryable<D> {
    pub fn new(distributor: Arc<D>) -> Self {
        Self { distributor }
    }

    pub fn exemplar_querier(&self, ctx: Context) -> DistributorExemplarQuerier<D> {
        DistributorExemplarQuerier {
            distributor: Arc::clone(&self.distributor),
            ctx,
        }
    }
}

pub struct DistributorExemplarQuerier<D> {
    distributor: Arc<D>,
    ctx: Context,
}

impl<D: Distributor> DistributorExemplarQuerier<D> {
    pub fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<crate::labelaccess::QueryResult>, StorageError> {
        let converted: Result<Vec<Vec<PromLabelMatcher>>, StorageError> = matchers
            .iter()
            .map(|set| convert_matchers_to_prom(set))
            .collect();
        let converted = converted?;
        self.distributor
            .query_exemplars(&self.ctx, start_ms, end_ms, &converted)
            .map_err(StorageError::new)
    }
}

impl<D: Distributor + Send + Sync>
    crate::tenantfederation::merge_exemplar_queryable::ExemplarQuerier
    for DistributorExemplarQuerier<D>
{
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<crate::labelaccess::QueryResult>, String> {
        DistributorExemplarQuerier::select(self, start_ms, end_ms, matchers)
            .map_err(|err| err.to_string())
    }
}

impl<D: Distributor> crate::labelaccess::exemplar::ExemplarQuerier
    for DistributorExemplarQuerier<D>
{
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<crate::labelaccess::QueryResult>, String> {
        DistributorExemplarQuerier::select(self, start_ms, end_ms, matchers)
            .map_err(|err| err.to_string())
    }
}

impl<D: Distributor>
    crate::tenantfederation::merge_exemplar_queryable::ExemplarQueryable<
        DistributorExemplarQuerier<D>,
    > for DistributorExemplarQueryable<D>
{
    fn exemplar_querier(
        &self,
        ctx: &crate::tenantfederation::TenantContext,
    ) -> Result<DistributorExemplarQuerier<D>, String> {
        let mut query_ctx = Context::background();
        if let Some(tenant) = ctx.org_id() {
            query_ctx.tenant_id = Some(tenant.to_string());
        }
        Ok(DistributorExemplarQueryable::exemplar_querier(
            self, query_ctx,
        ))
    }
}
