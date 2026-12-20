//! Blocks storage queryable backed by store-gateways.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/blocks_store_queryable.go

#![allow(clippy::too_many_arguments, clippy::type_complexity)]

use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::blocks_store_search::{
    build_search_label_names_request, build_search_label_values_request, read_search_header,
};
use mimir_common::compartments::{CompartmentMatcher, Router};
use mimir_common::errors::{
    go_error_to_status, go_is_context, ContextError, ErrorWithStatus, JoinedError, WrappedError,
    STORE_CONSISTENCY_CHECK_FAILED,
};
use mimir_common::slice_ops::merge_slices;
use mimir_config::CompartmentsConfig;
use mimir_proto::storepb::{
    LabelMatcher, LabelNamesRequest, LabelNamesRequestHints, LabelNamesResponse,
    LabelValuesRequest, LabelValuesRequestHints, LabelValuesResponse, SearchLabelNamesRequest,
    SearchLabelValuesRequest, SearchResultBatch, SeriesRequest, SeriesRequestHints, SeriesResponse,
};
use mimir_proto::storepb_dec::RawSeriesResponse;
use mimir_storage::lazyquery::{
    new_empty_search_result_set, new_err_search_result_set, SearchHints, SearchParams,
    SearchResultSet, SelectHints,
};
use mimir_storage::series::{Annotations, Labels, Series, SeriesIterator, SeriesSet, ValueType};
use mimir_storage::sharding::{parse_shard_id_label_value, shard_from_matchers, ShardSelector};
use mimir_storage::tsdb_blocks::bucketindex::{Blocks, Metadata};
use mimir_tsdb::matcher::LabelMatcher as TsdbMatcher;
use mimir_tsdb::matcher::MatchType;
use prometheus::{Counter, Histogram, HistogramOpts, Registry};
use tonic::{Code, Status};
use ulid::Ulid;

use crate::block::{
    convert_matchers_to_label_matcher, new_block_querier_series_iterator,
    new_block_querier_series_iterator_from_aggr_chunks,
};
use crate::block_streaming::{
    BlocksStoreQueryableMetrics as StreamingMetrics, StoreGatewayStreamReader,
};
use crate::blocks_consistency_checker::BlocksConsistency;
use crate::blocks_store_search::BLOCK_ID_LABEL;
use crate::querier::{
    clamp_max_time_signed, clamp_to_max_label_query_length, should_query_block_store,
};
use crate::stats::SafeStats;

pub const ERR_ALREADY_CLOSED: &str = "querier already closed";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreConsistencyCheckFailedErr {
    pub remaining_blocks: Vec<Ulid>,
}

impl StoreConsistencyCheckFailedErr {
    pub fn new(remaining_blocks: &[Ulid]) -> Self {
        let mut remaining_blocks = remaining_blocks.to_vec();
        remaining_blocks.sort();
        Self { remaining_blocks }
    }

    pub fn is(&self, target: &(dyn StdError + 'static)) -> bool {
        target.is::<StoreConsistencyCheckFailedErr>()
    }
}

impl fmt::Display for StoreConsistencyCheckFailedErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let blocks = self
            .remaining_blocks
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" ");
        write!(
            f,
            "{}. The failed blocks are: {}",
            STORE_CONSISTENCY_CHECK_FAILED.message("failed to fetch some blocks"),
            blocks
        )
    }
}

impl StdError for StoreConsistencyCheckFailedErr {}

pub fn new_store_consistency_check_failed_error(
    remaining_blocks: &[Ulid],
) -> StoreConsistencyCheckFailedErr {
    StoreConsistencyCheckFailedErr::new(remaining_blocks)
}

/// Returns whether a failed store-gateway request should be retried.
///
/// Go `shouldRetry` (blocks_store_queryable.go:1318-1328): context errors are never
/// retried; otherwise retry unless the status code is 422. Limit errors are returned
/// directly by the receive paths and never reach this function.
pub fn should_retry(err: &(dyn StdError + 'static)) -> bool {
    if go_is_context(err, ContextError::Canceled)
        || go_is_context(err, ContextError::DeadlineExceeded)
    {
        return false;
    }
    go_error_to_status(err).is_none_or(|status| status.code != 422)
}

/// Returns whether the block with the given compactor shard can contain the query shard.
///
/// The second return value reports whether the shard counts were divisible.
pub fn can_block_with_compactor_shard_index_contain_query_shard(
    query_shard_index: u64,
    query_shard_count: u64,
    compactor_shard_index: u64,
    compactor_shard_count: u64,
) -> (bool, bool) {
    if query_shard_count >= compactor_shard_count
        && compactor_shard_count != 0
        && query_shard_count.is_multiple_of(compactor_shard_count)
    {
        return (
            compactor_shard_index == query_shard_index % compactor_shard_count,
            true,
        );
    }

    if compactor_shard_count >= query_shard_count
        && query_shard_count != 0
        && compactor_shard_count.is_multiple_of(query_shard_count)
    {
        return (
            query_shard_index == compactor_shard_index % query_shard_count,
            true,
        );
    }

    (true, false)
}

/// Removes blocks which cannot contain the query shard.
///
/// Also returns the number of blocks with an incompatible compactor shard count.
pub fn filter_blocks_by_shard(
    mut blocks: Blocks,
    query_shard_index: u64,
    query_shard_count: u64,
) -> (Blocks, usize) {
    let mut incompatible_blocks = 0;
    let mut index = 0;

    while index < blocks.len() {
        if blocks[index].compactor_shard_id.is_empty() {
            index += 1;
            continue;
        }

        let Ok((compactor_shard_index, compactor_shard_count)) =
            parse_shard_id_label_value(&blocks[index].compactor_shard_id)
        else {
            index += 1;
            continue;
        };

        let (contains, divisible) = can_block_with_compactor_shard_index_contain_query_shard(
            query_shard_index,
            query_shard_count,
            compactor_shard_index,
            compactor_shard_count,
        );
        if !divisible {
            incompatible_blocks += 1;
        }

        if contains {
            index += 1;
        } else {
            blocks.0.remove(index);
        }
    }

    (blocks, incompatible_blocks)
}

pub fn convert_ulids_to_string(ids: &[Ulid]) -> Vec<String> {
    ids.iter().map(ToString::to_string).collect()
}

fn store_gateway_request_context(
    ctx: &BlocksStoreQueryContext,
    tenant_id: &str,
    index_meta: Option<&Metadata>,
) -> crate::store_gateway_client::StoreGatewayRequestContext {
    crate::store_gateway_client::StoreGatewayRequestContext {
        tenant_id: Some(tenant_id.to_string()),
        bucket_index_updated_at: index_meta.map(|metadata| metadata.updated_at),
        cancellation: Some(ctx.cancellation.clone()),
    }
}

pub fn create_series_request(
    min_t: i64,
    max_t: i64,
    matchers: Vec<LabelMatcher>,
    skip_chunks: bool,
    hints: Option<&SelectHints>,
    block_ids: &[Ulid],
    mut streaming_batch_size: u64,
) -> Result<SeriesRequest, String> {
    let limit = hints
        .filter(|hints| hints.limit > 0)
        .map(|hints| hints.limit as i64)
        .unwrap_or(0);

    let request_hints = SeriesRequestHints {
        block_matchers: vec![LabelMatcher {
            r#type: 2,
            name: BLOCK_ID_LABEL.to_string(),
            value: convert_ulids_to_string(block_ids).join("|"),
        }],
    };

    if skip_chunks {
        streaming_batch_size = 0;
    }

    Ok(SeriesRequest {
        min_time: min_t,
        max_time: max_t,
        matchers,
        skip_chunks,
        request_hints: Some(request_hints),
        limit,
        streaming_chunks_batch_size: streaming_batch_size,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryErrorKind {
    Other,
    Canceled,
    DeadlineExceeded,
    Limit,
}

/// Store-gateway/ingester query error. The typed source chain is authoritative;
/// `kind` is only a compatibility hint and never inferred from a status code.
#[derive(Debug, Clone)]
pub struct QueryError {
    message: String,
    kind: QueryErrorKind,
    status: Option<Box<Status>>,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl QueryError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: QueryErrorKind::Other,
            status: None,
            source: None,
        }
    }

    pub fn canceled(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: QueryErrorKind::Canceled,
            status: None,
            source: Some(Arc::new(ContextError::Canceled)),
        }
    }

    pub fn deadline_exceeded(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: QueryErrorKind::DeadlineExceeded,
            status: None,
            source: Some(Arc::new(ContextError::DeadlineExceeded)),
        }
    }

    pub fn limit(message: impl Into<String>) -> Self {
        let message = message.into();
        Self {
            message: message.clone(),
            kind: QueryErrorKind::Limit,
            status: None,
            source: Some(Arc::new(mimir_config::limits::LimitError(message))),
        }
    }

    pub fn from_error(err: Arc<dyn StdError + Send + Sync>) -> Self {
        let message = err.to_string();
        let status = err
            .downcast_ref::<Status>()
            .cloned()
            .or_else(|| {
                err.downcast_ref::<ErrorWithStatus>()
                    .map(|e| e.to_tonic_status())
            })
            .map(Box::new);
        let kind = if go_is_context(err.as_ref(), ContextError::Canceled) {
            QueryErrorKind::Canceled
        } else if go_is_context(err.as_ref(), ContextError::DeadlineExceeded) {
            QueryErrorKind::DeadlineExceeded
        } else if mimir_common::errors::go_find::<mimir_config::limits::LimitError>(err.as_ref())
            .is_some()
            || mimir_common::errors::go_find::<mimir_proto::client::streaming::LimitError>(
                err.as_ref(),
            )
            .is_some()
        {
            QueryErrorKind::Limit
        } else {
            QueryErrorKind::Other
        };
        Self {
            message,
            kind,
            status,
            source: Some(err),
        }
    }

    pub fn from_status(status: Status) -> Self {
        let code = if status.details().is_empty() {
            status.code() as i32
        } else {
            mimir_proto::grpcutilpb::decode_status_details(&status)
                .map_or(status.code() as i32, |decoded| decoded.code)
        };
        let code_name = match code {
            0 => "OK".to_string(),
            1 => "Canceled".to_string(),
            2 => "Unknown".to_string(),
            3 => "InvalidArgument".to_string(),
            4 => "DeadlineExceeded".to_string(),
            5 => "NotFound".to_string(),
            6 => "AlreadyExists".to_string(),
            7 => "PermissionDenied".to_string(),
            8 => "ResourceExhausted".to_string(),
            9 => "FailedPrecondition".to_string(),
            10 => "Aborted".to_string(),
            11 => "OutOfRange".to_string(),
            12 => "Unimplemented".to_string(),
            13 => "Internal".to_string(),
            14 => "Unavailable".to_string(),
            15 => "DataLoss".to_string(),
            16 => "Unauthenticated".to_string(),
            other => format!("Code({other})"),
        };
        let message = format!("rpc error: code = {code_name} desc = {}", status.message());
        Self {
            message,
            kind: QueryErrorKind::Other,
            status: Some(Box::new(status)),
            source: None,
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
    pub fn kind(&self) -> QueryErrorKind {
        self.kind
    }
    pub fn status(&self) -> Option<&Status> {
        self.status.as_deref()
    }
    pub fn into_status(self) -> Option<Status> {
        self.status.map(|status| *status)
    }
    pub fn is_canceled(&self) -> bool {
        go_is_context(self, ContextError::Canceled)
    }
    pub fn is_limit(&self) -> bool {
        self.kind == QueryErrorKind::Limit
            || mimir_common::errors::go_find::<mimir_config::limits::LimitError>(self).is_some()
            || mimir_common::errors::go_find::<mimir_proto::client::streaming::LimitError>(self)
                .is_some()
    }
    pub fn source_error(&self) -> Option<Arc<dyn StdError + Send + Sync>> {
        self.source.clone()
    }
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl StdError for QueryError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        if let Some(source) = &self.source {
            return Some(source.as_ref());
        }
        self.status
            .as_deref()
            .map(|status| status as &(dyn StdError + 'static))
    }
}

impl From<String> for QueryError {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for QueryError {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<Status> for QueryError {
    fn from(value: Status) -> Self {
        Self::from_status(value)
    }
}

impl From<ContextError> for QueryError {
    fn from(value: ContextError) -> Self {
        match value {
            ContextError::Canceled => Self::canceled(value.to_string()),
            ContextError::DeadlineExceeded => Self::deadline_exceeded(value.to_string()),
        }
    }
}

impl From<mimir_proto::client::streaming::LimitError> for QueryError {
    fn from(value: mimir_proto::client::streaming::LimitError) -> Self {
        let message = value.to_string();
        Self {
            message,
            kind: QueryErrorKind::Limit,
            status: None,
            source: Some(Arc::new(value)),
        }
    }
}

impl From<crate::block_streaming::StreamError> for QueryError {
    fn from(value: crate::block_streaming::StreamError) -> Self {
        let source = value.source_error();
        let message = value.to_string();
        let kind = if value.is_canceled() {
            QueryErrorKind::Canceled
        } else if value.is_limit() {
            QueryErrorKind::Limit
        } else {
            QueryErrorKind::Other
        };
        Self {
            message,
            kind,
            status: None,
            source,
        }
    }
}

#[derive(Clone)]
pub struct BlocksStoreQueryContext {
    pub tenant_id: Option<String>,
    pub query_limiter: Arc<mimir_proto::client::streaming::QueryLimiter>,
    pub memory_tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    pub deduplicator: Arc<mimir_proto::client::streaming::SeriesLabelsDeduplicator>,
    pub stats: Arc<SafeStats>,
    pub cancellation: crate::block_streaming::StreamContext,
}

impl Default for BlocksStoreQueryContext {
    fn default() -> Self {
        Self {
            tenant_id: None,
            query_limiter: Arc::new(mimir_proto::client::streaming::QueryLimiter::new(
                0, 0, 0, 0,
            )),
            memory_tracker: Arc::new(
                mimir_proto::client::streaming::MemoryConsumptionTracker::unlimited(),
            ),
            deduplicator: Arc::new(
                mimir_proto::client::streaming::SeriesLabelsDeduplicator::new(
                    mimir_proto::client::streaming::SeriesDeduplicatorMetrics::new(None),
                ),
            ),
            stats: Arc::new(SafeStats::default()),
            cancellation: crate::block_streaming::StreamContext::background(),
        }
    }
}

impl BlocksStoreQueryContext {
    pub fn for_tenant(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: Some(tenant_id.into()),
            ..Self::default()
        }
    }

    pub fn tenant_id(&self) -> Result<&str, QueryError> {
        self.tenant_id
            .as_deref()
            .ok_or_else(|| QueryError::new("no org id"))
    }
}

pub const BLOCKS_FOUND_METRIC: &str = "cortex_querier_blocks_found_total";
pub const BLOCKS_QUERIED_METRIC: &str = "cortex_querier_blocks_queried_total";
pub const BLOCKS_INCOMPATIBLE_SHARD_METRIC: &str =
    "cortex_querier_blocks_with_compactor_shard_but_incompatible_query_shard_total";
pub const STORES_HIT_METRIC: &str = "cortex_querier_storegateway_instances_hit_per_query";
pub const STORES_QUERIED_METRIC: &str = "cortex_querier_storegateway_queried_per_query";
pub const REFETCHES_METRIC: &str = "cortex_querier_storegateway_refetches_per_query";
pub const COMPARTMENTS_HIT_METRIC: &str = "cortex_querier_compartments_hit_per_query";

#[derive(Clone)]
pub struct BlocksStoreQueryableMetrics {
    pub stores_hit: Histogram,
    pub stores_queried: Histogram,
    pub refetches: Histogram,
    pub blocks_found: Counter,
    pub blocks_queried: Counter,
    pub blocks_with_compactor_shard_but_incompatible_query_shard: Counter,
    pub chunks_total: Counter,
    pub compartments_hit: Option<Histogram>,
    pub streaming: Arc<StreamingMetrics>,
}

impl BlocksStoreQueryableMetrics {
    pub fn new(compartments: CompartmentsConfig, registry: Option<&Registry>) -> Self {
        let streaming = Arc::new(StreamingMetrics::new(compartments.clone(), registry));
        let mut metrics = Self {
            stores_hit: histogram(STORES_HIT_METRIC, "Number of store-gateway instances hit for a single query.", &[0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0], registry),
            stores_queried: histogram(STORES_QUERIED_METRIC, "Number of requests to store-gateway instances for a single query. Splitting queried blocks into partitions can produce more than one request per store-gateway instance per query.", &[1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0], registry),
            refetches: histogram(REFETCHES_METRIC, "Number of re-fetches attempted while querying store-gateway instances due to missing blocks.", &[0.0, 1.0, 2.0], registry),
            blocks_found: counter(BLOCKS_FOUND_METRIC, "Number of blocks found based on query time range.", registry),
            blocks_queried: counter(BLOCKS_QUERIED_METRIC, "Number of blocks queried to satisfy query. Compared to blocks found, some blocks may have been filtered out thanks to query and compactor sharding.", registry),
            blocks_with_compactor_shard_but_incompatible_query_shard: counter(BLOCKS_INCOMPATIBLE_SHARD_METRIC, "Blocks that couldn't be checked for query and compactor sharding optimization due to incompatible shard counts.", registry),
            chunks_total: streaming.chunks_total.clone(),
            compartments_hit: None,
            streaming,
        };
        if compartments.enabled {
            let max = compartments.read.num_compartments.max(1) as usize;
            metrics.compartments_hit = Some(histogram_with_labels(
                COMPARTMENTS_HIT_METRIC,
                "Number of read compartments queried for a single query.",
                (0..=max).map(|v| v as f64).collect(),
                &[("storage", "store-gateway")],
                registry,
            ));
        }
        metrics
    }

    pub fn observe(&self, stats: &StoreGatewayQueryStats, compartments: usize) {
        self.stores_hit.observe(stats.stores_hit as f64);
        self.stores_queried.observe(stats.stores_queried as f64);
        if let Some(compartments_hit) = &self.compartments_hit {
            compartments_hit.observe(compartments as f64);
        }
        if stats.queried {
            self.refetches.observe(stats.refetches as f64);
        }
    }
}

fn counter(name: &str, help: &str, registry: Option<&Registry>) -> Counter {
    let counter =
        Counter::new(name, help).unwrap_or_else(|err| panic!("invalid metric {name}: {err}"));
    if let Some(registry) = registry {
        let _ = registry.register(Box::new(counter.clone()));
    }
    counter
}

fn histogram(name: &str, help: &str, buckets: &[f64], registry: Option<&Registry>) -> Histogram {
    histogram_with_labels(name, help, buckets.to_vec(), &[], registry)
}

fn histogram_with_labels(
    name: &str,
    help: &str,
    buckets: Vec<f64>,
    labels: &[(&str, &str)],
    registry: Option<&Registry>,
) -> Histogram {
    let mut opts = HistogramOpts::new(name, help).buckets(buckets);
    for (key, value) in labels {
        opts = opts.const_label(*key, *value);
    }
    let histogram =
        Histogram::with_opts(opts).unwrap_or_else(|err| panic!("invalid metric {name}: {err}"));
    if let Some(registry) = registry {
        let _ = registry.register(Box::new(histogram.clone()));
    }
    histogram
}

#[derive(Clone, Debug, Default)]
pub struct StoreGatewayQueryStats {
    pub stores_hit: usize,
    pub stores_queried: usize,
    pub refetches: usize,
    pub queried: bool,
}

#[derive(Clone)]
pub enum StoreResult {
    Series(Vec<Labels>),
    Error(QueryError),
}

impl StoreResult {
    pub fn series(labels: Vec<Labels>) -> Self {
        Self::Series(labels)
    }
    pub fn error(err: impl Into<QueryError>) -> Self {
        Self::Error(err.into())
    }
}

pub trait BlocksFinder: Send + Sync {
    fn get_blocks(
        &self,
        ctx: &BlocksStoreQueryContext,
        user_id: &str,
        min_t: i64,
        max_t: i64,
    ) -> Result<(Blocks, Option<Metadata>), QueryError>;
}

fn cancelled_query_error(ctx: &crate::block_streaming::StreamContext) -> QueryError {
    let err = ctx.err();
    let ctx_err = err.unwrap_or(ContextError::Canceled);
    let message = match ctx_err {
        ContextError::Canceled => "context canceled",
        ContextError::DeadlineExceeded => "context deadline exceeded",
    };
    let code = match ctx_err {
        ContextError::Canceled => Code::Cancelled,
        ContextError::DeadlineExceeded => Code::DeadlineExceeded,
    };
    let cause = ctx.cause_error().unwrap_or_else(|| Arc::new(ctx_err));
    QueryError::from_error(Arc::new(
        ErrorWithStatus::new(message, code, None)
            .with_underlying_arc(cause)
            .with_ctx_err(ctx_err),
    ))
}

pub trait SeriesStream: Send {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError>;
    /// Like `recv`, but implementations should return promptly once `ctx` is cancelled.
    /// The default only checks for cancellation before blocking in `recv`.
    fn recv_with_cancel(
        &mut self,
        ctx: &crate::block_streaming::StreamContext,
    ) -> Result<Option<SeriesResponse>, QueryError> {
        if ctx.is_cancelled() {
            return Err(cancelled_query_error(ctx));
        }
        self.recv()
    }
    /// Raw-frame fast path. Implementations backed by the production gRPC client override
    /// this; test and compatibility implementations use the generated response path.
    fn recv_raw_with_cancel(
        &mut self,
        ctx: &crate::block_streaming::StreamContext,
    ) -> Result<Option<RawSeriesResponse>, QueryError> {
        match self.recv_with_cancel(ctx)? {
            Some(msg) => {
                let mut buf = bytes::BytesMut::new();
                msg.encode(&mut buf)
                    .map_err(|e| QueryError::new(format!("encode SeriesResponse: {e}")))?;
                RawSeriesResponse::decode(buf.freeze())
                    .map(Some)
                    .map_err(|e| QueryError::new(e.to_string()))
            }
            None => Ok(None),
        }
    }
    fn close(&mut self) -> Result<(), QueryError> {
        Ok(())
    }
}

pub trait SearchStream: Send {
    fn recv(&mut self) -> Result<Option<SearchResultBatch>, QueryError>;
    /// Like `recv`, but implementations should return promptly once `ctx` is cancelled.
    /// The default only checks for cancellation before blocking in `recv`.
    fn recv_with_cancel(
        &mut self,
        ctx: &crate::block_streaming::StreamContext,
    ) -> Result<Option<SearchResultBatch>, QueryError> {
        if ctx.is_cancelled() {
            return Err(cancelled_query_error(ctx));
        }
        self.recv()
    }
    fn close(&mut self) -> Result<(), QueryError> {
        Ok(())
    }
}

pub trait BlocksStoreClient: Send + Sync {
    fn series(
        &self,
        request: SeriesRequest,
        context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SeriesStream>, QueryError>;
    fn label_names(
        &self,
        request: LabelNamesRequest,
        context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, QueryError>;
    fn label_values(
        &self,
        request: LabelValuesRequest,
        context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, QueryError>;
    fn search_label_names(
        &self,
        _request: SearchLabelNamesRequest,
        _context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        Err(QueryError::new("search label names not implemented"))
    }
    fn search_label_values(
        &self,
        _request: SearchLabelValuesRequest,
        _context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SearchStream>, QueryError> {
        Err(QueryError::new("search label values not implemented"))
    }
    fn remote_address(&self) -> String;
    fn remote_zone(&self) -> String {
        String::new()
    }
}

pub type BlockClients = Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)>;
pub type BlocksStoreSetResult = Result<BlockClients, QueryError>;

pub trait BlocksStoreSet: Send + Sync {
    fn get_clients_for(
        &self,
        user_id: &str,
        blocks: &Blocks,
        exclude: &HashMap<Ulid, Vec<String>>,
    ) -> BlocksStoreSetResult;
}

#[derive(Clone)]
pub struct BlocksStoreCompartment {
    pub finder: Arc<dyn BlocksFinder>,
    pub stores: Arc<dyn BlocksStoreSet>,
}

impl BlocksStoreCompartment {
    pub fn new<F, S>(finder: F, stores: S) -> Self
    where
        F: BlocksFinder + 'static,
        S: BlocksStoreSet + 'static,
    {
        Self {
            finder: Arc::new(finder),
            stores: Arc::new(stores),
        }
    }

    pub fn from_arcs(finder: Arc<dyn BlocksFinder>, stores: Arc<dyn BlocksStoreSet>) -> Self {
        Self { finder, stores }
    }
}

pub trait BlocksStoreLimitsProvider: Send + Sync {
    fn max_labels_query_length(&self, user_id: &str) -> Duration;
}

impl<F> BlocksStoreLimitsProvider for F
where
    F: Fn(&str) -> Duration + Send + Sync,
{
    fn max_labels_query_length(&self, user_id: &str) -> Duration {
        self(user_id)
    }
}

pub struct BlocksStoreQueryable {
    pub compartments: Vec<BlocksStoreCompartment>,
    pub router: Option<Router>,
    pub dynamic_replication: Arc<dyn mimir_storegateway::dynamic_replication::DynamicReplication>,
    pub consistency: Arc<BlocksConsistency>,
    pub limits: Arc<dyn BlocksStoreLimitsProvider>,
    pub metrics: Arc<BlocksStoreQueryableMetrics>,
    pub query_store_after: Duration,
    pub streaming_chunks_batch_size: u64,
    pub closed: bool,
}

impl BlocksStoreQueryable {
    pub fn new(
        compartments: Vec<BlocksStoreCompartment>,
        compartments_cfg: CompartmentsConfig,
        dynamic_replication: Arc<dyn mimir_storegateway::dynamic_replication::DynamicReplication>,
        consistency: Arc<BlocksConsistency>,
        limits: Arc<dyn BlocksStoreLimitsProvider>,
        query_store_after: Duration,
        streaming_chunks_batch_size: u64,
        registry: Option<&Registry>,
    ) -> Result<Self, QueryError> {
        if compartments.is_empty() {
            return Err(QueryError::new(
                "blocks storage queryable requires at least one compartment",
            ));
        }
        let router = if compartments_cfg.enabled {
            let router = Router::new(compartments.len());
            if router.num_compartments() != compartments_cfg.read.num_compartments.max(0) as usize {
                return Err(QueryError::new(format!(
                    "blocks storage queryable has {} compartments but the router expects {}",
                    compartments.len(),
                    router.num_compartments()
                )));
            }
            Some(router)
        } else {
            None
        };
        Ok(Self {
            compartments,
            router,
            dynamic_replication,
            consistency,
            limits,
            metrics: Arc::new(BlocksStoreQueryableMetrics::new(compartments_cfg, registry)),
            query_store_after,
            streaming_chunks_batch_size,
            closed: false,
        })
    }

    pub fn querier(&self, min_t: i64, max_t: i64) -> Result<BlocksStoreQuerier, QueryError> {
        if self.closed {
            return Err(QueryError::new(
                "BlocksStoreQueryable is not running: Terminated",
            ));
        }
        Ok(BlocksStoreQuerier {
            min_t,
            max_t,
            compartments: self.compartments.clone(),
            router: self.router.clone(),
            dynamic_replication: Arc::clone(&self.dynamic_replication),
            metrics: Arc::clone(&self.metrics),
            limits: Arc::clone(&self.limits),
            consistency: Arc::clone(&self.consistency),
            streaming_chunks_batch_size: self.streaming_chunks_batch_size,
            query_store_after: self.query_store_after,
            closed: false,
            closed_atomic: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_readers: Arc::new(Mutex::new(Vec::new())),
            cancel: crate::block_streaming::StreamContext::background(),
        })
    }
}

pub struct BlocksStoreQuerier {
    pub min_t: i64,
    pub max_t: i64,
    pub compartments: Vec<BlocksStoreCompartment>,
    pub router: Option<Router>,
    pub dynamic_replication: Arc<dyn mimir_storegateway::dynamic_replication::DynamicReplication>,
    pub metrics: Arc<BlocksStoreQueryableMetrics>,
    pub limits: Arc<dyn BlocksStoreLimitsProvider>,
    pub consistency: Arc<BlocksConsistency>,
    pub streaming_chunks_batch_size: u64,
    pub query_store_after: Duration,
    pub closed: bool,
    pub closed_atomic: Arc<std::sync::atomic::AtomicBool>,
    pub stream_readers: Arc<Mutex<Vec<Arc<StoreGatewayStreamReader>>>>,
    /// Cancelled when the querier is closed or dropped; aborts in-flight store-gateway streams.
    pub cancel: crate::block_streaming::StreamContext,
}

impl Drop for BlocksStoreQuerier {
    fn drop(&mut self) {
        self.close_shared();
    }
}

fn convert_block_hint_id_to_ulid(id: &str) -> Result<Ulid, QueryError> {
    Ulid::from_string(id)
        .map_err(|err| QueryError::new(format!("failed to parse block ID {id}: {err}")))
}

fn convert_block_hints_to_ulids(
    hints: &[mimir_proto::storepb::Block],
) -> Result<Vec<Ulid>, QueryError> {
    hints
        .iter()
        .map(|block| convert_block_hint_id_to_ulid(&block.id))
        .collect()
}

pub fn create_label_names_request(
    min_t: i64,
    max_t: i64,
    block_ids: &[Ulid],
    limit: usize,
    matchers: Vec<LabelMatcher>,
) -> Result<LabelNamesRequest, QueryError> {
    let limit = if limit > 0 { limit as i64 } else { 0 };
    Ok(LabelNamesRequest {
        start: min_t,
        end: max_t,
        matchers,
        limit,
        request_hints: Some(LabelNamesRequestHints {
            block_matchers: vec![LabelMatcher {
                r#type: 2,
                name: BLOCK_ID_LABEL.to_string(),
                value: convert_ulids_to_string(block_ids).join("|"),
            }],
        }),
    })
}

pub fn create_label_values_request(
    min_t: i64,
    max_t: i64,
    label: &str,
    block_ids: &[Ulid],
    limit: usize,
    matchers: Vec<LabelMatcher>,
) -> Result<LabelValuesRequest, QueryError> {
    let limit = if limit > 0 { limit as i64 } else { 0 };
    Ok(LabelValuesRequest {
        start: min_t,
        end: max_t,
        label: label.to_string(),
        matchers,
        limit,
        request_hints: Some(LabelValuesRequestHints {
            block_matchers: vec![LabelMatcher {
                r#type: 2,
                name: BLOCK_ID_LABEL.to_string(),
                value: convert_ulids_to_string(block_ids).join("|"),
            }],
        }),
    })
}

impl BlocksStoreQuerier {
    /// Cancelled when the request's propagated cancellation fires or this querier is closed.
    fn query_cancellation(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
    ) -> crate::block_streaming::StreamContext {
        match crate::query_context::query_cancellation(&ctx.propagation) {
            Some(request) => crate::block_streaming::StreamContext::linked(&request, &self.cancel),
            None => self.cancel.child(),
        }
    }

    fn search_query_context(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
    ) -> BlocksStoreQueryContext {
        let mut query_ctx = BlocksStoreQueryContext {
            tenant_id: ctx.tenant_id.clone(),
            cancellation: self.query_cancellation(ctx),
            ..BlocksStoreQueryContext::default()
        };
        query_ctx.query_limiter =
            mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        if let Some(stats) = crate::query_context::query_stats(&ctx.propagation) {
            query_ctx.stats = stats;
        }
        query_ctx
    }
}

impl mimir_storage::lazyquery::SearchQuerier for BlocksStoreQuerier {
    fn search_label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search_label_names(&self.search_query_context(ctx), params, hints, matchers)
    }

    fn search_label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SearchResultSet> {
        self.search_label_values(
            &self.search_query_context(ctx),
            name,
            params,
            hints,
            matchers,
        )
    }
}

impl mimir_storage::lazyquery::Querier for BlocksStoreQuerier {
    fn as_search_querier(&self) -> Option<&dyn mimir_storage::lazyquery::SearchQuerier> {
        Some(self)
    }

    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        let mut query_ctx = BlocksStoreQueryContext {
            tenant_id: ctx.tenant_id.clone(),
            cancellation: self.query_cancellation(ctx),
            ..BlocksStoreQueryContext::default()
        };
        if let Ok(tracker) =
            mimir_proto::client::streaming::memory_consumption_tracker_from_context()
        {
            query_ctx.memory_tracker = tracker;
        }
        query_ctx.query_limiter =
            mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        if let Some(stats) = crate::query_context::query_stats(&ctx.propagation) {
            query_ctx.stats = stats;
        }
        if let Ok(deduplicator) =
            mimir_proto::client::streaming::series_labels_deduplicator_from_context()
        {
            query_ctx.deduplicator = deduplicator;
        }
        self.select(&query_ctx, hints, matchers)
    }

    fn label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        let mut query_ctx = BlocksStoreQueryContext {
            tenant_id: ctx.tenant_id.clone(),
            cancellation: self.query_cancellation(ctx),
            ..BlocksStoreQueryContext::default()
        };
        query_ctx.query_limiter =
            mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        if let Some(stats) = crate::query_context::query_stats(&ctx.propagation) {
            query_ctx.stats = stats;
        }
        if let Ok(deduplicator) =
            mimir_proto::client::streaming::series_labels_deduplicator_from_context()
        {
            query_ctx.deduplicator = deduplicator;
        }
        self.label_values(
            &query_ctx,
            name,
            hints.map_or(0, |hints| hints.limit),
            matchers,
        )
        .map_err(mimir_storage::series::StorageError::new)
    }

    fn label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        let mut query_ctx = BlocksStoreQueryContext {
            tenant_id: ctx.tenant_id.clone(),
            cancellation: self.query_cancellation(ctx),
            ..BlocksStoreQueryContext::default()
        };
        query_ctx.query_limiter =
            mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        if let Some(stats) = crate::query_context::query_stats(&ctx.propagation) {
            query_ctx.stats = stats;
        }
        if let Ok(deduplicator) =
            mimir_proto::client::streaming::series_labels_deduplicator_from_context()
        {
            query_ctx.deduplicator = deduplicator;
        }
        self.label_names(&query_ctx, hints.map_or(0, |hints| hints.limit), matchers)
            .map_err(mimir_storage::series::StorageError::new)
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.close_shared();
        Ok(())
    }
}

impl mimir_storage::lazyquery::Queryable for BlocksStoreQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        let querier = self
            .querier(mint, maxt)
            .map_err(mimir_storage::series::StorageError::new)?;
        Ok(Box::new(querier))
    }
}

impl BlocksStoreQuerier {
    pub fn query_with_consistency_check(
        &self,
        ctx: &BlocksStoreQueryContext,
        finder: &Arc<dyn BlocksFinder>,
        stores: &Arc<dyn BlocksStoreSet>,
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        shard: Option<&ShardSelector>,
        mut query_fn: impl FnMut(
            &BlocksStoreQueryContext,
            &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
            i64,
            i64,
            Option<&Metadata>,
        ) -> Result<Vec<Ulid>, QueryError>,
    ) -> Result<StoreGatewayQueryStats, QueryError> {
        let now = SystemTime::now();
        let now_ms = now
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64;

        if !should_query_block_store(self.query_store_after, now_ms, min_t) {
            return Ok(StoreGatewayQueryStats::default());
        }
        let max_t = clamp_max_time_signed(
            max_t,
            now_ms,
            -(self.query_store_after.as_millis().min(i64::MAX as u128) as i64),
        );

        let (mut known_blocks, index_meta) = finder.get_blocks(ctx, tenant_id, min_t, max_t)?;
        if known_blocks.is_empty() {
            return Ok(StoreGatewayQueryStats::default());
        }
        self.metrics.blocks_found.inc_by(known_blocks.len() as f64);

        if let Some(shard) = shard.filter(|shard| shard.shard_count > 0) {
            let (filtered, incompatible) =
                filter_blocks_by_shard(known_blocks, shard.shard_index, shard.shard_count);
            self.metrics
                .blocks_with_compactor_shard_but_incompatible_query_shard
                .inc_by(incompatible as f64);
            known_blocks = filtered;
        }
        self.metrics
            .blocks_queried
            .inc_by(known_blocks.len() as f64);

        let mut remaining_blocks = known_blocks.clone();
        let mut attempted_blocks: HashMap<Ulid, Vec<String>> = HashMap::new();
        let mut touched_stores: HashMap<String, ()> = HashMap::new();
        let mut queried_stores = 0usize;
        let mut consistency = self.consistency.new_tracker(&known_blocks, None);

        let max_attempts = self.dynamic_replication.max_replication_factor().max(1);
        for attempt in 1..=max_attempts {
            let clients =
                match stores.get_clients_for(tenant_id, &remaining_blocks, &attempted_blocks) {
                    Ok(clients) => clients,
                    Err(_) if attempt > 1 => break,
                    Err(err) => return Err(err),
                };

            let queried_blocks = query_fn(ctx, &clients, min_t, max_t, index_meta.as_ref())?;
            for (client, partitions) in &clients {
                touched_stores.insert(client.remote_address(), ());
                queried_stores += partitions.len();
                for partition in partitions {
                    for block_id in partition {
                        let addresses = attempted_blocks.entry(*block_id).or_default();
                        if !addresses.contains(&client.remote_address()) {
                            addresses.push(client.remote_address());
                        }
                    }
                }
            }

            remaining_blocks = consistency.check(&queried_blocks);
            if remaining_blocks.is_empty() {
                let stats = StoreGatewayQueryStats {
                    stores_hit: touched_stores.len(),
                    stores_queried: queried_stores,
                    refetches: attempt as usize - 1,
                    queried: true,
                };
                consistency.complete();
                return Ok(stats);
            }
        }

        let ids = remaining_blocks.get_ulids();
        let err = QueryError::from_error(Arc::new(new_store_consistency_check_failed_error(&ids)));
        consistency.complete();
        Err(err)
    }

    pub fn query_compartments_with_consistency_check(
        &self,
        ctx: &BlocksStoreQueryContext,
        targets: &[usize],
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        shard: Option<&ShardSelector>,
        mut query_fn: impl FnMut(
            &BlocksStoreQueryContext,
            &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
            i64,
            i64,
            Option<&Metadata>,
        ) -> Result<Vec<Ulid>, QueryError>,
    ) -> Result<(), QueryError> {
        let mut aggregate = StoreGatewayQueryStats::default();
        let mut first_error: Option<QueryError> = None;

        for &target in targets {
            let Some(compartment) = self.compartments.get(target) else {
                return Err(QueryError::new(format!(
                    "invalid read compartment {target}"
                )));
            };
            match self.query_with_consistency_check(
                ctx,
                &compartment.finder,
                &compartment.stores,
                min_t,
                max_t,
                tenant_id,
                shard,
                &mut query_fn,
            ) {
                Ok(stats) => {
                    aggregate.stores_hit += stats.stores_hit;
                    aggregate.stores_queried += stats.stores_queried;
                    aggregate.refetches += stats.refetches;
                    aggregate.queried |= stats.queried;
                }
                Err(err) => {
                    let wrapped = self.wrap_compartment_error(target, err);
                    first_error = Some(wrapped);
                    break;
                }
            }
        }

        if let Some(err) = first_error {
            return Err(err);
        }
        self.metrics.observe(&aggregate, targets.len());
        Ok(())
    }

    fn wrap_compartment_error(&self, compartment: usize, err: QueryError) -> QueryError {
        if self.router.is_some() {
            let source = err.source_error().unwrap_or_else(|| {
                Arc::new(mimir_common::errors::PlainError::new(err.to_string()))
            });
            QueryError::from_error(Arc::new(WrappedError::from_arc(
                format!("read compartment {compartment}"),
                source,
            )))
        } else {
            err
        }
    }

    pub fn target_compartments(&self, tenant_id: &str, matchers: &[TsdbMatcher]) -> Vec<usize> {
        let Some(router) = &self.router else {
            return vec![0];
        };
        router.compartments_for_matchers(
            tenant_id,
            matchers.iter().map(|matcher| match matcher.match_type {
                MatchType::Equal => CompartmentMatcher::Equal {
                    name: &matcher.name,
                    value: &matcher.value,
                },
                MatchType::RegexMatch => CompartmentMatcher::Regexp {
                    name: &matcher.name,
                    set_matches: matcher.set_matches(),
                },
                _ => CompartmentMatcher::Other {
                    name: &matcher.name,
                },
            }),
        )
    }

    fn is_closed(&self) -> bool {
        self.closed
            || self
                .closed_atomic
                .load(std::sync::atomic::Ordering::Acquire)
    }

    fn close_shared(&self) {
        self.closed_atomic
            .store(true, std::sync::atomic::Ordering::Release);
        self.cancel.cancel();
        let readers = match self.stream_readers.lock() {
            Ok(mut readers) => std::mem::take(&mut *readers),
            Err(poisoned) => std::mem::take(&mut *poisoned.into_inner()),
        };
        for reader in readers {
            reader.abort();
        }
    }

    pub fn close(&mut self) -> Result<(), QueryError> {
        self.closed = true;
        self.close_shared();
        Ok(())
    }

    pub fn start_buffering(&self) -> Result<(), QueryError> {
        self.start_buffering_readers(&[])
    }

    fn start_buffering_readers(
        &self,
        new_readers: &[Arc<StoreGatewayStreamReader>],
    ) -> Result<(), QueryError> {
        let Ok(mut readers) = self.stream_readers.lock() else {
            return Err(QueryError::new(ERR_ALREADY_CLOSED));
        };
        if self.is_closed() {
            for reader in readers.drain(..) {
                reader.abort();
            }
            for reader in new_readers {
                reader.abort();
            }
            return Err(QueryError::new(ERR_ALREADY_CLOSED));
        }
        if new_readers.is_empty() {
            for reader in readers.iter() {
                reader.start_buffering();
            }
        } else {
            readers.extend(new_readers.iter().cloned());
            for reader in new_readers {
                reader.start_buffering();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[derive(Clone)]
enum BufferedSample {
    Float {
        t: i64,
        st: i64,
        value: f64,
    },
    Histogram {
        t: i64,
        st: i64,
        histogram: mimir_proto::compat::PromHistogram,
    },
    FloatHistogram {
        t: i64,
        st: i64,
        histogram: mimir_proto::compat::PromFloatHistogram,
    },
}

#[cfg(test)]
impl BufferedSample {
    fn t(&self) -> i64 {
        match self {
            Self::Float { t, .. } | Self::Histogram { t, .. } | Self::FloatHistogram { t, .. } => {
                *t
            }
        }
    }

    fn st(&self) -> i64 {
        match self {
            Self::Float { st, .. }
            | Self::Histogram { st, .. }
            | Self::FloatHistogram { st, .. } => *st,
        }
    }

    fn value_type(&self) -> ValueType {
        match self {
            Self::Float { .. } => ValueType::Float,
            Self::Histogram { .. } => ValueType::Histogram,
            Self::FloatHistogram { .. } => ValueType::FloatHistogram,
        }
    }

    #[cfg(test)]
    fn reset_counter_reset_hint_on_switch(&mut self) {
        let gauge = mimir_proto::compat::CounterResetHint::GaugeType as i32;
        let unknown = mimir_proto::compat::CounterResetHint::UnknownCounterReset as i32;
        match self {
            Self::Histogram { histogram, .. } => {
                if histogram.counter_reset_hint != gauge && histogram.counter_reset_hint != unknown
                {
                    histogram.counter_reset_hint = unknown;
                }
            }
            Self::FloatHistogram { histogram, .. } => {
                if histogram.counter_reset_hint != gauge && histogram.counter_reset_hint != unknown
                {
                    histogram.counter_reset_hint = unknown;
                }
            }
            Self::Float { .. } => {}
        }
    }
}

fn prom_histogram_to_float(
    h: &mimir_proto::compat::PromHistogram,
) -> mimir_proto::compat::PromFloatHistogram {
    mimir_proto::compat::PromFloatHistogram {
        counter_reset_hint: h.counter_reset_hint,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count as f64,
        count: h.count as f64,
        sum: h.sum,
        positive_spans: h.positive_spans.clone(),
        negative_spans: h.negative_spans.clone(),
        positive_buckets: mimir_proto::compat::deltas_to_counts(&h.positive_buckets),
        negative_buckets: mimir_proto::compat::deltas_to_counts(&h.negative_buckets),
        custom_values: h.custom_values.clone(),
    }
}

#[derive(Clone)]
struct BufferedSeries {
    labels: Labels,
    chunks: Vec<mimir_proto::storepb::AggrChunk>,
    stream_reader: Option<Arc<StoreGatewayStreamReader>>,
    query_limiter: Option<Arc<mimir_proto::client::streaming::QueryLimiter>>,
    stats: Option<Arc<SafeStats>>,
    series_index: usize,
    accounted: Arc<[std::sync::atomic::AtomicBool]>,
}

impl BufferedSeries {
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        if let Some(reader) = &self.stream_reader {
            let chunks = match reader.get_chunks(self.series_index as u64) {
                Ok(chunks) => chunks,
                Err(err) => {
                    return mimir_storage::series::new_err_iterator(
                        mimir_storage::series::StorageError::new(err),
                    )
                }
            };
            return new_block_querier_series_iterator(None, self.labels.clone(), chunks);
        }
        if !self.chunks.is_empty() {
            if !self
                .accounted
                .get(self.series_index)
                .map(|slot| slot.swap(true, std::sync::atomic::Ordering::AcqRel))
                .unwrap_or(false)
            {
                let chunk_bytes: usize = self.chunks.iter().map(|chunk| chunk.raw.data.len()).sum();
                if let Some(limiter) = &self.query_limiter {
                    if let Err(err) = limiter.add_chunks(self.chunks.len()) {
                        return mimir_storage::series::new_err_iterator(
                            mimir_storage::series::StorageError::new(err),
                        );
                    }
                    if let Err(err) = limiter.add_chunk_bytes(chunk_bytes) {
                        return mimir_storage::series::new_err_iterator(
                            mimir_storage::series::StorageError::new(err),
                        );
                    }
                }
                if let Some(stats) = &self.stats {
                    stats.add_fetched_chunks(self.chunks.len() as u64);
                    stats.add_fetched_chunk_bytes(chunk_bytes as u64);
                }
            }
            return new_block_querier_series_iterator_from_aggr_chunks(
                self.labels.clone(),
                &self.chunks,
            );
        }
        empty_series_iterator()
    }
}

fn empty_series_iterator() -> Box<dyn SeriesIterator> {
    mimir_storage::series::new_concrete_series_iterator(mimir_storage::series::ConcreteSeries::new(
        Labels::empty(),
        Vec::new(),
        Vec::new(),
    ))
}

impl Series for BufferedSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn labels_byte_size(&self) -> u64 {
        self.labels.byte_size()
    }
    fn labels_ref(&self) -> Option<&Labels> {
        Some(&self.labels)
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        self.iterator()
    }
}

#[cfg(test)]
struct BufferedSeriesIterator {
    samples: Vec<BufferedSample>,
    pos: usize,
    current: Option<usize>,
    err: Option<String>,
}

#[cfg(test)]
impl SeriesIterator for BufferedSeriesIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        if self.err.is_some() || self.pos >= self.samples.len() {
            self.current = None;
            return ValueType::None;
        }
        let idx = self.pos;
        self.pos += 1;
        self.current = Some(idx);
        self.samples[idx].value_type()
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            self.current = None;
            return ValueType::None;
        }
        if let Some(cur) = self.current {
            if self.samples[cur].t() >= timestamp {
                return self.samples[cur].value_type();
            }
        }
        let start = self.pos.min(self.samples.len());
        let offset = self.samples[start..].partition_point(|s| s.t() < timestamp);
        let idx = start + offset;
        if idx >= self.samples.len() {
            self.pos = self.samples.len();
            self.current = None;
            return ValueType::None;
        }
        self.pos = idx + 1;
        self.current = Some(idx);
        self.samples[idx].value_type()
    }

    fn at(&self) -> (i64, f64) {
        match self.current.and_then(|idx| self.samples.get(idx)) {
            Some(BufferedSample::Float { t, value, .. }) => (*t, *value),
            _ => (0, 0.0),
        }
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match self.current.and_then(|idx| self.samples.get(idx)) {
            Some(BufferedSample::Histogram { t, histogram, .. }) => (*t, histogram.clone()),
            _ => (0, mimir_proto::compat::PromHistogram::default()),
        }
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match self.current.and_then(|idx| self.samples.get(idx)) {
            Some(BufferedSample::FloatHistogram { t, histogram, .. }) => (*t, histogram.clone()),
            Some(BufferedSample::Histogram { t, histogram, .. }) => {
                (*t, prom_histogram_to_float(histogram))
            }
            _ => (0, mimir_proto::compat::PromFloatHistogram::default()),
        }
    }

    fn at_t(&self) -> i64 {
        self.current
            .and_then(|idx| self.samples.get(idx))
            .map_or(0, BufferedSample::t)
    }

    fn at_st(&self) -> i64 {
        self.current
            .and_then(|idx| self.samples.get(idx))
            .map_or(0, BufferedSample::st)
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone().map(Into::into)
    }
}

pub struct ChainedSeries {
    labels: Labels,
    sources: Vec<Arc<dyn Series>>,
}

impl ChainedSeries {
    pub fn new(labels: Labels, sources: Vec<Arc<dyn Series>>) -> Self {
        Self { labels, sources }
    }
}

impl Series for ChainedSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn labels_byte_size(&self) -> u64 {
        self.labels.byte_size()
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        match self.sources.len() {
            0 => empty_series_iterator(),
            _ => Box::new(ChainedSampleIterator::new(
                self.sources
                    .iter()
                    .map(|source| source.iterator())
                    .collect(),
            )),
        }
    }
}

#[derive(Clone, Copy)]
struct ChainHeapEntry {
    t: i64,
    idx: usize,
    vt: ValueType,
    v: f64,
    st: i64,
}

const CHAIN_PREFETCH_LEN: usize = 64;

/// Per-source float look-ahead used only by the multi-source `next_float_batch` path. The
/// buffered samples are exactly what scalar `next()`/`at()` would produce, including start
/// timestamps, so the heap/tie-break loop can run without touching the source iterators.
struct FloatPrefetchSlot {
    buf: [(i64, f64); CHAIN_PREFETCH_LEN],
    st_buf: [i64; CHAIN_PREFETCH_LEN],
    len: usize,
    pos: usize,
    tail_vt: ValueType,
    tail_live: bool,
    tail_t: i64,
    /// Monotonic: set once the logical cursor has reached this source's terminal error (or a
    /// re-seek failed), so read-ahead cannot expose the error early.
    err_reached: bool,
}

impl FloatPrefetchSlot {
    fn new() -> Self {
        Self {
            buf: [(0, 0.0); CHAIN_PREFETCH_LEN],
            st_buf: [0; CHAIN_PREFETCH_LEN],
            len: 0,
            pos: 0,
            tail_vt: ValueType::None,
            tail_live: false,
            tail_t: 0,
            err_reached: false,
        }
    }

    fn reset(&mut self) {
        self.len = 0;
        self.pos = 0;
        self.tail_vt = ValueType::Float;
        self.tail_live = false;
        self.tail_t = 0;
    }
}

/// Lazy port of Go Prometheus `chainSampleIterator` (`prometheus/storage/merge.go`): a cursor
/// min-heap over the source iterators that compares timestamps only, drops samples repeating the
/// previous timestamp, and downgrades counter-reset hints whenever the active iterator changed
/// since the previous sample. Positions of non-active iterators are cached in the heap entries,
/// so a switch never re-seeks the source it switches to.
struct ChainedSampleIterator {
    iterators: Vec<Box<dyn SeriesIterator>>,
    /// False when any child is a composite iterator whose seek result cannot be reproduced by
    /// sequential reads (e.g. another chain). In that case the exact unbuffered merge is used.
    allow_prefetch: bool,
    heap: Vec<ChainHeapEntry>,
    prefetch: Vec<FloatPrefetchSlot>,
    curr: Option<usize>,
    cur_vt: ValueType,
    /// Current float sample (t, v, st). The underlying iterator is allowed to be ahead of the
    /// logical cursor after batched reads, so cursor accessors must read this cache instead of
    /// delegating to the source. Only valid when cur_vt == Float.
    cur_sample: Option<(i64, f64, i64)>,
    /// Reused across advancing seeks; taken out while borrowed so the rest of the iterator can
    /// still be mutated.
    seek_scratch: Vec<Option<(i64, ValueType, f64, i64)>>,
    /// Scratch used by the single-source batched path to capture start timestamps even when the
    /// caller only requested (t, v). Reused across calls; resized only when a caller passes a
    /// larger destination.
    single_st: Vec<i64>,
    last_t: i64,
    consecutive: bool,
    started: bool,
    aborted: bool,
}

impl ChainedSampleIterator {
    fn new(iterators: Vec<Box<dyn SeriesIterator>>) -> Self {
        let allow_prefetch = iterators.iter().all(|it| it.supports_float_prefetch());
        Self {
            heap: Vec::with_capacity(if iterators.len() > 1 {
                iterators.len()
            } else {
                0
            }),
            iterators,
            allow_prefetch,
            prefetch: Vec::new(),
            curr: None,
            cur_vt: ValueType::None,
            cur_sample: None,
            seek_scratch: Vec::new(),
            single_st: Vec::new(),
            last_t: i64::MIN,
            consecutive: false,
            started: false,
            aborted: false,
        }
    }

    // Exact Go `container/heap` Push with `Less(i, j) = h[i].AtT() < h[j].AtT()`.
    fn heap_push(&mut self, item: ChainHeapEntry) {
        let h = &mut self.heap;
        h.push(item);
        let mut j = h.len() - 1;
        while j > 0 {
            let i = (j - 1) / 2;
            if h[j].t >= h[i].t {
                break;
            }
            h.swap(i, j);
            j = i;
        }
    }

    // Exact Go `container/heap` Pop.
    fn heap_pop(&mut self) -> ChainHeapEntry {
        let h = &mut self.heap;
        let last = h.len() - 1;
        h.swap(0, last);
        let popped = h.pop().expect("non-empty heap");
        let n = h.len();
        let mut i = 0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && h[j2].t < h[j1].t {
                j = j2;
            }
            if h[j].t >= h[i].t {
                break;
            }
            h.swap(i, j);
            i = j;
        }
        popped
    }

    fn fail(&mut self) -> ValueType {
        self.aborted = true;
        self.curr = None;
        self.cur_vt = ValueType::None;
        self.cur_sample = None;
        ValueType::None
    }

    fn downgrade_counter_reset_hint(&self, hint: &mut i32) {
        if !self.consecutive && *hint != mimir_proto::compat::CounterResetHint::GaugeType as i32 {
            *hint = mimir_proto::compat::CounterResetHint::UnknownCounterReset as i32;
        }
    }

    /// Go chainSampleIterator.AtFloatHistogram: non-consecutive non-gauge samples lose their hint.
    #[inline]
    fn downgrade_tsdb_counter_reset_hint(&self, hint: &mut mimir_tsdb::chunkenc::CounterResetHint) {
        use mimir_tsdb::chunkenc::CounterResetHint;
        if !self.consecutive && *hint != CounterResetHint::GaugeType {
            *hint = CounterResetHint::UnknownCounterReset;
        }
    }
}

impl ChainedSampleIterator {
    fn init_prefetch_from_live_position(&mut self) {
        let n = self.iterators.len();
        let started = self.started;
        let curr = self.curr;
        let heap = std::mem::take(&mut self.heap);
        self.prefetch.clear();
        self.prefetch.reserve(n);
        for idx in 0..n {
            let mut slot = FloatPrefetchSlot::new();
            slot.reset();
            slot.err_reached = self.iterators[idx].err().is_some();
            self.prefetch.push(slot);
        }
        if !started {
            // Every source is still before its first sample; the first refill advances it.
            self.heap = heap;
            return;
        }
        for entry in &heap {
            let slot = &mut self.prefetch[entry.idx];
            if entry.vt == ValueType::Float {
                // Heap entries are already positioned on a sample that has not been yielded.
                // Their exact value/ST was captured when they entered the heap.
                slot.buf[0] = (entry.t, entry.v);
                slot.st_buf[0] = entry.st;
                slot.len = 1;
                slot.pos = 0;
                slot.tail_vt = ValueType::Float;
            } else {
                // Heap entries are yielded directly by advance_buffered(), not through
                // prefetch_next(), so they must not be replayed.
                slot.tail_vt = entry.vt;
                slot.tail_live = false;
                slot.tail_t = entry.t;
            }
        }
        if let Some(curr) = curr {
            // The active source is already positioned on the sample most recently returned
            // by next()/seek(); the first refill must advance past it.
            let slot = &mut self.prefetch[curr];
            slot.len = 0;
            slot.pos = 0;
            slot.tail_vt = ValueType::Float;
            slot.tail_live = false;
        }
        self.heap = heap;
    }

    /// Advances source `idx` by one logical sample, refilling its 64-sample float look-ahead
    /// only when the buffered run is exhausted. Returns the sample type, timestamp, value and
    /// start timestamp; value/ST are only meaningful for float samples.
    #[inline]
    fn prefetch_next(
        &mut self,
        idx: usize,
        stop_after_t: i64,
        max_len: usize,
    ) -> (ValueType, i64, f64, i64) {
        let slot = &mut self.prefetch[idx];
        if slot.pos < slot.len {
            let sample = slot.buf[slot.pos];
            let st = slot.st_buf[slot.pos];
            slot.pos += 1;
            return (ValueType::Float, sample.0, sample.1, st);
        }
        if slot.tail_live {
            slot.tail_live = false;
            slot.len = 0;
            slot.pos = 0;
            if slot.tail_vt == ValueType::None {
                // The buffered float prefix was returned first; only now has the logical
                // cursor reached this source's terminal error.
                slot.err_reached = self.iterators[idx].err().is_some();
            }
            return (slot.tail_vt, slot.tail_t, 0.0, 0);
        }
        if slot.len > 0 && slot.pos == slot.len {
            // Buffered floats drained; fetch the next run below.
            slot.len = 0;
            slot.pos = 0;
        }
        if slot.tail_vt == ValueType::None {
            return (ValueType::None, 0, 0.0, 0);
        }
        if slot.tail_vt != ValueType::Float {
            let vt = self.iterators[idx].next();
            if vt == ValueType::Float {
                slot.tail_vt = ValueType::Float;
                slot.buf[0] = self.iterators[idx].at();
                slot.st_buf[0] = self.iterators[idx].at_st();
                slot.len = 1;
                slot.pos = 1;
                return (vt, slot.buf[0].0, slot.buf[0].1, slot.st_buf[0]);
            }
            slot.tail_vt = vt;
            if vt == ValueType::None {
                slot.err_reached = self.iterators[idx].err().is_some();
                return (vt, 0, 0.0, 0);
            }
            return (vt, self.iterators[idx].at_t(), 0.0, 0);
        }
        let cap = max_len.clamp(1, CHAIN_PREFETCH_LEN);
        let (k, vt) = self.iterators[idx].next_float_batch_with_st(
            &mut slot.buf[..cap],
            &mut slot.st_buf[..cap],
            stop_after_t,
        );
        if k > 0 {
            slot.len = k;
            slot.pos = 1;
            slot.tail_vt = vt;
            slot.tail_live = vt != ValueType::Float;
            slot.tail_t = if slot.tail_live && vt != ValueType::None {
                self.iterators[idx].at_t()
            } else {
                0
            };
            // Keep the terminal error hidden while the returned float prefix is still
            // buffered; it is exposed when the tail is consumed above.
            return (
                ValueType::Float,
                slot.buf[0].0,
                slot.buf[0].1,
                slot.st_buf[0],
            );
        }
        if vt == ValueType::Float {
            slot.buf[0] = self.iterators[idx].at();
            slot.st_buf[0] = self.iterators[idx].at_st();
            slot.len = 1;
            slot.pos = 1;
            slot.tail_vt = ValueType::Float;
            slot.tail_live = false;
            return (vt, slot.buf[0].0, slot.buf[0].1, slot.st_buf[0]);
        }
        slot.len = 0;
        slot.pos = 0;
        slot.tail_vt = vt;
        // The non-float sample was returned directly above, so the next call must advance the
        // underlying iterator rather than replay it.
        slot.tail_live = false;
        if vt == ValueType::None {
            slot.err_reached = self.iterators[idx].err().is_some();
            return (vt, 0, 0.0, 0);
        }
        let t = self.iterators[idx].at_t();
        slot.tail_t = t;
        (vt, t, 0.0, 0)
    }

    /// Exact equivalent of `advance` for the buffered multi-source path. The heap operations,
    /// duplicate suppression and counter-reset bookkeeping intentionally mirror the scalar loop;
    /// only the sample reads differ.
    fn advance_buffered(&mut self, stop_after_t: i64, max_len: usize) -> ValueType {
        self.advance_buffered_from(stop_after_t, max_len, false)
    }

    fn advance_buffered_from(
        &mut self,
        stop_after_t: i64,
        max_len: usize,
        mut iterator_changed: bool,
    ) -> ValueType {
        if self.aborted {
            return ValueType::None;
        }
        if !self.started {
            self.started = true;
            iterator_changed = true;
            self.curr = Some(0);
            for idx in 1..self.iterators.len() {
                let (vt, t, v, st) = self.prefetch_next(idx, stop_after_t, max_len);
                if vt == ValueType::None {
                    if self.prefetch[idx].err_reached {
                        return self.fail();
                    }
                } else {
                    self.heap_push(ChainHeapEntry { t, idx, vt, v, st });
                }
            }
        }
        let Some(mut curr) = self.curr else {
            return ValueType::None;
        };
        let mut curr_t;
        let mut curr_vt;
        let mut curr_v;
        let mut curr_st;
        loop {
            let (vt, t, v, st) = self.prefetch_next(curr, stop_after_t, max_len);
            curr_vt = vt;
            if curr_vt == ValueType::None {
                if self.prefetch[curr].err_reached {
                    return self.fail();
                }
                if self.heap.is_empty() {
                    self.curr = None;
                    self.cur_vt = ValueType::None;
                    self.cur_sample = None;
                    return ValueType::None;
                }
            } else {
                curr_t = t;
                curr_v = v;
                curr_st = st;
                if curr_t == self.last_t {
                    continue;
                }
                if self.heap.is_empty() || curr_t < self.heap[0].t {
                    break;
                }
                let entry = ChainHeapEntry {
                    t: curr_t,
                    idx: curr,
                    vt: curr_vt,
                    v: curr_v,
                    st: curr_st,
                };
                if self.heap.len() == 1 {
                    // Go pushes this sample and immediately pops the heap minimum. With one
                    // resident entry that is exactly a root replacement.
                    let top = std::mem::replace(&mut self.heap[0], entry);
                    curr = top.idx;
                    iterator_changed = true;
                    curr_t = top.t;
                    curr_vt = top.vt;
                    curr_v = top.v;
                    curr_st = top.st;
                    if curr_vt != ValueType::Float {
                        // This heap entry is yielded directly by the caller below; it must not
                        // be replayed from the slot on the next prefetch.
                        self.prefetch[curr].tail_live = false;
                    }
                    if curr_t != self.last_t {
                        break;
                    }
                    continue;
                }
                self.heap_push(entry);
            }
            let top = self.heap_pop();
            curr = top.idx;
            iterator_changed = true;
            curr_t = top.t;
            curr_vt = top.vt;
            curr_v = top.v;
            curr_st = top.st;
            if curr_vt != ValueType::Float {
                // This heap entry is yielded directly by the caller below; it must not be
                // replayed from the slot on the next prefetch.
                self.prefetch[curr].tail_live = false;
            }
            if curr_t != self.last_t {
                break;
            }
        }
        self.curr = Some(curr);
        self.cur_vt = curr_vt;
        self.consecutive = !iterator_changed;
        self.last_t = curr_t;
        self.cur_sample = (curr_vt == ValueType::Float).then_some((curr_t, curr_v, curr_st));
        curr_vt
    }

    fn next_float_batch_single(
        &mut self,
        dst: &mut [(i64, f64)],
        mut st_dst: Option<&mut [i64]>,
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        if dst.is_empty() {
            return (0, ValueType::Float);
        }
        if self.aborted || (self.started && self.curr.is_none()) {
            return (0, ValueType::None);
        }
        if !self.started {
            self.started = true;
            self.curr = Some(0);
            self.cur_vt = ValueType::Float;
            self.consecutive = false;
        }
        let mut n = 0;
        while n < dst.len() {
            if self.aborted {
                return (n, ValueType::None);
            }
            let (k, vt) = if let Some(st_dst) = st_dst.as_deref_mut() {
                self.next_float_batch_single_run(&mut dst[n..], &mut st_dst[n..], stop_after_t)
            } else {
                let mut st = std::mem::take(&mut self.single_st);
                st.resize(dst.len(), 0);
                let result =
                    self.next_float_batch_single_run(&mut dst[n..], &mut st[n..], stop_after_t);
                self.single_st = st;
                result
            };
            n += k;
            match vt {
                ValueType::Float => {
                    if n > 0 && dst[n - 1].0 >= stop_after_t {
                        return (n, ValueType::Float);
                    }
                }
                ValueType::None => {
                    if self.iterators[0].err().is_some() {
                        self.fail();
                    } else {
                        self.curr = None;
                        self.cur_vt = ValueType::None;
                        self.cur_sample = None;
                    }
                    return (n, ValueType::None);
                }
                _ => {
                    let t = self.iterators[0].at_t();
                    if t == self.last_t {
                        // The scalar chain drops samples repeating the previous timestamp,
                        // including a type change at the same instant.
                        continue;
                    }
                    self.consecutive = self.last_t != i64::MIN;
                    self.last_t = t;
                    self.cur_vt = vt;
                    self.cur_sample = None;
                    return (n, vt);
                }
            }
        }
        (n, ValueType::Float)
    }

    #[inline(never)]
    fn next_float_batch_single_run(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let (k, vt) = self.iterators[0].next_float_batch_with_st(dst, st_dst, stop_after_t);
        let mut kept = 0;
        let mut prev = self.last_t;
        for i in 0..k {
            let sample = dst[i];
            if sample.0 != prev {
                let st = st_dst[i];
                dst[kept] = sample;
                st_dst[kept] = st;
                kept += 1;
                prev = sample.0;
            }
        }
        if kept > 0 {
            self.consecutive = self.last_t != i64::MIN;
            self.last_t = prev;
            self.cur_vt = ValueType::Float;
            self.cur_sample = Some((dst[kept - 1].0, dst[kept - 1].1, st_dst[kept - 1]));
        }
        (kept, vt)
    }

    /// Consumes only float samples that are already in the per-source prefetch buffers.
    /// Contiguous runs need no heap operation at all; with exactly one competing heap entry
    /// the next source switch is a single root replacement instead of push+pop. The caller
    /// continues through `advance_buffered_from` for refills, non-float tails, EOF and any
    /// timestamp ordering that requires the exact Go heap loop.
    #[inline]
    fn fast_run(
        &mut self,
        dst: &mut [(i64, f64)],
        mut st_dst: Option<&mut [i64]>,
        stop_after_t: i64,
        changed: &mut bool,
    ) -> (usize, bool) {
        let mut n = 0;
        let mut c = self.curr.expect("fast_run requires a current source");
        while n < dst.len() {
            let s = &mut self.prefetch[c];
            if s.pos >= s.len {
                break;
            }
            let (t, v) = s.buf[s.pos];
            let st = s.st_buf[s.pos];
            if t == self.last_t {
                s.pos += 1;
                continue;
            }
            if let Some(top) = self.heap.first().copied() {
                if t >= top.t {
                    if self.heap.len() != 1 || top.vt != ValueType::Float {
                        break;
                    }
                    s.pos += 1;
                    // Go pushes this sample and immediately pops the old heap minimum.
                    // With one resident entry that is exactly this root replacement.
                    let parked = std::mem::replace(
                        &mut self.heap[0],
                        ChainHeapEntry {
                            t,
                            idx: c,
                            vt: ValueType::Float,
                            v,
                            st,
                        },
                    );
                    c = parked.idx;
                    *changed = true;
                    if parked.t != self.last_t {
                        self.consecutive = false;
                        *changed = false;
                        self.curr = Some(c);
                        self.cur_vt = ValueType::Float;
                        self.cur_sample = Some((parked.t, parked.v, parked.st));
                        self.last_t = parked.t;
                        dst[n] = (parked.t, parked.v);
                        if let Some(st_dst) = st_dst.as_deref_mut() {
                            st_dst[n] = parked.st;
                        }
                        n += 1;
                        if parked.t >= stop_after_t {
                            return (n, true);
                        }
                    }
                    continue;
                }
            }
            s.pos += 1;
            self.consecutive = !*changed;
            *changed = false;
            self.curr = Some(c);
            self.cur_vt = ValueType::Float;
            self.cur_sample = Some((t, v, st));
            self.last_t = t;
            dst[n] = (t, v);
            if let Some(st_dst) = st_dst.as_deref_mut() {
                st_dst[n] = st;
            }
            n += 1;
            if t >= stop_after_t {
                return (n, true);
            }
        }
        self.curr = Some(c);
        (n, false)
    }

    fn next_float_batch_impl(
        &mut self,
        dst: &mut [(i64, f64)],
        mut st_dst: Option<&mut [i64]>,
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        let mut changed = false;
        while n < dst.len() {
            if !self.aborted && self.started && self.curr.is_some() {
                // Skip the fast-path call when its first step is guaranteed to fall through
                // to the exact heap loop (e.g. a three-way lockstep). The precheck is read-only.
                let c = self.curr.expect("curr");
                let slot = &self.prefetch[c];
                let fast_possible = slot.pos < slot.len
                    && match self.heap.first() {
                        None => true,
                        Some(top) => {
                            let t = slot.buf[slot.pos].0;
                            t < top.t || (self.heap.len() == 1 && top.vt == ValueType::Float)
                        }
                    };
                if fast_possible {
                    let fast_st = st_dst.as_deref_mut().map(|st| &mut st[n..]);
                    let (fast_n, stopped) =
                        self.fast_run(&mut dst[n..], fast_st, stop_after_t, &mut changed);
                    n += fast_n;
                    if stopped || n == dst.len() {
                        return (n, ValueType::Float);
                    }
                }
            }
            let vt = self.advance_buffered_from(stop_after_t, dst.len() - n, changed);
            changed = false;
            if vt != ValueType::Float {
                return (n, vt);
            }
            let (t, v, st) = self
                .cur_sample
                .expect("float current sample must be cached exactly");
            debug_assert_eq!(t, self.last_t);
            dst[n] = (t, v);
            if let Some(st_dst) = st_dst.as_deref_mut() {
                st_dst[n] = st;
            }
            n += 1;
            if dst[n - 1].0 >= stop_after_t {
                return (n, ValueType::Float);
            }
        }
        (n, ValueType::Float)
    }

    /// Zero-lookahead bounded-ceiling batching for composite/nested chains (`!allow_prefetch`).
    /// Never buffers ahead of the active child's cursor, preserving exact Go `Seek` and
    /// tie-break semantics while batching contiguous float runs up to `heap[0].t - 1`.
    fn next_float_batch_unbuffered(
        &mut self,
        dst: &mut [(i64, f64)],
        mut st_dst: Option<&mut [i64]>,
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        if dst.is_empty() {
            return (0, ValueType::Float);
        }
        if self.aborted {
            return (0, ValueType::None);
        }
        let mut n = 0;
        if !self.started {
            let vt = self.advance(None);
            if vt != ValueType::Float {
                return (0, vt);
            }
            let (t, v, st) = self
                .cur_sample
                .expect("float current sample must be cached");
            dst[0] = (t, v);
            if let Some(st_dst) = st_dst.as_deref_mut() {
                st_dst[0] = st;
            }
            n = 1;
            if t >= stop_after_t || n == dst.len() {
                return (n, ValueType::Float);
            }
        } else if self.curr.is_none() {
            return (0, ValueType::None);
        }

        if st_dst.is_some() {
            return self.next_float_batch_unbuffered_loop(dst, st_dst, None, n, stop_after_t);
        }
        let mut buf = std::mem::take(&mut self.single_st);
        if buf.len() < dst.len() {
            buf.resize(dst.len(), 0);
        }
        let res = self.next_float_batch_unbuffered_loop(
            dst,
            None,
            Some(&mut buf[..dst.len()]),
            n,
            stop_after_t,
        );
        self.single_st = buf;
        res
    }

    fn next_float_batch_unbuffered_loop(
        &mut self,
        dst: &mut [(i64, f64)],
        mut st_dst: Option<&mut [i64]>,
        mut st_scratch: Option<&mut [i64]>,
        mut n: usize,
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        while n < dst.len() {
            let Some(curr) = self.curr else {
                return (n, ValueType::None);
            };
            let top_t = self.heap.first().map(|e| e.t);
            let ceiling = match top_t {
                Some(t) => t.saturating_sub(1).min(stop_after_t),
                None => stop_after_t,
            };

            let (k, vt, kept, last_emitted, overflow) = {
                let has_caller_st = st_dst.is_some();
                let st_slice: &mut [i64] = match st_dst.as_deref_mut() {
                    Some(s) => &mut s[n..],
                    None => &mut st_scratch.as_deref_mut().expect("allocated")[..dst.len() - n],
                };
                let (k, vt) =
                    self.iterators[curr].next_float_batch_with_st(&mut dst[n..], st_slice, ceiling);
                let mut kept = 0usize;
                let mut prev = self.last_t;
                let mut last_emitted: Option<(i64, f64, i64)> = None;
                let mut overflow: Option<(i64, f64, i64)> = None;
                for i in 0..k {
                    let (t, v) = dst[n + i];
                    let st = st_slice[i];
                    if let Some(ht) = top_t {
                        if t >= ht {
                            debug_assert_eq!(i + 1, k);
                            overflow = Some((t, v, st));
                            break;
                        }
                    }
                    if t != prev {
                        dst[n + kept] = (t, v);
                        if has_caller_st {
                            st_slice[kept] = st;
                        }
                        kept += 1;
                        prev = t;
                        last_emitted = Some((t, v, st));
                    }
                }
                (k, vt, kept, last_emitted, overflow)
            };

            if kept > 0 {
                let last = last_emitted.expect("kept > 0");
                n += kept;
                self.consecutive = true;
                self.last_t = last.0;
                self.cur_vt = ValueType::Float;
                self.cur_sample = Some(last);
                if overflow.is_none()
                    && (n == dst.len() || (vt == ValueType::Float && last.0 >= stop_after_t))
                {
                    return (n, ValueType::Float);
                }
            }

            if let Some((ot, ov, ost)) = overflow {
                if ot == self.last_t {
                    continue;
                }
                let entry = ChainHeapEntry {
                    t: ot,
                    idx: curr,
                    vt: ValueType::Float,
                    v: ov,
                    st: ost,
                };
                let top = if self.heap.len() == 1 {
                    std::mem::replace(&mut self.heap[0], entry)
                } else {
                    self.heap_push(entry);
                    self.heap_pop()
                };
                self.curr = Some(top.idx);
                if top.t == self.last_t {
                    let next_vt = self.advance_from(None, true);
                    if next_vt != ValueType::Float {
                        return (n, next_vt);
                    }
                    let (t, v, st) = self.cur_sample.expect("float current sample");
                    dst[n] = (t, v);
                    if let Some(st_dst) = st_dst.as_deref_mut() {
                        st_dst[n] = st;
                    }
                    n += 1;
                    if t >= stop_after_t {
                        return (n, ValueType::Float);
                    }
                    continue;
                }
                self.cur_vt = top.vt;
                self.consecutive = false;
                self.last_t = top.t;
                self.cur_sample = (top.vt == ValueType::Float).then_some((top.t, top.v, top.st));
                if top.vt != ValueType::Float {
                    return (n, top.vt);
                }
                dst[n] = (top.t, top.v);
                if let Some(st_dst) = st_dst.as_deref_mut() {
                    st_dst[n] = top.st;
                }
                n += 1;
                if top.t >= stop_after_t {
                    return (n, ValueType::Float);
                }
                continue;
            }

            match vt {
                ValueType::Float => {
                    if k == 0 {
                        let next_vt = self.advance_from(None, false);
                        if next_vt != ValueType::Float {
                            return (n, next_vt);
                        }
                        let (t, v, st) = self.cur_sample.expect("float current sample");
                        dst[n] = (t, v);
                        if let Some(st_dst) = st_dst.as_deref_mut() {
                            st_dst[n] = st;
                        }
                        n += 1;
                        if t >= stop_after_t {
                            return (n, ValueType::Float);
                        }
                    }
                }
                ValueType::None => {
                    if self.iterators[curr].err().is_some() {
                        self.fail();
                        return (n, ValueType::None);
                    }
                    if self.heap.is_empty() {
                        self.curr = None;
                        self.cur_vt = ValueType::None;
                        self.cur_sample = None;
                        return (n, ValueType::None);
                    }
                    let top = self.heap_pop();
                    self.curr = Some(top.idx);
                    if top.t == self.last_t {
                        let next_vt = self.advance_from(None, true);
                        if next_vt != ValueType::Float {
                            return (n, next_vt);
                        }
                        let (t, v, st) = self.cur_sample.expect("float current sample");
                        dst[n] = (t, v);
                        if let Some(st_dst) = st_dst.as_deref_mut() {
                            st_dst[n] = st;
                        }
                        n += 1;
                        if t >= stop_after_t {
                            return (n, ValueType::Float);
                        }
                        continue;
                    }
                    self.cur_vt = top.vt;
                    self.consecutive = false;
                    self.last_t = top.t;
                    self.cur_sample =
                        (top.vt == ValueType::Float).then_some((top.t, top.v, top.st));
                    if top.vt != ValueType::Float {
                        return (n, top.vt);
                    }
                    dst[n] = (top.t, top.v);
                    if let Some(st_dst) = st_dst.as_deref_mut() {
                        st_dst[n] = top.st;
                    }
                    n += 1;
                    if top.t >= stop_after_t {
                        return (n, ValueType::Float);
                    }
                }
                _ => {
                    let child_t = self.iterators[curr].at_t();
                    if child_t == self.last_t {
                        continue;
                    }
                    if top_t.is_none_or(|ht| child_t < ht) {
                        self.consecutive = true;
                        self.last_t = child_t;
                        self.cur_vt = vt;
                        self.cur_sample = None;
                        return (n, vt);
                    }
                    let entry = ChainHeapEntry {
                        t: child_t,
                        idx: curr,
                        vt,
                        v: 0.0,
                        st: 0,
                    };
                    let top = if self.heap.len() == 1 {
                        std::mem::replace(&mut self.heap[0], entry)
                    } else {
                        self.heap_push(entry);
                        self.heap_pop()
                    };
                    self.curr = Some(top.idx);
                    if top.t == self.last_t {
                        let next_vt = self.advance_from(None, true);
                        if next_vt != ValueType::Float {
                            return (n, next_vt);
                        }
                        let (t, v, st) = self.cur_sample.expect("float current sample");
                        dst[n] = (t, v);
                        if let Some(st_dst) = st_dst.as_deref_mut() {
                            st_dst[n] = st;
                        }
                        n += 1;
                        if t >= stop_after_t {
                            return (n, ValueType::Float);
                        }
                        continue;
                    }
                    self.cur_vt = top.vt;
                    self.consecutive = false;
                    self.last_t = top.t;
                    self.cur_sample =
                        (top.vt == ValueType::Float).then_some((top.t, top.v, top.st));
                    if top.vt != ValueType::Float {
                        return (n, top.vt);
                    }
                    dst[n] = (top.t, top.v);
                    if let Some(st_dst) = st_dst.as_deref_mut() {
                        st_dst[n] = top.st;
                    }
                    n += 1;
                    if top.t >= stop_after_t {
                        return (n, ValueType::Float);
                    }
                }
            }
        }
        (n, ValueType::Float)
    }

    /// One `chainSampleIterator.Next` step. `pending` is the result of an already performed
    /// `next()` on the active source (its position is the freshly produced sample), which lets
    /// `next_float_batch` hand the sample that ended a batched run to the heap logic.
    #[inline]
    fn advance(&mut self, pending: Option<ValueType>) -> ValueType {
        self.advance_from(pending, false)
    }

    #[inline]
    fn advance_from(
        &mut self,
        mut pending: Option<ValueType>,
        mut iterator_changed: bool,
    ) -> ValueType {
        if self.aborted {
            return ValueType::None;
        }
        if !self.started {
            self.started = true;
            iterator_changed = true;
            self.curr = Some(0);
            for idx in 1..self.iterators.len() {
                let vt = self.iterators[idx].next();
                if vt == ValueType::None {
                    if self.iterators[idx].err().is_some() {
                        return self.fail();
                    }
                } else {
                    let (t, v, st) = if vt == ValueType::Float {
                        let (t, v) = self.iterators[idx].at();
                        (t, v, self.iterators[idx].at_st())
                    } else {
                        (self.iterators[idx].at_t(), 0.0, 0)
                    };
                    self.heap_push(ChainHeapEntry { t, idx, vt, v, st });
                }
            }
        }
        let Some(mut curr) = self.curr else {
            return ValueType::None;
        };
        let mut curr_t;
        let mut curr_vt;
        let mut curr_v;
        let mut curr_st;
        loop {
            curr_vt = match pending.take() {
                Some(vt) => vt,
                None => self.iterators[curr].next(),
            };
            if curr_vt == ValueType::None {
                if self.iterators[curr].err().is_some() {
                    return self.fail();
                }
                if self.heap.is_empty() {
                    self.curr = None;
                    self.cur_vt = ValueType::None;
                    self.cur_sample = None;
                    return ValueType::None;
                }
            } else {
                if curr_vt == ValueType::Float {
                    let (t, v) = self.iterators[curr].at();
                    if t == self.last_t {
                        continue;
                    }
                    curr_t = t;
                    curr_v = v;
                    curr_st = self.iterators[curr].at_st();
                } else {
                    curr_t = self.iterators[curr].at_t();
                    if curr_t == self.last_t {
                        continue;
                    }
                    curr_v = 0.0;
                    curr_st = 0;
                }
                if self.heap.is_empty() || curr_t < self.heap[0].t {
                    break;
                }
                let entry = ChainHeapEntry {
                    t: curr_t,
                    idx: curr,
                    vt: curr_vt,
                    v: curr_v,
                    st: curr_st,
                };
                if self.heap.len() == 1 {
                    let top = std::mem::replace(&mut self.heap[0], entry);
                    curr = top.idx;
                    iterator_changed = true;
                    curr_t = top.t;
                    curr_vt = top.vt;
                    curr_v = top.v;
                    curr_st = top.st;
                    if curr_t != self.last_t {
                        break;
                    }
                    continue;
                }
                self.heap_push(entry);
            }
            let top = self.heap_pop();
            curr = top.idx;
            iterator_changed = true;
            curr_t = top.t;
            curr_vt = top.vt;
            curr_v = top.v;
            curr_st = top.st;
            if curr_t != self.last_t {
                break;
            }
        }
        self.curr = Some(curr);
        self.cur_vt = curr_vt;
        self.consecutive = !iterator_changed;
        self.last_t = curr_t;
        self.cur_sample = (curr_vt == ValueType::Float).then_some((curr_t, curr_v, curr_st));
        curr_vt
    }
}

impl ChainedSampleIterator {
    fn seek_inner(
        &mut self,
        timestamp: i64,
        seek_scratch: &mut Vec<Option<(i64, ValueType, f64, i64)>>,
    ) -> ValueType {
        self.started = true;
        self.consecutive = false;

        // Snapshot the logical cursor of every source before seeking. Read-ahead may have
        // advanced the child iterator past samples that have not been emitted yet, so the
        // buffer is authoritative for the logical position.
        let n = self.iterators.len();
        seek_scratch.clear();
        seek_scratch.resize(n, None);
        for entry in &self.heap {
            seek_scratch[entry.idx] = Some((entry.t, entry.vt, entry.v, entry.st));
        }
        if let Some(curr) = self.curr {
            let (v, st) = if self.cur_vt == ValueType::Float {
                self.cur_sample.map_or((0.0, 0), |(_, v, st)| (v, st))
            } else {
                (0.0, 0)
            };
            seek_scratch[curr] = Some((self.last_t, self.cur_vt, v, st));
        }
        self.heap.clear();
        let buffered = !self.prefetch.is_empty();

        for idx in 0..n {
            if let Some((t, vt, v, st)) = seek_scratch[idx] {
                if t >= timestamp {
                    // The logical cursor is already at or past the target; re-use it and
                    // keep the unread buffer tail if the sample is still in it.
                    if buffered {
                        let slot = &mut self.prefetch[idx];
                        let in_buffer = (0..slot.len).find(|&pos| {
                            slot.buf[pos].0 == t
                                && (vt != ValueType::Float
                                    || slot.buf[pos].1.to_bits() == v.to_bits())
                        });
                        if let Some(pos) = in_buffer {
                            slot.pos = pos + 1;
                        } else {
                            slot.len = 0;
                            slot.pos = 0;
                            slot.tail_live = false;
                            slot.tail_vt = vt;
                            slot.tail_t = t;
                        }
                    }
                    self.heap_push(ChainHeapEntry { t, idx, vt, v, st });
                    continue;
                }

                // The cached cursor is behind the target. Advance within the already-read
                // buffer first; only seek the child iterator when it has no sample at or
                // after the target.
                let mut found = None;
                if buffered {
                    let slot = &mut self.prefetch[idx];
                    let mut pos = slot.pos;
                    while pos < slot.len && slot.buf[pos].0 < timestamp {
                        pos += 1;
                    }
                    slot.pos = pos;
                    if pos < slot.len {
                        let sample = slot.buf[pos];
                        let st = slot.st_buf[pos];
                        slot.pos = pos + 1;
                        found = Some((sample.0, ValueType::Float, sample.1, st));
                    } else if slot.tail_live
                        && slot.tail_vt != ValueType::None
                        && slot.tail_t >= timestamp
                    {
                        slot.tail_live = false;
                        slot.len = 0;
                        slot.pos = 0;
                        found = Some((slot.tail_t, slot.tail_vt, 0.0, 0));
                    }
                }
                if let Some((found_t, found_vt, found_v, found_st)) = found {
                    self.heap_push(ChainHeapEntry {
                        t: found_t,
                        idx,
                        vt: found_vt,
                        v: found_v,
                        st: found_st,
                    });
                    continue;
                }
            }

            if buffered {
                let slot = &mut self.prefetch[idx];
                slot.len = 0;
                slot.pos = 0;
                slot.tail_live = false;
                slot.tail_vt = ValueType::Float;
                slot.tail_t = 0;
            }
            let vt = self.iterators[idx].seek(timestamp);
            if vt == ValueType::None {
                if self.iterators[idx].err().is_some() {
                    if buffered {
                        self.prefetch[idx].err_reached = true;
                    }
                    return self.fail();
                }
                continue;
            }
            let (t, v, st) = if vt == ValueType::Float {
                let (t, v) = self.iterators[idx].at();
                (t, v, self.iterators[idx].at_st())
            } else {
                (self.iterators[idx].at_t(), 0.0, 0)
            };
            self.heap_push(ChainHeapEntry { t, idx, vt, v, st });
        }
        if self.heap.is_empty() {
            self.curr = None;
            self.cur_vt = ValueType::None;
            self.cur_sample = None;
            return ValueType::None;
        }
        let top = self.heap_pop();
        self.curr = Some(top.idx);
        self.cur_vt = top.vt;
        self.last_t = top.t;
        self.cur_sample = (top.vt == ValueType::Float).then_some((top.t, top.v, top.st));
        top.vt
    }
}

impl SeriesIterator for ChainedSampleIterator {
    fn next(&mut self) -> ValueType {
        if !self.prefetch.is_empty() {
            return self.advance_buffered(i64::MAX, CHAIN_PREFETCH_LEN);
        }
        self.advance(None)
    }

    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, ValueType::Float);
        }
        if self.iterators.len() == 1 {
            return self.next_float_batch_single(
                &mut dst[..cap],
                Some(&mut st_dst[..cap]),
                stop_after_t,
            );
        }
        if !self.allow_prefetch {
            return self.next_float_batch_unbuffered(
                &mut dst[..cap],
                Some(&mut st_dst[..cap]),
                stop_after_t,
            );
        }
        if self.prefetch.is_empty() {
            self.init_prefetch_from_live_position();
        }
        self.next_float_batch_impl(&mut dst[..cap], Some(&mut st_dst[..cap]), stop_after_t)
    }

    /// Lets the active source decode its float run up to the next timestamp held by the heap in
    /// one go; only the sample that ends the run goes through the heap logic. Equivalent to the
    /// default `next()` / `at()` loop.
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        if dst.is_empty() {
            return (0, ValueType::Float);
        }
        if self.iterators.len() == 1 {
            return self.next_float_batch_single(dst, None, stop_after_t);
        }
        if !self.allow_prefetch {
            return self.next_float_batch_unbuffered(dst, None, stop_after_t);
        }
        if self.prefetch.is_empty() {
            self.init_prefetch_from_live_position();
        }
        self.next_float_batch_impl(dst, None, stop_after_t)
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        if self.aborted {
            return ValueType::None;
        }
        if self.curr.is_some() && self.last_t >= timestamp {
            return self.cur_vt;
        }
        let mut seek_scratch = std::mem::take(&mut self.seek_scratch);
        let vt = self.seek_inner(timestamp, &mut seek_scratch);
        self.seek_scratch = seek_scratch;
        vt
    }

    fn at(&self) -> (i64, f64) {
        if self.cur_vt == ValueType::Float {
            if let Some((t, v, _)) = self.cur_sample {
                return (t, v);
            }
        }
        self.curr.map_or((0, 0.0), |curr| self.iterators[curr].at())
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        let Some(curr) = self.curr else {
            return (0, Default::default());
        };
        let (t, mut histogram) = self.iterators[curr].at_histogram();
        self.downgrade_counter_reset_hint(&mut histogram.counter_reset_hint);
        (t, histogram)
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        let Some(curr) = self.curr else {
            return (0, Default::default());
        };
        let (t, mut histogram) = if self.cur_vt == ValueType::Histogram {
            let (t, histogram) = self.iterators[curr].at_histogram();
            (t, prom_histogram_to_float(&histogram))
        } else {
            self.iterators[curr].at_float_histogram()
        };
        self.downgrade_counter_reset_hint(&mut histogram.counter_reset_hint);
        (t, histogram)
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        let mut fh = mimir_tsdb::chunkenc::FloatHistogram::default();
        let t = self.at_tsdb_float_histogram_into(&mut fh);
        (t, fh)
    }

    fn at_tsdb_float_histogram_into(&self, dst: &mut mimir_tsdb::chunkenc::FloatHistogram) -> i64 {
        let Some(curr) = self.curr else {
            *dst = mimir_tsdb::chunkenc::FloatHistogram::default();
            return 0;
        };
        let t = self.iterators[curr].at_tsdb_float_histogram_into(dst);
        self.downgrade_tsdb_counter_reset_hint(&mut dst.counter_reset_hint);
        t
    }

    fn at_t(&self) -> i64 {
        if self.cur_vt == ValueType::Float {
            if let Some((t, _, _)) = self.cur_sample {
                return t;
            }
        }
        self.curr.map_or(0, |curr| self.iterators[curr].at_t())
    }

    fn at_st(&self) -> i64 {
        if self.cur_vt == ValueType::Float {
            if let Some((_, _, st)) = self.cur_sample {
                return st;
            }
        }
        self.curr.map_or(0, |curr| self.iterators[curr].at_st())
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        let mut errs = Vec::new();
        for (idx, iter) in self.iterators.iter().enumerate() {
            // Read-ahead can observe a source error before the logical cursor reaches it;
            // Go's chain reports an error once the iteration reached that child.
            if !self.prefetch.is_empty()
                && idx < self.prefetch.len()
                && !self.prefetch[idx].err_reached
            {
                continue;
            }
            if let Some(err) = iter.err() {
                errs.push(err);
            }
        }
        if errs.is_empty() {
            None
        } else if errs.len() == 1 {
            errs.pop()
        } else {
            Some(mimir_storage::series::StorageError::msg(
                errs.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("\n"),
            ))
        }
    }
}

#[cfg(test)]
/// Exact port of Go Prometheus `storage.ChainedSeriesMerge` (`chainSampleIterator` +
/// `samplesIteratorHeap` in `prometheus/storage/merge.go:571-721`): compares timestamps
/// only, keeps a single reusable cursor min-heap (zero per-sample allocations), and clears
/// counter-reset hints whenever the active iterator changed since the previous sample.
fn merge_chained_samples(sources: &[Vec<BufferedSample>]) -> Vec<BufferedSample> {
    if sources.len() <= 1 {
        return sources.first().cloned().unwrap_or_default();
    }

    #[derive(Clone, Copy)]
    struct Cursor {
        src: usize,
        /// Next unread index in `sources[src]`; `0` means not yet advanced, `k > 0` means
        /// currently positioned at `sources[src][k - 1]`.
        next_pos: usize,
    }

    impl Cursor {
        fn advance(&mut self, sources: &[Vec<BufferedSample>]) -> bool {
            if self.next_pos < sources[self.src].len() {
                self.next_pos += 1;
                true
            } else {
                false
            }
        }

        fn current<'a>(&self, sources: &'a [Vec<BufferedSample>]) -> &'a BufferedSample {
            &sources[self.src][self.next_pos - 1]
        }

        fn t(&self, sources: &[Vec<BufferedSample>]) -> i64 {
            self.current(sources).t()
        }
    }

    // Exact Go `container/heap` Push/Pop with `Less(i, j) = h[i].AtT() < h[j].AtT()`.
    fn heap_push(h: &mut Vec<Cursor>, item: Cursor, sources: &[Vec<BufferedSample>]) {
        h.push(item);
        let mut j = h.len() - 1;
        while j > 0 {
            let i = (j - 1) / 2;
            if h[j].t(sources) >= h[i].t(sources) {
                break;
            }
            h.swap(i, j);
            j = i;
        }
    }

    fn heap_pop(h: &mut Vec<Cursor>, sources: &[Vec<BufferedSample>]) -> Cursor {
        let last = h.len() - 1;
        h.swap(0, last);
        let popped = h.pop().expect("non-empty heap");
        let n = h.len();
        let mut i = 0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && h[j2].t(sources) < h[j1].t(sources) {
                j = j2;
            }
            if h[j].t(sources) >= h[i].t(sources) {
                break;
            }
            h.swap(i, j);
            i = j;
        }
        popped
    }

    let total_cap: usize = sources.iter().map(Vec::len).sum();
    let mut out: Vec<BufferedSample> = Vec::with_capacity(total_cap);
    let mut heap: Vec<Cursor> = Vec::with_capacity(sources.len());
    let mut curr = Cursor {
        src: 0,
        next_pos: 0,
    };
    for src in 1..sources.len() {
        let mut c = Cursor { src, next_pos: 0 };
        if c.advance(sources) {
            heap_push(&mut heap, c, sources);
        }
    }

    let mut last_t = i64::MIN;
    let mut first_step = true;
    loop {
        let mut iterator_changed = first_step;
        first_step = false;
        let curr_t = loop {
            if !curr.advance(sources) {
                if heap.is_empty() {
                    return out;
                }
            } else {
                let t = curr.t(sources);
                if t == last_t {
                    continue;
                }
                if heap.is_empty() {
                    break t;
                }
                let next_t = heap[0].t(sources);
                if t < next_t {
                    break t;
                }
                heap_push(&mut heap, curr, sources);
            }
            curr = heap_pop(&mut heap, sources);
            iterator_changed = true;
            let t = curr.t(sources);
            if t != last_t {
                break t;
            }
        };

        let consecutive = !iterator_changed;
        let mut chosen = curr.current(sources).clone();
        if !consecutive {
            chosen.reset_counter_reset_hint_on_switch();
        }
        last_t = curr_t;
        out.push(chosen);
    }
}

pub struct MergedSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<mimir_storage::series::StorageError>,
    warnings: Annotations,
}

impl MergedSeriesSet {
    pub fn new(mut sets: Vec<Box<dyn SeriesSet>>, warnings: Annotations) -> Self {
        let mut err = None;
        let mut merged_warnings = warnings;
        let mut per_set: Vec<Vec<CachedSeries>> = Vec::with_capacity(sets.len());
        let mut all_sorted = true;
        for set in &mut sets {
            let mut entries: Vec<CachedSeries> = Vec::new();
            while set.next() {
                if let Some(series) = set.at() {
                    let labels = series.labels();
                    if entries
                        .last()
                        .is_some_and(|previous| labels < previous.labels)
                    {
                        all_sorted = false;
                    }
                    entries.push(CachedSeries { labels, series });
                }
            }
            if err.is_none() {
                err = set.err();
            }
            merged_warnings.merge(&set.warnings());
            per_set.push(entries);
        }
        let series = if all_sorted {
            merge_sorted_series(per_set)
        } else {
            merge_unsorted_series(per_set)
        };
        Self {
            series,
            index: -1,
            err,
            warnings: merged_warnings,
        }
    }
}

/// A series whose labels were read exactly once while draining its source set.
struct CachedSeries {
    labels: Labels,
    series: Arc<dyn Series>,
}

struct SeriesHeapEntry {
    labels: Labels,
    set_idx: usize,
    series: Arc<dyn Series>,
}

#[inline]
fn series_heap_entry_less(a: &SeriesHeapEntry, b: &SeriesHeapEntry) -> bool {
    match a.labels.cmp(&b.labels) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => a.set_idx < b.set_idx,
    }
}

fn series_heap_push(heap: &mut Vec<SeriesHeapEntry>, entry: SeriesHeapEntry) {
    heap.push(entry);
    let mut j = heap.len() - 1;
    while j > 0 {
        let i = (j - 1) / 2;
        if !series_heap_entry_less(&heap[j], &heap[i]) {
            break;
        }
        heap.swap(i, j);
        j = i;
    }
}

fn series_heap_pop(heap: &mut Vec<SeriesHeapEntry>) -> SeriesHeapEntry {
    let last = heap.len() - 1;
    heap.swap(0, last);
    let popped = heap.pop().expect("non-empty heap");
    let n = heap.len();
    let mut i = 0;
    loop {
        let j1 = 2 * i + 1;
        if j1 >= n {
            break;
        }
        let mut j = j1;
        let j2 = j1 + 1;
        if j2 < n && series_heap_entry_less(&heap[j2], &heap[j1]) {
            j = j2;
        }
        if !series_heap_entry_less(&heap[j], &heap[i]) {
            break;
        }
        heap.swap(i, j);
        i = j;
    }
    popped
}

/// K-way merge over per-set vectors that are each sorted by labels. Ties are ordered by
/// input set index, matching the stable label sort this replaces.
fn merge_sorted_series(per_set: Vec<Vec<CachedSeries>>) -> Vec<Arc<dyn Series>> {
    let mut out = Vec::new();
    let mut sets: Vec<std::vec::IntoIter<CachedSeries>> =
        per_set.into_iter().map(Vec::into_iter).collect();
    if sets.len() == 1 {
        let entries = sets.pop().expect("one set");
        let mut group: Vec<Arc<dyn Series>> = Vec::new();
        let mut group_labels: Option<Labels> = None;
        for entry in entries {
            if let Some(current) = &group_labels {
                if entry.labels != *current {
                    out.push(merge_group(
                        group_labels.take().expect("group labels present"),
                        std::mem::take(&mut group),
                    ));
                }
            }
            if group.is_empty() {
                group_labels = Some(entry.labels);
            }
            group.push(entry.series);
        }
        if let Some(labels) = group_labels {
            out.push(merge_group(labels, group));
        }
        return out;
    }

    let mut heap: Vec<SeriesHeapEntry> = Vec::with_capacity(sets.len());
    for (set_idx, entries) in sets.iter_mut().enumerate() {
        if let Some(entry) = entries.next() {
            series_heap_push(
                &mut heap,
                SeriesHeapEntry {
                    labels: entry.labels,
                    set_idx,
                    series: entry.series,
                },
            );
        }
    }
    while !heap.is_empty() {
        let first = series_heap_pop(&mut heap);
        let set_idx = first.set_idx;
        let group_labels = first.labels;
        let mut group = vec![first.series];
        if let Some(entry) = sets[set_idx].next() {
            series_heap_push(
                &mut heap,
                SeriesHeapEntry {
                    labels: entry.labels,
                    set_idx,
                    series: entry.series,
                },
            );
        }
        while !heap.is_empty() && heap[0].labels == group_labels {
            let entry = series_heap_pop(&mut heap);
            let next_set_idx = entry.set_idx;
            group.push(entry.series);
            if let Some(next) = sets[next_set_idx].next() {
                series_heap_push(
                    &mut heap,
                    SeriesHeapEntry {
                        labels: next.labels,
                        set_idx: next_set_idx,
                        series: next.series,
                    },
                );
            }
        }
        out.push(merge_group(group_labels, group));
    }
    out
}

/// Fallback for an input set that is not sorted by labels. The flattened order plus the
/// explicit key reproduces the old stable label sort exactly.
fn merge_unsorted_series(per_set: Vec<Vec<CachedSeries>>) -> Vec<Arc<dyn Series>> {
    let total: usize = per_set.iter().map(Vec::len).sum();
    let mut all: Vec<(usize, usize, CachedSeries)> = Vec::with_capacity(total);
    for (set_idx, entries) in per_set.into_iter().enumerate() {
        for (seq, entry) in entries.into_iter().enumerate() {
            all.push((set_idx, seq, entry));
        }
    }
    all.sort_by(|a, b| {
        a.2.labels
            .cmp(&b.2.labels)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1))
    });
    let mut out = Vec::new();
    let mut group: Vec<Arc<dyn Series>> = Vec::new();
    let mut group_labels: Option<Labels> = None;
    for (_, _, entry) in all {
        if let Some(current) = &group_labels {
            if entry.labels != *current {
                out.push(merge_group(
                    group_labels.take().expect("group labels present"),
                    std::mem::take(&mut group),
                ));
            }
        }
        if group.is_empty() {
            group_labels = Some(entry.labels);
        }
        group.push(entry.series);
    }
    if let Some(labels) = group_labels {
        out.push(merge_group(labels, group));
    }
    out
}

fn merge_group(labels: Labels, group: Vec<Arc<dyn Series>>) -> Arc<dyn Series> {
    if group.len() == 1 {
        return group.into_iter().next().unwrap_or_else(|| {
            Arc::new(BufferedSeries {
                labels: Labels::empty(),
                chunks: Vec::new(),
                stream_reader: None,
                query_limiter: None,
                stats: None,
                series_index: 0,
                accounted: Arc::new([std::sync::atomic::AtomicBool::new(false)]),
            })
        });
    }
    Arc::new(ChainedSeries {
        labels,
        sources: group,
    })
}

impl SeriesSet for MergedSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone()
    }
    fn warnings(&self) -> Annotations {
        self.warnings.clone()
    }
}

pub(crate) fn search_params_to_streaming_params(
    params: Option<&SearchParams>,
) -> Option<crate::streaminglabelvalues::params::Params> {
    use crate::streaminglabelvalues::params::{FuzzAlg, Params};
    use mimir_storage::lazyquery::SearchFuzzAlg;

    params.map(|params| Params {
        Terms: params.terms.clone(),
        CaseSensitive: params.case_sensitive,
        FuzzAlg: match params.fuzz_alg {
            SearchFuzzAlg::Subsequence => FuzzAlg::Subsequence,
            SearchFuzzAlg::JaroWinkler => FuzzAlg::JaroWinkler,
            SearchFuzzAlg::SubstringLeft => FuzzAlg::SubstringLeft,
            SearchFuzzAlg::Substring => FuzzAlg::Substring,
        },
        FuzzThreshold: params.fuzz_threshold,
    })
}

fn search_hints_ordering(hints: Option<&SearchHints>) -> crate::search_handler::SearchOrdering {
    use crate::search_handler::SearchOrdering as LocalOrdering;
    use mimir_storage::lazyquery::SearchOrdering;

    match hints.map(|hints| hints.order_by).unwrap_or_default() {
        SearchOrdering::ValueAsc => LocalOrdering::ValueAsc,
        SearchOrdering::ValueDesc => LocalOrdering::ValueDesc,
        SearchOrdering::ScoreDesc => LocalOrdering::ScoreDesc,
    }
}

struct SearchSourceResult {
    sources: Vec<Box<dyn SearchResultSet>>,
    queried_blocks: Vec<Ulid>,
}

struct SearchStreamResult {
    stream: Mutex<Box<dyn SearchStream>>,
    cancel: crate::block_streaming::StreamContext,
    header_warnings: Vec<String>,
    state: Mutex<SearchStreamState>,
}

#[derive(Default)]
struct SearchStreamState {
    current: Option<mimir_storage::lazyquery::SearchResult>,
    pending: std::collections::VecDeque<mimir_storage::lazyquery::SearchResult>,
    warnings: Vec<String>,
    err: Option<mimir_storage::series::StorageError>,
    done: bool,
}

impl SearchStreamResult {
    fn new(
        stream: Box<dyn SearchStream>,
        header_warnings: Vec<String>,
        cancel: crate::block_streaming::StreamContext,
    ) -> Box<Self> {
        Box::new(Self {
            stream: Mutex::new(stream),
            cancel,
            header_warnings,
            state: Mutex::new(SearchStreamState::default()),
        })
    }
}

impl SearchResultSet for SearchStreamResult {
    fn next(&self) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.done {
            return false;
        }
        if let Some(result) = state.pending.pop_front() {
            state.current = Some(result);
            return true;
        }
        loop {
            let batch = {
                let mut stream = self.stream.lock().unwrap_or_else(|e| e.into_inner());
                match stream.recv_with_cancel(&self.cancel) {
                    Ok(Some(batch)) => batch,
                    Ok(None) => {
                        state.done = true;
                        return false;
                    }
                    Err(err) => {
                        state.err = Some(mimir_storage::series::StorageError::new(err));
                        state.done = true;
                        return false;
                    }
                }
            };
            state.warnings.extend(batch.warnings.iter().cloned());
            state.pending.extend(batch.results.iter().map(|result| {
                mimir_storage::lazyquery::SearchResult {
                    value: result.value.clone(),
                    score: result.score,
                    metadata: None,
                }
            }));
            if let Some(result) = state.pending.pop_front() {
                state.current = Some(result);
                return true;
            }
        }
    }

    fn at(&self) -> mimir_storage::lazyquery::SearchResult {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.current.clone())
            .unwrap_or_default()
    }

    fn warnings(&self) -> Annotations {
        let mut warnings = Annotations::new();
        for warning in &self.header_warnings {
            warnings.add(warning);
        }
        if let Ok(state) = self.state.lock() {
            for warning in &state.warnings {
                warnings.add(warning);
            }
        }
        warnings
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.state.lock().ok().and_then(|state| state.err.clone())
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        let mut stream = self.stream.lock().unwrap_or_else(|e| e.into_inner());
        stream
            .close()
            .map_err(mimir_storage::series::StorageError::new)
    }
}

impl Drop for SearchStreamResult {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn search_min_time(
    min_t: i64,
    max_t: i64,
    limits: &Arc<dyn BlocksStoreLimitsProvider>,
    tenant_id: &str,
) -> i64 {
    let max_query_length = limits.max_labels_query_length(tenant_id);
    if max_query_length.is_zero() {
        min_t
    } else {
        clamp_to_max_label_query_length(
            min_t,
            max_t,
            now_ms(),
            max_query_length.as_millis().min(i64::MAX as u128) as i64,
        )
    }
}

fn merge_search_sources(
    sources: Vec<Box<dyn SearchResultSet>>,
    hints: Option<&SearchHints>,
) -> Box<dyn SearchResultSet> {
    if sources.is_empty() {
        return new_empty_search_result_set();
    }
    let mut merged: BTreeMap<String, mimir_storage::lazyquery::SearchResult> = BTreeMap::new();
    let mut warnings = Annotations::new();
    let mut errors: Vec<mimir_storage::series::StorageError> = Vec::new();
    for source in &sources {
        while source.next() {
            let result = source.at();
            match merged.get(&result.value) {
                Some(existing) if existing.score >= result.score => {}
                _ => {
                    merged.insert(result.value.clone(), result);
                }
            }
        }
        warnings.merge(&source.warnings());
        if let Some(err) = source.err() {
            errors.push(err);
        }
        let _ = source.close();
    }

    let order = hints.map(|h| h.order_by).unwrap_or_default();
    let limit = hints.map(|h| h.limit).unwrap_or(0);
    let mut values: Vec<_> = merged.into_values().collect();
    match order {
        mimir_storage::lazyquery::SearchOrdering::ValueAsc => {
            values.sort_by(|a, b| a.value.cmp(&b.value));
        }
        mimir_storage::lazyquery::SearchOrdering::ValueDesc => {
            values.sort_by(|a, b| b.value.cmp(&a.value));
        }
        mimir_storage::lazyquery::SearchOrdering::ScoreDesc => {
            values.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.value.cmp(&b.value))
            });
        }
    }
    if limit > 0 {
        values.truncate(limit);
    }
    let err = match errors.len() {
        0 => None,
        1 => errors.pop(),
        _ => Some(mimir_storage::series::StorageError::new(JoinedError(
            errors
                .into_iter()
                .map(mimir_storage::series::StorageError::into_arc)
                .collect(),
        ))),
    };
    Box::new(mimir_storage::lazyquery::VecSearchResultSet::new(
        values, warnings, err,
    ))
}

struct LabelsResult {
    sets: Vec<Vec<String>>,
    queried_blocks: Vec<Ulid>,
    warnings: Annotations,
}

struct SeriesResult {
    sets: Vec<Box<dyn SeriesSet>>,
    queried_blocks: Vec<Ulid>,
    warnings: Annotations,
    stream_readers: Vec<Arc<StoreGatewayStreamReader>>,
    chunk_estimates: Vec<usize>,
    chunks_received: usize,
    chunks_received_at_error: usize,
}

impl BlocksStoreQuerier {
    pub fn select(
        &self,
        ctx: &BlocksStoreQueryContext,
        hints: Option<&SelectHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        let tenant_id = match ctx.tenant_id() {
            Ok(tenant_id) => tenant_id.to_string(),
            Err(err) => {
                return Box::new(ErrorSeriesSet::new(
                    mimir_storage::series::StorageError::new(err),
                ))
            }
        };
        let shard = match shard_from_matchers(matchers) {
            Ok(shard) => shard.map(|(shard, _)| shard),
            Err(err) => {
                return Box::new(ErrorSeriesSet::new(
                    mimir_storage::series::StorageError::new(err),
                ))
            }
        };
        let converted = convert_matchers_to_label_matcher(matchers);
        let min_t = hints.map_or(self.min_t, |hints| hints.start);
        let max_t = hints.map_or(self.max_t, |hints| hints.end);
        let targets = self.target_compartments(&tenant_id, matchers);
        let mut result = SeriesResult {
            sets: Vec::new(),
            queried_blocks: Vec::new(),
            warnings: Annotations::new(),
            stream_readers: Vec::new(),
            chunk_estimates: Vec::new(),
            chunks_received: 0,
            chunks_received_at_error: 0,
        };
        let mut query_fn = |ctx: &BlocksStoreQueryContext,
                            clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
                            min_t: i64,
                            max_t: i64,
                            index_meta: Option<&Metadata>| {
            let fetched = self.fetch_series_from_stores(
                ctx, hints, clients, min_t, max_t, &tenant_id, &converted, index_meta,
            )?;
            let compartment_blocks = fetched.queried_blocks.clone();
            result.sets.extend(fetched.sets);
            result.queried_blocks.extend(fetched.queried_blocks);
            result.warnings.merge(&fetched.warnings);
            result.stream_readers.extend(fetched.stream_readers);
            result.chunk_estimates.extend(fetched.chunk_estimates);
            result.chunks_received += fetched.chunks_received;
            result.chunks_received_at_error += fetched.chunks_received_at_error;
            Ok(compartment_blocks)
        };
        if let Err(err) = self.query_compartments_with_consistency_check(
            ctx,
            &targets,
            min_t,
            max_t,
            &tenant_id,
            shard.as_ref(),
            &mut query_fn,
        ) {
            for reader in &result.stream_readers {
                reader.abort();
            }
            return Box::new(ErrorSeriesSet::new(
                mimir_storage::series::StorageError::new(err),
            ));
        }
        if let Err(err) = self.start_buffering_readers(&result.stream_readers) {
            return Box::new(ErrorSeriesSet::new(
                mimir_storage::series::StorageError::new(err),
            ));
        }
        for reader in &result.stream_readers {
            let est = reader.estimate_chunk_count();
            if let Err(err) = ctx.query_limiter.add_estimated_chunks(est) {
                self.close_shared();
                return Box::new(ErrorSeriesSet::new(
                    mimir_storage::series::StorageError::new(err),
                ));
            }
        }
        for estimate in &result.chunk_estimates {
            if let Err(err) = ctx.query_limiter.add_estimated_chunks(*estimate) {
                self.close_shared();
                return Box::new(ErrorSeriesSet::new(
                    mimir_storage::series::StorageError::new(err),
                ));
            }
        }
        if result.chunks_received > 0 {
            self.metrics
                .chunks_total
                .inc_by(result.chunks_received as f64);
        }
        let mut all = result.sets;
        all.push(Box::new(EmptySeriesSet));
        Box::new(MergedSeriesSet::new(all, result.warnings))
    }

    pub fn label_names(
        &self,
        ctx: &BlocksStoreQueryContext,
        hints_limit: usize,
        matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), QueryError> {
        let tenant_id = ctx.tenant_id()?.to_string();
        let max_query_length = self.limits.max_labels_query_length(&tenant_id);
        let min_t = if max_query_length.is_zero() {
            self.min_t
        } else {
            clamp_to_max_label_query_length(
                self.min_t,
                self.max_t,
                now_ms(),
                max_query_length.as_millis().min(i64::MAX as u128) as i64,
            )
        };
        let converted = convert_matchers_to_label_matcher(matchers);
        let targets = self.target_compartments(&tenant_id, matchers);
        let mut sets = Vec::new();
        let mut warnings = Annotations::new();
        let mut query_fn = |ctx: &BlocksStoreQueryContext,
                            clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
                            min_t: i64,
                            max_t: i64,
                            index_meta: Option<&Metadata>| {
            let result = self.fetch_label_names_from_store(
                ctx,
                clients,
                min_t,
                max_t,
                &tenant_id,
                hints_limit,
                &converted,
                index_meta,
            )?;
            sets.extend(result.sets);
            warnings.merge(&result.warnings);
            Ok(result.queried_blocks)
        };
        self.query_compartments_with_consistency_check(
            ctx,
            &targets,
            min_t,
            self.max_t,
            &tenant_id,
            None,
            &mut query_fn,
        )?;
        let refs = sets.iter().map(Vec::as_slice).collect::<Vec<_>>();
        Ok((merge_slices(&refs).unwrap_or_default(), warnings))
    }

    pub fn label_values(
        &self,
        ctx: &BlocksStoreQueryContext,
        name: &str,
        hints_limit: usize,
        matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), QueryError> {
        let tenant_id = ctx.tenant_id()?.to_string();
        let max_query_length = self.limits.max_labels_query_length(&tenant_id);
        let min_t = if max_query_length.is_zero() {
            self.min_t
        } else {
            clamp_to_max_label_query_length(
                self.min_t,
                self.max_t,
                now_ms(),
                max_query_length.as_millis().min(i64::MAX as u128) as i64,
            )
        };
        let converted = convert_matchers_to_label_matcher(matchers);
        let targets = self.target_compartments(&tenant_id, matchers);
        let mut sets = Vec::new();
        let mut warnings = Annotations::new();
        let mut query_fn = |ctx: &BlocksStoreQueryContext,
                            clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
                            min_t: i64,
                            max_t: i64,
                            index_meta: Option<&Metadata>| {
            let result = self.fetch_label_values_from_store(
                ctx,
                clients,
                name,
                min_t,
                max_t,
                &tenant_id,
                hints_limit,
                &converted,
                index_meta,
            )?;
            sets.extend(result.sets);
            warnings.merge(&result.warnings);
            Ok(result.queried_blocks)
        };
        self.query_compartments_with_consistency_check(
            ctx,
            &targets,
            min_t,
            self.max_t,
            &tenant_id,
            None,
            &mut query_fn,
        )?;
        let refs = sets.iter().map(Vec::as_slice).collect::<Vec<_>>();
        Ok((merge_slices(&refs).unwrap_or_default(), warnings))
    }

    pub fn search_label_names(
        &self,
        ctx: &BlocksStoreQueryContext,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SearchResultSet> {
        let Some(tenant_id) = ctx.tenant_id.clone() else {
            return new_err_search_result_set(mimir_storage::series::StorageError::new(
                mimir_common::tenant::TenantError::NoOrgID,
            ));
        };
        let min_t = search_min_time(self.min_t, self.max_t, &self.limits, &tenant_id);
        let targets = self.target_compartments(&tenant_id, matchers);
        let converted = convert_matchers_to_label_matcher(matchers);
        let mut sources: Vec<Box<dyn SearchResultSet>> = Vec::new();
        let mut query_fn = |ctx: &BlocksStoreQueryContext,
                            clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
                            min_t: i64,
                            max_t: i64,
                            index_meta: Option<&Metadata>| {
            let result = self.fetch_search_label_names_from_store(
                ctx, &tenant_id, clients, min_t, max_t, params, hints, &converted, index_meta,
            )?;
            sources.extend(result.sources);
            Ok(result.queried_blocks)
        };
        if let Err(err) = self.query_compartments_with_consistency_check(
            ctx,
            &targets,
            min_t,
            self.max_t,
            &tenant_id,
            None,
            &mut query_fn,
        ) {
            for source in &sources {
                let _ = source.close();
            }
            return new_err_search_result_set(mimir_storage::series::StorageError::new(err));
        }
        merge_search_sources(sources, hints)
    }

    pub fn search_label_values(
        &self,
        ctx: &BlocksStoreQueryContext,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SearchResultSet> {
        let Some(tenant_id) = ctx.tenant_id.clone() else {
            return new_err_search_result_set(mimir_storage::series::StorageError::new(
                mimir_common::tenant::TenantError::NoOrgID,
            ));
        };
        let min_t = search_min_time(self.min_t, self.max_t, &self.limits, &tenant_id);
        let targets = self.target_compartments(&tenant_id, matchers);
        let converted = convert_matchers_to_label_matcher(matchers);
        let mut sources: Vec<Box<dyn SearchResultSet>> = Vec::new();
        let mut query_fn = |ctx: &BlocksStoreQueryContext,
                            clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
                            min_t: i64,
                            max_t: i64,
                            index_meta: Option<&Metadata>| {
            let result = self.fetch_search_label_values_from_store(
                ctx, &tenant_id, clients, name, min_t, max_t, params, hints, &converted, index_meta,
            )?;
            sources.extend(result.sources);
            Ok(result.queried_blocks)
        };
        if let Err(err) = self.query_compartments_with_consistency_check(
            ctx,
            &targets,
            min_t,
            self.max_t,
            &tenant_id,
            None,
            &mut query_fn,
        ) {
            for source in &sources {
                let _ = source.close();
            }
            return new_err_search_result_set(mimir_storage::series::StorageError::new(err));
        }
        merge_search_sources(sources, hints)
    }

    fn fetch_search_label_names_from_store(
        &self,
        ctx: &BlocksStoreQueryContext,
        tenant_id: &str,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        min_t: i64,
        max_t: i64,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<SearchSourceResult, QueryError> {
        let mut result = SearchSourceResult {
            sources: Vec::new(),
            queried_blocks: Vec::new(),
        };
        for (client, partitions) in clients {
            for block_ids in partitions {
                let request = build_search_label_names_request(
                    min_t,
                    max_t,
                    &convert_ulids_to_string(block_ids),
                    search_params_to_streaming_params(params).as_ref(),
                    Some(search_hints_ordering(hints)),
                    hints.map(|h| h.limit as i64).unwrap_or(0),
                    matchers.to_vec(),
                )
                .map_err(QueryError::new)?;
                let mut stream = match client.search_label_names(
                    request,
                    store_gateway_request_context(ctx, tenant_id, index_meta),
                ) {
                    Ok(stream) => stream,
                    Err(err) if should_retry(&err) => continue,
                    Err(err) => return Err(err),
                };
                let header =
                    read_search_header(stream.recv_with_cancel(&ctx.cancellation)?.as_ref())
                        .map_err(QueryError::new)?;
                result.queried_blocks.extend(
                    header
                        .queried_blocks
                        .iter()
                        .filter_map(|id| Ulid::from_string(id).ok()),
                );
                result.sources.push(SearchStreamResult::new(
                    stream,
                    header.warnings,
                    ctx.cancellation.clone(),
                ));
            }
        }
        Ok(result)
    }

    fn fetch_search_label_values_from_store(
        &self,
        ctx: &BlocksStoreQueryContext,
        tenant_id: &str,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        name: &str,
        min_t: i64,
        max_t: i64,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<SearchSourceResult, QueryError> {
        let mut result = SearchSourceResult {
            sources: Vec::new(),
            queried_blocks: Vec::new(),
        };
        for (client, partitions) in clients {
            for block_ids in partitions {
                let request = build_search_label_values_request(
                    min_t,
                    max_t,
                    name,
                    &convert_ulids_to_string(block_ids),
                    search_params_to_streaming_params(params).as_ref(),
                    Some(search_hints_ordering(hints)),
                    hints.map(|h| h.limit as i64).unwrap_or(0),
                    matchers.to_vec(),
                )
                .map_err(QueryError::new)?;
                let mut stream = match client.search_label_values(
                    request,
                    store_gateway_request_context(ctx, tenant_id, index_meta),
                ) {
                    Ok(stream) => stream,
                    Err(err) if should_retry(&err) => continue,
                    Err(err) => return Err(err),
                };
                let header =
                    read_search_header(stream.recv_with_cancel(&ctx.cancellation)?.as_ref())
                        .map_err(QueryError::new)?;
                result.queried_blocks.extend(
                    header
                        .queried_blocks
                        .iter()
                        .filter_map(|id| Ulid::from_string(id).ok()),
                );
                result.sources.push(SearchStreamResult::new(
                    stream,
                    header.warnings,
                    ctx.cancellation.clone(),
                ));
            }
        }
        Ok(result)
    }

    fn fetch_label_names_from_store(
        &self,
        ctx: &BlocksStoreQueryContext,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        limit: usize,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<LabelsResult, QueryError> {
        let tasks = flatten_store_tasks(clients);
        if tasks.len() <= 1 {
            let outs: Vec<Result<LabelsResult, QueryError>> = tasks
                .iter()
                .map(|(client, block_ids)| {
                    run_label_names_task(
                        ctx, client, block_ids, min_t, max_t, tenant_id, limit, matchers,
                        index_meta,
                    )
                })
                .collect();
            let first_failed = outs.iter().position(Result::is_err);
            return merge_labels_results(outs, first_failed);
        }
        let owned_tasks = flatten_store_tasks_owned(clients);
        let tenant_id = tenant_id.to_string();
        let matchers = matchers.to_vec();
        let index_meta = index_meta.cloned();
        let (outs, first_failed) = run_store_tasks(
            ctx,
            owned_tasks,
            |out: &Result<LabelsResult, QueryError>| out.as_ref().err().map(ToString::to_string),
            move |ctx, client, block_ids| {
                run_label_names_task(
                    ctx,
                    client,
                    block_ids,
                    min_t,
                    max_t,
                    &tenant_id,
                    limit,
                    &matchers,
                    index_meta.as_ref(),
                )
            },
        );
        merge_labels_results(outs, first_failed)
    }

    fn fetch_label_values_from_store(
        &self,
        ctx: &BlocksStoreQueryContext,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        name: &str,
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        limit: usize,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<LabelsResult, QueryError> {
        let tasks = flatten_store_tasks(clients);
        if tasks.len() <= 1 {
            let outs: Vec<Result<LabelsResult, QueryError>> = tasks
                .iter()
                .map(|(client, block_ids)| {
                    run_label_values_task(
                        ctx, client, block_ids, name, min_t, max_t, tenant_id, limit, matchers,
                        index_meta,
                    )
                })
                .collect();
            let first_failed = outs.iter().position(Result::is_err);
            return merge_labels_results(outs, first_failed);
        }
        let owned_tasks = flatten_store_tasks_owned(clients);
        let name = name.to_string();
        let tenant_id = tenant_id.to_string();
        let matchers = matchers.to_vec();
        let index_meta = index_meta.cloned();
        let (outs, first_failed) = run_store_tasks(
            ctx,
            owned_tasks,
            |out: &Result<LabelsResult, QueryError>| out.as_ref().err().map(ToString::to_string),
            move |ctx, client, block_ids| {
                run_label_values_task(
                    ctx,
                    client,
                    block_ids,
                    &name,
                    min_t,
                    max_t,
                    &tenant_id,
                    limit,
                    &matchers,
                    index_meta.as_ref(),
                )
            },
        );
        merge_labels_results(outs, first_failed)
    }
}

impl BlocksStoreQuerier {
    fn fetch_series_from_stores(
        &self,
        ctx: &BlocksStoreQueryContext,
        hints: Option<&SelectHints>,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<SeriesResult, QueryError> {
        let mut result = SeriesResult {
            sets: Vec::new(),
            queried_blocks: Vec::new(),
            warnings: Annotations::new(),
            stream_readers: Vec::new(),
            chunk_estimates: Vec::new(),
            chunks_received: 0,
            chunks_received_at_error: 0,
        };
        let outcome = self.fetch_series_from_stores_into(
            &mut result,
            ctx,
            hints,
            clients,
            min_t,
            max_t,
            tenant_id,
            matchers,
            index_meta,
        );
        if let Err(err) = outcome {
            for reader in &result.stream_readers {
                reader.abort();
            }
            return Err(err);
        }
        Ok(result)
    }

    fn fetch_series_from_stores_into(
        &self,
        result: &mut SeriesResult,
        ctx: &BlocksStoreQueryContext,
        hints: Option<&SelectHints>,
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
        min_t: i64,
        max_t: i64,
        tenant_id: &str,
        matchers: &[LabelMatcher],
        index_meta: Option<&Metadata>,
    ) -> Result<(), QueryError> {
        let skip_chunks = hints.is_some_and(|hints| hints.func == "series");
        let tasks = flatten_store_tasks(clients);
        let (mut outs, first_failed) = if tasks.len() <= 1 {
            let params = SeriesTaskParams {
                hints,
                min_t,
                max_t,
                tenant_id,
                matchers,
                index_meta,
                skip_chunks,
                streaming_chunks_batch_size: self.streaming_chunks_batch_size,
                streaming_metrics: &self.metrics.streaming,
            };
            let outs: Vec<SeriesTaskOut> = tasks
                .iter()
                .map(|(client, block_ids)| {
                    let mut result = SeriesResult {
                        sets: Vec::new(),
                        queried_blocks: Vec::new(),
                        warnings: Annotations::new(),
                        stream_readers: Vec::new(),
                        chunk_estimates: Vec::new(),
                        chunks_received: 0,
                        chunks_received_at_error: 0,
                    };
                    let err = fetch_series_task(&mut result, ctx, client, block_ids, &params).err();
                    SeriesTaskOut { result, err }
                })
                .collect();
            let first_failed = outs.iter().position(|out| out.err.is_some());
            (outs, first_failed)
        } else {
            let owned_tasks = flatten_store_tasks_owned(clients);
            let hints = hints.cloned();
            let tenant_id = tenant_id.to_string();
            let matchers = matchers.to_vec();
            let index_meta = index_meta.cloned();
            let streaming_chunks_batch_size = self.streaming_chunks_batch_size;
            let streaming_metrics = Arc::clone(&self.metrics.streaming);
            run_store_tasks(
                ctx,
                owned_tasks,
                |out: &SeriesTaskOut| out.err.as_ref().map(ToString::to_string),
                move |ctx, client, block_ids| {
                    let params = SeriesTaskParams {
                        hints: hints.as_ref(),
                        min_t,
                        max_t,
                        tenant_id: &tenant_id,
                        matchers: &matchers,
                        index_meta: index_meta.as_ref(),
                        skip_chunks,
                        streaming_chunks_batch_size,
                        streaming_metrics: &streaming_metrics,
                    };
                    let mut result = SeriesResult {
                        sets: Vec::new(),
                        queried_blocks: Vec::new(),
                        warnings: Annotations::new(),
                        stream_readers: Vec::new(),
                        chunk_estimates: Vec::new(),
                        chunks_received: 0,
                        chunks_received_at_error: 0,
                    };
                    let err = fetch_series_task(&mut result, ctx, client, block_ids, &params).err();
                    SeriesTaskOut { result, err }
                },
            )
        };
        for out in &outs {
            result.chunks_received_at_error += out.result.chunks_received_at_error;
        }
        if let Some(idx) = first_failed {
            for reader in result
                .stream_readers
                .iter()
                .chain(outs.iter().flat_map(|out| out.result.stream_readers.iter()))
            {
                reader.abort();
            }
            return Err(outs
                .swap_remove(idx)
                .err
                .unwrap_or_else(|| QueryError::new("store-gateway request failed")));
        }
        for out in outs {
            let task = out.result;
            result.queried_blocks.extend(task.queried_blocks);
            result.warnings.merge(&task.warnings);
            result.stream_readers.extend(task.stream_readers);
            result.chunk_estimates.extend(task.chunk_estimates);
            result.chunks_received += task.chunks_received;
            result.sets.extend(task.sets);
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn run_label_names_task(
    ctx: &BlocksStoreQueryContext,
    client: &Arc<dyn BlocksStoreClient>,
    block_ids: &[Ulid],
    min_t: i64,
    max_t: i64,
    tenant_id: &str,
    limit: usize,
    matchers: &[LabelMatcher],
    index_meta: Option<&Metadata>,
) -> Result<LabelsResult, QueryError> {
    let mut result = LabelsResult {
        sets: Vec::new(),
        queried_blocks: Vec::new(),
        warnings: Annotations::new(),
    };
    let request = create_label_names_request(min_t, max_t, block_ids, limit, matchers.to_vec())?;
    let response = match client.label_names(
        request,
        store_gateway_request_context(ctx, tenant_id, index_meta),
    ) {
        Ok(response) => response,
        Err(err) if should_retry(&err) => return Ok(result),
        Err(err) => {
            return Err(QueryError::new(format!(
                "non-retriable error while fetching label names from store: {err}"
            )))
        }
    };
    if let Some(hints) = response.response_hints {
        result
            .queried_blocks
            .extend(convert_block_hints_to_ulids(&hints.queried_blocks)?);
    }
    result.sets.push(response.names);
    for warning in response.warnings {
        result.warnings.add(warning);
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn run_label_values_task(
    ctx: &BlocksStoreQueryContext,
    client: &Arc<dyn BlocksStoreClient>,
    block_ids: &[Ulid],
    name: &str,
    min_t: i64,
    max_t: i64,
    tenant_id: &str,
    limit: usize,
    matchers: &[LabelMatcher],
    index_meta: Option<&Metadata>,
) -> Result<LabelsResult, QueryError> {
    let mut result = LabelsResult {
        sets: Vec::new(),
        queried_blocks: Vec::new(),
        warnings: Annotations::new(),
    };
    let request =
        create_label_values_request(min_t, max_t, name, block_ids, limit, matchers.to_vec())?;
    let response = match client.label_values(
        request,
        store_gateway_request_context(ctx, tenant_id, index_meta),
    ) {
        Ok(response) => response,
        Err(err) if should_retry(&err) => return Ok(result),
        Err(err) => {
            return Err(QueryError::new(format!(
                "non-retriable error while fetching label values from store: {err}"
            )))
        }
    };
    if let Some(hints) = response.response_hints {
        result
            .queried_blocks
            .extend(convert_block_hints_to_ulids(&hints.queried_blocks)?);
    }
    let mut values = response.values;
    values.sort();
    result.sets.push(values);
    for warning in response.warnings {
        result.warnings.add(warning);
    }
    Ok(result)
}

fn flatten_store_tasks(
    clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
) -> Vec<(&Arc<dyn BlocksStoreClient>, &[Ulid])> {
    clients
        .iter()
        .flat_map(|(client, partitions)| {
            partitions
                .iter()
                .map(move |block_ids| (client, block_ids.as_slice()))
        })
        .collect()
}

fn flatten_store_tasks_owned(
    clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
) -> Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> {
    clients
        .iter()
        .flat_map(|(client, partitions)| {
            partitions
                .iter()
                .map(move |block_ids| (Arc::clone(client), block_ids.clone()))
        })
        .collect()
}

trait StorePoolTask: Send + 'static {
    fn is_alive(&self) -> bool;
    fn remaining_unclaimed(&self) -> usize;
    fn clone_task(&self) -> Box<dyn StorePoolTask>;
    fn run(self: Box<Self>);
}

struct WeakStoreTask<T, Failure, Run>(std::sync::Weak<StoreTaskBatch<T, Failure, Run>>);

impl<T, Failure, Run> StorePoolTask for WeakStoreTask<T, Failure, Run>
where
    T: Send + 'static,
    Failure: Fn(&T) -> Option<String> + Send + Sync + 'static,
    Run: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
        + Send
        + Sync
        + 'static,
{
    fn is_alive(&self) -> bool {
        self.0
            .upgrade()
            .is_some_and(|b| !b.closed.load(Ordering::Acquire))
    }

    fn remaining_unclaimed(&self) -> usize {
        self.0.upgrade().map_or(0, |b| {
            if b.closed.load(Ordering::Acquire) || b.req_cancel.is_cancelled() {
                0
            } else {
                b.tasks
                    .len()
                    .saturating_sub(b.next_task.load(Ordering::Acquire))
            }
        })
    }

    fn clone_task(&self) -> Box<dyn StorePoolTask> {
        Box::new(WeakStoreTask(std::sync::Weak::clone(&self.0)))
    }

    fn run(self: Box<Self>) {
        if let Some(b) = self.0.upgrade() {
            b.tickets_popped.fetch_add(1, Ordering::AcqRel);
            b.run_worker();
        }
    }
}

struct StoreTaskPoolState {
    queue: std::collections::VecDeque<Box<dyn StorePoolTask>>,
    waitlist: std::collections::VecDeque<Box<dyn StorePoolTask>>,
    idle_workers: usize,
    spawned_workers: usize,
    shutdown: bool,
}

struct StoreTaskPool {
    state: Arc<(parking_lot::Mutex<StoreTaskPoolState>, parking_lot::Condvar)>,
    max_workers: usize,
    #[cfg(test)]
    fail_spawns: std::sync::atomic::AtomicBool,
}

impl Drop for StoreTaskPool {
    fn drop(&mut self) {
        let (mu, cv) = &*self.state;
        let mut st = mu.lock();
        st.shutdown = true;
        st.queue.clear();
        st.waitlist.clear();
        cv.notify_all();
    }
}

impl StoreTaskPool {
    fn new(max_workers: usize) -> Self {
        Self {
            state: Arc::new((
                parking_lot::Mutex::new(StoreTaskPoolState {
                    queue: std::collections::VecDeque::new(),
                    waitlist: std::collections::VecDeque::new(),
                    idle_workers: 0,
                    spawned_workers: 0,
                    shutdown: false,
                }),
                parking_lot::Condvar::new(),
            )),
            max_workers,
            #[cfg(test)]
            fail_spawns: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn global() -> &'static Self {
        static POOL: std::sync::OnceLock<StoreTaskPool> = std::sync::OnceLock::new();
        POOL.get_or_init(|| {
            let cpus = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(8);
            let max_workers = (cpus * 4).clamp(32, 128);
            Self::new(max_workers)
        })
    }

    #[cfg(test)]
    fn spawned_workers(&self) -> usize {
        self.state.0.lock().spawned_workers
    }

    #[cfg(test)]
    fn queue_len(&self) -> usize {
        self.state.0.lock().queue.len()
    }

    #[cfg(test)]
    fn waitlist_len(&self) -> usize {
        self.state.0.lock().waitlist.len()
    }

    fn prune_closed(&self) {
        let (mu, _) = &*self.state;
        let mut st = mu.lock();
        st.queue.retain(|t| t.is_alive());
        st.waitlist.retain(|t| t.remaining_unclaimed() > 0);
    }

    fn submit_batch(
        &self,
        max_helpers: usize,
        mut make_task: impl FnMut() -> Box<dyn StorePoolTask>,
    ) -> (usize, bool) {
        if max_helpers == 0 || self.max_workers == 0 {
            return (0, false);
        }
        let (mu, cv) = &*self.state;
        let (admit, waitlisted, to_spawn) = {
            let mut st = mu.lock();
            if !st.queue.is_empty() {
                st.queue.retain(|t| t.is_alive());
            }
            if !st.waitlist.is_empty() {
                st.waitlist.retain(|t| t.remaining_unclaimed() > 0);
            }
            let queue_room = self.max_workers.saturating_sub(st.queue.len());
            let admit = max_helpers.min(queue_room);
            for _ in 0..admit {
                st.queue.push_back(make_task());
            }
            let waitlisted = admit < max_helpers;
            if waitlisted {
                st.waitlist.push_back(make_task());
            }
            let wake = (admit + usize::from(waitlisted)).min(st.idle_workers);
            for _ in 0..wake {
                cv.notify_one();
            }
            let pending_demand = st.queue.len() + usize::from(!st.waitlist.is_empty());
            let deficit = pending_demand.saturating_sub(st.idle_workers);
            let avail = self.max_workers.saturating_sub(st.spawned_workers);
            let spawn_n = deficit.min(avail);
            st.spawned_workers += spawn_n;
            (admit, waitlisted, spawn_n)
        };
        for i in 0..to_spawn {
            let shared = Arc::clone(&self.state);
            #[cfg(test)]
            let injected_fail = self.fail_spawns.load(Ordering::Acquire);
            #[cfg(not(test))]
            let injected_fail = false;
            let res = if injected_fail {
                Err(std::io::Error::other("injected spawn failure"))
            } else {
                std::thread::Builder::new()
                    .name("mimir-store-task".to_string())
                    .spawn(move || {
                        let (mu, cv) = &*shared;
                        loop {
                            let job = {
                                let mut st = mu.lock();
                                loop {
                                    if let Some(job) = st.queue.pop_front() {
                                        break job;
                                    }
                                    let mut from_waitlist = None;
                                    while let Some(entry) = st.waitlist.pop_front() {
                                        let rem = entry.remaining_unclaimed();
                                        if rem > 0 {
                                            if rem > 1 {
                                                st.waitlist.push_back(entry.clone_task());
                                                if st.idle_workers > 0 {
                                                    cv.notify_one();
                                                }
                                            }
                                            from_waitlist = Some(entry);
                                            break;
                                        }
                                    }
                                    if let Some(job) = from_waitlist {
                                        break job;
                                    }
                                    if st.shutdown {
                                        st.spawned_workers = st.spawned_workers.saturating_sub(1);
                                        return;
                                    }
                                    st.idle_workers += 1;
                                    cv.wait(&mut st);
                                    st.idle_workers -= 1;
                                }
                            };
                            let _ =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                                    job.run()
                                }));
                        }
                    })
            };
            if res.is_err() {
                let unspawned = to_spawn - i;
                let mut st = mu.lock();
                st.spawned_workers = st.spawned_workers.saturating_sub(unspawned);
                break;
            }
        }
        (admit, waitlisted)
    }
}

struct StoreTaskBatch<T, Failure, Run> {
    req_ctx: BlocksStoreQueryContext,
    req_cancel: crate::block_streaming::StreamContext,
    tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)>,
    failure: Failure,
    run: Run,
    snapshot: mimir_proto::client::streaming::QueryContextSnapshot,
    trace_ctx: Option<mimir_common::tracing::TraceContext>,
    rt_handle: Option<tokio::runtime::Handle>,
    next_task: AtomicUsize,
    in_flight: AtomicUsize,
    tickets_admitted: AtomicUsize,
    tickets_popped: AtomicUsize,
    waitlisted: std::sync::atomic::AtomicBool,
    closed: std::sync::atomic::AtomicBool,
    done_mu: parking_lot::Mutex<()>,
    done_cv: parking_lot::Condvar,
    first_failed: parking_lot::Mutex<Option<usize>>,
    first_panic: parking_lot::Mutex<Option<Box<dyn std::any::Any + Send>>>,
    slots: Vec<parking_lot::Mutex<Option<T>>>,
}

impl<T, Failure, Run> StoreTaskBatch<T, Failure, Run>
where
    T: Send + 'static,
    Failure: Fn(&T) -> Option<String> + Send + Sync + 'static,
    Run: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
        + Send
        + Sync
        + 'static,
{
    fn finish_in_flight(&self) {
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            let _g = self.done_mu.lock();
            self.done_cv.notify_all();
        }
    }

    fn try_claim(&self) -> Option<usize> {
        if self.closed.load(Ordering::SeqCst) || self.req_cancel.is_cancelled() {
            return None;
        }
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if self.closed.load(Ordering::SeqCst) || self.req_cancel.is_cancelled() {
            self.finish_in_flight();
            return None;
        }
        let idx = self.next_task.fetch_add(1, Ordering::AcqRel);
        if idx < self.tasks.len() {
            Some(idx)
        } else {
            self.finish_in_flight();
            None
        }
    }

    fn exec(&self, idx: usize) -> T {
        let (client, block_ids) = &self.tasks[idx];
        let out = (self.run)(&self.req_ctx, client, block_ids);
        if let Some(cause) = (self.failure)(&out) {
            {
                let mut guard = self.first_failed.lock();
                if guard.is_none() {
                    *guard = Some(idx);
                }
            }
            self.req_cancel.cancel_with(cause);
        }
        out
    }

    fn store(&self, idx: usize, out: T) {
        *self.slots[idx].lock() = Some(out);
    }

    fn run_worker(&self) {
        let _entered = self.rt_handle.as_ref().map(|h| h.enter());
        let run_tasks = || {
            self.snapshot.sync_scope(|| {
                while let Some(idx) = self.try_claim() {
                    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let out = self.exec(idx);
                        self.store(idx, out);
                    }));
                    if let Err(panic) = res {
                        self.req_cancel
                            .cancel_with("store-gateway request panicked");
                        let mut guard = self.first_panic.lock();
                        if guard.is_none() {
                            *guard = Some(panic);
                        }
                        self.finish_in_flight();
                        break;
                    }
                    self.finish_in_flight();
                }
            });
        };
        mimir_common::tracing::with_sync_trace_context(
            self.trace_ctx.clone().unwrap_or_default(),
            run_tasks,
        )
    }

    fn wait_in_flight(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if self.in_flight.load(Ordering::SeqCst) == 0 {
            return;
        }
        let mut guard = self.done_mu.lock();
        while self.in_flight.load(Ordering::SeqCst) > 0 {
            self.done_cv.wait(&mut guard);
        }
    }
}

/// Port of the per-store-gateway goroutines in `fetchSeriesFromStores`/`fetchLabelNamesFromStore`/
/// `fetchLabelValuesFromStore`. Uses a bounded reusable worker pool while the calling thread
/// executes task 0 and drains any remaining unclaimed tasks, so nested calls can never deadlock.
fn run_store_tasks<T, Failure, Run>(
    ctx: &BlocksStoreQueryContext,
    tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)>,
    failure: Failure,
    run: Run,
) -> (Vec<T>, Option<usize>)
where
    T: Send + 'static,
    Failure: Fn(&T) -> Option<String> + Send + Sync + 'static,
    Run: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
        + Send
        + Sync
        + 'static,
{
    run_store_tasks_on_pool(StoreTaskPool::global(), ctx, tasks, failure, run)
}

fn run_store_tasks_on_pool<T, Failure, Run>(
    pool: &StoreTaskPool,
    ctx: &BlocksStoreQueryContext,
    tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)>,
    failure: Failure,
    run: Run,
) -> (Vec<T>, Option<usize>)
where
    T: Send + 'static,
    Failure: Fn(&T) -> Option<String> + Send + Sync + 'static,
    Run: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
        + Send
        + Sync
        + 'static,
{
    if tasks.len() <= 1 {
        let outs: Vec<T> = tasks
            .iter()
            .map(|(client, block_ids)| run(ctx, client, block_ids))
            .collect();
        let first_failed = outs.iter().position(|out| failure(out).is_some());
        return (outs, first_failed);
    }
    let req_cancel = ctx.cancellation.child();
    let mut req_ctx = ctx.clone();
    req_ctx.cancellation = req_cancel.clone();
    let task_count = tasks.len();
    let helpers = (task_count - 1).min(MAX_STORE_TASK_HELPERS);
    let slots = (0..task_count)
        .map(|_| parking_lot::Mutex::new(None))
        .collect();
    let batch = Arc::new(StoreTaskBatch {
        req_ctx,
        req_cancel: req_cancel.clone(),
        tasks,
        failure,
        run,
        snapshot: mimir_proto::client::streaming::QueryContextSnapshot::capture(),
        trace_ctx: mimir_common::tracing::current_propagation_context(),
        rt_handle: tokio::runtime::Handle::try_current().ok(),
        next_task: AtomicUsize::new(1),
        in_flight: AtomicUsize::new(0),
        tickets_admitted: AtomicUsize::new(0),
        tickets_popped: AtomicUsize::new(0),
        waitlisted: std::sync::atomic::AtomicBool::new(false),
        closed: std::sync::atomic::AtomicBool::new(false),
        done_mu: parking_lot::Mutex::new(()),
        done_cv: parking_lot::Condvar::new(),
        first_failed: parking_lot::Mutex::new(None),
        first_panic: parking_lot::Mutex::new(None),
        slots,
    });

    let (admitted, waitlisted) = pool.submit_batch(helpers, || {
        Box::new(WeakStoreTask(Arc::downgrade(&batch))) as Box<dyn StorePoolTask>
    });
    batch.tickets_admitted.store(admitted, Ordering::Release);
    batch.waitlisted.store(waitlisted, Ordering::Release);

    struct CallerCleanupGuard<'a, T, F, R>
    where
        T: Send + 'static,
        F: Fn(&T) -> Option<String> + Send + Sync + 'static,
        R: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
            + Send
            + Sync
            + 'static,
    {
        pool: &'a StoreTaskPool,
        batch: &'a StoreTaskBatch<T, F, R>,
    }

    impl<T, F, R> Drop for CallerCleanupGuard<'_, T, F, R>
    where
        T: Send + 'static,
        F: Fn(&T) -> Option<String> + Send + Sync + 'static,
        R: Fn(&BlocksStoreQueryContext, &Arc<dyn BlocksStoreClient>, &[Ulid]) -> T
            + Send
            + Sync
            + 'static,
    {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.batch
                    .req_cancel
                    .cancel_with("store-gateway request panicked");
            }
            self.batch.wait_in_flight();
            if self.batch.tickets_popped.load(Ordering::Acquire)
                < self.batch.tickets_admitted.load(Ordering::Acquire)
                || self.batch.waitlisted.load(Ordering::Acquire)
            {
                self.pool.prune_closed();
            }
        }
    }

    {
        let _guard = CallerCleanupGuard {
            pool,
            batch: &batch,
        };
        let out0 = batch.exec(0);
        batch.store(0, out0);
        while let Some(idx) = batch.try_claim() {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let out = batch.exec(idx);
                batch.store(idx, out);
            }));
            batch.finish_in_flight();
            if let Err(panic) = res {
                batch
                    .req_cancel
                    .cancel_with("store-gateway request panicked");
                std::panic::resume_unwind(panic);
            }
        }
    }

    if let Some(panic) = batch.first_panic.lock().take() {
        std::panic::resume_unwind(panic);
    }

    let outs: Vec<T> = (0..task_count)
        .map(|idx| {
            let existing = batch.slots[idx].lock().take();
            existing.unwrap_or_else(|| batch.exec(idx))
        })
        .collect();
    let first_failed = *batch.first_failed.lock();
    (outs, first_failed)
}

const MAX_STORE_TASK_HELPERS: usize = 15;

fn merge_labels_results(
    outs: Vec<Result<LabelsResult, QueryError>>,
    first_failed: Option<usize>,
) -> Result<LabelsResult, QueryError> {
    if let Some(idx) = first_failed {
        return Err(outs
            .into_iter()
            .nth(idx)
            .and_then(Result::err)
            .unwrap_or_else(|| QueryError::new("store-gateway request failed")));
    }
    let mut merged = LabelsResult {
        sets: Vec::new(),
        queried_blocks: Vec::new(),
        warnings: Annotations::new(),
    };
    for out in outs {
        let out = out?;
        merged.sets.extend(out.sets);
        merged.queried_blocks.extend(out.queried_blocks);
        merged.warnings.merge(&out.warnings);
    }
    Ok(merged)
}

struct SeriesTaskOut {
    result: SeriesResult,
    err: Option<QueryError>,
}

struct SeriesTaskParams<'a> {
    hints: Option<&'a SelectHints>,
    min_t: i64,
    max_t: i64,
    tenant_id: &'a str,
    matchers: &'a [LabelMatcher],
    index_meta: Option<&'a Metadata>,
    skip_chunks: bool,
    streaming_chunks_batch_size: u64,
    streaming_metrics: &'a Arc<StreamingMetrics>,
}

fn fetch_series_task(
    result: &mut SeriesResult,
    ctx: &BlocksStoreQueryContext,
    client: &Arc<dyn BlocksStoreClient>,
    block_ids: &[Ulid],
    p: &SeriesTaskParams<'_>,
) -> Result<(), QueryError> {
    let request = create_series_request(
        p.min_t,
        p.max_t,
        p.matchers.to_vec(),
        p.skip_chunks,
        p.hints,
        block_ids,
        p.streaming_chunks_batch_size,
    )?;
    let stream = match client.series(
        request,
        store_gateway_request_context(ctx, p.tenant_id, p.index_meta),
    ) {
        Ok(stream) => stream,
        Err(err) if should_retry(&err) => return Ok(()),
        Err(err) => return Err(err),
    };
    // Go fetchSeriesFromStores checks gCtx.Err() after a successful Series() call
    // (blocks_store_queryable.go:1100) and returns it non-retryably.
    if let Some(err) = ctx.cancellation.err() {
        return Err(QueryError::from_error(Arc::new(err)));
    }
    let mut chunks_received = 0;
    match receive_series(
        ctx,
        stream,
        p.skip_chunks,
        p.streaming_metrics,
        &mut chunks_received,
    ) {
        Ok((series, hints_blocks, warnings, estimate, stream_reader)) => {
            result.queried_blocks.extend(hints_blocks);
            result.warnings.merge(&warnings);
            if let Some(reader) = stream_reader {
                result.stream_readers.push(reader);
            } else if estimate > 0 {
                result.chunk_estimates.push(estimate);
            }
            result.chunks_received += chunks_received;
            if !series.is_empty() {
                result.sets.push(Box::new(BufferedSeriesSet {
                    series: series.into_iter().map(Some).collect(),
                    index: -1,
                    current: None,
                }));
            }
            Ok(())
        }
        // Go's receiveMessage returns limiter/dedup errors with shouldRetry=false;
        // only RPC/Recv errors go through shouldRetry.
        Err(err) if !err.is_limit() && should_retry(&err) => {
            result.chunks_received_at_error += chunks_received;
            Ok(())
        }
        Err(err) => {
            result.chunks_received_at_error += chunks_received;
            Err(err)
        }
    }
}

struct SeriesStreamClientAdapter(Box<dyn SeriesStream>);

fn stream_error_from_query_error(err: QueryError) -> crate::block_streaming::StreamError {
    if err.is_canceled() {
        crate::block_streaming::StreamError::canceled(err.to_string())
    } else {
        crate::block_streaming::StreamError::new(err.to_string())
    }
}

impl crate::block_streaming::StoreGatewayStreamClient for SeriesStreamClientAdapter {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, crate::block_streaming::StreamError> {
        self.0.recv().map_err(stream_error_from_query_error)
    }

    fn recv_with_cancel(
        &mut self,
        ctx: &crate::block_streaming::StreamContext,
    ) -> Result<Option<SeriesResponse>, crate::block_streaming::StreamError> {
        self.0
            .recv_with_cancel(ctx)
            .map_err(stream_error_from_query_error)
    }

    fn recv_raw_with_cancel(
        &mut self,
        ctx: &crate::block_streaming::StreamContext,
    ) -> Result<Option<RawSeriesResponse>, crate::block_streaming::StreamError> {
        self.0
            .recv_raw_with_cancel(ctx)
            .map_err(stream_error_from_query_error)
    }

    fn close_send(&mut self) -> Result<(), crate::block_streaming::StreamError> {
        self.0
            .close()
            .map_err(|err| crate::block_streaming::StreamError::from_error(Arc::new(err)))
    }
}

fn receive_series(
    ctx: &BlocksStoreQueryContext,
    mut stream: Box<dyn SeriesStream>,
    skip_chunks: bool,
    streaming_metrics: &Arc<StreamingMetrics>,
    chunks_received: &mut usize,
) -> Result<
    (
        Vec<BufferedSeries>,
        Vec<Ulid>,
        Annotations,
        usize,
        Option<Arc<StoreGatewayStreamReader>>,
    ),
    QueryError,
> {
    let mut series = Vec::new();
    let mut queried_blocks = Vec::new();
    let mut warnings = Annotations::new();
    let mut chunks = HashMap::new();
    let mut estimate = 0usize;
    let mut eos = false;
    let mut accounted: Arc<[std::sync::atomic::AtomicBool]> = Arc::from([]);
    let mut accounted_len = 0usize;
    loop {
        if ctx.cancellation.is_cancelled() {
            return Err(cancelled_query_error(&ctx.cancellation));
        }
        let Some(message) = stream.recv_raw_with_cancel(&ctx.cancellation)? else {
            break;
        };
        match message.result() {
            Some(mimir_proto::storepb_dec::RawSeriesResult::Warning(warning)) => {
                if !warning.is_empty() {
                    warnings.add(warning.clone());
                }
            }
            Some(mimir_proto::storepb_dec::RawSeriesResult::ResponseHints(hints)) => {
                let ids: Vec<_> = hints
                    .queried_blocks
                    .iter()
                    .map(|block| block.id.as_str())
                    .collect();
                queried_blocks.extend(convert_block_hints_to_ulids_from_ids(&ids)?);
            }
            Some(mimir_proto::storepb_dec::RawSeriesResult::Stats(stats)) => {
                ctx.stats.add_fetched_index_bytes(stats.fetched_index_bytes);
            }
            Some(mimir_proto::storepb_dec::RawSeriesResult::StreamingSeries {
                is_end_of_series_stream,
            }) => {
                let batch_len = message.series_len();
                series.reserve(batch_len);
                let mut flat_pairs = Vec::new();
                let mut ranges = Vec::new();
                message
                    .decode_all_series_pairs(&mut flat_pairs, &mut ranges)
                    .map_err(|e| QueryError::new(e.to_string()))?;
                let batches: Vec<&[(&str, &str)]> =
                    ranges.iter().map(|r| &flat_pairs[r.clone()]).collect();
                let mut deduped = Vec::with_capacity(batch_len);
                ctx.deduplicator.deduplicate_str_pairs_batch_with(
                    &batches,
                    &ctx.memory_tracker,
                    &mut deduped,
                    |_, (shared, fingerprint)| {
                        ctx.query_limiter.add_series_hash(*fingerprint)?;
                        shared.has_valid_stringlabels().map_err(QueryError::new)?;
                        Ok::<(), QueryError>(())
                    },
                )?;
                if series.len() + batch_len > accounted_len {
                    let new_len = (series.len() + batch_len).next_power_of_two();
                    let mut next = Vec::with_capacity(new_len);
                    next.resize_with(new_len, || std::sync::atomic::AtomicBool::new(false));
                    accounted = next.into();
                    accounted_len = new_len;
                    for slot in accounted.iter() {
                        slot.store(false, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                for (shared, _) in deduped {
                    let labels = Labels::from_valid_stringlabels(
                        shared.try_valid_stringlabels().map_err(QueryError::new)?,
                    );
                    series.push(BufferedSeries {
                        labels,
                        chunks: Vec::new(),
                        stream_reader: None,
                        query_limiter: Some(Arc::clone(&ctx.query_limiter)),
                        stats: Some(Arc::clone(&ctx.stats)),
                        series_index: series.len(),
                        accounted: Arc::clone(&accounted),
                    });
                }
                if *is_end_of_series_stream {
                    eos = true;
                    if !skip_chunks && !series.is_empty() {
                        break;
                    }
                }
            }
            Some(mimir_proto::storepb_dec::RawSeriesResult::StreamingChunksEstimate(est)) => {
                estimate = est.estimated_chunk_count as usize;
            }
            Some(mimir_proto::storepb_dec::RawSeriesResult::StreamingChunks(batch)) => {
                for item in batch {
                    *chunks_received += item.chunks.len();
                    let entry = chunks
                        .entry(item.series_index as usize)
                        .or_insert_with(|| Vec::with_capacity(item.chunks.len()));
                    entry.reserve(item.chunks.len());
                    entry.extend(item.chunks.iter().cloned().map(raw_aggr_chunk_into_owned));
                }
            }
            None => {}
        }
    }
    if ctx.cancellation.is_cancelled() {
        return Err(cancelled_query_error(&ctx.cancellation));
    }
    ctx.stats.add_fetched_series(series.len() as u64);
    if eos && !skip_chunks && !series.is_empty() {
        let reader = StoreGatewayStreamReader::new(
            ctx.cancellation.child(),
            Box::new(SeriesStreamClientAdapter(stream)),
            series.len(),
            Arc::clone(&ctx.query_limiter),
            Arc::clone(&ctx.memory_tracker),
            Arc::clone(&ctx.stats),
            Arc::clone(streaming_metrics),
            None,
        );
        for item in &mut series {
            item.stream_reader = Some(Arc::clone(&reader));
        }
        return Ok((series, queried_blocks, warnings, 0, Some(reader)));
    }
    for item in &mut series {
        item.chunks = chunks.remove(&item.series_index).unwrap_or_default();
        if skip_chunks {
            item.chunks.clear();
        }
    }
    Ok((series, queried_blocks, warnings, estimate, None))
}

fn raw_aggr_chunk_into_owned(
    chunk: mimir_proto::storepb_dec::RawAggrChunk,
) -> mimir_proto::storepb::AggrChunk {
    mimir_proto::storepb::AggrChunk {
        min_time: chunk.min_time,
        max_time: chunk.max_time,
        raw: mimir_proto::storepb::Chunk {
            r#type: chunk.raw_type,
            data: chunk.data,
        },
    }
}

fn convert_block_hints_to_ulids_from_ids(ids: &[&str]) -> Result<Vec<Ulid>, QueryError> {
    ids.iter()
        .map(|id| convert_block_hint_id_to_ulid(id))
        .collect()
}

struct BufferedSeriesSet {
    series: Vec<Option<BufferedSeries>>,
    index: isize,
    current: Option<(usize, Arc<dyn Series>)>,
}

impl SeriesSet for BufferedSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        let i = self.index.max(0) as usize;
        if let Some((current_index, series)) = &self.current {
            if *current_index == i {
                return Some(Arc::clone(series));
            }
        }
        let series: Arc<dyn Series> = Arc::new(self.series.get_mut(i)?.take()?);
        self.current = Some((i, Arc::clone(&series)));
        Some(series)
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

pub struct ErrorSeriesSet(pub mimir_storage::series::StorageError);

impl ErrorSeriesSet {
    pub fn new(err: impl Into<mimir_storage::series::StorageError>) -> Self {
        Self(err.into())
    }
}

impl SeriesSet for ErrorSeriesSet {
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

pub struct EmptySeriesSet;
impl SeriesSet for EmptySeriesSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&mut self) -> Option<Arc<dyn Series>> {
        None
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

struct StoreGatewaySeriesStream {
    responses: std::collections::VecDeque<SeriesResponse>,
    err: Option<QueryError>,
}

impl SeriesStream for StoreGatewaySeriesStream {
    fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
        if let Some(response) = self.responses.pop_front() {
            return Ok(Some(response));
        }
        match self.err.take() {
            Some(err) => Err(err),
            None => Ok(None),
        }
    }
}

pub struct VecBlocksStoreClient {
    pub remote_addr: String,
    pub remote_zone: String,
    pub series_responses: Vec<SeriesResponse>,
    pub series_err: Option<QueryError>,
    pub label_names_response: LabelNamesResponse,
    pub label_names_err: Option<QueryError>,
    pub label_values_response: LabelValuesResponse,
    pub label_values_err: Option<QueryError>,
    pub series_requests: Mutex<Vec<SeriesRequest>>,
    pub label_names_requests: Mutex<Vec<LabelNamesRequest>>,
    pub label_values_requests: Mutex<Vec<LabelValuesRequest>>,
}

impl VecBlocksStoreClient {
    pub fn new(remote_addr: impl Into<String>) -> Self {
        Self {
            remote_addr: remote_addr.into(),
            remote_zone: String::new(),
            series_responses: Vec::new(),
            series_err: None,
            label_names_response: LabelNamesResponse::default(),
            label_names_err: None,
            label_values_response: LabelValuesResponse::default(),
            label_values_err: None,
            series_requests: Mutex::new(Vec::new()),
            label_names_requests: Mutex::new(Vec::new()),
            label_values_requests: Mutex::new(Vec::new()),
        }
    }
}

impl BlocksStoreClient for VecBlocksStoreClient {
    fn series(
        &self,
        request: SeriesRequest,
        _context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<Box<dyn SeriesStream>, QueryError> {
        if let Ok(mut requests) = self.series_requests.lock() {
            requests.push(request);
        }
        if let Some(err) = &self.series_err {
            return Err(err.clone());
        }
        Ok(Box::new(StoreGatewaySeriesStream {
            responses: self.series_responses.clone().into(),
            err: None,
        }))
    }

    fn label_names(
        &self,
        request: LabelNamesRequest,
        _context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelNamesResponse, QueryError> {
        if let Ok(mut requests) = self.label_names_requests.lock() {
            requests.push(request);
        }
        match &self.label_names_err {
            Some(err) => Err(err.clone()),
            None => Ok(self.label_names_response.clone()),
        }
    }

    fn label_values(
        &self,
        request: LabelValuesRequest,
        _context: crate::store_gateway_client::StoreGatewayRequestContext,
    ) -> Result<LabelValuesResponse, QueryError> {
        if let Ok(mut requests) = self.label_values_requests.lock() {
            requests.push(request);
        }
        match &self.label_values_err {
            Some(err) => Err(err.clone()),
            None => Ok(self.label_values_response.clone()),
        }
    }

    fn remote_address(&self) -> String {
        self.remote_addr.clone()
    }
    fn remote_zone(&self) -> String {
        self.remote_zone.clone()
    }
}

#[cfg(test)]
mod fan_out_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;

    /// Two-party rendezvous with a deadline: a serial fan-out times out instead of deadlocking.
    struct Rendezvous {
        arrived: AtomicUsize,
        met: AtomicBool,
        timed_out: AtomicBool,
    }

    impl Rendezvous {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                arrived: AtomicUsize::new(0),
                met: AtomicBool::new(false),
                timed_out: AtomicBool::new(false),
            })
        }

        fn meet(&self) {
            self.arrived.fetch_add(1, Ordering::SeqCst);
            if wait_until(|| self.arrived.load(Ordering::SeqCst) >= 2) {
                self.met.store(true, Ordering::SeqCst);
            } else {
                self.timed_out.store(true, Ordering::SeqCst);
            }
        }

        fn assert_concurrent(&self, what: &str) {
            assert!(
                !self.timed_out.load(Ordering::SeqCst),
                "{what}: a participant timed out"
            );
            assert!(self.met.load(Ordering::SeqCst), "{what}");
        }
    }

    fn wait_until(cond: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        cond()
    }

    type SeriesFn = Box<dyn Fn() -> Result<Box<dyn SeriesStream>, QueryError> + Send + Sync>;

    struct MockClient {
        series_fn: SeriesFn,
        label_rendezvous: Option<Arc<Rendezvous>>,
    }

    impl MockClient {
        fn series(series_fn: SeriesFn) -> Arc<dyn BlocksStoreClient> {
            Arc::new(Self {
                series_fn,
                label_rendezvous: None,
            })
        }

        fn labels(rendezvous: &Arc<Rendezvous>) -> Arc<dyn BlocksStoreClient> {
            Arc::new(Self {
                series_fn: Box::new(|| Err(QueryError::new("unused"))),
                label_rendezvous: Some(Arc::clone(rendezvous)),
            })
        }
    }

    impl BlocksStoreClient for MockClient {
        fn series(
            &self,
            _request: SeriesRequest,
            _context: crate::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<Box<dyn SeriesStream>, QueryError> {
            (self.series_fn)()
        }

        fn label_names(
            &self,
            _request: LabelNamesRequest,
            _context: crate::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelNamesResponse, QueryError> {
            if let Some(rendezvous) = &self.label_rendezvous {
                rendezvous.meet();
            }
            Ok(LabelNamesResponse::default())
        }

        fn label_values(
            &self,
            _request: LabelValuesRequest,
            _context: crate::store_gateway_client::StoreGatewayRequestContext,
        ) -> Result<LabelValuesResponse, QueryError> {
            if let Some(rendezvous) = &self.label_rendezvous {
                rendezvous.meet();
            }
            Ok(LabelValuesResponse::default())
        }

        fn remote_address(&self) -> String {
            "mock".to_string()
        }
    }

    /// Blocks in `recv_with_cancel` until cancelled, recording whether cancellation arrived.
    struct BlockingStream {
        entered: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
    }

    impl SeriesStream for BlockingStream {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
            Ok(None)
        }

        fn recv_with_cancel(
            &mut self,
            ctx: &crate::block_streaming::StreamContext,
        ) -> Result<Option<SeriesResponse>, QueryError> {
            self.entered.store(true, Ordering::SeqCst);
            if ctx.wait_timeout(Duration::from_secs(10)) {
                self.cancelled.store(true, Ordering::SeqCst);
                return Err(cancelled_query_error(ctx));
            }
            Ok(None)
        }
    }

    /// Waits until the sibling failed, then yields one warning; records whether it was cancelled.
    struct WarningStream {
        sibling_failed: Arc<AtomicBool>,
        cancelled: Arc<AtomicBool>,
        sent: bool,
    }

    impl SeriesStream for WarningStream {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
            if self.sent {
                return Ok(None);
            }
            self.sent = true;
            Ok(Some(SeriesResponse {
                result: Some(mimir_proto::storepb::series_response::Result::Warning(
                    "from-sg2".to_string(),
                )),
            }))
        }

        fn recv_with_cancel(
            &mut self,
            ctx: &crate::block_streaming::StreamContext,
        ) -> Result<Option<SeriesResponse>, QueryError> {
            wait_until(|| self.sibling_failed.load(Ordering::SeqCst));
            if ctx.is_cancelled() {
                self.cancelled.store(true, Ordering::SeqCst);
                return Err(cancelled_query_error(ctx));
            }
            self.recv()
        }
    }

    fn querier() -> BlocksStoreQuerier {
        BlocksStoreQuerier {
            min_t: 0,
            max_t: 1000,
            compartments: Vec::new(),
            router: None,
            dynamic_replication: Arc::new(
                mimir_storegateway::dynamic_replication::NopDynamicReplication::new(3),
            ),
            metrics: Arc::new(BlocksStoreQueryableMetrics::new(
                CompartmentsConfig::default(),
                None,
            )),
            limits: Arc::new(|_tenant_id: &str| Duration::ZERO),
            consistency: Arc::new(BlocksConsistency::new(Duration::ZERO, None)),
            streaming_chunks_batch_size: 0,
            query_store_after: Duration::ZERO,
            closed: false,
            closed_atomic: Arc::new(AtomicBool::new(false)),
            stream_readers: Arc::new(Mutex::new(Vec::new())),
            cancel: crate::block_streaming::StreamContext::background(),
        }
    }

    fn two(
        a: Arc<dyn BlocksStoreClient>,
        b: Arc<dyn BlocksStoreClient>,
    ) -> Vec<(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)> {
        vec![(a, vec![vec![Ulid::new()]]), (b, vec![vec![Ulid::new()]])]
    }

    fn fetch_series(
        clients: &[(Arc<dyn BlocksStoreClient>, Vec<Vec<Ulid>>)],
    ) -> Result<SeriesResult, QueryError> {
        let ctx = BlocksStoreQueryContext::for_tenant("user");
        querier().fetch_series_from_stores(&ctx, None, clients, 0, 1000, "user", &[], None)
    }

    #[test]
    fn series_fetch_runs_store_gateways_concurrently() {
        let rendezvous = Rendezvous::new();
        let make = || {
            let rendezvous = Arc::clone(&rendezvous);
            MockClient::series(Box::new(move || {
                rendezvous.meet();
                Err(QueryError::new("retryable"))
            }))
        };
        let result = fetch_series(&two(make(), make())).unwrap_or_else(|e| panic!("{e}"));
        rendezvous.assert_concurrent("store-gateways did not run concurrently");
        assert!(result.sets.is_empty());
    }

    #[test]
    fn non_retryable_error_cancels_sibling_store_gateway() {
        let entered = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let failing = {
            let entered = Arc::clone(&entered);
            MockClient::series(Box::new(move || {
                wait_until(|| entered.load(Ordering::SeqCst));
                Err(QueryError::canceled("sg1 failed non-retryably"))
            }))
        };
        let blocking = {
            let (entered, cancelled) = (Arc::clone(&entered), Arc::clone(&cancelled));
            MockClient::series(Box::new(move || {
                Ok(Box::new(BlockingStream {
                    entered: Arc::clone(&entered),
                    cancelled: Arc::clone(&cancelled),
                }) as Box<dyn SeriesStream>)
            }))
        };
        let err = fetch_series(&two(failing, blocking))
            .err()
            .expect("must fail");
        assert!(
            err.to_string().contains("sg1 failed non-retryably"),
            "{err}"
        );
        assert!(
            cancelled.load(Ordering::SeqCst),
            "sibling was not cancelled"
        );
    }

    #[test]
    fn retryable_error_does_not_cancel_sibling_store_gateway() {
        let sibling_failed = Arc::new(AtomicBool::new(false));
        let cancelled = Arc::new(AtomicBool::new(false));
        let failing = {
            let sibling_failed = Arc::clone(&sibling_failed);
            MockClient::series(Box::new(move || {
                sibling_failed.store(true, Ordering::SeqCst);
                Err(QueryError::new("retryable"))
            }))
        };
        let healthy = {
            let (sibling_failed, cancelled) = (Arc::clone(&sibling_failed), Arc::clone(&cancelled));
            MockClient::series(Box::new(move || {
                Ok(Box::new(WarningStream {
                    sibling_failed: Arc::clone(&sibling_failed),
                    cancelled: Arc::clone(&cancelled),
                    sent: false,
                }) as Box<dyn SeriesStream>)
            }))
        };
        let result = fetch_series(&two(failing, healthy)).unwrap_or_else(|e| panic!("{e}"));
        assert!(
            !cancelled.load(Ordering::SeqCst),
            "sibling must not be cancelled"
        );
        assert!(
            !result.warnings.is_empty(),
            "sibling's result must be returned"
        );
    }

    #[test]
    fn label_fetches_run_store_gateways_concurrently() {
        let ctx = BlocksStoreQueryContext::for_tenant("user");
        let rendezvous = Rendezvous::new();
        let clients = two(
            MockClient::labels(&rendezvous),
            MockClient::labels(&rendezvous),
        );
        querier()
            .fetch_label_names_from_store(&ctx, &clients, 0, 1000, "user", 0, &[], None)
            .unwrap_or_else(|e| panic!("{e}"));
        rendezvous.assert_concurrent("label names not concurrent");

        let rendezvous = Rendezvous::new();
        let clients = two(
            MockClient::labels(&rendezvous),
            MockClient::labels(&rendezvous),
        );
        querier()
            .fetch_label_values_from_store(&ctx, &clients, "job", 0, 1000, "user", 0, &[], None)
            .unwrap_or_else(|e| panic!("{e}"));
        rendezvous.assert_concurrent("label values not concurrent");
    }

    #[test]
    fn run_store_tasks_nested_fanout_and_worker_panic_never_deadlock_or_poison_pool() {
        let ctx = BlocksStoreQueryContext::for_tenant("user");
        let client: Arc<dyn BlocksStoreClient> = MockClient::labels(&Rendezvous::new());
        let make_tasks = |n: usize| -> Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> {
            (0..n).map(|_| (Arc::clone(&client), Vec::new())).collect()
        };

        // F2: Isolated 1-worker pool, synchronized so the sole worker is inside the outer call
        // when invoking nested run_store_tasks, bounded by a channel deadline.
        {
            let pool = Arc::new(StoreTaskPool::new(1));
            let pool_outer = Arc::clone(&pool);
            let ctx_outer = ctx.clone();
            let client_outer = Arc::clone(&client);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let outer_handle = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let barrier = Arc::new(std::sync::Barrier::new(2));
                let worker_entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                    .map(|i| {
                        (
                            Arc::clone(&client_outer),
                            vec![Ulid::from_parts(i as u64, 0)],
                        )
                    })
                    .collect();
                let pool_in = Arc::clone(&pool_outer);
                let b_in = Arc::clone(&barrier);
                let we_in = Arc::clone(&worker_entered);
                let (outer_outs, outer_failed) = run_store_tasks_on_pool(
                    &pool_outer,
                    &ctx_outer,
                    tasks,
                    |_: &usize| None,
                    move |inner_ctx, inner_client, block_ids| {
                        if block_ids[0].timestamp_ms() == 1 {
                            assert_ne!(
                                std::thread::current().id(),
                                caller_tid,
                                "sole pool worker must execute outer task 1"
                            );
                            we_in.store(true, Ordering::SeqCst);
                        }
                        b_in.wait();
                        let inner_tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..4)
                            .map(|_| (Arc::clone(inner_client), Vec::new()))
                            .collect();
                        let (inner_outs, inner_failed) = run_store_tasks_on_pool(
                            &pool_in,
                            inner_ctx,
                            inner_tasks,
                            |_: &usize| None,
                            |_, _, _| 1usize,
                        );
                        assert!(inner_failed.is_none());
                        inner_outs.into_iter().sum()
                    },
                );
                assert!(worker_entered.load(Ordering::SeqCst));
                assert!(outer_failed.is_none());
                assert_eq!(outer_outs, vec![4, 4]);
                assert_eq!(pool_outer.spawned_workers(), 1);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("nested run_store_tasks on saturated 1-worker pool deadlocked");
            outer_handle.join().unwrap();
        }

        // F3: Hold task 0 on a bounded channel until a confirmed helper thread panics with
        // an exact payload, then require a helper thread to execute the follow-up batch.
        {
            let pool = Arc::new(StoreTaskPool::new(1));
            let caller_tid = std::thread::current().id();
            let (panic_started_tx, panic_started_rx) =
                std::sync::mpsc::sync_channel::<std::thread::ThreadId>(1);
            let panic_started_rx = std::sync::Mutex::new(panic_started_rx);
            let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                .map(|i| (Arc::clone(&client), vec![Ulid::from_parts(i as u64, 0)]))
                .collect();
            let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let tx = panic_started_tx.clone();
                let _ = run_store_tasks_on_pool(
                    &pool,
                    &ctx,
                    tasks,
                    |_: &usize| None,
                    move |_, _, block_ids| {
                        if block_ids[0].timestamp_ms() == 0 {
                            assert_eq!(std::thread::current().id(), caller_tid);
                            let _ = panic_started_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect("helper thread never started panicking task");
                            0
                        } else {
                            let wt = std::thread::current().id();
                            assert_ne!(wt, caller_tid, "task 1 must run on pooled helper");
                            tx.send(wt).unwrap();
                            panic!("simulated store helper panic payload");
                        }
                    },
                );
            }));
            let payload = panic_res.expect_err("worker panic must propagate");
            let msg = payload
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("<non-string panic>");
            assert_eq!(msg, "simulated store helper panic payload");

            // Follow-up batch must be serviced by the reused helper thread.
            let (helper_tx, helper_rx) = std::sync::mpsc::sync_channel::<std::thread::ThreadId>(1);
            let helper_rx = std::sync::Mutex::new(helper_rx);
            let follow_tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                .map(|i| (Arc::clone(&client), vec![Ulid::from_parts(i as u64, 0)]))
                .collect();
            let (after_outs, after_failed) = run_store_tasks_on_pool(
                &pool,
                &ctx,
                follow_tasks,
                |_: &usize| None,
                move |_, _, block_ids| {
                    if block_ids[0].timestamp_ms() == 0 {
                        let wt = helper_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(std::time::Duration::from_secs(5))
                            .expect("follow-up task 1 must run on pooled helper");
                        assert_ne!(wt, caller_tid);
                    } else {
                        let wt = std::thread::current().id();
                        assert_ne!(wt, caller_tid);
                        helper_tx.send(wt).unwrap();
                    }
                    42usize
                },
            );
            assert!(after_failed.is_none());
            assert_eq!(after_outs, vec![42, 42]);
            assert_eq!(pool.spawned_workers(), 1);
        }

        // F1/F6: Saturated pool must not retain completed query contexts/deduplicators in its queue.
        {
            let pool = Arc::new(StoreTaskPool::new(1));
            let (worker_busy_tx, worker_busy_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (task0_release_tx, task0_release_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (worker_release_tx, worker_release_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let pool_blocker = Arc::clone(&pool);
            let ctx_blocker = ctx.clone();
            let client_blocker = Arc::clone(&client);
            let blocker = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let task0_release_rx = Arc::new(std::sync::Mutex::new(task0_release_rx));
                let worker_release_rx = Arc::new(std::sync::Mutex::new(worker_release_rx));
                let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                    .map(|i| {
                        (
                            Arc::clone(&client_blocker),
                            vec![Ulid::from_parts(i as u64, 0)],
                        )
                    })
                    .collect();
                let _ = run_store_tasks_on_pool(
                    &pool_blocker,
                    &ctx_blocker,
                    tasks,
                    |_: &usize| None,
                    move |_, _, block_ids| {
                        if block_ids[0].timestamp_ms() == 0 {
                            assert_eq!(std::thread::current().id(), caller_tid);
                            task0_release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect(
                                    "blocker task 0 must stay parked until explicitly released",
                                );
                        } else {
                            assert_ne!(
                                std::thread::current().id(),
                                caller_tid,
                                "blocker task 1 must run on sole store worker, not caller"
                            );
                            worker_busy_tx
                                .send(())
                                .expect("signal sole store worker busy");
                            worker_release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect(
                                    "sole store worker must stay parked until explicitly released",
                                );
                        }
                        0usize
                    },
                );
            });
            worker_busy_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("sole store worker must enter blocking task 1");

            let tracked_ctx = BlocksStoreQueryContext::for_tenant("saturated-user");
            let tracked_dedup = Arc::clone(&tracked_ctx.deduplicator);
            let (outs, failed) = run_store_tasks_on_pool(
                &pool,
                &tracked_ctx,
                make_tasks(4),
                |_: &usize| None,
                |_, _, _| 7usize,
            );
            drop(tracked_ctx);
            assert!(failed.is_none());
            assert_eq!(outs, vec![7; 4]);
            assert_eq!(
                pool.queue_len(),
                0,
                "closed store query must not remain queued while pool is saturated"
            );
            assert_eq!(
                pool.waitlist_len(),
                0,
                "closed store query must not remain waitlisted while pool is saturated"
            );
            assert_eq!(
                Arc::strong_count(&tracked_dedup),
                1,
                "completed store query deduplicator must be dropped immediately under saturation"
            );

            worker_release_tx
                .send(())
                .expect("release sole store worker");
            task0_release_tx.send(()).expect("release blocker task 0");
            blocker.join().unwrap();
        }

        // F7: Full live ticket queue must not strand a sibling store failure behind a stalled store 0.
        {
            let pool = Arc::new(StoreTaskPool::new(1));

            // 1. Occupy the sole worker on blocker batch A (task 1 on worker, task 0 parked on caller).
            let (a1_busy_tx, a1_busy_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (a0_rel_tx, a0_rel_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (a1_rel_tx, a1_rel_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let pool_a = Arc::clone(&pool);
            let ctx_a = ctx.clone();
            let client_a = Arc::clone(&client);
            let blocker_a = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let a0_rel_rx = Arc::new(std::sync::Mutex::new(a0_rel_rx));
                let a1_rel_rx = Arc::new(std::sync::Mutex::new(a1_rel_rx));
                let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                    .map(|i| (Arc::clone(&client_a), vec![Ulid::from_parts(i as u64, 0)]))
                    .collect();
                let _ = run_store_tasks_on_pool(
                    &pool_a,
                    &ctx_a,
                    tasks,
                    |_: &usize| None,
                    move |_, _, block_ids| {
                        if block_ids[0].timestamp_ms() == 0 {
                            a0_rel_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect("blocker A task 0 release");
                        } else {
                            assert_ne!(std::thread::current().id(), caller_tid);
                            a1_busy_tx.send(()).expect("signal A1 busy");
                            a1_rel_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect("blocker A task 1 release");
                        }
                        0usize
                    },
                );
            });
            a1_busy_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("worker must enter blocker A task 1");

            // 2. Fill the sole active queue slot with a live ticket from filler batch B.
            let (b0_entered_tx, b0_entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (b0_rel_tx, b0_rel_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let pool_b = Arc::clone(&pool);
            let ctx_b = ctx.clone();
            let client_b = Arc::clone(&client);
            let filler_b = std::thread::spawn(move || {
                let b0_rel_rx = Arc::new(std::sync::Mutex::new(b0_rel_rx));
                let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                    .map(|i| (Arc::clone(&client_b), vec![Ulid::from_parts(i as u64, 0)]))
                    .collect();
                let _ = run_store_tasks_on_pool(
                    &pool_b,
                    &ctx_b,
                    tasks,
                    |_: &usize| None,
                    move |_, _, block_ids| {
                        if block_ids[0].timestamp_ms() == 0 {
                            b0_entered_tx.send(()).expect("signal B0 entered");
                            b0_rel_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .expect("filler B task 0 release");
                        }
                        0usize
                    },
                );
            });
            b0_entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("filler B must enter task 0 with live ticket queued");
            assert_eq!(pool.queue_len(), 1, "active queue must be completely full");

            // 3. Submit target 2-store batch C while the active queue is full:
            //    store 0 waits for cancellation; store 1 returns a non-retriable error.
            let (c0_entered_tx, c0_entered_rx) = std::sync::mpsc::sync_channel::<()>(1);
            let (c_done_tx, c_done_rx) = std::sync::mpsc::sync_channel::<(
                Vec<Result<(), String>>,
                Option<usize>,
                bool,
                bool,
            )>(1);
            let pool_c = Arc::clone(&pool);
            let ctx_c = ctx.clone();
            let client_c = Arc::clone(&client);
            let target_c = std::thread::spawn(move || {
                let caller_tid = std::thread::current().id();
                let c0_saw_cancel = Arc::new(AtomicBool::new(false));
                let c1_ran_on_worker = Arc::new(AtomicBool::new(false));
                let c0_saw_cancel_cl = Arc::clone(&c0_saw_cancel);
                let c1_ran_on_worker_cl = Arc::clone(&c1_ran_on_worker);
                let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
                    .map(|i| (Arc::clone(&client_c), vec![Ulid::from_parts(i as u64, 0)]))
                    .collect();
                let (outs, failed) = run_store_tasks_on_pool(
                    &pool_c,
                    &ctx_c,
                    tasks,
                    |res: &Result<(), String>| res.as_ref().err().cloned(),
                    move |req_ctx, _, block_ids| {
                        if block_ids[0].timestamp_ms() == 0 {
                            c0_entered_tx.send(()).expect("signal C0 entered");
                            let deadline =
                                std::time::Instant::now() + std::time::Duration::from_secs(5);
                            while !req_ctx.cancellation.is_cancelled() {
                                assert!(
                                    std::time::Instant::now() < deadline,
                                    "store 0 was never cancelled by sibling store 1"
                                );
                                std::thread::sleep(std::time::Duration::from_millis(2));
                            }
                            c0_saw_cancel_cl.store(true, Ordering::SeqCst);
                            Ok(())
                        } else {
                            if std::thread::current().id() != caller_tid {
                                c1_ran_on_worker_cl.store(true, Ordering::SeqCst);
                            }
                            Err("store 1 non-retriable error".to_string())
                        }
                    },
                );
                let _ = c_done_tx.send((
                    outs,
                    failed,
                    c0_saw_cancel.load(Ordering::SeqCst),
                    c1_ran_on_worker.load(Ordering::SeqCst),
                ));
            });
            c0_entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("target C must block in store 0");
            assert_eq!(pool.queue_len(), 1);
            assert_eq!(
                pool.waitlist_len(),
                1,
                "target C must be discoverable on waitlist"
            );

            // 4. Release blocker A so the worker finishes A1, drains B1, discovers C on the waitlist,
            //    runs store 1, cancels store 0, and returns store 1's error.
            a1_rel_tx.send(()).expect("release A1");
            a0_rel_tx.send(()).expect("release A0");

            let (outs, failed, c0_saw_cancel, c1_ran_on_worker) = c_done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("waitlisted batch C must complete once worker capacity returns");
            assert!(
                c0_saw_cancel,
                "store 0 must observe cancellation from store 1"
            );
            assert!(c1_ran_on_worker, "store 1 must execute on pool worker");
            assert_eq!(failed, Some(1));
            assert_eq!(outs[1], Err("store 1 non-retriable error".to_string()));

            b0_rel_tx.send(()).expect("release B0");
            target_c.join().unwrap();
            blocker_a.join().unwrap();
            filler_b.join().unwrap();
            assert_eq!(pool.queue_len(), 0);
            assert_eq!(pool.waitlist_len(), 0);
        }

        // F10/F26: Failed spawn must roll back all unattempted worker reservations so capacity recovers.
        {
            let pool = Arc::new(StoreTaskPool::new(4));
            pool.fail_spawns.store(true, Ordering::Release);
            let (outs, failed) = run_store_tasks_on_pool(
                &pool,
                &ctx,
                make_tasks(5),
                |_: &usize| None,
                |_, _, _| 9usize,
            );
            assert!(failed.is_none());
            assert_eq!(outs, vec![9; 5]);
            assert_eq!(
                pool.spawned_workers(),
                0,
                "failed spawn must roll back all unattempted worker reservations"
            );

            pool.fail_spawns.store(false, Ordering::Release);
            let barrier = Arc::new(std::sync::Barrier::new(5));
            let b_clone = Arc::clone(&barrier);
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let pool_rec = Arc::clone(&pool);
            let ctx_rec = ctx.clone();
            let tasks_rec = make_tasks(5);
            let h = std::thread::spawn(move || {
                let (outs, failed) = run_store_tasks_on_pool(
                    &pool_rec,
                    &ctx_rec,
                    tasks_rec,
                    |_: &usize| None,
                    move |_, _, _| {
                        b_clone.wait();
                        11usize
                    },
                );
                assert!(failed.is_none());
                assert_eq!(outs, vec![11; 5]);
                let _ = done_tx.send(());
            });
            done_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("store pool failed to recover full 4-worker capacity after spawn failure");
            h.join().unwrap();
            assert_eq!(pool.spawned_workers(), 4);
        }
    }

    #[test]
    fn merge_chained_samples_matches_go_chain_on_overlap_and_strict_winners() {
        use mimir_proto::compat::{CounterResetHint, PromHistogram};
        let mk = |t: i64, count: u64, hint: CounterResetHint| BufferedSample::Histogram {
            t,
            st: 0,
            histogram: PromHistogram {
                counter_reset_hint: hint as i32,
                count,
                sum: count as f64,
                ..Default::default()
            },
        };
        let not_reset = CounterResetHint::NotCounterReset;
        let reset = CounterResetHint::CounterReset;
        let gauge = CounterResetHint::GaugeType;
        let unknown = CounterResetHint::UnknownCounterReset as i32;

        // 1. One-sample equal overlap: A at [0, 10, 20], B identical at [10].
        // Go's ChainedSeriesMerge switches to B at 10 and returns to A at 20, marking 20 non-consecutive.
        let a_one = vec![
            mk(0, 1, not_reset),
            mk(10, 2, not_reset),
            mk(20, 3, not_reset),
        ];
        let b_one = vec![mk(10, 2, not_reset)];
        let hints_one: Vec<i32> = merge_chained_samples(&[a_one, b_one])
            .iter()
            .map(|s| match s {
                BufferedSample::Histogram { histogram, .. } => histogram.counter_reset_hint,
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(hints_one, vec![unknown, unknown, unknown]);

        // 2. SG + Ingester equal overlap (both odd and even overlap lengths):
        // overlap samples + first post-overlap sample are Unknown; subsequent ingester samples keep NotCounterReset; Gauge stays Gauge.
        let sg = vec![
            mk(0, 1, not_reset),
            mk(10, 2, not_reset),
            mk(20, 3, not_reset),
            mk(30, 4, not_reset),
            mk(40, 5, not_reset),
            mk(80, 9, gauge),
        ];
        let ing = vec![
            mk(0, 1, not_reset),
            mk(10, 2, not_reset),
            mk(20, 3, not_reset),
            mk(30, 4, not_reset),
            mk(40, 5, not_reset),
            mk(50, 6, not_reset),
            mk(60, 7, not_reset),
            mk(70, 8, not_reset),
            mk(80, 9, gauge),
        ];
        let hints_sg_ing: Vec<i32> = merge_chained_samples(&[sg, ing])
            .iter()
            .map(|s| match s {
                BufferedSample::Histogram { histogram, .. } => histogram.counter_reset_hint,
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(
            hints_sg_ing,
            vec![
                unknown,
                unknown,
                unknown,
                unknown,
                unknown,
                unknown,
                not_reset as i32,
                not_reset as i32,
                gauge as i32,
            ]
        );

        // 3. Conflicting values at shared timestamp follow Go storage.ChainedSeriesMerge
        // (prometheus/storage/merge.go:621-689,707-709): timestamps only, NOT sample values.
        // A starts current with B on the heap at t=10. Advancing A to t=10 pushes A and pops B,
        // yielding B's count=6 with Unknown even though A had count=10/CounterReset.
        let left_a = vec![mk(0, 5, not_reset), mk(10, 10, reset)];
        let left_b = vec![mk(10, 6, not_reset)];
        let got_left: Vec<(i64, u64, i32)> = merge_chained_samples(&[left_a, left_b])
            .iter()
            .map(|s| match s {
                BufferedSample::Histogram { t, histogram, .. } => {
                    (*t, histogram.count, histogram.counter_reset_hint)
                }
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(got_left, vec![(0, 5, unknown), (10, 6, unknown)]);

        // B wins t=10 via the timestamp heap; advancing B to t=20 first pops and skips A's
        // duplicate at t=10 before returning to B, setting iteratorChanged so t=20 is Unknown;
        // B's subsequent sample at t=30 is consecutive and retains NotCounterReset.
        let right_a = vec![mk(0, 5, not_reset), mk(10, 6, not_reset)];
        let right_b = vec![
            mk(10, 12, not_reset),
            mk(20, 15, not_reset),
            mk(30, 18, not_reset),
        ];
        let got_right: Vec<(i64, u64, i32)> = merge_chained_samples(&[right_a, right_b])
            .iter()
            .map(|s| match s {
                BufferedSample::Histogram { t, histogram, .. } => {
                    (*t, histogram.count, histogram.counter_reset_hint)
                }
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(
            got_right,
            vec![
                (0, 5, unknown),
                (10, 12, unknown),
                (20, 15, unknown),
                (30, 18, not_reset as i32),
            ]
        );
    }

    #[test]
    fn run_store_tasks_propagates_trace_context_and_baggage_to_worker_pool_without_leaking() {
        let pool = StoreTaskPool::new(1);
        let ctx = BlocksStoreQueryContext::for_tenant("user");
        let client: Arc<dyn BlocksStoreClient> = MockClient::labels(&Rendezvous::new());
        let caller_tid = std::thread::current().id();
        let expected_tc = mimir_common::tracing::TraceContext {
            trace_id: [0x12; 16],
            span_id: [0x34; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=v1".to_string()),
            baggage: Some("tenant=user,env=prod".to_string()),
        };

        // 1. Traced batch on helper worker using bounded Rendezvous (never deadlocks on missing helper).
        let rv1 = Rendezvous::new();
        let worker_tid_1 = Arc::new(parking_lot::Mutex::new(None));
        let tasks: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
            .map(|i| (Arc::clone(&client), vec![Ulid::from_parts(i as u64, 0)]))
            .collect();
        let rv1_in = Arc::clone(&rv1);
        let wt1_in = Arc::clone(&worker_tid_1);

        let (captured, failed) =
            mimir_common::tracing::with_sync_trace_context(expected_tc.clone(), || {
                run_store_tasks_on_pool(
                    &pool,
                    &ctx,
                    tasks,
                    |_: &Option<mimir_common::tracing::TraceContext>| None,
                    move |_req_ctx, _client, block_ids| {
                        rv1_in.meet();
                        if block_ids[0].timestamp_ms() == 1 {
                            let tid = std::thread::current().id();
                            assert_ne!(
                                tid, caller_tid,
                                "task 1 must execute on mimir-store-task worker thread"
                            );
                            *wt1_in.lock() = Some(tid);
                        }
                        mimir_common::tracing::current_propagation_context()
                    },
                )
            });
        rv1.assert_concurrent("traced store batch must meet helper worker");
        assert!(failed.is_none());
        let first_helper_tid = worker_tid_1.lock().expect("helper ran task 1");
        assert_eq!(captured, vec![Some(expected_tc.clone()), Some(expected_tc)]);

        // 2. Baggage-only batch (no valid span ID) must propagate baggage on the reused helper.
        let baggage_only = mimir_common::tracing::TraceContext {
            baggage: Some("tenant=baggage-only".to_string()),
            ..mimir_common::tracing::TraceContext::default()
        };
        let rv_bag = Rendezvous::new();
        let tasks_bag: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
            .map(|i| (Arc::clone(&client), vec![Ulid::from_parts(i as u64, 0)]))
            .collect();
        let rv_bag_in = Arc::clone(&rv_bag);
        let (captured_bag, failed_bag) =
            mimir_common::tracing::with_sync_trace_context(baggage_only.clone(), || {
                run_store_tasks_on_pool(
                    &pool,
                    &ctx,
                    tasks_bag,
                    |_: &Option<mimir_common::tracing::TraceContext>| None,
                    move |_req_ctx, _client, block_ids| {
                        rv_bag_in.meet();
                        if block_ids[0].timestamp_ms() == 1 {
                            assert_eq!(std::thread::current().id(), first_helper_tid);
                        }
                        mimir_common::tracing::current_propagation_context()
                    },
                )
            });
        rv_bag.assert_concurrent("baggage-only store batch must meet helper worker");
        assert!(failed_bag.is_none());
        assert_eq!(
            captured_bag,
            vec![Some(baggage_only.clone()), Some(baggage_only)]
        );

        // 3. Reusing the same worker thread without an active trace or baggage must observe None.
        let rv2 = Rendezvous::new();
        let tasks2: Vec<(Arc<dyn BlocksStoreClient>, Vec<Ulid>)> = (0..2)
            .map(|i| (Arc::clone(&client), vec![Ulid::from_parts(i as u64, 0)]))
            .collect();
        let rv2_in = Arc::clone(&rv2);
        let (captured2, failed2) = run_store_tasks_on_pool(
            &pool,
            &ctx,
            tasks2,
            |_: &Option<mimir_common::tracing::TraceContext>| None,
            move |_req_ctx, _client, block_ids| {
                rv2_in.meet();
                if block_ids[0].timestamp_ms() == 1 {
                    assert_eq!(std::thread::current().id(), first_helper_tid);
                }
                mimir_common::tracing::current_propagation_context()
            },
        );
        rv2.assert_concurrent("untraced store batch must meet reused helper worker");
        assert!(failed2.is_none());
        assert_eq!(captured2, vec![None, None]);
    }
}

#[cfg(test)]
mod chained_sample_iterator_tests {
    use super::*;
    use mimir_proto::compat::{CounterResetHint, PromFloatHistogram, PromHistogram};

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn hint(rng: &mut Rng) -> i32 {
        [
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::CounterReset,
            CounterResetHint::NotCounterReset,
            CounterResetHint::GaugeType,
        ][rng.below(4) as usize] as i32
    }

    fn random_sources(rng: &mut Rng, with_histograms: bool) -> Vec<Vec<BufferedSample>> {
        let n_sources = 2 + rng.below(3) as usize;
        let floats = [
            0.0,
            -0.0,
            1.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            7.0,
        ];
        (0..n_sources)
            .map(|_| {
                let mut t = rng.below(8) as i64;
                let len = rng.below(30) as usize;
                let kind = if with_histograms { rng.below(4) } else { 0 };
                let mut out = Vec::with_capacity(len);
                for _ in 0..len {
                    t += rng.below(4) as i64;
                    let st = rng.below(3) as i64;
                    out.push(match kind {
                        1 => BufferedSample::Histogram {
                            t,
                            st,
                            histogram: PromHistogram {
                                counter_reset_hint: hint(rng),
                                count: rng.below(5),
                                sum: rng.below(5) as f64,
                                positive_buckets: vec![rng.below(4) as i64],
                                ..Default::default()
                            },
                        },
                        2 => BufferedSample::FloatHistogram {
                            t,
                            st,
                            histogram: PromFloatHistogram {
                                counter_reset_hint: hint(rng),
                                count: rng.below(5) as f64,
                                sum: rng.below(5) as f64,
                                positive_buckets: vec![rng.below(4) as f64],
                                ..Default::default()
                            },
                        },
                        3 if rng.below(2) == 0 => BufferedSample::Histogram {
                            t,
                            st,
                            histogram: PromHistogram {
                                counter_reset_hint: hint(rng),
                                count: rng.below(5),
                                ..Default::default()
                            },
                        },
                        _ => BufferedSample::Float {
                            t,
                            st,
                            value: floats[rng.below(floats.len() as u64) as usize],
                        },
                    });
                }
                out
            })
            .collect()
    }

    fn boxed(sources: &[Vec<BufferedSample>]) -> Vec<Box<dyn SeriesIterator>> {
        sources
            .iter()
            .map(|samples| {
                Box::new(BufferedSeriesIterator {
                    samples: samples.clone(),
                    pos: 0,
                    current: None,
                    err: None,
                }) as Box<dyn SeriesIterator>
            })
            .collect()
    }

    /// Everything observable at the current position of an iterator.
    #[derive(Debug, PartialEq)]
    enum Observed {
        None,
        Float(i64, i64, u64),
        Histogram(i64, i64, i32, u64, u64, Vec<i64>),
        FloatHistogram(i64, i64, i32, u64, u64, Vec<u64>),
    }

    fn observe(it: &dyn SeriesIterator, vt: ValueType) -> Observed {
        match vt {
            ValueType::None => Observed::None,
            ValueType::Float => {
                let (t, v) = it.at();
                assert_eq!(t, it.at_t());
                Observed::Float(t, it.at_st(), v.to_bits())
            }
            ValueType::Histogram => {
                let (t, h) = it.at_histogram();
                assert_eq!(t, it.at_t());
                Observed::Histogram(
                    t,
                    it.at_st(),
                    h.counter_reset_hint,
                    h.count,
                    h.sum.to_bits(),
                    h.positive_buckets,
                )
            }
            ValueType::FloatHistogram => {
                let (t, h) = it.at_float_histogram();
                assert_eq!(t, it.at_t());
                Observed::FloatHistogram(
                    t,
                    it.at_st(),
                    h.counter_reset_hint,
                    h.count.to_bits(),
                    h.sum.to_bits(),
                    h.positive_buckets.iter().map(|b| b.to_bits()).collect(),
                )
            }
        }
    }

    /// Literal port of Go `chainSampleIterator` that re-seeks sources and reads live `AtT`.
    struct GoChain {
        its: Vec<Box<dyn SeriesIterator>>,
        h: Option<Vec<usize>>,
        curr: Option<usize>,
        last_t: i64,
        consecutive: bool,
    }

    impl GoChain {
        fn new(its: Vec<Box<dyn SeriesIterator>>) -> Self {
            Self {
                its,
                h: None,
                curr: None,
                last_t: i64::MIN,
                consecutive: false,
            }
        }

        fn push(&mut self, x: usize) {
            let mut h = self.h.take().unwrap_or_default();
            h.push(x);
            let mut j = h.len() - 1;
            loop {
                if j == 0 {
                    break;
                }
                let i = (j - 1) / 2;
                if self.its[h[j]].at_t() >= self.its[h[i]].at_t() {
                    break;
                }
                h.swap(i, j);
                j = i;
            }
            self.h = Some(h);
        }

        fn pop(&mut self) -> usize {
            let mut h = self.h.take().expect("heap");
            let n = h.len() - 1;
            h.swap(0, n);
            let mut i = 0;
            loop {
                let j1 = 2 * i + 1;
                if j1 >= n {
                    break;
                }
                let mut j = j1;
                let j2 = j1 + 1;
                if j2 < n && self.its[h[j2]].at_t() < self.its[h[j1]].at_t() {
                    j = j2;
                }
                if self.its[h[j]].at_t() >= self.its[h[i]].at_t() {
                    break;
                }
                h.swap(i, j);
                i = j;
            }
            let x = h.pop().expect("pop");
            self.h = Some(h);
            x
        }

        fn heap_len(&self) -> usize {
            self.h.as_ref().map_or(0, Vec::len)
        }
    }

    impl SeriesIterator for GoChain {
        fn seek(&mut self, t: i64) -> ValueType {
            if let Some(curr) = self.curr {
                if self.last_t >= t {
                    return self.its[curr].seek(self.last_t);
                }
            }
            self.consecutive = false;
            self.h = Some(Vec::new());
            for idx in 0..self.its.len() {
                if self.its[idx].seek(t) == ValueType::None {
                    continue;
                }
                self.push(idx);
            }
            if self.heap_len() > 0 {
                let curr = self.pop();
                self.curr = Some(curr);
                self.last_t = self.its[curr].at_t();
                return self.its[curr].seek(self.last_t);
            }
            self.curr = None;
            ValueType::None
        }

        fn next(&mut self) -> ValueType {
            let mut iterator_changed = false;
            if self.h.is_none() {
                iterator_changed = true;
                self.h = Some(Vec::new());
                self.curr = Some(0);
                for idx in 1..self.its.len() {
                    if self.its[idx].next() != ValueType::None {
                        self.push(idx);
                    }
                }
            }
            let Some(mut curr) = self.curr else {
                return ValueType::None;
            };
            let mut curr_t;
            let mut vt;
            loop {
                vt = self.its[curr].next();
                if vt == ValueType::None {
                    if self.heap_len() == 0 {
                        self.curr = None;
                        return ValueType::None;
                    }
                } else {
                    curr_t = self.its[curr].at_t();
                    if curr_t == self.last_t {
                        continue;
                    }
                    if self.heap_len() == 0 {
                        break;
                    }
                    let next_t = self.its[self.h.as_ref().expect("heap")[0]].at_t();
                    if curr_t < next_t {
                        break;
                    }
                    self.push(curr);
                }
                curr = self.pop();
                self.curr = Some(curr);
                iterator_changed = true;
                curr_t = self.its[curr].at_t();
                vt = self.its[curr].seek(curr_t);
                if curr_t != self.last_t {
                    break;
                }
            }
            self.curr = Some(curr);
            self.consecutive = !iterator_changed;
            self.last_t = curr_t;
            vt
        }

        fn at(&self) -> (i64, f64) {
            self.its[self.curr.expect("curr")].at()
        }

        fn at_histogram(&self) -> (i64, PromHistogram) {
            let (t, mut h) = self.its[self.curr.expect("curr")].at_histogram();
            if !self.consecutive && h.counter_reset_hint != CounterResetHint::GaugeType as i32 {
                h.counter_reset_hint = CounterResetHint::UnknownCounterReset as i32;
            }
            (t, h)
        }

        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            let curr = self.curr.expect("curr");
            let (t, mut h) = self.its[curr].at_float_histogram();
            if !self.consecutive && h.counter_reset_hint != CounterResetHint::GaugeType as i32 {
                h.counter_reset_hint = CounterResetHint::UnknownCounterReset as i32;
            }
            (t, h)
        }

        fn at_t(&self) -> i64 {
            self.its[self.curr.expect("curr")].at_t()
        }

        fn at_st(&self) -> i64 {
            self.its[self.curr.expect("curr")].at_st()
        }

        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }

    #[test]
    fn chained_iterator_next_matches_materialized_go_port() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for round in 0..4000 {
            let sources = random_sources(&mut rng, round % 3 != 0);
            let expected = merge_chained_samples(&sources);
            let mut lazy = ChainedSampleIterator::new(boxed(&sources));
            let mut got = Vec::new();
            loop {
                let vt = lazy.next();
                if vt == ValueType::None {
                    break;
                }
                got.push(observe(&lazy, vt));
            }
            assert!(lazy.err().is_none());
            assert_eq!(lazy.next(), ValueType::None);
            let want: Vec<Observed> = expected
                .iter()
                .map(|sample| {
                    let reference = BufferedSeriesIterator {
                        samples: vec![sample.clone()],
                        pos: 0,
                        current: None,
                        err: None,
                    };
                    let mut reference = reference;
                    let vt = reference.next();
                    observe(&reference, vt)
                })
                .collect();
            assert_eq!(got, want, "round {round}: sources diverge");
        }
    }

    #[test]
    fn chained_iterator_next_and_seek_match_literal_go_chain() {
        let mut rng = Rng(0xD1B5_4A32_D192_ED03);
        for round in 0..6000 {
            let sources = random_sources(&mut rng, round % 3 != 0);
            let mut lazy = ChainedSampleIterator::new(boxed(&sources));
            let mut go = GoChain::new(boxed(&sources));
            for step in 0..60 {
                let (a, b) = match rng.below(5) {
                    0 | 1 => {
                        let target = rng.below(70) as i64 - 3;
                        (lazy.seek(target), go.seek(target))
                    }
                    2 => {
                        let len = 1 + rng.below(9) as usize;
                        let stop = rng.below(80) as i64 - 3;
                        let mut lazy_buf = vec![(0, 0.0); len];
                        let mut go_buf = vec![(0, 0.0); len];
                        let (ln, lvt) = lazy.next_float_batch(&mut lazy_buf, stop);
                        let (gn, gvt) = go.next_float_batch(&mut go_buf, stop);
                        assert_eq!(
                            (ln, lvt),
                            (gn, gvt),
                            "round {round} step {step}: batch shape"
                        );
                        let bits = |buf: &[(i64, f64)]| -> Vec<(i64, u64)> {
                            buf.iter().map(|(t, v)| (*t, v.to_bits())).collect()
                        };
                        assert_eq!(
                            bits(&lazy_buf[..ln]),
                            bits(&go_buf[..gn]),
                            "round {round} step {step}: batch samples"
                        );
                        (lvt, gvt)
                    }
                    _ => (lazy.next(), go.next()),
                };
                assert_eq!(a, b, "round {round} step {step}: value type");
                if a == ValueType::None {
                    continue;
                }
                assert_eq!(
                    observe(&lazy, a),
                    observe(&go, b),
                    "round {round} step {step}"
                );
            }
        }
    }

    fn xor_source(rng: &mut Rng, base: i64, len: usize) -> Vec<mimir_proto::storepb::AggrChunk> {
        let mut t = base;
        let mut samples: Vec<(i64, f64)> = Vec::with_capacity(len);
        for i in 0..len {
            t += 1 + rng.below(3) as i64;
            samples.push((t, (i / 3) as f64 + rng.below(3) as f64));
        }
        samples
            .chunks(7)
            .map(|chunk| {
                let mut data = mimir_storage::chunk::new_for_encoding(
                    mimir_storage::chunk::Encoding::PrometheusXorChunk,
                )
                .expect("xor chunk");
                for &(timestamp, value) in chunk {
                    data.add(mimir_storage::chunk::SamplePair { timestamp, value })
                        .expect("add sample");
                }
                mimir_proto::storepb::AggrChunk {
                    min_time: chunk[0].0,
                    max_time: chunk[chunk.len() - 1].0,
                    raw: mimir_proto::storepb::Chunk {
                        r#type: mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
                        data: data.marshal().expect("marshal").into(),
                    },
                }
            })
            .collect()
    }

    #[test]
    fn chained_iterator_over_xor_chunk_sources_matches_literal_go_chain() {
        let mut rng = Rng(0xA076_1D64_78BD_642F);
        for round in 0..400 {
            let n_sources = 2 + rng.below(3) as usize;
            let sources: Vec<Vec<mimir_proto::storepb::AggrChunk>> = (0..n_sources)
                .map(|_| {
                    let base = rng.below(30) as i64 * if round % 2 == 0 { 1 } else { 10 };
                    let len = rng.below(80) as usize;
                    if len == 0 {
                        Vec::new()
                    } else {
                        xor_source(&mut rng, base, len)
                    }
                })
                .collect();
            let make = || -> Vec<Box<dyn SeriesIterator>> {
                sources
                    .iter()
                    .map(|chunks| {
                        new_block_querier_series_iterator_from_aggr_chunks(Labels::empty(), chunks)
                    })
                    .collect()
            };
            let mut lazy = ChainedSampleIterator::new(make());
            let mut go = GoChain::new(make());
            for step in 0..80 {
                let (a, b) = match rng.below(6) {
                    0 => {
                        let target = rng.below(200) as i64;
                        (lazy.seek(target), go.seek(target))
                    }
                    1..=3 => {
                        let len = 1 + rng.below(40) as usize;
                        let stop = rng.below(250) as i64;
                        let mut lazy_buf = vec![(0, 0.0); len];
                        let mut go_buf = vec![(0, 0.0); len];
                        let (ln, lvt) = lazy.next_float_batch(&mut lazy_buf, stop);
                        let (gn, gvt) = go.next_float_batch(&mut go_buf, stop);
                        assert_eq!(
                            (ln, lvt),
                            (gn, gvt),
                            "round {round} step {step}: batch shape"
                        );
                        assert_eq!(
                            lazy_buf[..ln]
                                .iter()
                                .map(|(t, v)| (*t, v.to_bits()))
                                .collect::<Vec<_>>(),
                            go_buf[..gn]
                                .iter()
                                .map(|(t, v)| (*t, v.to_bits()))
                                .collect::<Vec<_>>(),
                            "round {round} step {step}: batch samples"
                        );
                        (lvt, gvt)
                    }
                    _ => (lazy.next(), go.next()),
                };
                assert_eq!(a, b, "round {round} step {step}: value type");
                if a != ValueType::None {
                    assert_eq!(
                        observe(&lazy, a),
                        observe(&go, b),
                        "round {round} step {step}"
                    );
                }
            }
            assert!(lazy.err().is_none());
        }
    }

    #[test]
    fn chained_iterator_surfaces_source_errors_and_stops() {
        for failing in 0..3 {
            let healthy = |t: i64| {
                Box::new(BufferedSeriesIterator {
                    samples: vec![BufferedSample::Float {
                        t,
                        st: 0,
                        value: 1.0,
                    }],
                    pos: 0,
                    current: None,
                    err: None,
                }) as Box<dyn SeriesIterator>
            };
            let mut its: Vec<Box<dyn SeriesIterator>> = vec![healthy(1), healthy(2), healthy(3)];
            its[failing] = mimir_storage::series::new_err_iterator("boom");
            let mut it = ChainedSampleIterator::new(its);
            assert_eq!(it.next(), ValueType::None);
            assert_eq!(it.next(), ValueType::None);
            assert_eq!(it.seek(0), ValueType::None);
            assert_eq!(it.err().map(|e| e.to_string()).as_deref(), Some("boom"));
        }
    }

    #[test]
    fn chained_series_with_zero_sources_is_empty() {
        let empty = ChainedSeries::new(Labels::empty(), Vec::new());
        let mut it = empty.iterator();
        assert_eq!(it.next(), ValueType::None);
        assert!(it.err().is_none());
    }

    struct SamplesSeries(Vec<BufferedSample>);

    impl Series for SamplesSeries {
        fn labels(&self) -> Labels {
            Labels::empty()
        }

        fn iterator(&self) -> Box<dyn SeriesIterator> {
            boxed(std::slice::from_ref(&self.0))
                .pop()
                .expect("one iterator")
        }
    }

    fn singleton(samples: &[BufferedSample]) -> Box<dyn SeriesIterator> {
        ChainedSeries::new(
            Labels::empty(),
            vec![Arc::new(SamplesSeries(samples.to_vec())) as Arc<dyn Series>],
        )
        .iterator()
    }

    #[test]
    fn singleton_chained_series_matches_go_chain_on_random_next_seek_batch() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        for round in 0..4000 {
            let source = random_sources(&mut rng, round % 3 != 0).swap_remove(0);
            let mut lazy = singleton(&source);
            let mut go = GoChain::new(boxed(std::slice::from_ref(&source)));
            for step in 0..40 {
                let (a, b) = match rng.below(4) {
                    0 => {
                        let target = rng.below(70) as i64 - 3;
                        (lazy.seek(target), go.seek(target))
                    }
                    1 => {
                        let len = 1 + rng.below(9) as usize;
                        let stop = rng.below(80) as i64 - 3;
                        let mut lazy_buf = vec![(0, 0.0); len];
                        let mut go_buf = vec![(0, 0.0); len];
                        let (ln, lvt) = lazy.next_float_batch(&mut lazy_buf, stop);
                        let (gn, gvt) = go.next_float_batch(&mut go_buf, stop);
                        assert_eq!((ln, lvt), (gn, gvt), "round {round} step {step}: shape");
                        let bits = |buf: &[(i64, f64)]| -> Vec<(i64, u64)> {
                            buf.iter().map(|(t, v)| (*t, v.to_bits())).collect()
                        };
                        assert_eq!(bits(&lazy_buf[..ln]), bits(&go_buf[..gn]));
                        (lvt, gvt)
                    }
                    _ => (lazy.next(), go.next()),
                };
                assert_eq!(a, b, "round {round} step {step}: value type");
                if a != ValueType::None {
                    assert_eq!(
                        observe(&*lazy, a),
                        observe(&go, b),
                        "round {round} step {step}"
                    );
                }
            }
        }
    }

    #[test]
    fn singleton_chained_series_drops_duplicates_and_downgrades_first_hint_but_keeps_gauge() {
        let h = |t: i64, count: u64, hint: CounterResetHint| BufferedSample::Histogram {
            t,
            st: 0,
            histogram: PromHistogram {
                counter_reset_hint: hint as i32,
                count,
                ..Default::default()
            },
        };
        let source = vec![
            h(1, 1, CounterResetHint::NotCounterReset),
            h(1, 2, CounterResetHint::CounterReset),
            h(2, 3, CounterResetHint::CounterReset),
            h(3, 4, CounterResetHint::GaugeType),
            h(4, 5, CounterResetHint::NotCounterReset),
        ];
        let collect = |it: &mut dyn SeriesIterator| -> Vec<(i64, u64, i32)> {
            let mut out = Vec::new();
            while it.next() == ValueType::Histogram {
                let (t, h) = it.at_histogram();
                out.push((t, h.count, h.counter_reset_hint));
            }
            out
        };
        let unknown = CounterResetHint::UnknownCounterReset as i32;
        let expected = vec![
            (1, 1, unknown),
            (2, 3, CounterResetHint::CounterReset as i32),
            (3, 4, CounterResetHint::GaugeType as i32),
            (4, 5, CounterResetHint::NotCounterReset as i32),
        ];
        assert_eq!(collect(&mut *singleton(&source)), expected);
        assert_eq!(
            collect(&mut GoChain::new(boxed(std::slice::from_ref(&source)))),
            expected
        );

        // An advancing seek restarts the chain: the sample landed on is not consecutive, so a
        // non-gauge hint is downgraded; GaugeType is not.
        let mut it = singleton(&source);
        assert_eq!(it.seek(2), ValueType::Histogram);
        assert_eq!(it.at_histogram().1.counter_reset_hint, unknown);
        assert_eq!(it.next(), ValueType::Histogram);
        assert_eq!(
            it.at_histogram().1.counter_reset_hint,
            CounterResetHint::GaugeType as i32
        );
        let mut it = singleton(&source);
        assert_eq!(it.seek(3), ValueType::Histogram);
        assert_eq!(
            it.at_histogram().1.counter_reset_hint,
            CounterResetHint::GaugeType as i32
        );
        assert_eq!(
            it.at_float_histogram().1.counter_reset_hint,
            CounterResetHint::GaugeType as i32
        );
    }

    struct CountingIterator {
        inner: BufferedSeriesIterator,
        nexts: Arc<std::sync::atomic::AtomicUsize>,
        seeks: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl SeriesIterator for CountingIterator {
        fn next(&mut self) -> ValueType {
            self.nexts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.next()
        }
        fn seek(&mut self, timestamp: i64) -> ValueType {
            self.seeks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.inner.seek(timestamp)
        }
        fn at(&self) -> (i64, f64) {
            self.inner.at()
        }
        fn at_histogram(&self) -> (i64, PromHistogram) {
            self.inner.at_histogram()
        }
        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            self.inner.at_float_histogram()
        }
        fn at_t(&self) -> i64 {
            self.inner.at_t()
        }
        fn at_st(&self) -> i64 {
            self.inner.at_st()
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            self.inner.err()
        }
    }

    fn floats(range: std::ops::Range<i64>) -> Vec<BufferedSample> {
        range
            .map(|t| BufferedSample::Float {
                t,
                st: 0,
                value: t as f64,
            })
            .collect()
    }

    #[test]
    fn chained_next_float_batch_stops_at_competing_timestamp_and_never_reseeks() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let counted = |samples: Vec<BufferedSample>| {
            let nexts = Arc::new(AtomicUsize::new(0));
            let seeks = Arc::new(AtomicUsize::new(0));
            let it = CountingIterator {
                inner: BufferedSeriesIterator {
                    samples,
                    pos: 0,
                    current: None,
                    err: None,
                },
                nexts: Arc::clone(&nexts),
                seeks: Arc::clone(&seeks),
            };
            (Box::new(it) as Box<dyn SeriesIterator>, nexts, seeks)
        };
        let (a, a_nexts, a_seeks) = counted(floats(0..100));
        let (b, b_nexts, b_seeks) = counted(floats(50..51));
        let mut it = ChainedSampleIterator::new(vec![a, b]);
        let mut buf = vec![(0_i64, 0.0_f64); 1000];
        let (n, vt) = it.next_float_batch(&mut buf, 40);
        assert_eq!((n, vt), (41, ValueType::Float));
        assert_eq!(
            a_nexts.load(Ordering::Relaxed),
            41,
            "reads stop at the stop bound"
        );
        assert_eq!(
            b_nexts.load(Ordering::Relaxed),
            1,
            "competing head is read once"
        );

        let (n, vt) = it.next_float_batch(&mut buf, i64::MAX);
        assert_eq!((n, vt), (59, ValueType::None));
        assert_eq!(buf[0].0, 41);
        assert_eq!(buf[n - 1].0, 99);
        assert_eq!(a_seeks.load(Ordering::Relaxed), 0);
        assert_eq!(b_seeks.load(Ordering::Relaxed), 0);
        assert_eq!(b_nexts.load(Ordering::Relaxed), 2);
        assert_eq!(a_nexts.load(Ordering::Relaxed), 101);
    }

    struct FailAfter {
        inner: BufferedSeriesIterator,
        remaining: usize,
    }

    impl SeriesIterator for FailAfter {
        fn next(&mut self) -> ValueType {
            if self.remaining == 0 {
                self.inner.err = Some("boom".to_string());
                self.inner.current = None;
                return ValueType::None;
            }
            self.remaining -= 1;
            self.inner.next()
        }
        fn seek(&mut self, timestamp: i64) -> ValueType {
            self.inner.seek(timestamp)
        }
        fn at(&self) -> (i64, f64) {
            self.inner.at()
        }
        fn at_histogram(&self) -> (i64, PromHistogram) {
            self.inner.at_histogram()
        }
        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            self.inner.at_float_histogram()
        }
        fn at_t(&self) -> i64 {
            self.inner.at_t()
        }
        fn at_st(&self) -> i64 {
            self.inner.at_st()
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            self.inner.err()
        }
    }

    #[test]
    fn chained_child_failing_after_valid_prefix_surfaces_prefix_then_terminal_error() {
        let failing = || -> Box<dyn SeriesIterator> {
            Box::new(FailAfter {
                inner: BufferedSeriesIterator {
                    samples: floats(1..4),
                    pos: 0,
                    current: None,
                    err: None,
                },
                remaining: 3,
            })
        };
        let healthy = || boxed(&[floats(10..13)]).pop().expect("iterator");

        let mut it = ChainedSampleIterator::new(vec![failing(), healthy()]);
        let mut got = Vec::new();
        while it.next() == ValueType::Float {
            got.push(it.at_t());
        }
        assert_eq!(got, vec![1, 2, 3]);
        assert_eq!(it.err().map(|e| e.to_string()).as_deref(), Some("boom"));
        assert_eq!(it.next(), ValueType::None);

        let mut it = ChainedSampleIterator::new(vec![failing(), healthy()]);
        let mut buf = [(0_i64, 0.0_f64); 16];
        let (n, vt) = it.next_float_batch(&mut buf, i64::MAX);
        assert_eq!((n, vt), (3, ValueType::None));
        assert_eq!(it.err().map(|e| e.to_string()).as_deref(), Some("boom"));
        assert_eq!(it.seek(0), ValueType::None);
    }
}

#[cfg(test)]
mod buffered_series_set_tests {
    use super::*;

    fn buffered(
        labels: &[(&str, &str)],
        limiter: Option<Arc<mimir_proto::client::streaming::QueryLimiter>>,
        index: usize,
    ) -> BufferedSeries {
        BufferedSeries {
            labels: Labels::from_pairs(labels.iter().copied()),
            chunks: Vec::new(),
            stream_reader: None,
            query_limiter: limiter,
            stats: None,
            series_index: index,
            accounted: Arc::from([]),
        }
    }

    #[test]
    fn buffered_series_set_moves_series() {
        let limiter = Arc::new(mimir_proto::client::streaming::QueryLimiter::new(
            0, 0, 0, 0,
        ));
        let series = vec![
            buffered(
                &[("__name__", "a"), ("job", "one")],
                Some(Arc::clone(&limiter)),
                0,
            ),
            buffered(
                &[("__name__", "b"), ("job", "two")],
                Some(Arc::clone(&limiter)),
                1,
            ),
            buffered(
                &[("__name__", "c"), ("job", "three")],
                Some(Arc::clone(&limiter)),
                2,
            ),
        ];
        let mut set = BufferedSeriesSet {
            series: series.into_iter().map(Some).collect(),
            index: -1,
            current: None,
        };
        assert!(set.series.iter().all(Option::is_some));
        let limiter_count = Arc::strong_count(&limiter);

        let first = set.at().expect("at before next");
        assert_eq!(
            first.labels().iter().map(|(n, _)| n).collect::<Vec<_>>(),
            ["__name__", "job"]
        );
        assert!(Arc::ptr_eq(&first, &set.at().expect("same at")));
        assert!(set.series[0].is_none());
        assert_eq!(Arc::strong_count(&limiter), limiter_count);

        assert!(set.next());
        assert!(Arc::ptr_eq(&first, &set.at().expect("same after next")));
        assert_eq!(Arc::strong_count(&limiter), limiter_count);

        assert!(set.next());
        let second = set.at().expect("second");
        assert_eq!(second.labels().get("__name__"), "b");
        assert!(set.series[1].is_none());
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(Arc::strong_count(&limiter), limiter_count);

        assert!(set.next());
        assert_eq!(set.at().expect("third").labels().get("__name__"), "c");
        assert!(!set.next());
        assert!(set.at().is_none());

        let mut merged = MergedSeriesSet::new(
            vec![Box::new(BufferedSeriesSet {
                series: vec![
                    Some(buffered(&[("__name__", "a")], None, 0)),
                    Some(buffered(&[("__name__", "b")], None, 1)),
                ],
                index: -1,
                current: None,
            })],
            Annotations::new(),
        );
        let mut labels = Vec::new();
        for _ in 0..2 {
            assert!(merged.next());
            labels.push(merged.at().unwrap().labels());
        }
        assert!(!merged.next());
        assert_eq!(labels[0].get("__name__"), "a");
        assert_eq!(labels[1].get("__name__"), "b");
    }
}

#[cfg(test)]
mod streaming_series_accounting_tests {
    use super::*;
    use mimir_proto::compat::MAX_STRINGLABEL_LEN;

    #[test]
    fn raw_response_hints_ulid_error_preserves_parse_cause() {
        let bad = "not-a-ulid";
        let parse_err = Ulid::from_string(bad).unwrap_err();
        let err = convert_block_hints_to_ulids_from_ids(&[bad]).unwrap_err();
        assert_eq!(
            err.message(),
            format!("failed to parse block ID {bad}: {parse_err}")
        );
        assert!(err.message().contains(&parse_err.to_string()));
    }

    struct RawBatchStream {
        batches: std::collections::VecDeque<RawSeriesResponse>,
    }

    impl SeriesStream for RawBatchStream {
        fn recv(&mut self) -> Result<Option<SeriesResponse>, QueryError> {
            Ok(None)
        }

        fn recv_raw_with_cancel(
            &mut self,
            _ctx: &crate::block_streaming::StreamContext,
        ) -> Result<Option<RawSeriesResponse>, QueryError> {
            Ok(self.batches.pop_front())
        }
    }

    #[test]
    fn oversized_first_series_stops_before_charging_or_deduplicating_second() {
        let oversized_value = "x".repeat(MAX_STRINGLABEL_LEN + 1);
        let batch = mimir_proto::storepb::StreamingSeriesBatch {
            series: vec![
                mimir_proto::storepb::StreamingSeries {
                    labels: vec![
                        mimir_proto::compat::LabelAdapter::new("__name__", "first"),
                        mimir_proto::compat::LabelAdapter::new("huge", oversized_value.clone()),
                    ],
                },
                mimir_proto::storepb::StreamingSeries {
                    labels: vec![mimir_proto::compat::LabelAdapter::new("__name__", "second")],
                },
            ],
            is_end_of_series_stream: true,
        };
        let response = SeriesResponse {
            result: Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)),
        };
        let raw = RawSeriesResponse::decode(response.encode_to_vec().into()).unwrap();
        assert_eq!(raw.series_len(), 2);

        let dedup_metrics = mimir_proto::client::streaming::SeriesDeduplicatorMetrics::new(None);
        let dedup = Arc::new(
            mimir_proto::client::streaming::SeriesLabelsDeduplicator::new(dedup_metrics.clone()),
        );
        let limiter = Arc::new(mimir_proto::client::streaming::QueryLimiter::new(
            10, 0, 0, 0,
        ));
        let mut ctx = BlocksStoreQueryContext::for_tenant("user");
        ctx.deduplicator = Arc::clone(&dedup);
        ctx.query_limiter = Arc::clone(&limiter);
        let streaming_metrics = Arc::new(StreamingMetrics::new(
            mimir_config::CompartmentsConfig::default(),
            None,
        ));
        let mut chunks_received = 0;
        let err = match receive_series(
            &ctx,
            Box::new(RawBatchStream {
                batches: std::collections::VecDeque::from([raw]),
            }),
            false,
            &streaming_metrics,
            &mut chunks_received,
        ) {
            Err(err) => err,
            Ok(_) => panic!("oversized series unexpectedly succeeded"),
        };

        assert_eq!(err.message(), "string too long to encode as label");
        assert_eq!(dedup_metrics.series_labels_total.get(), 1.0);
        assert_eq!(dedup_metrics.series_labels_deduplicated.get(), 0.0);
        assert_eq!(dedup.series_count(), 1);
        assert_eq!(
            ctx.memory_tracker
                .current_estimated_memory_consumption_bytes(),
            mimir_proto::compat::PromLabels {
                labels: vec![
                    mimir_proto::compat::PromLabel {
                        name: "__name__".to_string(),
                        value: "first".to_string(),
                    },
                    mimir_proto::compat::PromLabel {
                        name: "huge".to_string(),
                        value: oversized_value.clone(),
                    },
                ],
            }
            .byte_size() as u64
        );
        assert_eq!(limiter.unique_series_count(), 1);
    }
}

#[cfg(test)]
#[path = "blocks_store_queryable_chained_batch_tests.rs"]
mod blocks_store_queryable_chained_batch_tests;

#[cfg(test)]
#[path = "blocks_store_queryable_chained_prefetch_tests.rs"]
mod blocks_store_queryable_chained_prefetch_tests;

#[cfg(test)]
#[path = "blocks_store_queryable_chained_regressions_tests.rs"]
mod blocks_store_queryable_chained_regressions_tests;

#[cfg(test)]
#[path = "blocks_store_queryable_chained_hist_tests.rs"]
mod blocks_store_queryable_chained_hist_tests;
