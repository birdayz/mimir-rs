//! Ported from github.com/grafana/mimir/pkg/querier/dispatcher.go.

#![allow(clippy::too_many_arguments)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::error::Error as StdError;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use mimir_common::errors::{extract_status_from_error_chain, ContextError};
use mimir_common::logging::Logger;
use mimir_common::native_histogram::{
    HistogramOpts as NativeHistogramOpts, HistogramVec as NativeHistogramVec, SingleHistogram,
};
use mimir_common::propagation::{Carrier, Context, Extractor};
use mimir_frontend::querymiddleware::{APIError, APIErrorType};
use mimir_frontend::v2::frontendv2pb::{QueryResultStream, QueryResultStreamError};
use mimir_proto::cortexpb::{FloatHistogramPair, FloatSample, QueryErrorType};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::evaluate_query_response::Message as ResponseMessage;
use mimir_proto::querierpb::{
    Annotations, Error as QueryError, EvaluateQueryRequest, EvaluateQueryResponse,
    EvaluateQueryResponseEvaluationCompleted, EvaluateQueryResponseInstantVectorSeriesData,
    EvaluateQueryResponseRangeVectorStepData, EvaluateQueryResponseScalarValue,
    EvaluateQueryResponseSeriesMetadata, EvaluateQueryResponseStringValue, InstantVectorSeriesData,
    SeriesMetadata,
};
use mimir_proto::statspb;
use mimir_storage::lazyquery::{Context as QueryableContext, Querier, Queryable, SelectHints};
use mimir_streamingpromql::materialize::{
    materialize_node, MaterializeContext, MaterializedOperator, MaterializedOperatorKind,
};
use mimir_streamingpromql::planning::{decode_nodes, decode_parameters, Node};
use mimir_streamingpromql::types::{
    pool::{
        get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice,
        put_series_metadata_slice,
    },
    Error, InstantVectorOperator, InstantVectorSeriesData as MqInstantVectorSeriesData,
    PrepareParams, QueryTimeRange, RangeVectorOperator, RangeVectorStepData, ScalarData,
    ScalarOperator, SeriesMetadata as MqSeriesMetadata, StringOperator,
};
use mimir_streamingpromql::{
    Engine, EvaluationObserver, EvaluationSummary, Evaluator, MemoryConsumptionTracker,
    NodeCompletionInfo, NodeEvaluationRequest,
};
use mimir_tsdb::chunkenc::{FloatHistogram, ValueType};
use mimir_tsdb::labels::Labels;
use prometheus::{
    CounterVec, Gauge, GaugeVec, Histogram as PromHistogram, HistogramOpts, HistogramVec, Opts,
    Registry,
};
use prost::Message;

use crate::stats::SafeStats;
use crate::worker::context::{log_debug, log_warn, WorkerContext};
use crate::worker::scheduler_processor::stats_to_proto;

pub const EVALUATE_QUERY_REQUEST_MESSAGE_NAME: &str = "querierpb.EvaluateQueryRequest";
pub const ERR_MQE_NOT_ENABLED: &str = "MQE is not enabled on this querier";
pub const ERR_ZERO_BATCH_SIZE: &str =
    "requested batch size cannot be 0 for an instant vector result";
pub const ERR_NO_NODES_IN_REQUEST: &str = "request contains no nodes to evaluate";
const DEF_BUCKETS: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0,
];

/// Ported from RequestMetrics in pkg/querier/querier.go.
pub struct RequestMetrics {
    pub request_duration: Option<HistogramVec>,
    pub received_message_size: Option<HistogramVec>,
    pub sent_message_size: Option<HistogramVec>,
    pub inflight_requests: Option<GaugeVec>,
    pub plans_received: Option<CounterVec>,
    pub nodes_per_query_evaluation_request: Option<SingleHistogram>,
}

impl RequestMetrics {
    pub fn new(registry: Option<&Registry>) -> Self {
        let request_duration = HistogramVec::new(
            HistogramOpts::new(
                "cortex_querier_request_duration_seconds",
                "Time (in seconds) spent serving HTTP requests to the querier.",
            )
            .buckets(DEF_BUCKETS.to_vec()),
            &["method", "route", "status_code", "ws"],
        )
        .ok();
        let received_message_size = HistogramVec::new(
            HistogramOpts::new(
                "cortex_querier_request_message_bytes",
                "Size (in bytes) of messages received in the request to the querier.",
            )
            .buckets(prometheus::exponential_buckets(4.0, 4.0, 15).unwrap_or_default()),
            &["method", "route"],
        )
        .ok();
        let sent_message_size = HistogramVec::new(
            HistogramOpts::new(
                "cortex_querier_response_message_bytes",
                "Size (in bytes) of messages sent in response by the querier.",
            )
            .buckets(prometheus::exponential_buckets(4.0, 4.0, 15).unwrap_or_default()),
            &["method", "route"],
        )
        .ok();
        let inflight_requests = GaugeVec::new(
            Opts::new(
                "cortex_querier_inflight_requests",
                "Current number of inflight requests to the querier.",
            ),
            &["method", "route"],
        )
        .ok();
        let plans_received = CounterVec::new(
            Opts::new(
                "cortex_querier_received_query_plans_total",
                "Total number of query plans received by the querier.",
            ),
            &["version"],
        )
        .ok();
        let nodes_per_query_evaluation_request = SingleHistogram::new(
            NativeHistogramOpts::new(
                "cortex_querier_nodes_per_query_evaluation_request",
                "Number of nodes requested to be evaluated per query evaluation request.",
            )
            .native(1.1, 0, Duration::ZERO),
        )
        .ok();
        if let Some(registry) = registry {
            if let Some(metric) = &request_duration {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &received_message_size {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &sent_message_size {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &inflight_requests {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &plans_received {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &nodes_per_query_evaluation_request {
                let _ = registry.register(Box::new(metric.clone()));
            }
        }
        Self {
            request_duration,
            received_message_size,
            sent_message_size,
            inflight_requests,
            plans_received,
            nodes_per_query_evaluation_request,
        }
    }

    pub fn gather_names(&self) -> [&'static str; 6] {
        [
            "cortex_querier_request_duration_seconds",
            "cortex_querier_request_message_bytes",
            "cortex_querier_response_message_bytes",
            "cortex_querier_inflight_requests",
            "cortex_querier_received_query_plans_total",
            "cortex_querier_nodes_per_query_evaluation_request",
        ]
    }
}

/// The subset of dskit server metrics used by the dispatcher.
/// Go `server.Metrics`: the dskit server's own metrics, which the dispatcher reuses.
pub struct ServerMetrics {
    pub request_duration: Option<NativeHistogramVec>,
    pub per_tenant_request_duration: Option<NativeHistogramVec>,
    pub per_tenant_request_total: Option<CounterVec>,
    pub received_message_size: Option<NativeHistogramVec>,
    pub sent_message_size: Option<NativeHistogramVec>,
    pub inflight_requests: Option<GaugeVec>,
}

impl ServerMetrics {
    pub fn new(registry: Option<&Registry>, namespace: &str) -> Self {
        let duration = || {
            NativeHistogramOpts::new(
                format!("{namespace}_request_duration_seconds"),
                "Time (in seconds) spent serving HTTP requests.",
            )
            .buckets(DEF_BUCKETS.to_vec())
        };
        let per_tenant_duration = || {
            NativeHistogramOpts::new(
                format!("{namespace}_per_tenant_request_duration_seconds"),
                "Time (in seconds) spent serving HTTP requests for a particular tenant.",
            )
            .buckets(DEF_BUCKETS.to_vec())
        };
        let request_duration =
            NativeHistogramVec::new(duration(), &["method", "route", "status_code", "ws"]).ok();
        let per_tenant_request_duration = NativeHistogramVec::new(
            per_tenant_duration(),
            &["method", "route", "status_code", "ws", "tenant"],
        )
        .ok();
        let per_tenant_request_total = CounterVec::new(
            Opts::new(
                format!("{namespace}_per_tenant_request_total"),
                "Total count of requests for a particular tenant.",
            ),
            &["method", "route", "status_code", "ws", "tenant"],
        )
        .ok();
        let received_message_size = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                format!("{namespace}_request_message_bytes"),
                "Size (in bytes) of messages received in the request.",
            )
            .buckets(prometheus::exponential_buckets(4.0, 4.0, 15).unwrap_or_default()),
            &["method", "route"],
        )
        .ok();
        let sent_message_size = NativeHistogramVec::new(
            NativeHistogramOpts::new(
                format!("{namespace}_response_message_bytes"),
                "Size (in bytes) of messages sent in response.",
            )
            .buckets(prometheus::exponential_buckets(4.0, 4.0, 15).unwrap_or_default()),
            &["method", "route"],
        )
        .ok();
        let inflight_requests = GaugeVec::new(
            Opts::new(
                format!("{namespace}_inflight_requests"),
                "Current number of inflight requests.",
            ),
            &["method", "route"],
        )
        .ok();
        if let Some(registry) = registry {
            if let Some(metric) = &request_duration {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &per_tenant_request_duration {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &per_tenant_request_total {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &received_message_size {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &sent_message_size {
                let _ = registry.register(Box::new(metric.clone()));
            }
            if let Some(metric) = &inflight_requests {
                let _ = registry.register(Box::new(metric.clone()));
            }
        }
        Self {
            request_duration,
            per_tenant_request_duration,
            per_tenant_request_total,
            received_message_size,
            sent_message_size,
            inflight_requests,
        }
    }
}

struct QueryableStorage {
    inner: Arc<dyn Queryable>,
    tenant_id: Option<String>,
    propagated: Context,
}

impl QueryableStorage {
    fn new(inner: Arc<dyn Queryable>, tenant_id: Option<String>, propagated: Context) -> Self {
        Self {
            inner,
            tenant_id,
            propagated,
        }
    }
}

impl mimir_streamingpromql::operators::selectors::Storage for QueryableStorage {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_streamingpromql::operators::selectors::StorageQuerier>, Error> {
        let propagated = self.propagated.clone();
        self.inner
            .querier(mint, maxt)
            .map(|querier| {
                Box::new(QueryableStorageQuerier {
                    inner: querier,
                    tenant_id: self.tenant_id.clone(),
                    propagated,
                })
                    as Box<dyn mimir_streamingpromql::operators::selectors::StorageQuerier>
            })
            .map_err(|err| storage_error(&err))
    }
}

/// Cancels the query's stream context when the request finishes, so store-gateway streams opened
/// for it are aborted even when the queriers using them are never closed.
const CANCEL_ORIGIN_PARENT: u8 = 0;
const CANCEL_ORIGIN_LOCAL_TIMEOUT: u8 = 1;

#[derive(Clone)]
struct QueryCancelToken {
    ctx: crate::block_streaming::StreamContext,
}

impl QueryCancelToken {
    fn background() -> Self {
        Self {
            ctx: crate::block_streaming::StreamContext::background(),
        }
    }

    fn cancel_parent(&self, cause: String) {
        self.ctx.cancel_with_origin(cause, CANCEL_ORIGIN_PARENT);
    }

    fn cancel_local_timeout(&self) {
        self.ctx
            .cancel_with_origin(LOCAL_QUERY_TIMEOUT, CANCEL_ORIGIN_LOCAL_TIMEOUT);
    }

    fn is_local_timeout(&self) -> bool {
        self.ctx.cancel_origin() == Some(CANCEL_ORIGIN_LOCAL_TIMEOUT)
    }
}

struct QueryCancelGuard {
    token: QueryCancelToken,
    watcher: Option<tokio::task::JoinHandle<()>>,
}

const LOCAL_QUERY_TIMEOUT: &str = "context deadline exceeded: query timed out";

impl QueryCancelGuard {
    /// A zero `timeout` disables the deadline. Only when the local querier timeout fires does
    /// `local_timeout` become true, producing Go's Evaluator `context deadline exceeded: query timed out`
    /// Internal error without rewriting inherited deadlines or storage timeouts.
    fn new(worker_ctx: &WorkerContext, timeout: std::time::Duration) -> Self {
        let token = QueryCancelToken::background();
        let local_deadline =
            (!timeout.is_zero()).then(|| crate::block_streaming::now_instant() + timeout);
        let parent_deadline = worker_ctx.deadline();
        let effective_deadline = match (parent_deadline, local_deadline) {
            (Some(parent), Some(local)) => Some(parent.min(local)),
            (parent, local) => parent.or(local),
        };
        let local_is_effective = match (parent_deadline, local_deadline) {
            (Some(parent), Some(local)) => local <= parent,
            (None, Some(_)) => true,
            _ => false,
        };
        let mut watcher = None;
        if worker_ctx.is_canceled() {
            token.cancel_parent(
                worker_ctx
                    .cause()
                    .unwrap_or_else(|| "context canceled".to_string()),
            );
            if let Some(effective_dl) = effective_deadline {
                token.ctx.set_deadline(effective_dl);
            }
        } else {
            if let Some(effective_dl) = effective_deadline {
                if local_is_effective {
                    token.ctx.set_deadline_with_cause_and_origin(
                        effective_dl,
                        LOCAL_QUERY_TIMEOUT,
                        CANCEL_ORIGIN_LOCAL_TIMEOUT,
                    );
                } else {
                    token.ctx.set_deadline(effective_dl);
                }
            }
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let worker_ctx = worker_ctx.clone();
                let watch_token = token.clone();
                watcher = Some(handle.spawn(async move {
                    let deadline = async {
                        match local_deadline {
                            Some(dl) if local_is_effective => {
                                tokio::time::sleep_until(tokio::time::Instant::from_std(dl)).await
                            }
                            _ => std::future::pending::<()>().await,
                        }
                    };
                    tokio::select! {
                        biased;
                        _ = deadline => {
                            watch_token.cancel_local_timeout();
                        }
                        _ = worker_ctx.canceled() => {
                            if local_is_effective
                                && worker_ctx.is_deadline_exceeded()
                                && local_deadline
                                    .is_some_and(|dl| crate::block_streaming::now_instant() >= dl)
                            {
                                watch_token.cancel_local_timeout();
                            } else {
                                watch_token.cancel_parent(
                                    worker_ctx
                                        .cause()
                                        .unwrap_or_else(|| "context canceled".to_string()),
                                );
                            }
                        }
                        _ = watch_token.ctx.cancelled() => {}
                    }
                }));
            }
        }
        Self { token, watcher }
    }
}

impl Drop for QueryCancelGuard {
    fn drop(&mut self) {
        self.token.ctx.cancel();
        if let Some(watcher) = self.watcher.take() {
            watcher.abort();
        }
    }
}

/// Deregisters the query's in-flight memory tracker on every exit path, including
/// cancellation and unwinding. Mirrors Go's `defer e.Close()` in dispatcher.go.
struct DeregisterMemoryTrackerOnDrop {
    factory: Arc<mimir_streamingpromql::InflightMemoryConsumptionTracker>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Drop for DeregisterMemoryTrackerOnDrop {
    fn drop(&mut self) {
        self.factory.deregister(&self.tracker);
    }
}

/// Owns materialized node requests until they are handed to the evaluator. Materialized
/// operators must be closed on every early return, not just dropped.
struct CloseNodeRequestsOnDrop(Vec<NodeEvaluationRequest>);

impl CloseNodeRequestsOnDrop {
    fn push(&mut self, request: NodeEvaluationRequest) {
        self.0.push(request);
    }
}

impl Drop for CloseNodeRequestsOnDrop {
    fn drop(&mut self) {
        for request in &mut self.0 {
            request.operator.as_operator().close();
        }
    }
}

fn close_evaluation_summary(summary: &mut EvaluationSummary) {
    for info in summary.completed_nodes.values_mut() {
        info.stats.close();
    }
}

struct TrackedSeriesMetadata {
    series: Vec<MqSeriesMetadata>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl TrackedSeriesMetadata {
    fn new(series: Vec<MqSeriesMetadata>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self { series, tracker }
    }

    fn as_slice(&self) -> &[MqSeriesMetadata] {
        &self.series
    }

    fn len(&self) -> usize {
        self.series.len()
    }

    fn is_empty(&self) -> bool {
        self.series.is_empty()
    }
}

impl Drop for TrackedSeriesMetadata {
    fn drop(&mut self) {
        put_series_metadata_slice(&mut self.series, &self.tracker);
    }
}

fn release_instant_vector_series_data(
    data: &mut MqInstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
    for point in &mut data.histograms {
        point.h = None;
    }
    put_fpoint_slice(&mut data.floats, tracker);
    put_hpoint_slice(&mut data.histograms, tracker);
}

/// Mirrors Go's `combineSlices`: borrow a single non-empty ring segment directly and only
/// allocate (and charge) a combined slice when both segments contain points.
enum CombinedPoints<'a, T> {
    Borrowed(&'a [T]),
    Tracked(Vec<T>),
}

fn combine_points<'a, T: Clone>(
    head: &'a [T],
    tail: &'a [T],
    allocate: impl FnOnce(usize) -> Result<Vec<T>, Error>,
) -> Result<CombinedPoints<'a, T>, Error> {
    if head.is_empty() {
        return Ok(CombinedPoints::Borrowed(tail));
    }
    if tail.is_empty() {
        return Ok(CombinedPoints::Borrowed(head));
    }
    let mut combined = allocate(head.len() + tail.len())?;
    combined.extend_from_slice(head);
    combined.extend_from_slice(tail);
    Ok(CombinedPoints::Tracked(combined))
}

fn combined_points<'a, T>(points: &'a CombinedPoints<'a, T>) -> &'a [T] {
    match points {
        CombinedPoints::Borrowed(points) => points,
        CombinedPoints::Tracked(points) => points,
    }
}

fn release_combined_points<T>(points: &mut CombinedPoints<'_, T>, put: impl FnOnce(&mut Vec<T>)) {
    if let CombinedPoints::Tracked(points) = points {
        put(points);
    }
}

fn local_timeout_error() -> Error {
    Error::Message(format!(
        "{STORAGE_ERROR_MARKER}internal\u{1f}{LOCAL_QUERY_TIMEOUT}"
    ))
}

fn cancellation_error(token: &QueryCancelToken) -> Option<Error> {
    if !token.ctx.is_cancelled() {
        return None;
    }
    if token.is_local_timeout() {
        return Some(local_timeout_error());
    }
    let cause = token
        .ctx
        .cause()
        .unwrap_or_else(|| "context canceled".to_string());
    Some(
        if cause.to_ascii_lowercase().contains("deadline exceeded") {
            storage_error(&cause)
        } else {
            storage_error(&format!("context canceled: {cause}"))
        },
    )
}

struct QueryableStorageQuerier {
    inner: Box<dyn Querier>,
    tenant_id: Option<String>,
    propagated: Context,
}

impl Drop for QueryableStorageQuerier {
    fn drop(&mut self) {
        let _ = self.inner.close();
    }
}

impl mimir_streamingpromql::operators::selectors::StorageQuerier for QueryableStorageQuerier {
    fn close(&mut self) -> Result<(), Error> {
        self.inner.close().map_err(|err| storage_error(&err))
    }

    fn select(
        &mut self,
        hints: &mimir_streamingpromql::operators::selectors::SelectHints,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<Box<dyn mimir_streamingpromql::operators::selectors::StorageSeriesSet>, Error> {
        let hints = SelectHints {
            start: hints.start,
            end: hints.end,
            step: hints.step,
            range: hints.range,
            ..SelectHints::default()
        };
        let context = QueryableContext {
            tenant_id: self.tenant_id.clone(),
            propagation: self.propagated.clone(),
        };
        let set = self.inner.select(&context, false, Some(&hints), matchers);
        if let Some(err) = set.err() {
            return Err(storage_error(&err));
        }
        Ok(Box::new(LazyStorageSeriesSet {
            inner: set,
            current: None,
        }))
    }
}

#[doc(hidden)]
pub struct LazyStorageSeries {
    labels: Labels,
    series: Arc<dyn mimir_storage::series::Series>,
}

impl LazyStorageSeries {
    #[doc(hidden)]
    pub fn new_for_bench(labels: Labels, series: Arc<dyn mimir_storage::series::Series>) -> Self {
        Self { labels, series }
    }
}

impl mimir_streamingpromql::operators::selectors::StorageSeries for LazyStorageSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[mimir_streamingpromql::operators::selectors::StorageSample] {
        &[]
    }

    fn lazy_iterator(
        &self,
    ) -> Option<Box<dyn mimir_streamingpromql::operators::selectors::StorageSeriesIterator>> {
        Some(Box::new(LazyStorageSeriesIterator {
            inner: self.series.iterator(),
            current_type: mimir_streamingpromql::operators::selectors::ValueType::None,
        }))
    }
}

#[doc(hidden)]
pub struct LazyStorageSeriesIterator {
    inner: Box<dyn mimir_storage::series::SeriesIterator>,
    current_type: mimir_streamingpromql::operators::selectors::ValueType,
}

impl LazyStorageSeriesIterator {
    #[doc(hidden)]
    pub fn new_for_bench(inner: Box<dyn mimir_storage::series::SeriesIterator>) -> Self {
        Self {
            inner,
            current_type: mimir_streamingpromql::operators::selectors::ValueType::None,
        }
    }
}

impl LazyStorageSeriesIterator {
    #[inline]
    fn map_value_type(vt: ValueType) -> mimir_streamingpromql::operators::selectors::ValueType {
        match vt {
            ValueType::None => mimir_streamingpromql::operators::selectors::ValueType::None,
            ValueType::Float => mimir_streamingpromql::operators::selectors::ValueType::Float,
            ValueType::Histogram | ValueType::FloatHistogram => {
                mimir_streamingpromql::operators::selectors::ValueType::FloatHistogram
            }
        }
    }
}

impl mimir_streamingpromql::operators::selectors::StorageSeriesIterator
    for LazyStorageSeriesIterator
{
    fn next(&mut self) -> mimir_streamingpromql::operators::selectors::ValueType {
        self.current_type = Self::map_value_type(self.inner.next());
        self.current_type
    }

    fn seek(&mut self, timestamp: i64) -> mimir_streamingpromql::operators::selectors::ValueType {
        self.current_type = Self::map_value_type(self.inner.seek(timestamp));
        self.current_type
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (
        usize,
        mimir_streamingpromql::operators::selectors::ValueType,
    ) {
        if dst.is_empty() {
            return (
                0,
                mimir_streamingpromql::operators::selectors::ValueType::Float,
            );
        }
        let (n, vt) = self.inner.next_float_batch(dst, stop_after_t);
        self.current_type = Self::map_value_type(vt);
        (n, self.current_type)
    }

    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (
        usize,
        mimir_streamingpromql::operators::selectors::ValueType,
    ) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (
                0,
                mimir_streamingpromql::operators::selectors::ValueType::Float,
            );
        }
        let dst = &mut dst[..cap];
        let st_dst = &mut st_dst[..cap];
        let (n, vt) = self
            .inner
            .next_float_batch_with_st(dst, st_dst, stop_after_t);
        for i in 0..n {
            if st_dst[i] == 0 {
                st_dst[i] = dst[i].0;
            }
        }
        self.current_type = Self::map_value_type(vt);
        (n, self.current_type)
    }

    fn at_t(&self) -> i64 {
        if self.current_type == mimir_streamingpromql::operators::selectors::ValueType::None {
            i64::MIN
        } else {
            self.inner.at_t()
        }
    }

    fn at_st(&self) -> i64 {
        if self.current_type == mimir_streamingpromql::operators::selectors::ValueType::None {
            i64::MIN
        } else {
            let st = self.inner.at_st();
            if st != 0 {
                st
            } else {
                self.inner.at_t()
            }
        }
    }

    fn at(&self) -> (i64, f64) {
        match self.current_type {
            mimir_streamingpromql::operators::selectors::ValueType::Float => self.inner.at(),
            mimir_streamingpromql::operators::selectors::ValueType::FloatHistogram => {
                (self.inner.at_t(), 0.0)
            }
            mimir_streamingpromql::operators::selectors::ValueType::None => (i64::MIN, 0.0),
        }
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        if self.current_type
            != mimir_streamingpromql::operators::selectors::ValueType::FloatHistogram
        {
            return (self.at_t(), None);
        }
        let (t, h) = self.inner.at_tsdb_float_histogram();
        (t, Some(Arc::new(h)))
    }

    fn current_type(&self) -> mimir_streamingpromql::operators::selectors::ValueType {
        self.current_type
    }

    fn err(&self) -> Option<Error> {
        self.inner.err().map(|err| storage_error(&err))
    }
}

#[doc(hidden)]
pub struct LazyStorageSeriesSet {
    inner: Box<dyn mimir_storage::series::SeriesSet>,
    current: Option<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>>,
}

impl LazyStorageSeriesSet {
    #[doc(hidden)]
    pub fn new_for_bench(inner: Box<dyn mimir_storage::series::SeriesSet>) -> Self {
        Self {
            inner,
            current: None,
        }
    }
}

impl mimir_streamingpromql::operators::selectors::StorageSeriesSet for LazyStorageSeriesSet {
    fn next(&mut self) -> bool {
        if !self.inner.next() {
            self.current = None;
            return false;
        }
        self.current = self.inner.at().map(|series| {
            let labels = series.labels();
            Arc::new(LazyStorageSeries { labels, series })
                as Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>
        });
        self.current.is_some()
    }

    fn at(&self) -> Option<Arc<dyn mimir_streamingpromql::operators::selectors::StorageSeries>> {
        self.current.clone()
    }

    fn err(&self) -> Option<Error> {
        self.inner.err().map(|err| storage_error(&err))
    }
}

const STORAGE_ERROR_MARKER: &str = "\u{1f}mimir-dispatcher-storage-error\u{1f}";

fn storage_error(err: &str) -> Error {
    let lower = err.to_ascii_lowercase();
    let kind = if lower.contains("context canceled") || lower.contains("query was canceled") {
        "canceled"
    } else if lower.contains("context deadline exceeded")
        || lower.contains("query timed out")
        || lower.contains("too busy")
        || lower.contains("error_cause_too_busy")
    {
        "timeout"
    } else if lower.contains("query was cancelled") {
        "canceled"
    } else if lower.contains("(err-mimir-max-")
        || lower.contains("exceeded the maximum")
        || lower.contains("the query hit the max")
        || lower.contains("the query time range exceeds the limit")
        || lower.contains("limit exceeded")
        || lower.contains("too many samples")
        || lower.contains("max_fetched_")
        || lower.contains("max_estimated_")
    {
        "execution"
    } else {
        "internal"
    };
    Error::Message(format!("{STORAGE_ERROR_MARKER}{kind}\u{1f}{err}"))
}

fn split_storage_error(err: &str) -> Option<(QueryErrorType, &str)> {
    let rest = err.strip_prefix(STORAGE_ERROR_MARKER)?;
    let (kind, message) = rest.split_once('\u{1f}')?;
    let typ = match kind {
        "internal" => QueryErrorType::Internal,
        "canceled" => QueryErrorType::Canceled,
        "timeout" => QueryErrorType::Timeout,
        _ => QueryErrorType::Execution,
    };
    Some((typ, message))
}

#[derive(Debug)]
struct MessageError(String);

impl std::fmt::Display for MessageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl StdError for MessageError {}

fn error_type_for_error(err: &(dyn StdError + 'static), fallback: APIErrorType) -> QueryErrorType {
    let api_type = api_error_type(err, fallback);
    QueryErrorType::from_api_error_type(api_type.as_str()).unwrap_or(QueryErrorType::Internal)
}

fn api_error_type(err: &(dyn StdError + 'static), fallback: APIErrorType) -> APIErrorType {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(api) = err.downcast_ref::<APIError>() {
            return api.error_type;
        }
        if let Some(context) = err.downcast_ref::<ContextError>() {
            return match context {
                ContextError::Canceled => APIErrorType::Canceled,
                ContextError::DeadlineExceeded => APIErrorType::Timeout,
            };
        }
        current = err.source();
    }
    if let Some(status) = extract_status_from_error_chain(err) {
        return match status.code() {
            tonic::Code::Cancelled => APIErrorType::Canceled,
            tonic::Code::Internal => APIErrorType::Internal,
            tonic::Code::DeadlineExceeded => APIErrorType::Timeout,
            tonic::Code::Unavailable => APIErrorType::Unavailable,
            tonic::Code::NotFound => APIErrorType::NotFound,
            tonic::Code::InvalidArgument => APIErrorType::BadData,
            tonic::Code::ResourceExhausted => {
                if err.to_string().contains("message larger than max") {
                    APIErrorType::TooLargeEntry
                } else {
                    fallback
                }
            }
            _ => fallback,
        };
    }
    fallback
}

pub struct QueryResponseWriter {
    stream: Arc<dyn QueryResultStream>,
    querier_metrics: Arc<RequestMetrics>,
    server_metrics: Arc<ServerMetrics>,
    logger: Arc<dyn Logger>,
    querier_inflight_requests: Option<Gauge>,
    server_inflight_requests: Option<Gauge>,
    querier_response_message_bytes: Option<PromHistogram>,
    server_response_message_bytes: Option<Arc<mimir_common::native_histogram::Histogram>>,
    start_time: Instant,
    route_name: String,
    status: String,
    tenant_id: String,
}

impl QueryResponseWriter {
    pub fn new(
        stream: Arc<dyn QueryResultStream>,
        querier_metrics: Arc<RequestMetrics>,
        server_metrics: Arc<ServerMetrics>,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            stream,
            querier_metrics,
            server_metrics,
            logger,
            querier_inflight_requests: None,
            server_inflight_requests: None,
            querier_response_message_bytes: None,
            server_response_message_bytes: None,
            start_time: Instant::now(),
            route_name: String::new(),
            status: String::new(),
            tenant_id: String::new(),
        }
    }

    pub fn start(&mut self, route_name: &str, payload_size: usize) {
        let route_name = if route_name.is_empty() {
            "<invalid>"
        } else {
            route_name
        };
        self.route_name = route_name.to_string();
        self.status = "OK".to_string();
        self.start_time = Instant::now();
        self.querier_inflight_requests = self
            .querier_metrics
            .inflight_requests
            .as_ref()
            .map(|metric| metric.with_label_values(&["gRPC", route_name]));
        self.server_inflight_requests = self
            .server_metrics
            .inflight_requests
            .as_ref()
            .map(|metric| metric.with_label_values(&["gRPC", route_name]));
        if let Some(gauge) = &self.querier_inflight_requests {
            gauge.inc();
        }
        if let Some(gauge) = &self.server_inflight_requests {
            gauge.inc();
        }
        if let Some(metric) = &self.querier_metrics.received_message_size {
            metric
                .with_label_values(&["gRPC", route_name])
                .observe(payload_size as f64);
        }
        if let Some(metric) = &self.server_metrics.received_message_size {
            metric
                .with_label_values(&["gRPC", route_name])
                .observe(payload_size as f64);
        }
        self.querier_response_message_bytes = self
            .querier_metrics
            .sent_message_size
            .as_ref()
            .map(|metric| metric.with_label_values(&["gRPC", route_name]));
        self.server_response_message_bytes = self
            .server_metrics
            .sent_message_size
            .as_ref()
            .map(|metric| metric.with_label_values(&["gRPC", route_name]));
    }

    pub fn finish(&mut self) {
        let duration = self.start_time.elapsed().as_secs_f64();
        if let Some(metric) = &self.querier_metrics.request_duration {
            metric
                .with_label_values(&["gRPC", &self.route_name, &self.status, "false"])
                .observe(duration);
        }
        if let Some(metric) = &self.server_metrics.request_duration {
            metric
                .with_label_values(&["gRPC", &self.route_name, &self.status, "false"])
                .observe(duration);
        }
        if let Some(metric) = &self.server_metrics.per_tenant_request_duration {
            metric
                .with_label_values(&[
                    "gRPC",
                    &self.route_name,
                    &self.status,
                    "false",
                    &self.tenant_id,
                ])
                .observe(duration);
        }
        if let Some(metric) = &self.server_metrics.per_tenant_request_total {
            metric
                .with_label_values(&[
                    "gRPC",
                    &self.route_name,
                    &self.status,
                    "false",
                    &self.tenant_id,
                ])
                .inc();
        }
        if let Some(gauge) = &self.querier_inflight_requests {
            gauge.dec();
        }
        if let Some(gauge) = &self.server_inflight_requests {
            gauge.dec();
        }
    }

    pub fn write(&self, response: EvaluateQueryResponse) -> Result<(), QueryResultStreamError> {
        self.write_message(QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::EvaluateQueryResponse(response)),
        })
    }

    pub fn write_error(&mut self, fallback_type: APIErrorType, err: &(dyn StdError + 'static)) {
        let raw = err.to_string();
        let (typ, message) = if let Some((typ, message)) = split_storage_error(&raw) {
            (typ, message.to_string())
        } else {
            (error_type_for_error(err, fallback_type), raw)
        };
        if typ == QueryErrorType::Canceled {
            log_debug(
                &self.logger,
                &[
                    ("msg", "returning cancelled status"),
                    ("type", &format!("{typ:?}")),
                    ("err", &message),
                ],
            );
        } else {
            log_warn(
                &self.logger,
                &[
                    ("msg", "returning error"),
                    ("type", &format!("{typ:?}")),
                    ("err", &message),
                ],
            );
        }
        self.status = format!("ERROR_{}", api_type_name(typ));
        let response = QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::Error(QueryError {
                r#type: typ as i32,
                message,
            })),
        };
        let _ = self.write_message(response);
    }

    pub fn write_typed_error(&mut self, typ: QueryErrorType, message: &str) {
        self.status = format!("ERROR_{}", api_type_name(typ));
        let _ = self.write_message(QueryResultStreamRequest {
            query_id: 0,
            data: Some(Data::Error(QueryError {
                r#type: typ as i32,
                message: message.to_string(),
            })),
        });
    }

    fn write_message(
        &self,
        response: QueryResultStreamRequest,
    ) -> Result<(), QueryResultStreamError> {
        if let Some(observer) = &self.querier_response_message_bytes {
            observer.observe(response.encoded_len() as f64);
        }
        if let Some(observer) = &self.server_response_message_bytes {
            observer.observe(response.encoded_len() as f64);
        }
        self.stream.write(&Context::background(), &response)
    }
}

fn api_type_name(typ: QueryErrorType) -> &'static str {
    match typ {
        QueryErrorType::None => "NONE",
        QueryErrorType::Timeout => "TIMEOUT",
        QueryErrorType::Canceled => "CANCELED",
        QueryErrorType::Execution => "EXECUTION",
        QueryErrorType::BadData => "BAD_DATA",
        QueryErrorType::Internal => "INTERNAL",
        QueryErrorType::Unavailable => "UNAVAILABLE",
        QueryErrorType::NotFound => "NOT_FOUND",
        QueryErrorType::NotAcceptable => "NOT_ACCEPTABLE",
        QueryErrorType::TooManyRequests => "TOO_MANY_REQUESTS",
        QueryErrorType::TooLargeEntry => "TOO_LARGE_ENTRY",
        QueryErrorType::CostLimit => "COST_LIMIT",
    }
}

pub struct Dispatcher {
    engine: Option<Arc<Engine>>,
    queryable: Option<Arc<dyn Queryable>>,
    extractor: Arc<dyn Extractor>,
    logger: Arc<dyn Logger>,
    querier_metrics: Arc<RequestMetrics>,
    server_metrics: Arc<ServerMetrics>,
    time_now: Arc<dyn Fn() -> SystemTime + Send + Sync>,
    default_lookback_delta: std::time::Duration,
    query_timeout: std::time::Duration,
}

impl Dispatcher {
    pub fn new(
        engine: Option<Arc<Engine>>,
        queryable: Option<Arc<dyn Queryable>>,
        querier_metrics: Arc<RequestMetrics>,
        server_metrics: Arc<ServerMetrics>,
        extractor: Arc<dyn Extractor>,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            engine,
            queryable,
            extractor,
            logger,
            querier_metrics,
            server_metrics,
            time_now: Arc::new(SystemTime::now),
            default_lookback_delta: std::time::Duration::from_secs(300),
            query_timeout: std::time::Duration::from_secs(120),
        }
    }

    /// `querier.timeout`: bounds each EvaluateQueryRequest; zero disables it.
    pub fn with_query_timeout(mut self, query_timeout: std::time::Duration) -> Self {
        self.query_timeout = query_timeout;
        self
    }

    pub fn with_default_lookback_delta(mut self, lookback_delta: std::time::Duration) -> Self {
        self.default_lookback_delta = lookback_delta;
        self
    }

    pub fn with_time_now(
        mut self,
        time_now: impl Fn() -> SystemTime + Send + Sync + 'static,
    ) -> Self {
        self.time_now = Arc::new(time_now);
        self
    }

    pub fn set_time_now(&mut self, time_now: impl Fn() -> SystemTime + Send + Sync + 'static) {
        self.time_now = Arc::new(time_now);
    }

    pub fn handle_protobuf(
        &self,
        ctx: &WorkerContext,
        req: Option<&mimir_proto::prost_types::Any>,
        metadata: Option<&dyn Carrier>,
        stream: Arc<dyn QueryResultStream>,
    ) {
        let mut writer = QueryResponseWriter::new(
            stream,
            Arc::clone(&self.querier_metrics),
            Arc::clone(&self.server_metrics),
            Arc::clone(&self.logger),
        );
        let (message_name, any_error) = match req {
            Some(req) => any_message_name(req),
            None => (String::new(), Some("message is nil".to_string())),
        };
        let payload_size = req.map(|req| req.value.len()).unwrap_or_default();
        writer.start(&message_name, payload_size);

        (|writer: &mut QueryResponseWriter| {
            if let Some(err) = any_error {
                let type_url = req.map(|req| req.type_url.as_str()).unwrap_or_default();
                writer.write_error(
                    APIErrorType::BadData,
                    &MessageError(format!("malformed query request type {type_url:?}: {err}")),
                );
                return;
            }

            let Some(tenant_id) = ctx.org_id() else {
                writer.write_error(APIErrorType::BadData, &MessageError("no org id".into()));
                return;
            };
            let propagated = match metadata {
                Some(metadata) => self
                    .extractor
                    .extract_from_carrier(&Context::background(), metadata),
                None => Ok(Context::background()),
            };
            let propagated = match propagated {
                Ok(propagated) => propagated,
                Err(err) => {
                    writer.write_error(APIErrorType::BadData, err.as_ref());
                    return;
                }
            };
            writer.tenant_id = tenant_id.to_string();

            let query_cancel = QueryCancelGuard::new(ctx, self.query_timeout);
            let propagated = crate::query_context::with_query_cancellation(
                &propagated,
                query_cancel.token.ctx.clone(),
            );

            match message_name.as_str() {
                EVALUATE_QUERY_REQUEST_MESSAGE_NAME => {
                    let body = req.map(|req| req.value.as_slice()).unwrap_or_default();
                    self.evaluate_query(ctx, &propagated, &query_cancel.token, body, writer);
                }
                _ => {
                    let type_url = req.map(|req| req.type_url.as_str()).unwrap_or_default();
                    writer.write_error(
                        APIErrorType::BadData,
                        &MessageError(format!("unknown query request type {type_url:?}")),
                    );
                }
            }
        })(&mut writer);
        writer.finish();
    }

    fn evaluate_query(
        &self,
        ctx: &WorkerContext,
        propagated: &Context,
        cancel: &QueryCancelToken,
        body: &[u8],
        resp: &mut QueryResponseWriter,
    ) {
        let start_time = (self.time_now)();
        let Some(engine) = &self.engine else {
            resp.write_error(
                APIErrorType::NotFound,
                &MessageError(ERR_MQE_NOT_ENABLED.into()),
            );
            return;
        };
        let req = match EvaluateQueryRequest::decode(body) {
            Ok(req) => req,
            Err(err) => {
                resp.write_error(
                    APIErrorType::Internal,
                    &MessageError(format!("could not read request body: {err}")),
                );
                return;
            }
        };
        if let Some(metric) = &self.querier_metrics.plans_received {
            metric
                .with_label_values(&[&req.plan.version.to_string()])
                .inc();
        }
        if let Some(metric) = &self.querier_metrics.nodes_per_query_evaluation_request {
            metric.observe(req.nodes.len() as f64);
        }

        if req.nodes.is_empty() {
            resp.write_error(
                APIErrorType::BadData,
                &MessageError(ERR_NO_NODES_IN_REQUEST.into()),
            );
            return;
        }
        let node_indices: Vec<i64> = req.nodes.iter().map(|node| node.node_index).collect();
        let nodes = match decode_nodes(&req.plan, &node_indices) {
            Ok(nodes) => nodes,
            Err(err) => {
                resp.write_error(
                    APIErrorType::BadData,
                    &MessageError(format!("could not decode plan: {err}")),
                );
                return;
            }
        };

        let mut params = decode_parameters(&req.plan);
        if params.lookback_delta.is_zero() {
            // Older query-frontends don't send the lookback delta; use the
            // configured default like upstream's Engine.NewEvaluator.
            params.lookback_delta = self.default_lookback_delta;
        }
        let mut requests = CloseNodeRequestsOnDrop(Vec::with_capacity(nodes.len()));
        let mut node_indices_by_ptr = HashMap::new();
        let mut seen_node_indices = HashSet::new();
        for node in &req.nodes {
            seen_node_indices.insert(node.node_index);
        }
        if seen_node_indices.len() != req.nodes.len() {
            resp.write_error(
                APIErrorType::BadData,
                &MessageError(format!(
                    "request contains at least one node multiple times: have {} requested node(s), but only {} unique node(s)",
                    req.nodes.len(),
                    seen_node_indices.len()
                )),
            );
            return;
        }
        let memory_tracker_factory = engine.memory_tracker_factory();
        let memory_tracker = memory_tracker_factory.new_memory_consumption_tracker(
            engine.limits().max_estimated_memory_consumption_per_query,
            params.original_expression.clone(),
            None,
        );
        let _deregister_memory_tracker = DeregisterMemoryTrackerOnDrop {
            factory: Arc::clone(&memory_tracker_factory),
            tracker: Arc::clone(&memory_tracker),
        };
        // Go limiter.AddMemoryTrackerToContext: queryables called from the selectors look the
        // tracker up in the context.
        let query_context =
            futures::executor::block_on(mimir_proto::client::streaming::with_memory_tracker(
                Arc::clone(&memory_tracker),
                async { mimir_proto::client::streaming::QueryContextSnapshot::capture() },
            ));
        query_context.sync_scope(|| {
            let (context, tenant_context) = match materialize_context(
                engine,
                self.queryable.clone(),
                ctx.org_id().map(str::to_string),
                propagated.clone(),
                &params,
                Arc::clone(&memory_tracker),
                ctx.stats(),
            ) {
                Ok(context) => context,
                Err(err) => {
                    resp.write_error(
                        APIErrorType::BadData,
                        &MessageError(format!("could not materialize query: {err}")),
                    );
                    return;
                }
            };
            let mut instant_vector_node_count = 0;
            for (idx, node) in nodes.into_iter().enumerate() {
                let time_range = QueryTimeRange::decode(&req.nodes[idx].time_range);
                match node.result_type() {
                    Ok(mimir_streamingpromql::ValueType::Vector) => instant_vector_node_count += 1,
                    Err(err) => {
                        resp.write_error(
                            APIErrorType::Internal,
                            &MessageError(format!("could not get result type for node: {err}")),
                        );
                        return;
                    }
                    _ => {}
                }
                node_indices_by_ptr.insert(node_key(node.as_ref()), req.nodes[idx].node_index);
                let operator = match materialize_node(node.as_ref(), time_range, &context) {
                    Ok(operator) => operator,
                    Err(err) => {
                        resp.write_error(
                            APIErrorType::BadData,
                            &MessageError(format!("could not materialize query: {err}")),
                        );
                        return;
                    }
                };
                requests.push(NodeEvaluationRequest::new(
                    node,
                    time_range,
                    operator,
                    Arc::clone(&memory_tracker),
                ));
            }
            let mut evaluator = match Evaluator::new(
                std::mem::take(&mut requests.0),
                params.original_expression.clone(),
            ) {
                Ok(evaluator) => evaluator,
                Err(err) => {
                    resp.write_error(
                        APIErrorType::BadData,
                        &MessageError(format!("could not materialize query: {err}")),
                    );
                    return;
                }
            };
            let mut observer = EvaluationObserverAdapter {
                writer: resp,
                node_indices: node_indices_by_ptr,
                batch_size: req.batch_size,
                series_metadata_batch_size: req.series_metadata_batch_size,
                send_per_node_annotations: req.enable_per_node_annotations,
                start_time,
                time_now: Arc::clone(&self.time_now),
                instant_vector_batches: HashMap::with_capacity(instant_vector_node_count),
                original_expression: params.original_expression,
                memory_tracker: Arc::clone(&memory_tracker),
                stats: ctx.stats(),
                tenant_context: tenant_context.clone(),
                node_indices_by_request: req.nodes.iter().map(|node| node.node_index).collect(),
            };
            if let Err(err) = evaluate_requests(&mut evaluator, &mut observer, cancel) {
                let err_str = err.to_string();
                if let Some((typ, message)) = split_storage_error(&err_str) {
                    if cancel.is_local_timeout() && message.contains(LOCAL_QUERY_TIMEOUT) {
                        observer
                            .writer
                            .write_typed_error(QueryErrorType::Internal, LOCAL_QUERY_TIMEOUT);
                    } else {
                        observer.writer.write_typed_error(typ, message);
                    }
                } else if cancel.is_local_timeout() && err_str.contains(LOCAL_QUERY_TIMEOUT) {
                    observer
                        .writer
                        .write_typed_error(QueryErrorType::Internal, LOCAL_QUERY_TIMEOUT);
                } else {
                    observer.writer.write_error(APIErrorType::Exec, &err);
                }
            }
            drop(observer);
            drop(evaluator);
            if let Some(tenant_context) = &tenant_context {
                tenant_context.flush_stats();
            }
        });
    }
}

fn any_message_name(any: &mimir_proto::prost_types::Any) -> (String, Option<String>) {
    match any.type_url.rfind('/') {
        Some(index) => (any.type_url[index + 1..].to_string(), None),
        None => (
            String::new(),
            Some(format!("message type url {:?} is invalid", any.type_url)),
        ),
    }
}

fn node_key(node: &dyn Node) -> usize {
    if node.graph_id() == 0 {
        node as *const dyn Node as *const () as usize
    } else {
        node.graph_id()
    }
}

/// Go `Engine.materializeAndCreateEvaluator` uses one Materializer for every node in the
/// request, so nodes sharing a subexpression share its operator.
fn materialize_context(
    engine: &Engine,
    queryable: Option<Arc<dyn Queryable>>,
    tenant_id: Option<String>,
    propagated: Context,
    params: &mimir_streamingpromql::planning::QueryParameters,
    memory_tracker: Arc<mimir_streamingpromql::MemoryConsumptionTracker>,
    stats: Option<Arc<SafeStats>>,
) -> Result<
    (
        MaterializeContext,
        Option<Arc<crate::query_context::TenantQueryContext>>,
    ),
    Error,
> {
    let propagated = match &stats {
        Some(stats) => crate::query_context::with_query_stats(&propagated, Arc::clone(stats)),
        None => propagated,
    };
    let tenant_context = tenant_id.as_ref().map(|tenant_id| {
        Arc::new(crate::query_context::TenantQueryContext::new(
            tenant_id.clone(),
            &propagated,
            stats,
        ))
    });
    let query_context = tenant_context
        .clone()
        .map(|ctx| ctx as mimir_streamingpromql::planning::QueryContext);
    let storage: Arc<dyn mimir_streamingpromql::operators::selectors::Storage> = match queryable {
        Some(queryable) => Arc::new(QueryableStorage::new(queryable, tenant_id, propagated)),
        None => {
            return Err(Error::Message(
                "no queryable configured for query evaluation".into(),
            ));
        }
    };
    let context = MaterializeContext::new(
        storage,
        params.clone(),
        memory_tracker,
        engine.options().eager_load_selectors,
    )
    .with_custom_materializer(engine.custom_materializer())
    .with_query_context(query_context);
    Ok((context, tenant_context))
}

struct EvaluationObserverAdapter<'a> {
    writer: &'a mut QueryResponseWriter,
    node_indices: HashMap<usize, i64>,
    batch_size: u64,
    series_metadata_batch_size: u64,
    send_per_node_annotations: bool,
    start_time: SystemTime,
    time_now: Arc<dyn Fn() -> SystemTime + Send + Sync>,
    instant_vector_batches: HashMap<usize, InstantVectorBatch>,
    original_expression: String,
    memory_tracker: Arc<MemoryConsumptionTracker>,
    stats: Option<Arc<SafeStats>>,
    tenant_context: Option<Arc<crate::query_context::TenantQueryContext>>,
    node_indices_by_request: Vec<i64>,
}

struct InstantVectorBatch {
    unsent_series: Vec<MqInstantVectorSeriesData>,
    node_index: i64,
    memory_tracker: Arc<MemoryConsumptionTracker>,
}

impl Drop for InstantVectorBatch {
    fn drop(&mut self) {
        for data in &mut self.unsent_series {
            release_instant_vector_series_data(data, &self.memory_tracker);
        }
    }
}

impl EvaluationObserverAdapter<'_> {
    fn node_to_index(&self, node: &dyn Node) -> Result<i64, Error> {
        self.node_indices
            .get(&node_key(node))
            .copied()
            .ok_or_else(|| {
                Error::Message(format!(
                    "observer received data for unexpected node of type {}: {}",
                    node.type_name(),
                    node.describe()
                ))
            })
    }

    fn send_instant_vector_batch(&mut self, batch: &mut InstantVectorBatch) -> Result<(), Error> {
        let series: Vec<InstantVectorSeriesData> = batch
            .unsent_series
            .iter()
            .map(encode_instant_vector_series_data)
            .collect();
        let result = if series.is_empty() {
            Ok(())
        } else {
            self.writer
                .write(EvaluateQueryResponse {
                    message: Some(ResponseMessage::InstantVectorSeriesData(
                        EvaluateQueryResponseInstantVectorSeriesData {
                            node_index: batch.node_index,
                            series,
                        },
                    )),
                })
                .map_err(|err| Error::Message(err.to_string()))
        };
        for data in &mut batch.unsent_series {
            release_instant_vector_series_data(data, &self.memory_tracker);
        }
        batch.unsent_series.clear();
        result
    }

    fn populate_stats(&self, node_info: &BTreeMap<usize, NodeCompletionInfo>) -> statspb::Stats {
        let Some(stats) = &self.stats else {
            return statspb::Stats::default();
        };
        if let Some(tenant_context) = &self.tenant_context {
            tenant_context.flush_stats();
        }
        let elapsed = (self.time_now)()
            .duration_since(self.start_time)
            .unwrap_or_default();
        stats.add_wall_time(elapsed);
        let total_samples_processed: i64 = node_info
            .values()
            .map(|info| info.stats.get_total_samples_processed())
            .sum();
        stats.add_samples_processed(total_samples_processed.max(0) as u64);
        stats_to_proto(Some(Arc::new(stats.copy())))
            .map(statspb::Stats::from)
            .unwrap_or_default()
    }
}

impl EvaluationObserver for EvaluationObserverAdapter<'_> {
    fn series_metadata_evaluated(
        &mut self,
        node: &dyn Node,
        series: Vec<MqSeriesMetadata>,
    ) -> Result<(), Error> {
        let series = TrackedSeriesMetadata::new(series, Arc::clone(&self.memory_tracker));
        let node_index = self.node_to_index(node)?;
        let batch_size = if self.series_metadata_batch_size == 0 {
            series.len()
        } else {
            self.series_metadata_batch_size as usize
        };
        let batch_size = batch_size.max(1);
        let mut sent_one = false;
        let mut start = 0;
        while start < series.len() || (series.is_empty() && !sent_one) {
            let end = (start + batch_size).min(series.len());
            let batch = &series.as_slice()[start..end];
            self.writer
                .write(EvaluateQueryResponse {
                    message: Some(ResponseMessage::SeriesMetadata(
                        EvaluateQueryResponseSeriesMetadata {
                            node_index,
                            series: batch.iter().map(encode_series_metadata).collect(),
                            total_series_count_for_node: series.len() as i64,
                        },
                    )),
                })
                .map_err(|err| Error::Message(err.to_string()))?;
            sent_one = true;
            start += batch_size;
        }
        Ok(())
    }

    fn instant_vector_series_data_evaluated(
        &mut self,
        node: &dyn Node,
        series_index: usize,
        series_count: usize,
        data: MqInstantVectorSeriesData,
    ) -> Result<(), Error> {
        if self.batch_size == 0 {
            let mut data = data;
            release_instant_vector_series_data(&mut data, &self.memory_tracker);
            return Err(Error::Message(ERR_ZERO_BATCH_SIZE.into()));
        }
        let key = node_key(node);
        let node_index = match self.node_indices.get(&key).copied() {
            Some(index) => index,
            None => {
                let mut data = data;
                release_instant_vector_series_data(&mut data, &self.memory_tracker);
                return Err(Error::Message(format!(
                    "observer received data for unexpected node of type {}: {}",
                    node.type_name(),
                    node.describe()
                )));
            }
        };
        let batch = self
            .instant_vector_batches
            .entry(key)
            .or_insert_with(|| InstantVectorBatch {
                unsent_series: Vec::new(),
                node_index,
                memory_tracker: Arc::clone(&self.memory_tracker),
            });
        batch.unsent_series.push(data);
        let is_last_series = series_index == series_count.saturating_sub(1);
        if batch.unsent_series.len() >= self.batch_size as usize || is_last_series {
            let mut batch =
                self.instant_vector_batches
                    .remove(&key)
                    .unwrap_or(InstantVectorBatch {
                        unsent_series: Vec::new(),
                        node_index: -1,
                        memory_tracker: Arc::clone(&self.memory_tracker),
                    });
            self.send_instant_vector_batch(&mut batch)?;
        }
        Ok(())
    }

    fn range_vector_step_samples_evaluated(
        &mut self,
        node: &dyn Node,
        series_index: usize,
        _step_index: usize,
        step: &RangeVectorStepData,
    ) -> Result<(), Error> {
        let node_index = self.node_to_index(node)?;
        let (float_head, float_tail) = step
            .floats
            .as_ref()
            .map(|view| view.points())
            .unwrap_or_default();
        let mut floats = combine_points(float_head, float_tail, |len| {
            get_fpoint_slice(len, &self.memory_tracker).map_err(Error::from)
        })?;
        let (histogram_head, histogram_tail) = step
            .histograms
            .as_ref()
            .map(|view| view.points())
            .unwrap_or_default();
        let mut histograms = match combine_points(histogram_head, histogram_tail, |len| {
            get_hpoint_slice(len, &self.memory_tracker).map_err(Error::from)
        }) {
            Ok(histograms) => histograms,
            Err(err) => {
                release_combined_points(&mut floats, |points| {
                    put_fpoint_slice(points, &self.memory_tracker);
                });
                return Err(err);
            }
        };
        let result = self
            .writer
            .write(EvaluateQueryResponse {
                message: Some(ResponseMessage::RangeVectorStepData(
                    EvaluateQueryResponseRangeVectorStepData {
                        node_index,
                        series_index: series_index as i64,
                        step_t: step.step_t,
                        range_start: step.range_start,
                        range_end: step.range_end,
                        floats: combined_points(&floats)
                            .iter()
                            .map(encode_float_sample)
                            .collect(),
                        histograms: combined_points(&histograms)
                            .iter()
                            .map(encode_histogram_point)
                            .collect(),
                    },
                )),
            })
            .map_err(|err| Error::Message(err.to_string()));
        release_combined_points(&mut floats, |points| {
            put_fpoint_slice(points, &self.memory_tracker);
        });
        release_combined_points(&mut histograms, |points| {
            put_hpoint_slice(points, &self.memory_tracker);
        });
        result
    }

    fn scalar_evaluated(&mut self, node: &dyn Node, mut data: ScalarData) -> Result<(), Error> {
        let result = (|| {
            let node_index = self.node_to_index(node)?;
            self.writer
                .write(EvaluateQueryResponse {
                    message: Some(ResponseMessage::ScalarValue(
                        EvaluateQueryResponseScalarValue {
                            node_index,
                            values: data.samples.iter().map(encode_float_sample).collect(),
                        },
                    )),
                })
                .map_err(|err| Error::Message(err.to_string()))
        })();
        put_fpoint_slice(&mut data.samples, &self.memory_tracker);
        result
    }

    fn string_evaluated(&mut self, node: &dyn Node, value: &str) -> Result<(), Error> {
        let node_index = self.node_to_index(node)?;
        self.writer
            .write(EvaluateQueryResponse {
                message: Some(ResponseMessage::StringValue(
                    EvaluateQueryResponseStringValue {
                        node_index,
                        value: value.to_string(),
                    },
                )),
            })
            .map_err(|err| Error::Message(err.to_string()))
    }

    fn evaluation_completed(&mut self, summary: &mut EvaluationSummary) -> Result<(), Error> {
        let mut batches: Vec<InstantVectorBatch> = self
            .instant_vector_batches
            .drain()
            .map(|(_, batch)| batch)
            .collect();
        for batch in &mut batches {
            self.send_instant_vector_batch(batch)?;
        }
        let mut combined_annotations = mimir_streamingpromql::types::Annotations::new();
        let mut encoded_stats = HashMap::new();
        let mut encoded_annotations = HashMap::new();
        for (request_index, info) in &summary.completed_nodes {
            let Some(node_index) = self.node_indices_by_request.get(*request_index).copied() else {
                return Err(Error::Message(format!(
                    "evaluation completed for unexpected request index {request_index}"
                )));
            };
            encoded_stats.insert(node_index, info.stats.encode());
            if self.send_per_node_annotations {
                if !info.annotations.is_empty() {
                    encoded_annotations.insert(
                        node_index,
                        encode_annotations(&info.annotations, &self.original_expression),
                    );
                }
            } else {
                combined_annotations.merge(&info.annotations);
            }
        }
        let stats = self.populate_stats(&summary.completed_nodes);
        self.writer
            .write(EvaluateQueryResponse {
                message: Some(ResponseMessage::EvaluationCompleted(
                    EvaluateQueryResponseEvaluationCompleted {
                        annotations: encode_annotations(
                            &combined_annotations,
                            &self.original_expression,
                        ),
                        stats,
                        per_node_stats: encoded_stats,
                        per_node_annotations: encoded_annotations,
                    },
                )),
            })
            .map_err(|err| Error::Message(err.to_string()))
    }
}

fn encode_series_metadata(metadata: &MqSeriesMetadata) -> SeriesMetadata {
    let labels: Vec<(String, String)> = metadata
        .labels
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    SeriesMetadata {
        labels: labels
            .into_iter()
            .map(|(name, value)| mimir_proto::compat::LabelAdapter { name, value })
            .collect(),
        drop_name: metadata.drop_name,
    }
}

fn encode_instant_vector_series_data(data: &MqInstantVectorSeriesData) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: data.floats.iter().map(encode_float_sample).collect(),
        histograms: data.histograms.iter().map(encode_histogram_point).collect(),
    }
}

fn encode_float_sample(point: &mimir_streamingpromql::types::FPoint) -> FloatSample {
    FloatSample {
        value: point.f,
        timestamp_ms: point.t,
    }
}

fn encode_histogram_point(point: &mimir_streamingpromql::types::HPoint) -> FloatHistogramPair {
    FloatHistogramPair {
        timestamp_ms: point.t,
        histogram: point.h.as_deref().map(encode_histogram),
    }
}

fn encode_histogram(histogram: &FloatHistogram) -> mimir_proto::cortexpb::FloatHistogram {
    mimir_proto::cortexpb::FloatHistogram {
        count: histogram.count,
        sum: histogram.sum,
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| mimir_proto::cortexpb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_buckets: histogram.negative_buckets.clone(),
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| mimir_proto::cortexpb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: histogram.positive_buckets.clone(),
        counter_reset_hint: histogram.counter_reset_hint as u32,
        custom_values: histogram.custom_values.clone(),
    }
}

fn encode_annotations(
    annotations: &mimir_streamingpromql::types::Annotations,
    original_expression: &str,
) -> Annotations {
    let (warnings, infos) = annotations.as_strings(original_expression, 0, 0);
    Annotations { warnings, infos }
}

enum NodeWork {
    Instant {
        node: Box<dyn Node>,
        operator: Box<dyn InstantVectorOperator>,
        series_count: Option<usize>,
        next_series_index: usize,
        done: bool,
        finished: bool,
    },
    Range {
        node: Box<dyn Node>,
        operator: Box<dyn RangeVectorOperator>,
        series_count: Option<usize>,
        next_series_index: usize,
        done: bool,
        finished: bool,
    },
    Scalar {
        node: Box<dyn Node>,
        operator: Box<dyn ScalarOperator>,
        done: bool,
        finished: bool,
    },
    String {
        node: Box<dyn Node>,
        operator: Box<dyn StringOperator>,
        done: bool,
        finished: bool,
    },
}

impl Drop for NodeWork {
    fn drop(&mut self) {
        self.close();
    }
}

impl NodeWork {
    fn is_done(&self) -> bool {
        match self {
            Self::Instant { done, .. } | Self::Range { done, .. } => *done,
            Self::Scalar { done, .. } | Self::String { done, .. } => *done,
        }
    }

    fn finish(&mut self) -> Result<(), Error> {
        match self {
            Self::Instant {
                operator, finished, ..
            } => {
                if !*finished {
                    operator.finished_reading()?;
                    *finished = true;
                }
                Ok(())
            }
            Self::Range {
                operator, finished, ..
            } => {
                if !*finished {
                    operator.finished_reading()?;
                    *finished = true;
                }
                Ok(())
            }
            Self::Scalar {
                operator, finished, ..
            } => {
                if !*finished {
                    operator.finished_reading()?;
                    *finished = true;
                }
                Ok(())
            }
            Self::String {
                operator, finished, ..
            } => {
                if !*finished {
                    operator.finished_reading()?;
                    *finished = true;
                }
                Ok(())
            }
        }
    }

    fn finalize(
        &mut self,
    ) -> Result<
        (
            mimir_streamingpromql::types::OperatorEvaluationStats,
            mimir_streamingpromql::types::Annotations,
        ),
        Error,
    > {
        match self {
            Self::Instant { operator, .. } => operator.finalize(),
            Self::Range { operator, .. } => operator.finalize(),
            Self::Scalar { operator, .. } => operator.finalize(),
            Self::String { operator, .. } => operator.finalize(),
        }
    }

    fn close(&mut self) {
        match self {
            Self::Instant { operator, .. } => operator.close(),
            Self::Range { operator, .. } => operator.close(),
            Self::Scalar { operator, .. } => operator.close(),
            Self::String { operator, .. } => operator.close(),
        }
    }

    fn perform_work(
        &mut self,
        observer: &mut dyn EvaluationObserver,
        cancel: &QueryCancelToken,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<bool, Error> {
        match self {
            Self::Instant {
                node,
                operator,
                series_count,
                next_series_index,
                done,
                ..
            } => {
                if *done {
                    return Ok(false);
                }
                let Some(count) = *series_count else {
                    let metadata = operator.series_metadata(&[], Arc::clone(tracker))?;
                    let count = metadata.len();
                    *series_count = Some(count);
                    observer.series_metadata_evaluated(node.as_ref(), metadata)?;
                    if count == 0 {
                        *done = true;
                        return Ok(false);
                    }
                    return Ok(true);
                };
                if *next_series_index >= count {
                    *done = true;
                    return Ok(false);
                }
                match operator.next_series() {
                    Ok(data) => {
                        let index = *next_series_index;
                        *next_series_index += 1;
                        observer.instant_vector_series_data_evaluated(
                            node.as_ref(),
                            index,
                            count,
                            data,
                        )?;
                        if *next_series_index >= count {
                            *done = true;
                        }
                        Ok(!*done)
                    }
                    Err(err) if err.is_eos() => Err(Error::Message(format!(
                        "expected {count} series, but only received {next_series_index}"
                    ))),
                    Err(err) => Err(err),
                }
            }
            Self::Range {
                node,
                operator,
                series_count,
                next_series_index,
                done,
                ..
            } => {
                if *done {
                    return Ok(false);
                }
                let Some(count) = *series_count else {
                    let metadata = operator.series_metadata(&[], Arc::clone(tracker))?;
                    let count = metadata.len();
                    *series_count = Some(count);
                    observer.series_metadata_evaluated(node.as_ref(), metadata)?;
                    if count == 0 {
                        *done = true;
                        return Ok(false);
                    }
                    return Ok(true);
                };
                if *next_series_index >= count {
                    *done = true;
                    return Ok(false);
                }
                operator.next_series()?;
                let mut step_index = 0;
                loop {
                    check_query_cancelled(cancel)?;
                    match operator.next_step_samples() {
                        Ok(step) => {
                            observer.range_vector_step_samples_evaluated(
                                node.as_ref(),
                                *next_series_index,
                                step_index,
                                &step,
                            )?;
                            step_index += 1;
                        }
                        Err(err) if err.is_eos() => break,
                        Err(err) => return Err(err),
                    }
                }
                *next_series_index += 1;
                if *next_series_index >= count {
                    *done = true;
                }
                Ok(!*done)
            }
            Self::Scalar {
                node,
                operator,
                done,
                ..
            } => {
                if *done {
                    return Ok(false);
                }
                let data = operator.get_values()?;
                observer.scalar_evaluated(node.as_ref(), data)?;
                *done = true;
                Ok(false)
            }
            Self::String {
                node,
                operator,
                done,
                ..
            } => {
                if *done {
                    return Ok(false);
                }
                let value = operator.get_value();
                observer.string_evaluated(node.as_ref(), &value)?;
                *done = true;
                Ok(false)
            }
        }
    }
}

fn check_query_cancelled(cancel: &QueryCancelToken) -> Result<(), Error> {
    match cancellation_error(cancel) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn evaluate_requests(
    evaluator: &mut Evaluator,
    observer: &mut dyn EvaluationObserver,
    cancel: &QueryCancelToken,
) -> Result<(), Error> {
    let scope_cancel = cancel.clone();
    let _scope = mimir_streamingpromql::evaluator::cancellation::enter(Arc::new(move || {
        cancellation_error(&scope_cancel)
    }));
    check_query_cancelled(cancel)?;
    let mut requests = CloseNodeRequestsOnDrop(std::mem::take(&mut evaluator.node_requests));
    let Some(first_request) = requests.0.first() else {
        return Err(Error::Message("no node requests provided".into()));
    };
    let tracker = Arc::clone(&first_request.tracker);

    (|| {
        for request in &mut requests.0 {
            check_query_cancelled(cancel)?;
            request
                .operator
                .as_operator()
                .prepare(&PrepareParams::default(), Arc::clone(&request.tracker))?;
        }
        for request in &mut requests.0 {
            check_query_cancelled(cancel)?;
            request.operator.as_operator().after_prepare()?;
        }
        Ok::<(), Error>(())
    })()?;

    if requests
        .0
        .iter()
        .any(|request| request.operator.kind() == MaterializedOperatorKind::Info)
    {
        return Err(Error::Message(
            "data label selector cannot be evaluated as a top-level result".into(),
        ));
    }

    let mut work = Vec::with_capacity(requests.0.len());
    for request in requests.0.drain(..) {
        let NodeEvaluationRequest {
            node,
            time_range: _,
            operator,
            tracker: _,
        } = request;
        let item = match operator {
            MaterializedOperator::Instant(operator) => NodeWork::Instant {
                node,
                operator,
                series_count: None,
                next_series_index: 0,
                done: false,
                finished: false,
            },
            MaterializedOperator::Range(operator) => NodeWork::Range {
                node,
                operator,
                series_count: None,
                next_series_index: 0,
                done: false,
                finished: false,
            },
            MaterializedOperator::Scalar(operator) => NodeWork::Scalar {
                node,
                operator,
                done: false,
                finished: false,
            },
            MaterializedOperator::String(operator) => NodeWork::String {
                node,
                operator,
                done: false,
                finished: false,
            },
            MaterializedOperator::Info(_) => {
                unreachable!("Info operators are rejected before work is created")
            }
        };
        work.push(item);
    }
    drop(requests);

    let mut remaining: Vec<usize> = (0..work.len()).collect();
    while !remaining.is_empty() {
        let mut next_remaining = Vec::with_capacity(remaining.len());
        for index in remaining {
            check_query_cancelled(cancel)?;
            let more = work[index].perform_work(observer, cancel, &tracker)?;
            if more || !work[index].is_done() {
                next_remaining.push(index);
            } else {
                work[index].finish()?;
            }
        }
        remaining = next_remaining;
    }

    check_query_cancelled(cancel)?;
    let mut summary = EvaluationSummary::default();
    for (index, item) in work.iter_mut().enumerate() {
        match item.finalize() {
            Ok((stats, annotations)) => {
                summary
                    .completed_nodes
                    .insert(index, NodeCompletionInfo { annotations, stats });
            }
            Err(err) => {
                close_evaluation_summary(&mut summary);
                return Err(err);
            }
        }
    }
    let result = (|| {
        check_query_cancelled(cancel)?;
        observer.evaluation_completed(&mut summary)?;
        Ok(())
    })();
    close_evaluation_summary(&mut summary);
    drop(work);
    if result.is_ok() {
        evaluator.summary = Some(summary);
    }
    result
}

#[cfg(test)]
#[path = "dispatcher_lazy_batch_tests.rs"]
mod lazy_batch_tests;

#[cfg(test)]
mod timeout_classification_tests {
    use super::*;

    #[test]
    fn timeout_classification_distinguishes_local_timer_from_inherited_and_storage_timeouts() {
        // 1. Local querier.timeout firing -> Internal ("context deadline exceeded: query timed out").
        let local = QueryCancelToken::background();
        local.cancel_local_timeout();
        let err = cancellation_error(&local).expect("local timeout error");
        let err_str = err.to_string();
        let (typ, msg) = split_storage_error(&err_str).expect("storage error marker");
        assert_eq!(typ, QueryErrorType::Internal);
        assert_eq!(msg, "context deadline exceeded: query timed out");

        // 2. Inherited parent context deadline wins first even if local timeout fires later.
        let inherited = QueryCancelToken::background();
        inherited.cancel_parent("context deadline exceeded".to_string());
        inherited.cancel_local_timeout();
        assert!(!inherited.is_local_timeout());
        let inh_err = cancellation_error(&inherited).expect("inherited deadline error");
        let inh_str = inh_err.to_string();
        let (inh_typ, inh_msg) = split_storage_error(&inh_str).expect("storage error marker");
        assert_eq!(inh_typ, QueryErrorType::Timeout);
        assert_eq!(inh_msg, "context deadline exceeded");

        // 3. Storage-side PromQL ErrQueryTimeout -> Timeout (NOT reclassified as Internal).
        let storage_timeout = storage_error("query timed out in expression evaluation").to_string();
        let (st_typ, st_msg) = split_storage_error(&storage_timeout).expect("marker");
        assert_eq!(st_typ, QueryErrorType::Timeout);
        assert_eq!(st_msg, "query timed out in expression evaluation");

        // 4. ERROR_CAUSE_TOO_BUSY -> Timeout.
        let busy = storage_error("ingester is too busy").to_string();
        let (busy_typ, _) = split_storage_error(&busy).expect("marker");
        assert_eq!(busy_typ, QueryErrorType::Timeout);
    }

    #[tokio::test]
    async fn query_cancel_guard_seeds_stream_deadline_from_min_of_worker_and_local_timeout() {
        use std::time::{Duration, Instant};

        // Unbounded worker + zero query_timeout -> no deadline.
        let unbounded = WorkerContext::background();
        let guard_none = QueryCancelGuard::new(&unbounded, Duration::ZERO);
        assert!(guard_none.token.ctx.deadline().is_none());
        drop(guard_none);

        // Local query_timeout only -> seeded to ~now + timeout.
        let before = Instant::now();
        let guard_local = QueryCancelGuard::new(&unbounded, Duration::from_secs(5));
        let dl = guard_local
            .token
            .ctx
            .deadline()
            .expect("local deadline seeded");
        assert!(dl >= before + Duration::from_secs(4));
        assert!(dl <= Instant::now() + Duration::from_secs(6));
        drop(guard_local);

        // Worker deadline shorter than local timeout -> worker deadline wins.
        let short_worker_dl = Instant::now() + Duration::from_secs(2);
        let bounded_short = WorkerContext::background().with_deadline(short_worker_dl);
        let guard_worker = QueryCancelGuard::new(&bounded_short, Duration::from_secs(30));
        assert_eq!(guard_worker.token.ctx.deadline(), Some(short_worker_dl));
        drop(guard_worker);

        // Local timeout shorter than worker deadline -> local timeout wins (bracketed lower + upper).
        let long_worker_dl = crate::block_streaming::now_instant() + Duration::from_secs(60);
        let bounded_long = WorkerContext::background().with_deadline(long_worker_dl);
        let min_before = crate::block_streaming::now_instant();
        let guard_min = QueryCancelGuard::new(&bounded_long, Duration::from_secs(12));
        let min_after = crate::block_streaming::now_instant();
        let min_dl = guard_min.token.ctx.deadline().expect("min deadline seeded");
        assert!(min_dl >= min_before + Duration::from_secs(12));
        assert!(min_dl <= min_after + Duration::from_secs(12));
        assert!(min_dl < long_worker_dl);
        drop(guard_min);

        // Local timeout expiration still classifies as Internal LOCAL_QUERY_TIMEOUT even if a
        // late parent cancellation arrives before classification (F8 / F30).
        let late_parent = WorkerContext::background();
        let guard_expire_local = QueryCancelGuard::new(&late_parent, Duration::from_millis(20));
        guard_expire_local.token.ctx.cancelled().await;
        assert!(guard_expire_local.token.is_local_timeout());
        late_parent.cancel("late parent cancel");
        guard_expire_local
            .token
            .cancel_parent("late parent cancel".to_string());
        tokio::task::yield_now().await;
        assert!(
            guard_expire_local.token.is_local_timeout(),
            "late parent cancellation must not reclassify an already-won local timeout"
        );
        let err = cancellation_error(&guard_expire_local.token).expect("local timeout error");
        let err_str = err.to_string();
        let (typ, msg) = split_storage_error(&err_str).expect("storage error marker");
        assert_eq!(typ, QueryErrorType::Internal);
        assert_eq!(msg, LOCAL_QUERY_TIMEOUT);
        drop(guard_expire_local);

        // Inherited worker deadline expiration classifies as Timeout, NOT Internal.
        let expire_worker = WorkerContext::background().with_timeout(Duration::from_millis(20));
        let guard_expire_parent = QueryCancelGuard::new(&expire_worker, Duration::from_secs(30));
        guard_expire_parent.token.ctx.cancelled().await;
        assert!(!guard_expire_parent.token.is_local_timeout());
        let err = cancellation_error(&guard_expire_parent.token).expect("parent timeout error");
        let err_str = err.to_string();
        let (typ, msg) = split_storage_error(&err_str).expect("storage error marker");
        assert_eq!(typ, QueryErrorType::Timeout);
        assert_eq!(msg, "context deadline exceeded");
        drop(guard_expire_parent);

        // Both deadlines already expired before the watcher ever runs:
        // earlier local deadline MUST win as Internal LOCAL_QUERY_TIMEOUT.
        let later_worker = WorkerContext::background().with_timeout(Duration::from_millis(30));
        let guard_both_local = QueryCancelGuard::new(&later_worker, Duration::from_millis(10));
        std::thread::sleep(Duration::from_millis(45));
        guard_both_local.token.ctx.cancelled().await;
        assert!(
            guard_both_local.token.is_local_timeout(),
            "earlier local deadline must win when both deadlines expire before watcher poll"
        );
        let err = cancellation_error(&guard_both_local.token).expect("local timeout error");
        let err_str = err.to_string();
        let (typ, msg) = split_storage_error(&err_str).expect("storage error marker");
        assert_eq!(typ, QueryErrorType::Internal);
        assert_eq!(msg, LOCAL_QUERY_TIMEOUT);
        drop(guard_both_local);

        // Both deadlines already expired before the watcher ever runs:
        // earlier worker deadline MUST win as Timeout.
        let earlier_worker = WorkerContext::background().with_timeout(Duration::from_millis(10));
        let guard_both_worker = QueryCancelGuard::new(&earlier_worker, Duration::from_millis(30));
        std::thread::sleep(Duration::from_millis(45));
        guard_both_worker.token.ctx.cancelled().await;
        assert!(
            !guard_both_worker.token.is_local_timeout(),
            "earlier worker deadline must win when both deadlines expire before watcher poll"
        );
        let err = cancellation_error(&guard_both_worker.token).expect("worker timeout error");
        let err_str = err.to_string();
        let (typ, msg) = split_storage_error(&err_str).expect("storage error marker");
        assert_eq!(typ, QueryErrorType::Timeout);
        assert_eq!(msg, "context deadline exceeded");
        drop(guard_both_worker);
    }
}
