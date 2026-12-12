//! Distributor search (label names/values) fanout and merge.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor_search.go.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, StreamExt};
use mimir_proto::client::compat::{to_label_matchers, PromLabelMatcher};
use mimir_proto::ingesterpb::{self, SearchLabelNamesRequest, SearchLabelValuesRequest};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};
use mimir_ring::ring::replication_set::{
    do_until_quorum_without_successful_context_cancellation, DoUntilQuorumConfig,
};
use mimir_ring::ring::replication_set_tracker::{
    BoxDynError, CancelCauseFunc, RingContext, ZoneSorter,
};
use mimir_ring::ring::replication_strategy::ReplicationSet;
use parking_lot::Mutex;
use tokio::sync::mpsc;

pub use mimir_tsdb::search::{FuzzAlg, SearchHints, SearchOrdering, SearchResult};

use crate::query::{
    DistributorQuery, IngesterQueryClient, QueryContext, QueryError, ResponseStream,
};

/// Wire-decoupled search parameters (streaminglabelvalues.Params).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchParams {
    pub terms: Vec<String>,
    pub case_sensitive: bool,
    /// Raw streaminglabelvalues.FuzzAlg value. Kept as an integer so an
    /// unknown algorithm can reach params_to_proto and be rejected instead
    /// of silently becoming the zero-value (subsequence) algorithm.
    pub fuzz_alg: u8,
    pub fuzz_threshold: i32,
}

pub type Params = SearchParams;

pub const FUZZ_ALG_SUBSEQUENCE: u8 = 0;
pub const FUZZ_ALG_JARO_WINKLER: u8 = 1;
pub const FUZZ_ALG_SUBSTRING_LEFT: u8 = 2;
pub const FUZZ_ALG_SUBSTRING: u8 = 3;

impl From<&SearchHints> for SearchParams {
    fn from(hints: &SearchHints) -> Self {
        Self {
            terms: hints.terms.clone(),
            case_sensitive: hints.case_sensitive,
            fuzz_alg: hints.fuzz_alg as u8,
            fuzz_threshold: hints.fuzz_threshold,
        }
    }
}

impl SearchParams {
    pub fn new(
        terms: Vec<String>,
        case_sensitive: bool,
        fuzz_alg: u8,
        fuzz_threshold: i32,
    ) -> Self {
        Self {
            terms,
            case_sensitive,
            fuzz_alg,
            fuzz_threshold,
        }
    }

    pub fn from_fuzz_alg(
        terms: Vec<String>,
        case_sensitive: bool,
        fuzz_alg: FuzzAlg,
        fuzz_threshold: i32,
    ) -> Self {
        Self {
            terms,
            case_sensitive,
            fuzz_alg: fuzz_alg as u8,
            fuzz_threshold,
        }
    }

    pub fn validated(self) -> Result<Self, QueryError> {
        if self.fuzz_alg > FUZZ_ALG_SUBSTRING {
            return Err(QueryError::message(format!(
                "unknown fuzz algorithm {}",
                self.fuzz_alg
            )));
        }
        if !(0..=100).contains(&self.fuzz_threshold) {
            return Err(QueryError::message(format!(
                "fuzz threshold {} out of [0,100]",
                self.fuzz_threshold
            )));
        }
        if let Some(idx) = self.terms.iter().position(String::is_empty) {
            return Err(QueryError::message(format!("search term {idx} is empty")));
        }
        Ok(self)
    }
}

pub struct ConcurrentSearchResultSet {
    stream_cancel: Option<CancelCauseFunc>,
    cancel: Option<CancelCauseFunc>,
    rx: mpsc::Receiver<SearchResult>,
    done: Option<tokio::task::JoinHandle<()>>,
    state: Arc<Mutex<ConcurrentState>>,
    cur: SearchResult,
    close_result: Option<Result<(), QueryError>>,
}

#[derive(Default)]
struct ConcurrentState {
    warnings: Vec<String>,
    err: Option<QueryError>,
}

impl ConcurrentSearchResultSet {
    pub fn new(
        ctx: &RingContext,
        mut child: Box<dyn SearchResultSet>,
        stream_cancel: Option<CancelCauseFunc>,
        buffer_size: usize,
    ) -> Self {
        let (ctx, cancel) = ctx.with_cancel_cause();
        let (tx, rx) = mpsc::channel(buffer_size.max(1));
        let state = Arc::new(Mutex::new(ConcurrentState::default()));
        let producer_state = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            loop {
                if !child.next().await {
                    break;
                }
                let result = child.at();
                {
                    let mut current = producer_state.lock();
                    current.warnings = child.warnings();
                }
                tokio::select! {
                    biased;
                    _ = ctx.done() => break,
                    sent = tx.send(result) => {
                        if sent.is_err() {
                            break;
                        }
                    }
                }
            }
            let mut current = producer_state.lock();
            current.err = child.err();
            current.warnings = child.warnings();
        });
        Self {
            stream_cancel,
            cancel: Some(cancel),
            rx,
            done: Some(handle),
            state,
            cur: empty_result(),
            close_result: None,
        }
    }
}

#[async_trait]
impl SearchResultSet for ConcurrentSearchResultSet {
    async fn next(&mut self) -> bool {
        match self.rx.recv().await {
            Some(result) => {
                self.cur = result;
                true
            }
            None => false,
        }
    }

    fn at(&self) -> SearchResult {
        self.cur.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.state.lock().warnings.clone()
    }

    fn err(&self) -> Option<QueryError> {
        self.state.lock().err.clone()
    }

    fn close(&mut self) -> Result<(), QueryError> {
        if let Some(result) = &self.close_result {
            return result.clone();
        }
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel(None);
        }
        if let Some(cancel) = self.stream_cancel.take() {
            cancel.cancel(None);
        }
        self.rx.close();
        self.close_result = Some(Ok(()));
        self.close_result.clone().unwrap_or(Ok(()))
    }
}

impl Drop for ConcurrentSearchResultSet {
    fn drop(&mut self) {
        if let Some(cancel) = self.stream_cancel.take() {
            cancel.cancel(None);
        }
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel(None);
        }
        if let Some(handle) = self.done.take() {
            handle.abort();
        }
    }
}

/// Converts search params to the wire filter. Nil/empty params return None,
/// which the ingester treats as accept-all.
pub fn params_to_proto(
    params: Option<&SearchParams>,
) -> Result<Option<ingesterpb::SearchFilter>, QueryError> {
    let Some(params) = params else {
        return Ok(None);
    };
    if params.terms.is_empty() {
        return Ok(None);
    }

    let fuzz_alg = match params.fuzz_alg {
        FUZZ_ALG_SUBSEQUENCE => ingesterpb::search_filter::FuzzAlg::Subsequence,
        FUZZ_ALG_JARO_WINKLER => ingesterpb::search_filter::FuzzAlg::JaroWinkler,
        FUZZ_ALG_SUBSTRING_LEFT => ingesterpb::search_filter::FuzzAlg::SubstringLeft,
        FUZZ_ALG_SUBSTRING => ingesterpb::search_filter::FuzzAlg::Substring,
        other => {
            return Err(QueryError::message(format!(
                "unknown fuzz algorithm {other}"
            )));
        }
    };

    Ok(Some(ingesterpb::SearchFilter {
        terms: params.terms.clone(),
        case_insensitive: !params.case_sensitive,
        fuzz_alg: fuzz_alg as i32,
        fuzz_threshold: params.fuzz_threshold,
    }))
}

/// Defaults nil hints to ORDER_BY_VALUE_ASC.
pub fn ordering_to_proto(hints: Option<&SearchHints>) -> ingesterpb::SearchOrdering {
    match hints.map(|h| h.order_by) {
        Some(SearchOrdering::ValueDesc) => ingesterpb::SearchOrdering::OrderByValueDesc,
        Some(SearchOrdering::ScoreDesc) => ingesterpb::SearchOrdering::OrderByScoreDesc,
        _ => ingesterpb::SearchOrdering::OrderByValueAsc,
    }
}

pub fn build_search_label_names_request(
    from: i64,
    to: i64,
    params: Option<&SearchParams>,
    hints: Option<&SearchHints>,
    matchers: &[PromLabelMatcher],
) -> Result<SearchLabelNamesRequest, QueryError> {
    let wire_matchers = to_label_matchers(matchers).map_err(QueryError::message)?;
    let filter = params_to_proto(params)?;
    Ok(SearchLabelNamesRequest {
        start_timestamp_ms: from,
        end_timestamp_ms: to,
        matchers: wire_matchers,
        filter,
        ordering: ordering_to_proto(hints) as i32,
        limit: hints_limit(hints),
    })
}

pub fn build_search_label_values_request(
    from: i64,
    to: i64,
    name: &str,
    params: Option<&SearchParams>,
    hints: Option<&SearchHints>,
    matchers: &[PromLabelMatcher],
) -> Result<SearchLabelValuesRequest, QueryError> {
    let wire_matchers = to_label_matchers(matchers).map_err(QueryError::message)?;
    let filter = params_to_proto(params)?;
    Ok(SearchLabelValuesRequest {
        start_timestamp_ms: from,
        end_timestamp_ms: to,
        name: name.to_string(),
        matchers: wire_matchers,
        filter,
        ordering: ordering_to_proto(hints) as i32,
        limit: hints_limit(hints),
    })
}

fn hints_limit(hints: Option<&SearchHints>) -> i64 {
    match hints {
        Some(h) => i64::try_from(h.limit).unwrap_or(i64::MAX),
        None => 0,
    }
}

/// Iterator over search results, matching Prometheus storage.SearchResultSet.
#[async_trait]
impl<T, R> ResponseStream<R> for Box<T>
where
    T: ResponseStream<R> + ?Sized,
    R: Send + 'static,
{
    fn recv<'a>(&'a mut self) -> futures::future::BoxFuture<'a, Result<Option<R>, QueryError>> {
        (**self).recv()
    }
}

#[async_trait]
pub trait SearchResultSet: Send {
    async fn next(&mut self) -> bool;
    /// Must be idempotent: repeated calls between next calls return the
    /// same value.
    fn at(&self) -> SearchResult;
    fn warnings(&self) -> Vec<String>;
    fn err(&self) -> Option<QueryError>;
    fn close(&mut self) -> Result<(), QueryError>;
}

#[async_trait]
impl<T> SearchResultSet for Box<T>
where
    T: SearchResultSet + ?Sized,
{
    async fn next(&mut self) -> bool {
        (**self).next().await
    }

    fn at(&self) -> SearchResult {
        (**self).at()
    }

    fn warnings(&self) -> Vec<String> {
        (**self).warnings()
    }

    fn err(&self) -> Option<QueryError> {
        (**self).err()
    }

    fn close(&mut self) -> Result<(), QueryError> {
        (**self).close()
    }
}

fn empty_result() -> SearchResult {
    SearchResult {
        value: String::new(),
        score: 0.0,
    }
}

fn push_warning(warnings: &mut Vec<String>, warning: String) {
    if !warnings.contains(&warning) {
        warnings.push(warning);
    }
}

fn append_warnings(warnings: &mut Vec<String>, other: Vec<String>) {
    for warning in other {
        push_warning(warnings, warning);
    }
}

fn join_errors(errors: Vec<Option<QueryError>>) -> Option<QueryError> {
    let mut errors: Vec<QueryError> = errors.into_iter().flatten().collect();
    match errors.len() {
        0 => None,
        1 => errors.pop(),
        _ => Some(QueryError::message(
            errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )),
    }
}

/// Adapts an ingester search stream to a SearchResultSet.
///
/// Per-batch warnings accumulate across the full stream, including
/// warning-only trailer batches. Not safe for concurrent use.
pub struct IngesterSearchResultSet {
    stream: Option<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>>,
    stream_cancel: Option<CancelCauseFunc>,
    dsc_cancel: Option<CancelCauseFunc>,

    batch: Option<ingesterpb::SearchResultBatch>,
    idx: usize,
    cur: SearchResult,

    warnings: Vec<String>,
    err: Option<QueryError>,
    done: bool,
}

impl IngesterSearchResultSet {
    pub fn new<S>(
        stream: S,
        stream_cancel: Option<CancelCauseFunc>,
        dsc_cancel: Option<CancelCauseFunc>,
    ) -> Self
    where
        S: ResponseStream<ingesterpb::SearchResultBatch> + 'static,
    {
        Self::from_boxed(Box::new(stream), stream_cancel, dsc_cancel)
    }

    /// Convenience constructor over a stream with no cancellation resources.
    pub fn from_stream<S>(stream: S) -> Self
    where
        S: ResponseStream<ingesterpb::SearchResultBatch> + 'static,
    {
        Self::from_boxed(Box::new(stream), None, None)
    }

    /// Convenience constructor over already-received batches.
    pub fn from_batches(
        batches: Vec<ingesterpb::SearchResultBatch>,
        stream_cancel: Option<CancelCauseFunc>,
        dsc_cancel: Option<CancelCauseFunc>,
    ) -> Self {
        Self::from_boxed(
            Box::new(crate::query::VecResponseStream::new(batches)),
            stream_cancel,
            dsc_cancel,
        )
    }

    pub fn from_boxed(
        stream: Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>,
        stream_cancel: Option<CancelCauseFunc>,
        dsc_cancel: Option<CancelCauseFunc>,
    ) -> Self {
        Self {
            stream: Some(stream),
            stream_cancel,
            dsc_cancel,
            batch: None,
            idx: 0,
            cur: empty_result(),
            warnings: Vec::new(),
            err: None,
            done: false,
        }
    }

    /// Advances and caches the result so at is idempotent.
    pub async fn next(&mut self) -> bool {
        if self.done || self.err.is_some() {
            return false;
        }
        if let Some(result) = self
            .batch
            .as_ref()
            .and_then(|batch| batch.results.get(self.idx))
        {
            self.cur = SearchResult {
                value: result.value.clone(),
                score: result.score,
            };
            self.idx += 1;
            return true;
        }

        while !self.done && self.err.is_none() {
            let Some(stream) = self.stream.as_mut() else {
                self.done = true;
                return false;
            };
            match stream.recv().await {
                Ok(Some(batch)) => {
                    for warning in &batch.warnings {
                        push_warning(&mut self.warnings, warning.clone());
                    }
                    if let Some(first) = batch.results.first() {
                        self.cur = SearchResult {
                            value: first.value.clone(),
                            score: first.score,
                        };
                        self.idx = 1;
                        self.batch = Some(batch);
                        return true;
                    }
                    // Warning-only batch: keep pulling.
                }
                Ok(None) => {
                    self.done = true;
                    return false;
                }
                Err(err) => {
                    self.err = Some(err);
                    return false;
                }
            }
        }
        false
    }

    pub fn at(&self) -> SearchResult {
        self.cur.clone()
    }

    pub fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }

    pub fn err(&self) -> Option<QueryError> {
        self.err.clone()
    }

    pub fn close(&mut self) -> Result<(), QueryError> {
        if let Some(cancel) = self.stream_cancel.take() {
            cancel.cancel(None);
        }
        if let Some(cancel) = self.dsc_cancel.take() {
            cancel.cancel(None);
        }
        self.stream.take();
        self.done = true;
        Ok(())
    }
}

impl Drop for IngesterSearchResultSet {
    fn drop(&mut self) {
        if let Some(cancel) = self.stream_cancel.take() {
            cancel.cancel(None);
        }
        if let Some(cancel) = self.dsc_cancel.take() {
            cancel.cancel(None);
        }
    }
}

#[async_trait]
impl SearchResultSet for IngesterSearchResultSet {
    async fn next(&mut self) -> bool {
        IngesterSearchResultSet::next(self).await
    }

    fn at(&self) -> SearchResult {
        IngesterSearchResultSet::at(self)
    }

    fn warnings(&self) -> Vec<String> {
        IngesterSearchResultSet::warnings(self)
    }

    fn err(&self) -> Option<QueryError> {
        IngesterSearchResultSet::err(self)
    }

    fn close(&mut self) -> Result<(), QueryError> {
        IngesterSearchResultSet::close(self)
    }
}

pub fn new_ingester_search_result_set<S>(
    stream: S,
    stream_cancel: Option<CancelCauseFunc>,
    dsc_cancel: Option<CancelCauseFunc>,
) -> IngesterSearchResultSet
where
    S: ResponseStream<ingesterpb::SearchResultBatch> + 'static,
{
    IngesterSearchResultSet::new(stream, stream_cancel, dsc_cancel)
}

pub struct ErrSearchResultSet {
    err: QueryError,
}

impl ErrSearchResultSet {
    pub fn new(err: QueryError) -> Self {
        Self { err }
    }
}

#[async_trait]
impl SearchResultSet for ErrSearchResultSet {
    async fn next(&mut self) -> bool {
        false
    }

    fn at(&self) -> SearchResult {
        empty_result()
    }

    fn warnings(&self) -> Vec<String> {
        Vec::new()
    }

    fn err(&self) -> Option<QueryError> {
        Some(self.err.clone())
    }

    fn close(&mut self) -> Result<(), QueryError> {
        Ok(())
    }
}

pub fn err_search_result_set(err: QueryError) -> Box<dyn SearchResultSet> {
    Box::new(ErrSearchResultSet::new(err))
}

pub struct EmptySearchResultSet;

#[async_trait]
impl SearchResultSet for EmptySearchResultSet {
    async fn next(&mut self) -> bool {
        false
    }

    fn at(&self) -> SearchResult {
        empty_result()
    }

    fn warnings(&self) -> Vec<String> {
        Vec::new()
    }

    fn err(&self) -> Option<QueryError> {
        None
    }

    fn close(&mut self) -> Result<(), QueryError> {
        Ok(())
    }
}

/// Runs n jobs, accumulating their result sets. If any job fails, every
/// set returned by an already-successful job is closed before the error is
/// returned, preventing stranded gRPC streams.
pub async fn collect_or_cleanup_search_sets<R, F, Fut>(
    ctx: &RingContext,
    n: usize,
    run_job: F,
) -> Result<Vec<R>, QueryError>
where
    R: SearchResultSet,
    F: Fn(RingContext, usize) -> Fut + Send + Sync,
    Fut: Future<Output = Result<Vec<R>, QueryError>> + Send,
{
    let (job_ctx, cancel) = ctx.with_cancel_cause();
    let run_job = Arc::new(run_job);
    let mut jobs = FuturesUnordered::new();
    for idx in 0..n {
        let job_ctx = job_ctx.clone();
        let run_job = Arc::clone(&run_job);
        jobs.push(async move { run_job(job_ctx, idx).await });
    }

    let mut sources = Vec::new();
    while let Some(result) = jobs.next().await {
        match result {
            Ok(mut sets) => sources.append(&mut sets),
            Err(err) => {
                // Cancel the remaining jobs and close every set returned by
                // jobs that completed successfully before the failure.
                cancel.cancel(Some(Arc::new(err.clone()) as BoxDynError));
                drop(jobs);
                for source in &mut sources {
                    let _ = source.close();
                }
                return Err(err);
            }
        }
    }

    cancel.cancel(None);
    Ok(sources)
}

// ----------------------------------------------------------------------
// Search result set merge
// ----------------------------------------------------------------------

struct LimitSearchResultSet {
    inner: Box<dyn SearchResultSet>,
    limit: usize,
    emitted: usize,
}

#[async_trait]
impl SearchResultSet for LimitSearchResultSet {
    async fn next(&mut self) -> bool {
        if self.limit > 0 && self.emitted >= self.limit {
            return false;
        }
        if self.inner.next().await {
            self.emitted += 1;
            true
        } else {
            false
        }
    }

    fn at(&self) -> SearchResult {
        self.inner.at()
    }

    fn warnings(&self) -> Vec<String> {
        self.inner.warnings()
    }

    fn err(&self) -> Option<QueryError> {
        self.inner.err()
    }

    fn close(&mut self) -> Result<(), QueryError> {
        self.inner.close()
    }
}

struct MergingSearchResultSet {
    a: Box<dyn SearchResultSet>,
    b: Box<dyn SearchResultSet>,
    order: SearchOrdering,
    value_order: bool,
    limit: usize,
    emitted: usize,
    curr: SearchResult,
    a_val: SearchResult,
    b_val: SearchResult,
    a_ok: bool,
    b_ok: bool,
    a_init: bool,
    b_init: bool,
    done: bool,
}

impl MergingSearchResultSet {
    fn new(
        a: Box<dyn SearchResultSet>,
        b: Box<dyn SearchResultSet>,
        order: SearchOrdering,
        limit: usize,
    ) -> Self {
        Self {
            a,
            b,
            order,
            value_order: matches!(order, SearchOrdering::ValueAsc | SearchOrdering::ValueDesc),
            limit,
            emitted: 0,
            curr: empty_result(),
            a_val: empty_result(),
            b_val: empty_result(),
            a_ok: false,
            b_ok: false,
            a_init: false,
            b_init: false,
            done: false,
        }
    }

    async fn advance_a(&mut self) {
        self.a_ok = self.a.next().await;
        if self.a_ok {
            self.a_val = self.a.at();
        }
    }

    async fn advance_b(&mut self) {
        self.b_ok = self.b.next().await;
        if self.b_ok {
            self.b_val = self.b.at();
        }
    }
}

fn compare_results(a: &SearchResult, b: &SearchResult, order: SearchOrdering) -> Ordering {
    match order {
        SearchOrdering::ValueDesc => b.value.cmp(&a.value),
        SearchOrdering::ScoreDesc => b
            .score
            .total_cmp(&a.score)
            .then_with(|| a.value.cmp(&b.value)),
        SearchOrdering::ValueAsc => a.value.cmp(&b.value),
    }
}

#[async_trait]
impl SearchResultSet for MergingSearchResultSet {
    async fn next(&mut self) -> bool {
        if self.done {
            return false;
        }
        if self.limit > 0 && self.emitted >= self.limit {
            self.done = true;
            return false;
        }

        if !self.a_init {
            self.advance_a().await;
            self.a_init = true;
        }
        if !self.b_init {
            self.advance_b().await;
            self.b_init = true;
        }

        if !self.a_ok && !self.b_ok {
            self.done = true;
            return false;
        }

        if !self.a_ok {
            self.curr = self.b_val.clone();
            self.advance_b().await;
        } else if !self.b_ok {
            self.curr = self.a_val.clone();
            self.advance_a().await;
        } else {
            match compare_results(&self.a_val, &self.b_val, self.order) {
                Ordering::Less => {
                    self.curr = self.a_val.clone();
                    self.advance_a().await;
                }
                Ordering::Greater => {
                    self.curr = self.b_val.clone();
                    self.advance_b().await;
                }
                Ordering::Equal => {
                    if self.value_order && self.b_val.score > self.a_val.score {
                        self.curr = self.b_val.clone();
                    } else {
                        self.curr = self.a_val.clone();
                    }
                    self.advance_a().await;
                    self.advance_b().await;
                }
            }
        }

        self.emitted += 1;
        true
    }

    fn at(&self) -> SearchResult {
        self.curr.clone()
    }

    fn warnings(&self) -> Vec<String> {
        let mut warnings = self.a.warnings();
        append_warnings(&mut warnings, self.b.warnings());
        warnings
    }

    fn err(&self) -> Option<QueryError> {
        join_errors(vec![self.a.err(), self.b.err()])
    }

    fn close(&mut self) -> Result<(), QueryError> {
        let a = self.a.close();
        let b = self.b.close();
        join_errors(vec![a.err(), b.err()]).map_or(Ok(()), Err)
    }
}

/// Merges pre-sorted result sets according to hints.order_by and
/// hints.limit, deduplicating by value and preserving leaf scores.
pub fn merge_search_result_sets<R>(
    sets: Vec<R>,
    hints: Option<&SearchHints>,
) -> Box<dyn SearchResultSet>
where
    R: SearchResultSet + 'static,
{
    let order = hints.map(|h| h.order_by).unwrap_or_default();
    let limit = hints.map(|h| h.limit).unwrap_or(0);
    pairwise_merge_search_sets(sets, order, limit)
}

fn pairwise_merge_search_sets<R>(
    mut sets: Vec<R>,
    order: SearchOrdering,
    limit: usize,
) -> Box<dyn SearchResultSet>
where
    R: SearchResultSet + 'static,
{
    match sets.len() {
        0 => Box::new(EmptySearchResultSet),
        1 => {
            let Some(set) = sets.pop() else {
                return Box::new(EmptySearchResultSet);
            };
            if limit > 0 {
                Box::new(LimitSearchResultSet {
                    inner: Box::new(set),
                    limit,
                    emitted: 0,
                })
            } else {
                Box::new(set)
            }
        }
        _ => {
            let right = sets.split_off(sets.len() / 2);
            let left = pairwise_merge_search_sets(sets, order, limit);
            let right = pairwise_merge_search_sets(right, order, limit);
            Box::new(MergingSearchResultSet::new(left, right, order, limit))
        }
    }
}

// ----------------------------------------------------------------------
// Distributor query fanout
// ----------------------------------------------------------------------

impl DistributorQuery {
    pub async fn search_label_names(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Box<dyn SearchResultSet>, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let req = Arc::new(build_search_label_names_request(
            from, to, params, hints, matchers,
        )?);
        let user_id = ctx.user_id.clone();
        let sources = self
            .open_ingester_search_streams(ctx, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move { client.search_label_names(&rctx, &user_id, &req).await }
            })
            .await?;
        Ok(merge_search_result_sets(sources, hints))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn search_label_values(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Result<Box<dyn SearchResultSet>, QueryError> {
        let replication_sets =
            self.get_ingester_replication_sets_for_query(&ctx.user_id, matchers)?;
        let req = Arc::new(build_search_label_values_request(
            from, to, name, params, hints, matchers,
        )?);
        let user_id = ctx.user_id.clone();
        let sources = self
            .open_ingester_search_streams(ctx, &replication_sets, move |rctx, client| {
                let req = Arc::clone(&req);
                let user_id = user_id.clone();
                async move { client.search_label_values(&rctx, &user_id, &req).await }
            })
            .await?;
        Ok(merge_search_result_sets(sources, hints))
    }

    /// Go-style convenience wrapper: setup errors are surfaced as an
    /// ErrSearchResultSet instead of a Result.
    pub async fn search_label_names_result_set(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self
            .search_label_names(ctx, from, to, params, hints, matchers)
            .await
        {
            Ok(set) => set,
            Err(err) => err_search_result_set(err),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn search_label_values_result_set(
        &self,
        ctx: &QueryContext,
        from: i64,
        to: i64,
        name: &str,
        params: Option<&SearchParams>,
        hints: Option<&SearchHints>,
        matchers: &[PromLabelMatcher],
    ) -> Box<dyn SearchResultSet> {
        match self
            .search_label_values(ctx, from, to, name, params, hints, matchers)
            .await
        {
            Ok(set) => set,
            Err(err) => err_search_result_set(err),
        }
    }

    /// Fans the open-stream call out across quorum-many ingesters, one
    /// DoUntilQuorum per replication set. Successful streams are rooted in
    /// the caller's context; if any set fails, already-opened streams are
    /// closed by collect_or_cleanup_search_sets.
    pub async fn open_ingester_search_streams<F, Fut>(
        &self,
        ctx: &QueryContext,
        replication_sets: &[ReplicationSet],
        open: F,
    ) -> Result<Vec<Box<dyn SearchResultSet>>, QueryError>
    where
        F: Fn(RingContext, Arc<dyn IngesterQueryClient>) -> Fut + Send + Sync + 'static,
        Fut: Future<
                Output = Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>,
            > + Send
            + 'static,
    {
        if replication_sets.is_empty() {
            return Ok(Vec::new());
        }

        let sets = Arc::new(replication_sets.to_vec());
        let configs = Arc::new(
            sets.iter()
                .map(|set| self.search_quorum_config(std::slice::from_ref(set)))
                .collect::<Vec<_>>(),
        );
        let open = Arc::new(open);
        let pool = Arc::clone(&self.client_pool);
        let caller_ring = ctx.ring.clone();

        collect_or_cleanup_search_sets(&ctx.ring, sets.len(), move |job_ctx, idx| {
            let set = sets.get(idx).cloned();
            let config = configs.get(idx).cloned();
            let open = Arc::clone(&open);
            let pool = Arc::clone(&pool);
            let caller_ring = caller_ring.clone();
            async move {
                let (Some(set), Some(config)) = (set, config) else {
                    return Err(QueryError::message(
                        "search replication set index out of range",
                    ));
                };
                let wrapped = move |_rctx: RingContext,
                                    ingester: InstanceDesc,
                                    dsc_cancel: CancelCauseFunc| {
                    let open = Arc::clone(&open);
                    let pool = Arc::clone(&pool);
                    let caller_ring = caller_ring.clone();
                    async move {
                        let client = match pool.get_client_for_instance(&ingester).await {
                            Ok(client) => client,
                            Err(err) => {
                                dsc_cancel.cancel(Some(Arc::new(err.clone()) as BoxDynError));
                                return Err(Arc::new(err) as BoxDynError);
                            }
                        };

                        // Survivor streams must be rooted in the caller's
                        // context, not the DoUntilQuorum job context.
                        let (stream_ctx, stream_cancel) = caller_ring.with_cancel_cause();
                        let prefetcher_ctx = stream_ctx.clone();
                        let stream = match open(stream_ctx, client).await {
                            Ok(stream) => stream,
                            Err(err) => {
                                let cause = Arc::new(err.clone()) as BoxDynError;
                                stream_cancel.cancel(Some(Arc::clone(&cause)));
                                dsc_cancel.cancel(Some(cause));
                                return Err(Arc::new(err) as BoxDynError);
                            }
                        };

                        let cancellation_probe = stream_cancel.clone();
                        let inner = Box::new(IngesterSearchResultSet::from_boxed(
                            stream,
                            Some(stream_cancel),
                            Some(dsc_cancel),
                        )) as Box<dyn SearchResultSet>;
                        Ok(Box::new(ConcurrentSearchResultSet::new(
                            &prefetcher_ctx,
                            inner,
                            Some(cancellation_probe),
                            256,
                        )) as Box<dyn SearchResultSet>)
                    }
                };
                let cleanup = |mut set: Box<dyn SearchResultSet>| {
                    let _ = set.close();
                };
                do_until_quorum_without_successful_context_cancellation(
                    &job_ctx, &set, &config, wrapped, cleanup,
                )
                .await
                .map_err(QueryError::from_boxed)
            }
        })
        .await
    }

    fn search_quorum_config(&self, replication_sets: &[ReplicationSet]) -> DoUntilQuorumConfig {
        let zone_sorter = if self.config.ingest_storage_enabled {
            Some(search_ingester_partitions_ring_zone_sorter(
                &self.config.prefer_availability_zones,
            ))
        } else if let (1, Some(set)) = (replication_sets.len(), replication_sets.first()) {
            Some(search_ingesters_ring_zone_sorter(set))
        } else {
            None
        };

        DoUntilQuorumConfig {
            minimize_requests: self.config.minimize_ingester_requests,
            hedging_delay: mimir_config::GoDuration(
                self.config
                    .minimise_ingester_requests_hedging_delay
                    .as_nanos()
                    .min(i64::MAX as u128) as i64,
            ),
            logger: None,
            is_terminal_error: None,
            zone_sorter,
            include_replica_count: self.config.ingest_storage_enabled,
        }
    }
}

fn search_ingesters_ring_zone_sorter(set: &ReplicationSet) -> ZoneSorter {
    let set = set.clone();
    Arc::new(move |mut zones: Vec<String>| {
        let mut inactive: HashMap<String, usize> = HashMap::new();
        for instance in &set.instances {
            if instance.state != InstanceState::Active as i32 {
                *inactive.entry(instance.zone.clone()).or_default() += 1;
            }
        }
        zones.sort_by_key(|zone| inactive.get(zone).copied().unwrap_or(0));
        zones
    })
}

fn search_ingester_partitions_ring_zone_sorter(preferred: &[String]) -> ZoneSorter {
    use rand::seq::SliceRandom;

    let preferred = preferred.to_vec();
    Arc::new(move |mut zones: Vec<String>| {
        let mut rng = rand::thread_rng();
        if zones.len() > 2 || (preferred.is_empty() && zones.len() > 1) {
            zones.shuffle(&mut rng);
        }
        if !preferred.is_empty() {
            let mut next_pos = 0usize;
            for idx in 0..zones.len() {
                if preferred.iter().any(|p| p == &zones[idx]) {
                    zones.swap(next_pos, idx);
                    next_pos += 1;
                }
            }
        }
        zones
    })
}
