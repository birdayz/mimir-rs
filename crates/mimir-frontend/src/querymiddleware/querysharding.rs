//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/querysharding.go.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use mimir_promql::{extract_selectors, Expr};
use mimir_proto::cortexpb::{FloatHistogramPair, FloatSample};
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse, SampleStream};
use mimir_tsdb::labels::Label;
use mimir_tsdb::matcher::LabelMatcher;
use regex::Regex;
use serde::{Deserialize, Serialize};

mod materialized;
pub(crate) use materialized::{evaluate_embedded_results, MaterializedEngine};

use super::astmapper::{
    astmapper::MapContext,
    embedded::JsonCodec,
    sharding::{QueryShardSummer, ShardingAnalyzer},
    stats::MapperStats,
};
use super::roundtrip::{
    tenant_ids, EngineOptions, HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError, Response,
};

pub const SHARD_LABEL: &str = "__query_shard__";
pub const EMBEDDED_QUERIES_LABEL_NAME: &str = "__queries__";
pub const EMBEDDED_QUERIES_METRIC_NAME: &str = "__embedded_queries__";
pub const SHARDING_TIMEOUT_SECONDS: u64 = 10;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EmbeddedQuery {
    #[serde(
        rename = "Expr",
        serialize_with = "serialize_expr",
        deserialize_with = "deserialize_expr"
    )]
    pub expr: Expr,
    #[serde(rename = "Params", skip_serializing_if = "Option::is_none")]
    pub params: Option<BTreeMap<String, String>>,
}

fn serialize_expr<S>(expr: &Expr, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(&expr.to_string())
}

fn deserialize_expr<'de, D>(deserializer: D) -> Result<Expr, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let text = String::deserialize(deserializer)?;
    let (expr, result) = mimir_promql::promqlext::parse_expr(&text);
    result.map_err(serde::de::Error::custom)?;
    expr.ok_or_else(|| serde::de::Error::custom("missing expression"))
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct EmbeddedQueries {
    #[serde(rename = "Concat")]
    pub concat: Vec<EmbeddedQuery>,
}

pub fn embedded_queries_encode(queries: &[EmbeddedQuery]) -> Result<String, MiddlewareError> {
    serde_json::to_string(&EmbeddedQueries {
        concat: queries.to_vec(),
    })
    .map(|json| super::astmapper::embedded::escape_like_go(&json))
    .map_err(|err| MiddlewareError::from(err.to_string()))
}

pub fn embedded_queries_decode(encoded: &str) -> Result<Vec<EmbeddedQuery>, MiddlewareError> {
    serde_json::from_str::<EmbeddedQueries>(encoded)
        .map(|embedded| embedded.concat)
        .map_err(|err| MiddlewareError::from(err.to_string()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardSelector {
    pub shard_index: u64,
    pub shard_count: u64,
}

impl ShardSelector {
    pub fn label_value(&self) -> String {
        format_shard_id_label_value(self.shard_index, self.shard_count)
    }

    pub fn label(&self) -> Label {
        Label {
            name: SHARD_LABEL.to_string(),
            value: self.label_value(),
        }
    }

    pub fn matcher(&self) -> Result<LabelMatcher, MiddlewareError> {
        LabelMatcher::new(
            mimir_tsdb::matcher::MatchType::Equal,
            SHARD_LABEL,
            self.label_value(),
        )
        .map_err(|err| MiddlewareError::from(err.to_string()))
    }
}

pub fn format_shard_id_label_value(shard_id: u64, shard_count: u64) -> String {
    format!("{}_of_{}", shard_id + 1, shard_count)
}

pub fn parse_shard_id_label_value(value: &str) -> Result<(u64, u64), MiddlewareError> {
    let parts: Vec<&str> = value.split('_').collect();
    if parts.len() != 3 || parts[1] != "of" {
        return Err(MiddlewareError::bad_data(format!(
            "invalid shard ID: {value:?}"
        )));
    }
    let index = parts[0]
        .parse::<u64>()
        .map_err(|_| MiddlewareError::bad_data(format!("invalid shard ID: {value:?}")))?;
    let count = parts[2]
        .parse::<u64>()
        .map_err(|_| MiddlewareError::bad_data(format!("invalid shard ID: {value:?}")))?;
    if index == 0 || count == 0 || index > count {
        return Err(MiddlewareError::bad_data(format!(
            "invalid shard ID: {value:?}"
        )));
    }
    Ok((index - 1, count))
}

pub fn shard_from_matchers(
    matchers: &[LabelMatcher],
) -> Result<Option<(ShardSelector, usize)>, MiddlewareError> {
    for (index, matcher) in matchers.iter().enumerate() {
        if matcher.name == SHARD_LABEL
            && matcher.match_type == mimir_tsdb::matcher::MatchType::Equal
        {
            let (shard_index, shard_count) = parse_shard_id_label_value(&matcher.value)?;
            return Ok(Some((
                ShardSelector {
                    shard_index,
                    shard_count,
                },
                index,
            )));
        }
    }
    Ok(None)
}

pub fn remove_shard_from_matchers(
    matchers: &[LabelMatcher],
) -> Result<(Option<ShardSelector>, Vec<LabelMatcher>), MiddlewareError> {
    let Some((shard, index)) = shard_from_matchers(matchers)? else {
        return Ok((None, matchers.to_vec()));
    };
    let mut filtered = matchers.to_vec();
    filtered.remove(index);
    Ok((Some(shard), filtered))
}

/// Go `newQueryShardingMetrics`.
#[derive(Clone)]
pub struct QueryShardingMetrics {
    pub sharding_attempts: prometheus::Counter,
    pub sharding_successes: prometheus::Counter,
    pub sharded_queries: prometheus::Counter,
    pub sharded_queries_per_query: prometheus::Histogram,
}

impl QueryShardingMetrics {
    pub fn new(registry: &prometheus::Registry) -> prometheus::Result<Self> {
        let metrics = Self {
            sharding_attempts: prometheus::Counter::new(
                "cortex_frontend_query_sharding_rewrites_attempted_total",
                "Total number of queries the query-frontend attempted to shard.",
            )?,
            sharding_successes: prometheus::Counter::new(
                "cortex_frontend_query_sharding_rewrites_succeeded_total",
                "Total number of queries the query-frontend successfully rewritten in a shardable way.",
            )?,
            sharded_queries: prometheus::Counter::new(
                "cortex_frontend_sharded_queries_total",
                "Total number of sharded queries.",
            )?,
            sharded_queries_per_query: prometheus::Histogram::with_opts(
                prometheus::HistogramOpts::new(
                    "cortex_frontend_sharded_queries_per_query",
                    "Number of sharded queries a single query has been rewritten to.",
                )
                .buckets(prometheus::exponential_buckets(2.0, 2.0, 10)?),
            )?,
        };
        registry.register(Box::new(metrics.sharding_attempts.clone()))?;
        registry.register(Box::new(metrics.sharding_successes.clone()))?;
        registry.register(Box::new(metrics.sharded_queries.clone()))?;
        registry.register(Box::new(metrics.sharded_queries_per_query.clone()))?;
        Ok(metrics)
    }
}

#[derive(Default)]
pub struct QueryShardingCounters {
    pub sharding_attempts: u64,
    pub sharding_successes: u64,
    pub sharded_queries: u64,
    pub sharded_queries_per_query: Vec<u64>,
}

pub trait ShardingLimits: Send + Sync {
    fn query_sharding_total_shards(&self, user_id: &str) -> usize;
    fn query_sharding_max_regexp_size_bytes(&self, user_id: &str) -> usize;
    fn query_sharding_max_sharded_queries(&self, user_id: &str) -> usize;
    fn max_query_parallelism(&self, user_id: &str) -> usize;
}

impl<T: super::limits::Limits> ShardingLimits for T {
    fn query_sharding_total_shards(&self, user_id: &str) -> usize {
        super::limits::Limits::query_sharding_total_shards(self, user_id)
    }
    fn query_sharding_max_regexp_size_bytes(&self, user_id: &str) -> usize {
        super::limits::Limits::query_sharding_max_regexp_size_bytes(self, user_id)
    }
    fn query_sharding_max_sharded_queries(&self, user_id: &str) -> usize {
        super::limits::Limits::query_sharding_max_sharded_queries(self, user_id)
    }
    fn max_query_parallelism(&self, user_id: &str) -> usize {
        super::limits::Limits::max_query_parallelism(self, user_id)
    }
}

const SHARD_FANOUT_LIMITER_KEY: &str = "shard_fanout_limiter";

/// Bounds the shard sub-requests in flight for one query, like Go's
/// `limitedParallelismRoundTripper` does for every downstream request of a query.
pub struct ShardFanoutLimiter {
    available: parking_lot::Mutex<usize>,
    released: parking_lot::Condvar,
}

pub struct ShardFanoutPermit<'a>(&'a ShardFanoutLimiter);

impl ShardFanoutLimiter {
    pub fn new(max_parallelism: usize) -> Self {
        Self {
            available: parking_lot::Mutex::new(max_parallelism.max(1)),
            released: parking_lot::Condvar::new(),
        }
    }

    /// Blocks until a permit is free; `None` when `cancel` fires first.
    fn acquire(&self, cancel: &super::roundtrip::Cancellation) -> Option<ShardFanoutPermit<'_>> {
        let mut available = self.available.lock();
        loop {
            if cancel.is_cancelled() {
                return None;
            }
            if *available > 0 {
                *available -= 1;
                return Some(ShardFanoutPermit(self));
            }
            self.released
                .wait_for(&mut available, std::time::Duration::from_millis(20));
        }
    }
}

impl Drop for ShardFanoutPermit<'_> {
    fn drop(&mut self) {
        *self.0.available.lock() += 1;
        self.0.released.notify_one();
    }
}

pub(crate) fn context_with_shard_fanout_limiter(
    ctx: &super::roundtrip::Context,
    limiter: Arc<ShardFanoutLimiter>,
) -> super::roundtrip::Context {
    ctx.clone().with_value(SHARD_FANOUT_LIMITER_KEY, limiter)
}

fn shard_fanout_limiter(ctx: &super::roundtrip::Context) -> Option<Arc<ShardFanoutLimiter>> {
    ctx.value::<Arc<ShardFanoutLimiter>>(SHARD_FANOUT_LIMITER_KEY)
        .map(|limiter| Arc::clone(&*limiter))
}

/// The squasher a QuerySharder rewrites sharded legs with: embedded queries for the middleware,
/// `__sharded_concat__` calls for sharding inside MQE.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ShardingSquasher {
    #[default]
    EmbeddedQueries,
    Concat,
}

pub struct QuerySharder {
    limits: Arc<dyn ShardingLimits>,
    max_series_per_shard: u64,
    pub counters: Arc<parking_lot::Mutex<QueryShardingCounters>>,
    sharded_queries: Arc<parking_lot::Mutex<u64>>,
    metrics: Option<QueryShardingMetrics>,
    squasher: ShardingSquasher,
    engine: std::sync::OnceLock<MaterializedEngine>,
    engine_options: EngineOptions,
}

impl QuerySharder {
    pub fn new(
        limits: Arc<dyn ShardingLimits>,
        max_series_per_shard: u64,
        counters: Arc<parking_lot::Mutex<QueryShardingCounters>>,
    ) -> Self {
        Self {
            limits,
            max_series_per_shard,
            counters,
            sharded_queries: Arc::new(parking_lot::Mutex::new(0)),
            metrics: None,
            squasher: ShardingSquasher::EmbeddedQueries,
            engine: Default::default(),
            engine_options: EngineOptions::default(),
        }
    }

    pub fn with_engine_options(mut self, engine: EngineOptions) -> Self {
        self.engine_options = engine;
        self
    }

    fn engine(&self) -> &MaterializedEngine {
        self.engine
            .get_or_init(|| MaterializedEngine::new(&self.engine_options))
    }

    pub fn with_squasher(mut self, squasher: ShardingSquasher) -> Self {
        self.squasher = squasher;
        self
    }

    pub fn with_metrics(mut self, metrics: Option<QueryShardingMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn shard(
        &self,
        ctx: &super::roundtrip::Context,
        tenant_ids: &[String],
        expr: &Expr,
        requested_shard_count: usize,
        estimated_series_count: Option<u64>,
        total_queries: i32,
    ) -> Result<Option<Expr>, MiddlewareError> {
        self.counters.lock().sharding_attempts += 1;
        if let Some(metrics) = &self.metrics {
            metrics.sharding_attempts.inc();
        }
        let total_shards = self.get_shards_for_query(
            ctx,
            tenant_ids,
            expr,
            requested_shard_count,
            estimated_series_count,
            total_queries,
        )?;
        if total_shards <= 1 {
            return Ok(None);
        }
        let stats = MapperStats::new();
        let mut summer = match self.squasher {
            ShardingSquasher::EmbeddedQueries => {
                QueryShardSummer::new_with_embedded_squasher(total_shards, stats.clone())
            }
            ShardingSquasher::Concat => QueryShardSummer::new(
                total_shards,
                Box::new(super::mqe_sharding::ConcatSquasher),
                stats.clone(),
            ),
        };
        let sharded = summer
            .map_with_ctx(
                &MapContext::with_timeout(std::time::Duration::from_secs(SHARDING_TIMEOUT_SECONDS)),
                expr.clone(),
            )
            .map_err(MiddlewareError::from)?;
        if stats.get_sharded_queries() == 0 {
            return Ok(None);
        }
        let mut counters = self.counters.lock();
        counters.sharding_successes += 1;
        counters.sharded_queries += stats.get_sharded_queries() as u64;
        counters
            .sharded_queries_per_query
            .push(stats.get_sharded_queries() as u64);
        *self.sharded_queries.lock() += stats.get_sharded_queries() as u64;
        if let Some(metrics) = &self.metrics {
            metrics.sharding_successes.inc();
            metrics
                .sharded_queries
                .inc_by(stats.get_sharded_queries() as f64);
            metrics
                .sharded_queries_per_query
                .observe(stats.get_sharded_queries() as f64);
        }
        if let Some(query_stats) =
            ctx.value::<mimir_proto::statspb::SafeStats>(crate::v2::frontend::stats_key())
        {
            query_stats.add_sharded_queries(stats.get_sharded_queries() as u32);
        }
        Ok(Some(sharded))
    }

    pub fn get_shards_for_query(
        &self,
        _ctx: &super::roundtrip::Context,
        tenant_ids: &[String],
        expr: &Expr,
        requested_shard_count: usize,
        estimated_series_count: Option<u64>,
        total_queries: i32,
    ) -> Result<usize, MiddlewareError> {
        // Go `validation.SmallestPositiveIntPerTenant`: the plain minimum across tenants.
        let mut total_shards = tenant_ids
            .iter()
            .map(|tenant| self.limits.query_sharding_total_shards(tenant))
            .min()
            .unwrap_or(0);
        if total_shards <= 1 {
            return Ok(1);
        }

        let max_regexp = tenant_ids
            .iter()
            .map(|tenant| self.limits.query_sharding_max_regexp_size_bytes(tenant))
            .filter(|size| *size > 0)
            .min()
            .unwrap_or(0);
        if max_regexp > 0 && longest_regexp_matcher_bytes(expr) > max_regexp {
            return Ok(1);
        }
        if requested_shard_count > 0 {
            total_shards = requested_shard_count;
        }
        if let Some(series_count) = estimated_series_count {
            if let Some(shards) = series_count.checked_div(self.max_series_per_shard) {
                total_shards = total_shards.min(shards as usize + 1);
            }
        }

        let analysis = analyze_sharding(expr)?;
        if !analysis.will_shard_all_selectors || analysis.sharded_selectors == 0 {
            return Ok(1);
        }
        let max_sharded_queries = tenant_ids
            .iter()
            .map(|tenant| self.limits.query_sharding_max_sharded_queries(tenant))
            .min()
            .unwrap_or(0);
        if max_sharded_queries > 0 {
            total_shards =
                (max_sharded_queries / total_queries.max(1) as usize / analysis.sharded_selectors)
                    .max(1)
                    .min(total_shards);
        }
        if total_shards > 1 {
            total_shards = next_power_two(total_shards);
        }
        Ok(total_shards)
    }
}

fn next_power_two(value: usize) -> usize {
    if value <= 1 {
        return value;
    }
    value.next_power_of_two()
}

pub fn new_query_sharding_middleware(
    sharder: Arc<QuerySharder>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(QueryShardingMiddleware {
            sharder: sharder.clone(),
            next,
        })
    })))
}

struct QueryShardingMiddleware {
    sharder: Arc<QuerySharder>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for QueryShardingMiddleware {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        let options = req.get_options();
        if options.sharding_disabled {
            return self.next.do_req(ctx, req);
        }
        let expr = req.get_cloned_parsed_query()?;
        let hints = req.get_hints();
        let total_queries = hints
            .as_ref()
            .map(|hints| hints.total_queries)
            .filter(|total| *total > 0)
            .unwrap_or(1);
        let estimated = hints
            .as_ref()
            .and_then(|hints| hints.estimated_series_count.as_ref())
            .map(|estimate| estimate.estimated_series_count);
        let tenants = tenant_ids(ctx)?;
        let Some(sharded) = self.sharder.shard(
            ctx,
            &tenants,
            &expr,
            options.total_shards.max(0) as usize,
            estimated,
            total_queries,
        )?
        else {
            return self.next.do_req(ctx, req);
        };
        if shard_fanout_limiter(ctx).is_some() {
            return execute_sharded_query_with_expr(
                ctx,
                req,
                &sharded,
                self.next.clone(),
                self.sharder.engine(),
            );
        }
        let max_parallelism = tenants
            .iter()
            .map(|tenant| self.sharder.limits.max_query_parallelism(tenant))
            .filter(|limit| *limit > 0)
            .min();
        match max_parallelism {
            Some(max) => {
                let ctx =
                    context_with_shard_fanout_limiter(ctx, Arc::new(ShardFanoutLimiter::new(max)));
                execute_sharded_query_with_expr(
                    &ctx,
                    req,
                    &sharded,
                    self.next.clone(),
                    self.sharder.engine(),
                )
            }
            None => execute_sharded_query_with_expr(
                ctx,
                req,
                &sharded,
                self.next.clone(),
                self.sharder.engine(),
            ),
        }
    }
}

pub fn execute_sharded_query(
    ctx: &super::roundtrip::Context,
    req: &MetricsQueryRequest,
    next: &dyn MetricsQueryHandler,
) -> HandlerResult {
    let expr = req.get_cloned_parsed_query()?;
    execute_sharded_query_inner(
        ctx,
        req,
        &expr,
        NextHandler::Borrowed(next),
        &MaterializedEngine::new(&EngineOptions::default()),
    )
}

/// Like [`execute_sharded_query`], but reuses the already parsed sharded expression
/// instead of re-parsing the (potentially huge) embedded queries selector.
pub(crate) fn execute_sharded_query_with_expr(
    ctx: &super::roundtrip::Context,
    req: &MetricsQueryRequest,
    expr: &Expr,
    next: Arc<dyn MetricsQueryHandler>,
    engine: &MaterializedEngine,
) -> HandlerResult {
    execute_sharded_query_inner(ctx, req, expr, NextHandler::Shared(next), engine)
}

enum NextHandler<'a> {
    Shared(Arc<dyn MetricsQueryHandler>),
    Borrowed(&'a dyn MetricsQueryHandler),
}

struct ShardRun {
    req: MetricsQueryRequest,
    child_ctx: super::roundtrip::Context,
    cancel: super::roundtrip::Cancellation,
    first_error: parking_lot::Mutex<Option<MiddlewareError>>,
    limiter: Option<Arc<ShardFanoutLimiter>>,
}

impl ShardRun {
    fn run(&self, query_expr: Expr, next: &dyn MetricsQueryHandler) -> Option<Response> {
        if self.cancel.is_cancelled() {
            return None;
        }
        let _permit = match &self.limiter {
            Some(limiter) => Some(limiter.acquire(&self.cancel)?),
            None => None,
        };
        match self
            .req
            .with_expr(query_expr)
            .and_then(|sub| next.do_req(&self.child_ctx, &sub))
        {
            Ok(response) => Some(response),
            Err(err) => {
                let mut first = self.first_error.lock();
                if first.is_none() {
                    self.cancel.cancel(err.to_string());
                    *first = Some(err);
                }
                None
            }
        }
    }
}

fn execute_sharded_query_inner(
    ctx: &super::roundtrip::Context,
    req: &MetricsQueryRequest,
    expr: &Expr,
    next: NextHandler<'_>,
    engine: &MaterializedEngine,
) -> HandlerResult {
    let mut selectors = Vec::new();
    let mut tasks_input: Vec<(usize, Expr)> = Vec::new();
    for (selector_index, matchers) in extract_selectors(expr).into_iter().enumerate() {
        if !matchers
            .iter()
            .any(|m| m.name == "__name__" && m.value == EMBEDDED_QUERIES_METRIC_NAME)
        {
            return Err(MiddlewareError::internal(
                "sharded query contains a non-embedded selector",
            ));
        }
        let encoded = matchers
            .iter()
            .find(|m| m.name == EMBEDDED_QUERIES_LABEL_NAME)
            .ok_or_else(|| MiddlewareError::internal("missing embedded query"))?;
        for query in JsonCodec::decode(&encoded.value).map_err(MiddlewareError::from)? {
            tasks_input.push((selector_index, query.expr));
        }
        selectors.push(matchers);
    }

    let cancel = super::roundtrip::Cancellation::child_of(ctx.cancellation.as_ref());
    // An error only stops the other shards of its selector: the query fails only if the engine reads
    // that selector, and which ones it reads depends on the results (group_left, `topk(0, ..)`).
    let runs: Vec<Arc<ShardRun>> = selectors
        .iter()
        .map(|_| {
            let cancel = super::roundtrip::Cancellation::child_of(Some(&cancel));
            Arc::new(ShardRun {
                req: req.clone(),
                child_ctx: ctx.clone().with_cancellation(cancel.clone()),
                cancel,
                first_error: parking_lot::Mutex::new(None),
                limiter: shard_fanout_limiter(ctx),
            })
        })
        .collect();
    let parallelism = tasks_input.len().min(32);
    let selector_indexes: Vec<usize> = tasks_input.iter().map(|(index, _)| *index).collect();
    let responses: Vec<Option<Response>> = match next {
        NextHandler::Shared(next) => {
            let tasks: Vec<Box<dyn FnOnce() -> Option<Response> + Send + 'static>> = tasks_input
                .into_iter()
                .map(|(selector_index, query_expr)| {
                    let (run, next) = (runs[selector_index].clone(), next.clone());
                    Box::new(move || run.run(query_expr, next.as_ref()))
                        as Box<dyn FnOnce() -> Option<Response> + Send + 'static>
                })
                .collect();
            super::sharded_queryable::run_shard_tasks(parallelism, tasks)
        }
        NextHandler::Borrowed(next) => {
            let queue = parking_lot::Mutex::new(tasks_input.into_iter().enumerate());
            let out = parking_lot::Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                for _ in 0..parallelism.max(1) {
                    scope.spawn(|| loop {
                        let Some((slot, (selector_index, query_expr))) = queue.lock().next() else {
                            break;
                        };
                        let response = runs[selector_index].run(query_expr, next);
                        out.lock().push((slot, response));
                    });
                }
            });
            let mut out = out.into_inner();
            out.sort_by_key(|(slot, _)| *slot);
            out.into_iter().map(|(_, response)| response).collect()
        }
    };
    let mut result_per_selector: Vec<Result<Vec<SampleStream>, MiddlewareError>> = runs
        .iter()
        .map(|run| run.first_error.lock().take().map_or(Ok(Vec::new()), Err))
        .collect();
    let mut headers = Vec::new();
    let mut warnings = Vec::new();
    let mut infos = Vec::new();
    for (selector_index, response) in selector_indexes.iter().zip(responses) {
        let Ok(streams) = &mut result_per_selector[*selector_index] else {
            continue;
        };
        let Some(response) = response else {
            let cause = cancel
                .cause()
                .unwrap_or_else(|| "sharded query canceled".to_string());
            return Err(super::roundtrip::APIError::new(
                super::roundtrip::APIErrorType::Canceled,
                cause,
            )
            .into());
        };
        let Response::Prometheus(mut response) = response else {
            return Err(MiddlewareError::internal(
                "error invalid response type: expected a Prometheus response",
            ));
        };
        streams.extend(checked_response_data(response.data, &response.error)?.result);
        headers.append(&mut response.headers);
        warnings.extend(remove_all_annotation_position_information(
            &response.warnings,
        ));
        infos.extend(remove_all_annotation_position_information(&response.infos));
    }
    let results = selectors.into_iter().zip(result_per_selector).collect();
    let mut response = evaluate_embedded_results(req, Some(expr), results, engine)?;
    if let Response::Prometheus(prom) = &mut response {
        prom.warnings.append(&mut warnings);
        prom.infos.append(&mut infos);
        prom.warnings = remove_duplicates(&mut prom.warnings);
        prom.infos = remove_duplicates(&mut prom.infos);
        prom.headers = sharding_response_headers(&headers);
    }
    Ok(response)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardingAnalysisResult {
    pub will_shard_all_selectors: bool,
    pub sharded_selectors: usize,
}

pub fn analyze_sharding(expr: &Expr) -> Result<ShardingAnalysisResult, MiddlewareError> {
    let analysis = ShardingAnalyzer::new()
        .analyze(expr)
        .map_err(MiddlewareError::from)?;
    Ok(ShardingAnalysisResult {
        will_shard_all_selectors: analysis.will_shard_all_selectors,
        sharded_selectors: analysis.sharded_selectors as usize,
    })
}

pub fn longest_regexp_matcher_bytes(expr: &Expr) -> usize {
    let mut longest = 0;
    for selector in extract_selectors(expr) {
        for matcher in selector {
            if matches!(
                matcher.match_type,
                mimir_tsdb::matcher::MatchType::RegexMatch
                    | mimir_tsdb::matcher::MatchType::RegexNotMatch
            ) {
                longest = longest.max(matcher.value.len());
            }
        }
    }
    longest
}

pub fn remove_annotation_position_information(annotation: &str) -> String {
    static POSITION: std::sync::LazyLock<Option<Regex>> =
        std::sync::LazyLock::new(|| Regex::new(r"(?-u:\s+\(\d+:\d+\))$").ok());
    POSITION.as_ref().map_or_else(
        || annotation.to_owned(),
        |re| re.replace(annotation, "").into_owned(),
    )
}

pub fn remove_all_annotation_position_information(annotations: &[String]) -> Vec<String> {
    annotations
        .iter()
        .map(|annotation| remove_annotation_position_information(annotation))
        .collect()
}

pub fn remove_duplicates(values: &mut Vec<String>) -> Vec<String> {
    values.sort();
    values.dedup();
    std::mem::take(values)
}

pub fn map_engine_error(err: MiddlewareError) -> MiddlewareError {
    if err.api_error.is_some() {
        return err;
    }
    let message = err.message.clone();
    let lower = message.to_ascii_lowercase();
    let error_type = if lower.contains("cancel") {
        super::roundtrip::APIErrorType::Canceled
    } else if lower.contains("deadline") || lower.contains("timed out") {
        super::roundtrip::APIErrorType::Timeout
    } else if lower.contains("too many samples") || lower.contains("exceeded") {
        super::roundtrip::APIErrorType::Exec
    } else {
        super::roundtrip::APIErrorType::Internal
    };
    MiddlewareError::from_api(super::roundtrip::APIError::new(error_type, message))
}

fn checked_response_data<T: std::borrow::Borrow<mimir_proto::queryrangepb::PrometheusData>>(
    data: Option<T>,
    error: &str,
) -> Result<T, MiddlewareError> {
    if !error.is_empty() {
        return Err(MiddlewareError::from(error));
    }
    let data = data.ok_or_else(|| MiddlewareError::from("response data is nil"))?;
    match data.borrow().result_type.as_str() {
        "string" | "scalar" | "vector" | "matrix" => Ok(data),
        other => Err(MiddlewareError::from(format!("Invalid promql.Value type: [{other}]. Only string, scalar, vector and matrix supported"))),
    }
}

pub fn response_to_samples(
    response: &PrometheusResponse,
) -> Result<Vec<SampleStream>, MiddlewareError> {
    Ok(
        checked_response_data(response.data.as_ref(), &response.error)?
            .result
            .clone(),
    )
}

pub fn sample_streams_strings(streams: &[SampleStream]) -> Vec<String> {
    streams
        .iter()
        .map(|stream| {
            let labels = stream
                .labels
                .iter()
                .map(|label| format!("{}={:?}", label.name, label.value))
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{labels}}}")
        })
        .collect()
}

pub fn promql_result_to_samples(
    result_type: &str,
    labels: Vec<Label>,
    samples: Vec<FloatSample>,
    histograms: Vec<FloatHistogramPair>,
) -> Vec<SampleStream> {
    vec![SampleStream {
        labels: labels
            .into_iter()
            .map(|label| mimir_proto::compat::LabelAdapter {
                name: label.name,
                value: label.value,
            })
            .collect(),
        samples,
        histograms,
    }]
    .into_iter()
    .filter(|_| matches!(result_type, "string" | "scalar" | "vector" | "matrix"))
    .collect()
}

pub type AnnotationBuffer = Arc<parking_lot::Mutex<Vec<String>>>;

pub fn annotation_accumulator() -> (AnnotationBuffer, AnnotationBuffer) {
    (
        Arc::new(parking_lot::Mutex::new(Vec::new())),
        Arc::new(parking_lot::Mutex::new(Vec::new())),
    )
}

pub fn add_annotation(annotations: &parking_lot::Mutex<Vec<String>>, value: String) {
    let mut annotations = annotations.lock();
    if !annotations.contains(&value) {
        annotations.push(value);
    }
}

pub fn add_annotations(annotations: &parking_lot::Mutex<Vec<String>>, values: &[String]) {
    for value in values {
        add_annotation(annotations, value.clone());
    }
}

pub fn get_annotations(annotations: &parking_lot::Mutex<Vec<String>>) -> Vec<String> {
    annotations.lock().clone()
}

pub fn unique_shards_from_queries<'a>(queries: impl Iterator<Item = &'a str>) -> HashSet<String> {
    static SHARD_MATCHER: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r#"__query_shard__="[^"]+""#)
            .unwrap_or_else(|_| Regex::new("a^").unwrap_or_else(|_| std::process::abort()))
    });
    queries
        .filter_map(|query| SHARD_MATCHER.find(query).map(|m| m.as_str().to_string()))
        .collect()
}

pub fn sharding_response_headers(headers: &[PrometheusHeader]) -> Vec<PrometheusHeader> {
    let mut merged: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for header in headers {
        let entry = merged.entry(header.name.clone()).or_default();
        for value in &header.values {
            if !entry.contains(value) {
                entry.push(value.clone());
            }
        }
    }
    merged
        .into_iter()
        .map(|(name, values)| PrometheusHeader { name, values })
        .collect()
}
