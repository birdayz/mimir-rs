//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/split_and_cache.go.

use std::collections::HashMap;
use std::time::Duration;

use mimir_cache::{Cache, CacheContext};
use mimir_promql::{Expr, ItemType};
use mimir_proto::queryrangepb::CachedResponse;
use prost::Message;

use crate::querymiddleware::results_cache::{hash_cache_key, CacheExtent};
use crate::querymiddleware::roundtrip::{
    MetricsQueryRequest as Request, MiddlewareError, Response as MiddlewareResponse,
};

pub const DEFAULT_MIN_CACHE_EXTENT_MS: i64 = 5 * 60 * 1000;
pub const NOT_CACHABLE_REASON_UNALIGNED_TIME_RANGE: &str = "unaligned-time-range";
pub const NOT_CACHABLE_REASON_TOO_NEW: &str = "too-new";
pub const NOT_CACHABLE_REASON_MODIFIERS_NOT_CACHABLE: &str = "modifiers-not-cachable";

/// Go nextIntervalBoundary.
pub fn next_interval_boundary(t: i64, step: i64, interval: Duration) -> i64 {
    let interval_ms = interval.as_millis() as i64;
    let start_of_next_interval = (t / interval_ms + 1) * interval_ms;
    let mut target = start_of_next_interval - (start_of_next_interval - t) % step;
    if target == start_of_next_interval {
        target -= step;
    }
    target
}

pub fn evaluate_at_modifier_function(expr: &mut Expr, start: i64, end: i64) {
    match expr {
        Expr::VectorSelector(selector) => {
            match selector.start_or_end {
                ItemType::Start => selector.timestamp = Some(start),
                ItemType::End => selector.timestamp = Some(end),
                _ => {}
            }
            selector.start_or_end = ItemType::Eof;
        }
        Expr::Subquery(subquery) => {
            match subquery.start_or_end {
                ItemType::Start => subquery.timestamp = Some(start),
                ItemType::End => subquery.timestamp = Some(end),
                _ => {}
            }
            subquery.start_or_end = ItemType::Eof;
        }
        _ => {}
    }
    for child in expr.children() {
        let mut child = child;
        evaluate_at_modifier_function(&mut child, start, end);
        replace_child(expr, child);
    }
}

fn replace_child(parent: &mut Expr, child: Expr) {
    match parent {
        Expr::Aggregate(aggregate) => {
            if let Some(target) = &mut aggregate.expr {
                if target.position_range() == child.position_range() {
                    **target = child;
                    return;
                }
            }
            if let Some(target) = &mut aggregate.param {
                if target.position_range() == child.position_range() {
                    **target = child;
                }
            }
        }
        Expr::Binary(binary) => {
            if binary.lhs.position_range() == child.position_range() {
                *binary.lhs = child;
            } else if binary.rhs.position_range() == child.position_range() {
                *binary.rhs = child;
            }
        }
        Expr::Call(call) => {
            for target in &mut call.args.0 {
                if target.position_range() == child.position_range() {
                    *target = child;
                    return;
                }
            }
        }
        Expr::MatrixSelector(matrix) => {
            if matrix.vector_selector.position_range() == child.position_range() {
                *matrix.vector_selector = child;
            }
        }
        Expr::Subquery(subquery) => {
            if subquery.expr.position_range() == child.position_range() {
                *subquery.expr = child;
            }
        }
        Expr::Paren(paren) => *paren.expr = child,
        Expr::Unary(unary) => *unary.expr = child,
        Expr::StepInvariant(step) => *step.expr = child,
        Expr::Duration(duration) => {
            if let Some(lhs) = &mut duration.lhs {
                if lhs.position_range() == child.position_range() {
                    **lhs = child.clone();
                }
            }
            if let Some(rhs) = &mut duration.rhs {
                if rhs.position_range() == child.position_range() {
                    **rhs = child;
                }
            }
        }
        _ => {}
    }
}

pub fn split_query_by_interval(
    request: &Request,
    interval: Duration,
) -> Result<Vec<Request>, MiddlewareError> {
    let split_template = if request.get_query().contains('@') {
        let mut query = request.get_cloned_parsed_query()?;
        evaluate_at_modifier_function(&mut query, request.get_start(), request.get_end());
        request.with_expr(query)?
    } else {
        request.clone()
    };
    let mut requests = Vec::new();
    let mut start = request.get_start();
    while start <= request.get_end() {
        let mut end = next_interval_boundary(start, request.get_step(), interval);
        if end > request.get_end() {
            end = request.get_end();
        }
        if end + request.get_step() == request.get_end() && request.get_step() <= 5 * 60 * 1000 {
            end = request.get_end();
        }
        requests.push(split_template.with_start_end(start, end)?);
        start = end + request.get_step();
    }
    Ok(requests)
}

#[derive(Clone, Debug)]
pub struct SplitRequest {
    pub orig: Request,
    pub cache_key: String,
    pub cached_extents: Vec<CacheExtent>,
    pub cached_responses: Vec<MiddlewareResponse>,
    pub downstream_requests: Vec<Request>,
    pub downstream_responses: Vec<MiddlewareResponse>,
}

impl SplitRequest {
    pub fn new(orig: Request) -> Self {
        Self {
            orig,
            cache_key: String::new(),
            cached_extents: Vec::new(),
            cached_responses: Vec::new(),
            downstream_requests: Vec::new(),
            downstream_responses: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct SplitRequests {
    pub requests: Vec<SplitRequest>,
}

impl SplitRequests {
    pub fn count_cached_responses(&self) -> usize {
        self.requests
            .iter()
            .map(|request| request.cached_responses.len())
            .sum()
    }

    pub fn count_downstream_requests(&self) -> usize {
        self.requests
            .iter()
            .map(|request| request.downstream_requests.len())
            .sum()
    }

    pub fn count_downstream_response_bytes(&self) -> usize {
        self.requests
            .iter()
            .flat_map(|request| &request.downstream_responses)
            .map(|response| match response {
                MiddlewareResponse::Prometheus(response) => response.encoded_len(),
                _ => 0,
            })
            .sum()
    }

    pub fn prepare_downstream_requests(&mut self) -> Result<Vec<Request>, MiddlewareError> {
        let total = self.count_downstream_requests();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut next_id = 1;
        let mut exec = Vec::with_capacity(total);
        for split in &mut self.requests {
            for request in &mut split.downstream_requests {
                let with_id = request_with_id(request, next_id);
                *request = with_id.with_total_queries_hint(total as i32)?;
                next_id += 1;
            }
            exec.extend(split.downstream_requests.iter().cloned());
            split.downstream_responses = vec![
                MiddlewareResponse::Prometheus(Default::default());
                split.downstream_requests.len()
            ];
        }
        Ok(exec)
    }

    pub fn store_downstream_responses(
        &mut self,
        responses: &[RequestResponse],
    ) -> Result<(), String> {
        let mut by_id = HashMap::new();
        for response in responses {
            if by_id
                .insert(response.request.get_id(), response.response.clone())
                .is_some()
            {
                return Err(
                    "consistency check failed: conflicting downstream request ID".to_string(),
                );
            }
        }
        let mut mapped = 0;
        for split in &mut self.requests {
            for (index, request) in split.downstream_requests.iter().enumerate() {
                let Some(response) = by_id.get(&request.get_id()) else {
                    return Err("consistency check failed: missing downstream response".to_string());
                };
                split.downstream_responses[index] = response.clone();
                mapped += 1;
            }
        }
        if mapped != responses.len() {
            return Err(format!(
                "consistency check failed: received more responses than expected (expected: {mapped}, got: {})",
                responses.len()
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct RequestResponse {
    pub request: Request,
    pub response: MiddlewareResponse,
}

pub fn get_ttl_for_extent(
    now_ms: i64,
    ttl: Duration,
    ttl_in_ooo_window: Duration,
    ooo_window: Duration,
    extent: &CacheExtent,
) -> Duration {
    if !ooo_window.is_zero() && extent.end >= now_ms - ooo_window.as_millis() as i64 {
        ttl_in_ooo_window
    } else {
        ttl
    }
}

pub struct SplitAndCacheMiddleware {
    pub split_enabled: bool,
    pub cache_enabled: bool,
    pub split_interval: Duration,
    pub cache_unaligned_requests: bool,
    pub max_cache_freshness: Duration,
    pub cache_key_generator: crate::querymiddleware::results_cache::DefaultCacheKeyGenerator,
    pub cache: Option<std::sync::Arc<dyn Cache>>,
    pub min_cache_extent_ms: i64,
}

/// Result of a cache lookup plus the usage numbers Go records in the query details.
#[derive(Debug, Default)]
pub struct FetchedCacheExtents {
    pub extents: Vec<Vec<CacheExtent>>,
    pub used_bytes: i64,
    pub found_keys: usize,
}

impl SplitAndCacheMiddleware {
    pub async fn fetch_cache_extents(
        &self,
        tenant_ids: &[String],
        keys: &[String],
        now_ms: i64,
        ttl: Duration,
        ttl_in_ooo_window: Duration,
        ooo_window: Duration,
    ) -> Vec<Vec<CacheExtent>> {
        self.fetch_cache_extents_with_usage(
            tenant_ids,
            keys,
            now_ms,
            ttl,
            ttl_in_ooo_window,
            ooo_window,
        )
        .await
        .extents
    }

    pub async fn fetch_cache_extents_with_usage(
        &self,
        _tenant_ids: &[String],
        keys: &[String],
        now_ms: i64,
        ttl: Duration,
        ttl_in_ooo_window: Duration,
        ooo_window: Duration,
    ) -> FetchedCacheExtents {
        let mut result = vec![Vec::new(); keys.len()];
        let mut used_bytes = 0i64;
        let mut found_keys = 0usize;
        let Some(cache) = &self.cache else {
            return FetchedCacheExtents {
                extents: result,
                used_bytes,
                found_keys,
            };
        };
        if keys.is_empty() {
            return FetchedCacheExtents {
                extents: result,
                used_bytes,
                found_keys,
            };
        }
        let hashed_keys: Vec<String> = keys.iter().map(|key| hash_cache_key(key)).collect();
        let hits = cache
            .get_multi(&CacheContext::background(), &hashed_keys, &[])
            .await;
        // Like Go's hashedKeysIdx: when several requests share a key the last index owns the
        // cached entry, and every returned entry is accounted once.
        let hashed_keys_idx: std::collections::HashMap<&str, usize> = hashed_keys
            .iter()
            .enumerate()
            .map(|(index, key)| (key.as_str(), index))
            .collect();
        found_keys = hits.len();
        for (found_key, bytes) in hits.iter() {
            let Some(&index) = hashed_keys_idx.get(found_key.as_str()) else {
                continue;
            };
            let key = &keys[index];
            let Ok(cached) = CachedResponse::decode(bytes.as_slice()) else {
                continue;
            };
            if cached.key != *key {
                continue;
            }
            let mut extents = Vec::new();
            for extent in &cached.extents {
                let extent = CacheExtent::from(extent);
                let used_ttl =
                    get_ttl_for_extent(now_ms, ttl, ttl_in_ooo_window, ooo_window, &extent);
                if extent.query_timestamp_ms > 0
                    && extent.query_timestamp_ms < now_ms - used_ttl.as_millis() as i64
                {
                    continue;
                }
                // Go: usedBytes += cachedExtent.Response.Size() (the whole
                // google.protobuf.Any message, not just Value).
                used_bytes += extent
                    .response
                    .as_ref()
                    .map_or(0, |response| response.encoded_len() as i64);
                extents.push(extent);
            }
            if !extents.is_empty() {
                result[index] = extents;
            }
        }
        FetchedCacheExtents {
            extents: result,
            used_bytes,
            found_keys,
        }
    }

    #[allow(clippy::too_many_arguments)] // Mirrors the Go storeCacheExtents signature.
    pub async fn store_cache_extents(
        &self,
        key: &str,
        tenant_ids: &[String],
        extents: &[CacheExtent],
        now_ms: i64,
        ttl: Duration,
        ttl_in_ooo_window: Duration,
        ooo_window: Duration,
    ) {
        let Some(cache) = &self.cache else {
            return;
        };
        if extents.is_empty() {
            return;
        }
        let used_ttl = get_ttl_for_extent(
            now_ms,
            ttl,
            ttl_in_ooo_window,
            ooo_window,
            &extents[extents.len() - 1],
        );
        let cached = CachedResponse {
            key: key.to_string(),
            extents: extents
                .iter()
                .map(|extent| mimir_proto::queryrangepb::Extent {
                    start: extent.start,
                    end: extent.end,
                    trace_id: extent.trace_id.clone(),
                    response: extent.response.clone(),
                    query_timestamp_ms: extent.query_timestamp_ms,
                })
                .collect(),
        };
        cache.set_async(hash_cache_key(key), cached.encode_to_vec(), used_ttl);
        let _ = tenant_ids;
    }
}

impl SplitAndCacheMiddleware {
    #[allow(clippy::too_many_arguments)] // Mirrors the Go storeCacheExtents signature.
    pub fn store_cache_extents_owned(
        &self,
        key: &str,
        extents: Vec<CacheExtent>,
        now_ms: i64,
        ttl: Duration,
        ttl_in_ooo_window: Duration,
        ooo_window: Duration,
    ) {
        let Some(cache) = &self.cache else {
            return;
        };
        let Some(last) = extents.last() else {
            return;
        };
        let used_ttl = get_ttl_for_extent(now_ms, ttl, ttl_in_ooo_window, ooo_window, last);
        let cached = CachedResponse {
            key: key.to_string(),
            extents: extents
                .into_iter()
                .map(|extent| mimir_proto::queryrangepb::Extent {
                    start: extent.start,
                    end: extent.end,
                    trace_id: extent.trace_id,
                    response: extent.response,
                    query_timestamp_ms: extent.query_timestamp_ms,
                })
                .collect(),
        };
        cache.set_async(hash_cache_key(key), cached.encode_to_vec(), used_ttl);
    }
}

pub trait SplitCacheLimits {
    fn max_cache_freshness(&self, tenant_id: &str) -> Duration;
    fn results_cache_ttl(&self, tenant_id: &str) -> Duration;
    fn results_cache_ttl_for_out_of_order_time_window(&self, tenant_id: &str) -> Duration;
    fn out_of_order_time_window(&self, tenant_id: &str) -> Duration;
}

pub fn max_cache_freshness(limits: &dyn SplitCacheLimits, tenants: &[String]) -> Duration {
    tenants
        .iter()
        .map(|tenant| limits.max_cache_freshness(tenant))
        .max()
        .unwrap_or(Duration::ZERO)
}

pub fn request_with_id(request: &Request, id: i64) -> Request {
    match request {
        Request::Range(range) => Request::Range(range.with_id(id)),
        Request::Instant(instant) => Request::Instant(instant.with_id(id)),
        Request::RemoteRead(_) => request.clone(),
    }
}
