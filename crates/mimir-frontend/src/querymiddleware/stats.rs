//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/stats.go.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_promql::extract_selectors;
use mimir_tsdb::matcher::MatchType;

use super::roundtrip::{
    new_empty_prometheus_response, tenant_ids, Context, HandlerResult, MetricsQueryHandler,
    MetricsQueryMiddleware, MetricsQueryMiddlewareFunc, MetricsQueryRequest, QueryDetails,
    Response,
};

#[derive(Default)]
pub struct QueryStatsCounters {
    pub regexp_matchers: u64,
    pub regexp_matchers_optimized: u64,
    pub consistency: Vec<(String, String)>,
    pub expression_bytes: Vec<(String, usize)>,
}

pub fn new_query_stats_middleware(
    counters: Arc<parking_lot::Mutex<QueryStatsCounters>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    query_stats_middleware(Some(counters), None)
}

pub(crate) fn query_stats_middleware(
    counters: Option<Arc<parking_lot::Mutex<QueryStatsCounters>>>,
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
) -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        Arc::new(QueryStatsMiddleware {
            counters: counters.clone(),
            metrics: metrics.clone(),
            next,
        })
    })))
}

struct QueryStatsMiddleware {
    counters: Option<Arc<parking_lot::Mutex<QueryStatsCounters>>>,
    metrics: Option<Arc<super::request_metrics::QueryMiddlewareMetrics>>,
    next: Arc<dyn MetricsQueryHandler>,
}

impl QueryStatsMiddleware {
    fn track_regexp_matchers(&self, req: &MetricsQueryRequest) {
        let Ok(expr) = req.get_cloned_parsed_query() else {
            return;
        };
        for selector in extract_selectors(&expr) {
            for matcher in selector {
                if matcher.match_type != MatchType::RegexMatch
                    && matcher.match_type != MatchType::RegexNotMatch
                {
                    continue;
                }
                if let Some(metrics) = &self.metrics {
                    metrics.regexp_matchers.inc();
                    if matcher.is_regex_optimized() {
                        metrics.regexp_matchers_optimized.inc();
                    }
                }
                if let Some(counters) = &self.counters {
                    let mut counters = counters.lock();
                    counters.regexp_matchers += 1;
                    counters.regexp_matchers_optimized += u64::from(matcher.is_regex_optimized());
                }
            }
        }
    }

    fn track_query_expression_size(&self, ctx: &Context, req: &MetricsQueryRequest) {
        let Ok(tenants) = tenant_ids(ctx) else {
            return;
        };
        let len = req.get_query().len();
        let consistency = ctx.read_consistency.as_deref().filter(|level| {
            matches!(
                *level,
                super::codec::READ_CONSISTENCY_EVENTUAL | super::codec::READ_CONSISTENCY_STRONG
            )
        });
        for tenant in tenants {
            if let Some(metrics) = &self.metrics {
                metrics
                    .query_expression_bytes
                    .with_label_values(&[&tenant])
                    .observe(len as f64);
                if let Some(level) = consistency {
                    metrics
                        .queries_consistency
                        .with_label_values(&[&tenant, level])
                        .inc();
                }
            }
            if let Some(counters) = &self.counters {
                let mut counters = counters.lock();
                if let Some(level) = consistency {
                    counters
                        .consistency
                        .push((tenant.clone(), level.to_owned()));
                }
                counters.expression_bytes.push((tenant, len));
            }
        }
    }

    fn populate_query_details(&self, ctx: &Context, req: &MetricsQueryRequest) {
        let shared_details = ctx.value::<super::querydetails::SharedQueryDetails>(
            super::querydetails::QUERY_DETAILS_CONTEXT_KEY,
        );
        if ctx.query_details.is_none() && shared_details.is_none() {
            return;
        }
        let start = req.get_start();
        let end = req.get_end();
        let step_ms = req.get_step();
        let lookback_delta = req.get_lookback_delta();
        let (min_t, max_t, ok) = extract_min_max_time(req, lookback_delta);

        if let Some(details) = &ctx.query_details {
            let mut details = details.lock();
            if details.start == 0 || start < details.start {
                details.start = start;
            }
            if details.end == 0 || end > details.end {
                details.end = end;
            }
            details.step_ms = step_ms;
            details.lookback_delta = lookback_delta;
            if ok {
                if min_t != 0 && (details.min_t == 0 || min_t < details.min_t) {
                    details.min_t = min_t;
                }
                if max_t != 0 && (details.max_t == 0 || max_t > details.max_t) {
                    details.max_t = max_t;
                }
            }
        }

        if let Some(shared) = shared_details {
            if let Ok(mut details) = super::querydetails::details_lock(&shared) {
                let start_time = unix_millis_to_system_time(start);
                if details.start.is_none_or(|existing| existing > start_time) {
                    details.start = Some(start_time);
                }
                let end_time = unix_millis_to_system_time(end);
                if details.end.is_none_or(|existing| existing < end_time) {
                    details.end = Some(end_time);
                }
                details.step = Duration::from_millis(step_ms.max(0) as u64);
                details.lookback_delta = lookback_delta;
                if ok {
                    if min_t != 0 {
                        let min_time = unix_millis_to_system_time(min_t);
                        if details.min_t.is_none_or(|existing| existing > min_time) {
                            details.min_t = Some(min_time);
                        }
                    }
                    if max_t != 0 {
                        let max_time = unix_millis_to_system_time(max_t);
                        if details.max_t.is_none_or(|existing| existing < max_time) {
                            details.max_t = Some(max_time);
                        }
                    }
                }
            }
        }
    }

    fn populate_response_details(&self, ctx: &Context, response: &Response) {
        let shared_details = ctx.value::<super::querydetails::SharedQueryDetails>(
            super::querydetails::QUERY_DETAILS_CONTEXT_KEY,
        );
        if ctx.query_details.is_none() && shared_details.is_none() {
            return;
        }
        let Some(response) = response.get_prometheus_response() else {
            return;
        };
        let Some(data) = &response.data else {
            return;
        };
        let series_count = data.result.len();
        let samples_count: usize = data
            .result
            .iter()
            .map(|stream| stream.samples.len() + stream.histograms.len())
            .sum();
        if let Some(details) = &ctx.query_details {
            let mut details = details.lock();
            details.response_series_count += series_count;
            details.response_samples_count += samples_count;
        }
        if let Some(shared) = shared_details {
            if let Ok(mut details) = super::querydetails::details_lock(&shared) {
                details.response_series_count += series_count as i64;
                details.response_samples_count += samples_count as i64;
            }
        }
    }
}

impl MetricsQueryHandler for QueryStatsMiddleware {
    fn do_req(&self, ctx: &Context, req: &MetricsQueryRequest) -> HandlerResult {
        self.track_regexp_matchers(req);
        self.track_query_expression_size(ctx, req);
        self.populate_query_details(ctx, req);
        let response = self.next.do_req(ctx, req)?;
        self.populate_response_details(ctx, &response);
        Ok(response)
    }
}

fn unix_millis_to_system_time(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH
            .checked_sub(Duration::from_millis(ms.unsigned_abs()))
            .unwrap_or(UNIX_EPOCH)
    }
}

pub fn extract_min_max_time(
    req: &MetricsQueryRequest,
    lookback_delta: Duration,
) -> (i64, i64, bool) {
    let lookback_delta_ms = i64::try_from(lookback_delta.as_millis()).unwrap_or(i64::MAX);
    match req {
        MetricsQueryRequest::Range(request) => {
            let parsed;
            let expr = match &request.query_expr {
                Some(expr) => expr,
                None => {
                    let raw = request.get_query();
                    let (maybe_expr, res) = mimir_promql::promqlext::parse_expr(&raw);
                    if res.is_err() {
                        return (0, 0, false);
                    }
                    let Some(e) = maybe_expr else {
                        return (0, 0, false);
                    };
                    parsed = e;
                    &parsed
                }
            };
            let (min_t, max_t) = mimir_promql::engine::engine::find_min_max_time_for_info(
                expr,
                request.start,
                request.end,
                request.step,
                lookback_delta_ms,
            );
            (min_t, max_t, true)
        }
        MetricsQueryRequest::Instant(request) => {
            let parsed;
            let expr = match &request.query_expr {
                Some(expr) => expr,
                None => {
                    let raw = request.get_query();
                    let (maybe_expr, res) = mimir_promql::promqlext::parse_expr(&raw);
                    if res.is_err() {
                        return (0, 0, false);
                    }
                    let Some(e) = maybe_expr else {
                        return (0, 0, false);
                    };
                    parsed = e;
                    &parsed
                }
            };
            let (min_t, max_t) = mimir_promql::engine::engine::find_min_max_time_for_info(
                expr,
                request.time,
                request.time,
                0,
                lookback_delta_ms,
            );
            (min_t, max_t, true)
        }
        MetricsQueryRequest::RemoteRead(request) => (request.start + 1, request.end, true),
    }
}

pub fn new_query_details() -> Arc<parking_lot::Mutex<QueryDetails>> {
    Arc::new(parking_lot::Mutex::new(QueryDetails::default()))
}

pub fn mock_handler_with(
    response: Option<Response>,
    error: Option<super::roundtrip::MiddlewareError>,
) -> Arc<dyn MetricsQueryHandler> {
    let handler = move |_: &Context, _: &MetricsQueryRequest| -> HandlerResult {
        match &error {
            Some(err) => Err(err.clone()),
            None => Ok(response
                .clone()
                .unwrap_or_else(new_empty_prometheus_response)),
        }
    };
    Arc::new(handler)
}
