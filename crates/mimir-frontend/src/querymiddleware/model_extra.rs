//! Request and response model types used by the query middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/model_extra.go
//! and model.pb.go.

use std::collections::BTreeMap;
use std::time::Duration;

use mimir_promql::promqlext::parse_expr;
use mimir_promql::Expr;
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse};

pub const STATUS_SUCCESS: &str = "success";
pub const STATUS_ERROR: &str = "error";

pub const MIN_TIME_MS: i64 = -9223309901257974000;
pub const MAX_TIME_MS: i64 = 9223309901257974999;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RequestOptions {
    pub cache_results: bool,
    pub total_queries: i32,
    pub estimated_series_count: u64,
    pub cache_disabled: bool,
    pub sharding_disabled: bool,
    pub total_shards: i32,
    pub propagated_headers: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hints {
    pub total_queries: i32,
    pub estimated_series_count: Option<EstimatedSeriesCount>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EstimatedSeriesCount {
    pub estimated_series_count: u64,
}

impl Hints {
    pub fn get_cardinality_estimate(&self) -> Option<&EstimatedSeriesCount> {
        self.estimated_series_count.as_ref()
    }

    pub fn get_total_queries(&self) -> i32 {
        self.total_queries
    }

    pub fn get_estimated_series_count(&self) -> u64 {
        self.estimated_series_count
            .as_ref()
            .map(|e| e.estimated_series_count)
            .unwrap_or(0)
    }
}

#[derive(Clone, Debug, Default)]
pub struct PrometheusRangeQueryRequest {
    pub path: String,
    pub headers: Vec<PrometheusHeader>,
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub lookback_delta: Duration,
    pub query_expr: Option<Expr>,
    pub min_t: i64,
    pub max_t: i64,
    pub id: i64,
    pub options: RequestOptions,
    pub hints: Option<Hints>,
    pub stats: String,
    pub explain: Vec<String>,
}

impl PrometheusRangeQueryRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: String,
        headers: Vec<PrometheusHeader>,
        start: i64,
        end: i64,
        step: i64,
        lookback_delta: Duration,
        query_expr: Option<Expr>,
        options: RequestOptions,
        hints: Option<Hints>,
        stats: String,
        explain: Vec<String>,
    ) -> Self {
        let mut r = Self {
            path,
            headers,
            start,
            end,
            step,
            lookback_delta,
            query_expr,
            min_t: start,
            max_t: end,
            id: 0,
            options,
            hints,
            stats,
            explain,
        };
        r.update_min_max_t();
        r
    }

    pub fn update_min_max_t(&mut self) {
        match &self.query_expr {
            Some(expr) => {
                let (min_t, max_t) = decode_query_min_max_time(
                    expr,
                    self.start,
                    self.end,
                    self.step,
                    self.lookback_delta,
                );
                self.min_t = min_t;
                self.max_t = max_t;
            }
            None => {
                self.min_t = self.start;
                self.max_t = self.end;
            }
        }
    }

    pub fn get_id(&self) -> i64 {
        self.id
    }
    pub fn get_path(&self) -> &str {
        &self.path
    }
    pub fn get_headers(&self) -> &[PrometheusHeader] {
        &self.headers
    }
    pub fn get_start(&self) -> i64 {
        self.start
    }
    pub fn get_end(&self) -> i64 {
        self.end
    }
    pub fn get_step(&self) -> i64 {
        self.step
    }
    pub fn get_options(&self) -> &RequestOptions {
        &self.options
    }
    pub fn get_hints(&self) -> Option<&Hints> {
        self.hints.as_ref()
    }
    pub fn get_lookback_delta(&self) -> Duration {
        self.lookback_delta
    }
    pub fn get_stats(&self) -> &str {
        &self.stats
    }
    pub fn get_explain(&self) -> &[String] {
        &self.explain
    }

    pub fn get_query(&self) -> String {
        self.query_expr
            .as_ref()
            .map(|e| e.to_string())
            .unwrap_or_default()
    }

    pub fn get_parsed_query(&self) -> Option<&Expr> {
        self.query_expr.as_ref()
    }

    pub fn get_cloned_parsed_query(&self) -> Result<Expr, String> {
        match &self.query_expr {
            Some(e) => Ok(e.clone()),
            None => Err(crate::querymiddleware::errors::ERR_REQUEST_NO_QUERY.to_string()),
        }
    }

    pub fn get_min_t(&mut self) -> i64 {
        if self.min_t == 0 {
            self.update_min_max_t();
        }
        self.min_t
    }

    pub fn get_max_t(&mut self) -> i64 {
        if self.max_t == 0 {
            self.update_min_max_t();
        }
        self.max_t
    }

    pub fn with_id(&self, id: i64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.id = id;
        new
    }

    pub fn with_start_end(&self, start: i64, end: i64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.start = start;
        new.end = end;
        new.update_min_max_t();
        new
    }

    pub fn with_query(&self, query: &str) -> Result<Self, String> {
        let (expr, result) = parse_expr(query);
        result.map_err(|e| e.to_string())?;
        let expr = expr.ok_or_else(|| "missing parsed expression".to_string())?;
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.query_expr = Some(expr);
        new.update_min_max_t();
        Ok(new)
    }

    pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&headers);
        new
    }

    pub fn with_expr(&self, expr: Expr) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.query_expr = Some(expr);
        new.update_min_max_t();
        new
    }

    pub fn with_total_queries_hint(&self, total_queries: i32) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        match &mut new.hints {
            Some(h) => h.total_queries = total_queries,
            None => {
                new.hints = Some(Hints {
                    total_queries,
                    estimated_series_count: None,
                })
            }
        }
        new
    }

    pub fn with_estimated_series_count_hint(&self, count: u64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        let estimate = Some(EstimatedSeriesCount {
            estimated_series_count: count,
        });
        match &mut new.hints {
            Some(h) => h.estimated_series_count = estimate,
            None => {
                new.hints = Some(Hints {
                    total_queries: 0,
                    estimated_series_count: estimate,
                })
            }
        }
        new
    }

    pub fn with_stats(&self, stats: String) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.stats = stats;
        new
    }

    pub fn with_explain(&self, explain: Vec<String>) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.explain = explain;
        new
    }
}

#[derive(Clone, Debug, Default)]
pub struct PrometheusInstantQueryRequest {
    pub path: String,
    pub headers: Vec<PrometheusHeader>,
    pub time: i64,
    pub query_expr: Option<Expr>,
    pub lookback_delta: Duration,
    pub min_t: i64,
    pub max_t: i64,
    pub id: i64,
    pub options: RequestOptions,
    pub hints: Option<Hints>,
    pub stats: String,
    pub explain: Vec<String>,
}

impl PrometheusInstantQueryRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        path: String,
        headers: Vec<PrometheusHeader>,
        time: i64,
        lookback_delta: Duration,
        query_expr: Option<Expr>,
        options: RequestOptions,
        hints: Option<Hints>,
        stats: String,
        explain: Vec<String>,
    ) -> Self {
        let mut r = Self {
            path,
            headers,
            time,
            query_expr,
            lookback_delta,
            min_t: time,
            max_t: time,
            id: 0,
            options,
            hints,
            stats,
            explain,
        };
        r.update_min_max_t();
        r
    }

    pub fn update_min_max_t(&mut self) {
        match &self.query_expr {
            Some(expr) => {
                let (min_t, max_t) =
                    decode_query_min_max_time(expr, self.time, self.time, 0, self.lookback_delta);
                self.min_t = min_t;
                self.max_t = max_t;
            }
            None => {
                self.min_t = self.time;
                self.max_t = self.time;
            }
        }
    }

    pub fn get_id(&self) -> i64 {
        self.id
    }
    pub fn get_path(&self) -> &str {
        &self.path
    }
    pub fn get_headers(&self) -> &[PrometheusHeader] {
        &self.headers
    }
    pub fn get_time(&self) -> i64 {
        self.time
    }
    pub fn get_start(&self) -> i64 {
        self.time
    }
    pub fn get_end(&self) -> i64 {
        self.time
    }
    pub fn get_step(&self) -> i64 {
        0
    }
    pub fn get_options(&self) -> &RequestOptions {
        &self.options
    }
    pub fn get_hints(&self) -> Option<&Hints> {
        self.hints.as_ref()
    }
    pub fn get_lookback_delta(&self) -> Duration {
        self.lookback_delta
    }
    pub fn get_stats(&self) -> &str {
        &self.stats
    }
    pub fn get_explain(&self) -> &[String] {
        &self.explain
    }

    pub fn get_query(&self) -> String {
        self.query_expr
            .as_ref()
            .map(|e| e.to_string())
            .unwrap_or_default()
    }

    pub fn get_parsed_query(&self) -> Option<&Expr> {
        self.query_expr.as_ref()
    }

    pub fn get_cloned_parsed_query(&self) -> Result<Expr, String> {
        match &self.query_expr {
            Some(e) => Ok(e.clone()),
            None => Err(crate::querymiddleware::errors::ERR_REQUEST_NO_QUERY.to_string()),
        }
    }

    pub fn get_min_t(&mut self) -> i64 {
        if self.min_t == 0 {
            self.update_min_max_t();
        }
        self.min_t
    }

    pub fn get_max_t(&mut self) -> i64 {
        if self.max_t == 0 {
            self.update_min_max_t();
        }
        self.max_t
    }

    pub fn with_id(&self, id: i64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.id = id;
        new
    }

    pub fn with_start_end(&self, time: i64, _end: i64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.time = time;
        new.update_min_max_t();
        new
    }

    pub fn with_query(&self, query: &str) -> Result<Self, String> {
        let (expr, result) = parse_expr(query);
        result.map_err(|e| e.to_string())?;
        let expr = expr.ok_or_else(|| "missing parsed expression".to_string())?;
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.query_expr = Some(expr);
        new.update_min_max_t();
        Ok(new)
    }

    pub fn with_headers(&self, headers: Vec<PrometheusHeader>) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&headers);
        new
    }

    pub fn with_expr(&self, expr: Expr) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.query_expr = Some(expr);
        new.update_min_max_t();
        new
    }

    pub fn with_total_queries_hint(&self, total_queries: i32) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        match &mut new.hints {
            Some(h) => h.total_queries = total_queries,
            None => {
                new.hints = Some(Hints {
                    total_queries,
                    estimated_series_count: None,
                })
            }
        }
        new
    }

    pub fn with_estimated_series_count_hint(&self, count: u64) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        let estimate = Some(EstimatedSeriesCount {
            estimated_series_count: count,
        });
        match &mut new.hints {
            Some(h) => h.estimated_series_count = estimate,
            None => {
                new.hints = Some(Hints {
                    total_queries: 0,
                    estimated_series_count: estimate,
                })
            }
        }
        new
    }

    pub fn with_stats(&self, stats: String) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.stats = stats;
        new
    }

    pub fn with_explain(&self, explain: Vec<String>) -> Self {
        let mut new = self.clone();
        new.headers = clone_headers(&self.headers);
        new.explain = explain;
        new
    }
}

pub fn new_empty_prometheus_response() -> PrometheusResponse {
    mimir_proto::queryrangepb::new_empty_prometheus_response()
}

pub fn clone_headers(headers: &[PrometheusHeader]) -> Vec<PrometheusHeader> {
    headers.to_vec()
}

pub fn decode_query_min_max_time(
    expr: &Expr,
    start: i64,
    end: i64,
    step: i64,
    lookback_delta: Duration,
) -> (i64, i64) {
    let lookback_delta_ms = i64::try_from(lookback_delta.as_millis()).unwrap_or(i64::MAX);
    mimir_promql::engine::engine::find_min_max_time_for_info(
        expr,
        start,
        end,
        step,
        lookback_delta_ms,
    )
}
