//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/{spin_off_subqueries,spin_off_subqueries_queryable}.go.

use std::{cell::RefCell, sync::Arc, time::Duration};

use mimir_promql::{Expr, SubqueryExpr};
use mimir_proto::queryrangepb::SampleStream;
use mimir_tsdb::matcher::LabelMatcher;

use super::astmapper::{
    astmapper::MapContext,
    subquery_spin_off_wrapper::{SelectorSubquerySpinOffWrapper, SubquerySpinOffWrapper},
};
use super::codec::MAX_RESOLUTION_POINTS;
use super::limits::Limits;
use super::model_extra::{PrometheusInstantQueryRequest, PrometheusRangeQueryRequest};
use super::querysharding::{
    evaluate_embedded_results, remove_all_annotation_position_information, remove_duplicates,
    MaterializedEngine,
};
use super::roundtrip::{
    tenant_ids, Context, EngineOptions, HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware,
    MetricsQueryMiddlewareFunc, MetricsQueryRequest, MiddlewareError, Response,
    INSTANT_QUERY_PATH_SUFFIX, QUERY_RANGE_PATH_SUFFIX,
};
use super::sharded_queryable::{response_to_samples, ResponseHeadersTracker};

use crate::querymiddleware::subqueryspinoff::metrics::{Metrics, SKIPPED_REASON_PARSING_FAILED};
use crate::querymiddleware::subqueryspinoff::{map, Options};

pub const SHARDING_TIMEOUT: Duration = Duration::from_secs(10);

/// Returns the inclusive [start, end] millisecond range of the child range query
/// used to evaluate a spun-off subquery. Subquery ranges are left-open and
/// right-closed on a Unix-epoch-aligned step grid.
pub fn subquery_spin_off_child_time_range(
    query_time_ms: i64,
    query_range: Duration,
    query_step: Duration,
    query_offset: Duration,
) -> Option<(i64, i64)> {
    child_grid(
        query_time_ms,
        query_range.as_millis() as i128,
        query_step.as_millis() as i128,
        query_offset.as_millis() as i128,
    )
}

fn child_grid(time: i64, range: i128, step: i128, offset: i128) -> Option<(i64, i64)> {
    if step <= 0 {
        return None;
    }
    let upper = i128::from(time) - offset;
    let first = ((upper - range).div_euclid(step) + 1) * step;
    let last = upper.div_euclid(step) * step;
    if first > last {
        return None;
    }
    Some((first.try_into().ok()?, last.try_into().ok()?))
}

/// Creates a spin-off middleware mapper. The actual execution path requires the
/// query engine and lives in the middleware chain; this helper exposes the
/// mapping part used by the middleware and by tests.
pub fn map_query(
    ctx: &MapContext,
    query: Option<&mimir_promql::Expr>,
    wrapper: &dyn SubquerySpinOffWrapper,
    metrics: &Metrics,
    default_step_func: &dyn Fn(i64) -> i64,
    opts: Options,
) -> Result<Option<mimir_promql::Expr>, String> {
    metrics.spin_off_attempts.inc();
    let Some(expr) = query else {
        metrics
            .spin_off_skipped
            .with_label_values(&[SKIPPED_REASON_PARSING_FAILED])
            .inc();
        return Err(crate::querymiddleware::errors::ERR_REQUEST_NO_QUERY.to_string());
    };
    Ok(map(
        ctx,
        expr,
        wrapper,
        metrics,
        default_step_func,
        SHARDING_TIMEOUT,
        opts,
    )
    .expr)
}

/// Keep the original child ASTs along with their synthetic selectors. This avoids
/// serializing and re-parsing the expressions and signed offsets during selection.
#[derive(Default)]
struct Plan(RefCell<Vec<(Vec<LabelMatcher>, Child)>>);

enum Child {
    Instant(Expr),
    Range {
        expr: Expr,
        range: i64,
        step: i64,
        offset: i64,
    },
}

impl SubquerySpinOffWrapper for Plan {
    fn wrap_downstream_query(&self, expr: &Expr) -> Result<Expr, String> {
        let wrapped = SelectorSubquerySpinOffWrapper.wrap_downstream_query(expr)?;
        let Expr::VectorSelector(v) = &wrapped else {
            return Err("expected downstream selector".into());
        };
        self.0
            .borrow_mut()
            .push((v.label_matchers.clone(), Child::Instant(expr.clone())));
        Ok(wrapped)
    }

    fn wrap_subquery(&self, sq: &SubqueryExpr, step: Duration) -> Result<Expr, String> {
        let wrapped = SelectorSubquerySpinOffWrapper.wrap_subquery(sq, step)?;
        let Expr::MatrixSelector(m) = &wrapped else {
            return Err("expected subquery matrix selector".into());
        };
        let Expr::VectorSelector(v) = m.vector_selector.as_ref() else {
            return Err("expected subquery vector selector".into());
        };
        self.0.borrow_mut().push((
            v.label_matchers.clone(),
            Child::Range {
                expr: (*sq.expr).clone(),
                range: sq.range_ns / 1_000_000,
                step: step.as_millis() as i64,
                offset: sq.original_offset_ns / 1_000_000,
            },
        ));
        Ok(wrapped)
    }
}

pub fn new_middleware(
    limits: Arc<dyn Limits>,
    range_middleware: Option<Arc<dyn MetricsQueryMiddleware>>,
    opts: Options,
    metrics: Metrics,
) -> Arc<dyn MetricsQueryMiddleware> {
    new_middleware_with_engine(
        limits,
        range_middleware,
        opts,
        metrics,
        EngineOptions::default(),
    )
}

pub fn new_middleware_with_engine(
    limits: Arc<dyn Limits>,
    range_middleware: Option<Arc<dyn MetricsQueryMiddleware>>,
    opts: Options,
    metrics: Metrics,
    engine: EngineOptions,
) -> Arc<dyn MetricsQueryMiddleware> {
    let default_step_ms = engine.default_evaluation_interval.as_millis() as i64;
    let engine = Arc::new(MaterializedEngine::new(&engine));
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(move |next| {
        let range_next = range_middleware
            .as_ref()
            .map_or_else(|| next.clone(), |mw| mw.wrap(next.clone()));
        let limits = limits.clone();
        let metrics = metrics.clone();
        let engine = engine.clone();
        Arc::new(move |ctx: &Context, req: &MetricsQueryRequest| {
            if !tenant_ids(ctx)?
                .iter()
                .all(|t| limits.subquery_spin_off_enabled(t))
            {
                return next.do_req(ctx, req);
            }
            let plan = Plan::default();
            let parsed = match req {
                MetricsQueryRequest::Instant(r) => r.get_parsed_query(),
                MetricsQueryRequest::Range(r) => r.get_parsed_query(),
                MetricsQueryRequest::RemoteRead(_) => None,
            };
            let Some(mapped) = map_query(
                &MapContext::background(),
                parsed,
                &plan,
                &metrics,
                &|_| default_step_ms,
                opts,
            )
            .map_err(|e| MiddlewareError::bad_data(format!("invalid parameter \"query\": {e}")))?
            else {
                return next.do_req(ctx, req);
            };
            execute(
                ctx,
                &req.with_expr(mapped)?,
                plan,
                next.as_ref(),
                range_next.as_ref(),
                &engine,
            )
        })
    })))
}

#[derive(Default)]
struct Metadata {
    headers: ResponseHeadersTracker,
    warnings: Vec<String>,
    infos: Vec<String>,
}

impl Metadata {
    fn samples(
        &mut self,
        response: Response,
        include_headers: bool,
    ) -> Result<Vec<SampleStream>, MiddlewareError> {
        let Response::Prometheus(resp) = response else {
            return Err(MiddlewareError::internal("expected a Prometheus response"));
        };
        if include_headers {
            self.headers.merge_headers(&resp.headers);
        }
        self.warnings
            .extend(remove_all_annotation_position_information(&resp.warnings));
        self.infos
            .extend(remove_all_annotation_position_information(&resp.infos));
        response_to_samples(&resp).map_err(MiddlewareError::internal)
    }
}

fn execute(
    ctx: &Context,
    req: &MetricsQueryRequest,
    plan: Plan,
    next: &dyn MetricsQueryHandler,
    range_next: &dyn MetricsQueryHandler,
    engine: &MaterializedEngine,
) -> HandlerResult {
    let MetricsQueryRequest::Instant(parent) = req else {
        return Err(MiddlewareError::internal(
            "subqueries spin-off is not supported in range queries",
        ));
    };
    let mut metadata = Metadata::default();
    let mut results = Vec::new();
    for (key, child) in plan.0.into_inner() {
        let result = run_child(ctx, req, parent, child, next, range_next, &mut metadata);
        if let (Err(err), Some(_)) = (&result, ctx.cancel_cause()) {
            return Err(err.clone());
        }
        results.push((key, result));
    }
    let Response::Prometheus(mut result) = evaluate_embedded_results(req, None, results, engine)?
    else {
        return Err(MiddlewareError::internal("expected a Prometheus response"));
    };
    result.headers = metadata.headers.get_headers();
    result.warnings.extend(metadata.warnings);
    result.infos.extend(metadata.infos);
    result.warnings = remove_duplicates(&mut result.warnings);
    result.infos = remove_duplicates(&mut result.infos);
    Ok(Response::Prometheus(result))
}

fn run_child(
    ctx: &Context,
    req: &MetricsQueryRequest,
    parent: &PrometheusInstantQueryRequest,
    child: Child,
    next: &dyn MetricsQueryHandler,
    range_next: &dyn MetricsQueryHandler,
    metadata: &mut Metadata,
) -> Result<Vec<SampleStream>, MiddlewareError> {
    match child {
        Child::Instant(expr) => metadata.samples(next.do_req(ctx, &req.with_expr(expr)?)?, true),
        Child::Range {
            expr,
            range,
            step,
            offset,
        } => {
            let Some((mut start, end)) =
                child_grid(parent.time, range.into(), step.into(), offset.into())
            else {
                return Ok(Vec::new());
            };
            let mut streams = Vec::new();
            loop {
                let chunk_end = start
                    .saturating_add(MAX_RESOLUTION_POINTS.saturating_mul(step))
                    .min(end);
                let range_req = PrometheusRangeQueryRequest::new(
                    parent
                        .path
                        .replacen(INSTANT_QUERY_PATH_SUFFIX, QUERY_RANGE_PATH_SUFFIX, 1),
                    parent.headers.clone(),
                    start,
                    chunk_end,
                    step,
                    parent.lookback_delta,
                    Some(expr.clone()),
                    parent.options.clone(),
                    parent.hints.clone(),
                    parent.stats.clone(),
                    parent.explain.clone(),
                );
                let samples =
                    metadata.samples(range_next.do_req(ctx, &range_req.into())?, false)?;
                if chunk_end == end && streams.is_empty() {
                    break Ok(samples);
                }
                streams.extend(samples);
                if chunk_end == end {
                    break Ok(super::codec_json::merge_series_by_labels(streams));
                }
                start = chunk_end;
            }
        }
    }
}
