//! Duration-expression rewriting middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/durations.go.

use std::sync::Arc;
use std::time::SystemTime;

use mimir_promql::engine::engine::preprocess_expr;
use mimir_promql::{Expr, ItemType};

use super::roundtrip::{
    HandlerResult, MetricsQueryHandler, MetricsQueryMiddleware, MetricsQueryMiddlewareFunc,
    MetricsQueryRequest, MiddlewareError,
};

pub fn new_durations_middleware() -> Arc<dyn MetricsQueryMiddleware> {
    Arc::new(MetricsQueryMiddlewareFunc(Arc::new(|next| {
        Arc::new(DurationsMiddleware { next })
    })))
}

struct DurationsMiddleware {
    next: Arc<dyn MetricsQueryHandler>,
}

impl MetricsQueryHandler for DurationsMiddleware {
    fn do_req(&self, ctx: &super::roundtrip::Context, req: &MetricsQueryRequest) -> HandlerResult {
        let rewritten = rewrite_durations(req, ctx)?;
        self.next.do_req(ctx, &rewritten)
    }
}

pub fn rewrite_durations(
    req: &MetricsQueryRequest,
    _ctx: &super::roundtrip::Context,
) -> Result<MetricsQueryRequest, MiddlewareError> {
    let Ok(expr) = req.get_cloned_parsed_query() else {
        return Ok(req.clone());
    };
    let step = std::time::Duration::from_millis(req.get_step().max(0) as u64);
    let mut rewritten = preprocess_expr(
        expr,
        unix_ms(req.get_start()),
        unix_ms(req.get_end()),
        step,
        true,
        true,
    )
    .map_err(|err| MiddlewareError::bad_data(format!("invalid parameter \"query\": {err}")))?;
    inspect_duration_exprs(&rewritten)
        .map_err(|err| MiddlewareError::bad_data(format!("invalid parameter \"query\": {err}")))?;
    clear_duration_exprs(&mut rewritten);
    if req.get_query() == rewritten.to_string() {
        return Ok(req.clone());
    }
    req.with_expr(rewritten)
}

fn unix_ms(ms: i64) -> SystemTime {
    let offset = std::time::Duration::from_millis(ms.unsigned_abs());
    if ms < 0 {
        SystemTime::UNIX_EPOCH - offset
    } else {
        SystemTime::UNIX_EPOCH + offset
    }
}

struct DurationChecker {
    error: Option<String>,
}

impl DurationChecker {
    fn check(&mut self, expr: &Expr) {
        match expr {
            Expr::VectorSelector(v) => {
                if let Some(offset) = &v.original_offset_expr {
                    self.check_duration(offset);
                }
            }
            Expr::MatrixSelector(m) => {
                if let Some(range) = &m.range_expr {
                    self.check_duration(range);
                }
            }
            Expr::Subquery(s) => {
                if let Some(offset) = &s.original_offset_expr {
                    self.check_duration(offset);
                }
                if let Some(step) = &s.step_expr {
                    self.check_duration(step);
                }
                if let Some(range) = &s.range_expr {
                    self.check_duration(range);
                }
            }
            _ => {}
        }
        if self.error.is_some() {
            return;
        }
        for child in expr.children() {
            self.check(&child);
            if self.error.is_some() {
                return;
            }
        }
    }

    fn check_duration(&mut self, expr: &Expr) {
        match expr {
            Expr::NumberLiteral(_) => {}
            Expr::Duration(d) => {
                if let Some(lhs) = d.lhs.as_deref() {
                    self.check_duration(lhs);
                }
                if let Some(rhs) = d.rhs.as_deref() {
                    self.check_duration(rhs);
                }
                if !matches!(
                    d.op,
                    ItemType::Step
                        | ItemType::Range
                        | ItemType::MinOf
                        | ItemType::MaxOf
                        | ItemType::Add
                        | ItemType::Sub
                        | ItemType::Mul
                        | ItemType::Div
                        | ItemType::Mod
                        | ItemType::Pow
                ) {
                    self.error = Some(format!(
                        "unexpected duration expression operator {:?} in query-frontend",
                        d.op
                    ));
                }
            }
            other => {
                self.error = Some(format!(
                    "unexpected duration expression type {other:?} in query-frontend"
                ));
            }
        }
    }
}

fn clear_duration_exprs(expr: &mut Expr) {
    match expr {
        Expr::VectorSelector(v) => v.original_offset_expr = None,
        Expr::MatrixSelector(m) => {
            m.range_expr = None;
            clear_duration_exprs(&mut m.vector_selector);
        }
        Expr::Subquery(s) => {
            s.original_offset_expr = None;
            s.step_expr = None;
            s.range_expr = None;
            clear_duration_exprs(&mut s.expr);
        }
        Expr::Aggregate(a) => {
            a.expr
                .as_deref_mut()
                .into_iter()
                .for_each(clear_duration_exprs);
            a.param
                .as_deref_mut()
                .into_iter()
                .for_each(clear_duration_exprs);
        }
        Expr::Binary(b) => {
            clear_duration_exprs(&mut b.lhs);
            clear_duration_exprs(&mut b.rhs);
        }
        Expr::Call(c) => c.args.0.iter_mut().for_each(clear_duration_exprs),
        Expr::Paren(p) => clear_duration_exprs(&mut p.expr),
        Expr::Unary(u) => clear_duration_exprs(&mut u.expr),
        Expr::StepInvariant(s) => clear_duration_exprs(&mut s.expr),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => {}
    }
}

pub fn inspect_duration_exprs(expr: &Expr) -> Result<(), String> {
    let mut checker = DurationChecker { error: None };
    checker.check(expr);
    checker.error.map_or(Ok(()), Err)
}
