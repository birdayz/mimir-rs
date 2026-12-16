//! Duration-expression rewriting middleware.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/durations.go.

use std::sync::Arc;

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
    let step_ms = req.get_step();
    let mut evaluator = DurationEvaluator {
        start_ms: req.get_start(),
        end_ms: req.get_end(),
        step_ms,
        error: None,
    };
    let rewritten = evaluator.eval_expr(&expr);
    if let Some(err) = evaluator.error {
        return Err(MiddlewareError::bad_data(err));
    }
    let mut check = DurationChecker { error: None };
    check.check(&rewritten);
    if let Some(err) = check.error {
        return Err(MiddlewareError::bad_data(format!(
            "invalid parameter \"query\": {err}"
        )));
    }
    if req.get_query() == rewritten.to_string() {
        return Ok(req.clone());
    }
    req.with_expr(rewritten)
}

struct DurationEvaluator {
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    error: Option<String>,
}

impl DurationEvaluator {
    fn eval_expr(&mut self, expr: &Expr) -> Expr {
        match expr {
            Expr::VectorSelector(v) => {
                // Like promql.PreprocessExpr, StartOrEnd is kept so split-and-cache re-resolves
                // start()/end() against the step-aligned bounds.
                let mut v = (**v).clone();
                if let Some(offset) = &v.original_offset_expr {
                    v.original_offset_ns = self.eval_duration(offset, true);
                    v.original_offset_expr = None;
                }
                if v.start_or_end == ItemType::Start {
                    v.timestamp = Some(self.start_ms);
                } else if v.start_or_end == ItemType::End {
                    v.timestamp = Some(self.end_ms);
                }
                Expr::VectorSelector(Box::new(v))
            }
            Expr::MatrixSelector(m) => {
                let mut m = (**m).clone();
                if let Some(range) = &m.range_expr {
                    m.range_ns = self.eval_duration(range, false);
                    m.range_expr = None;
                }
                m.vector_selector = Box::new(self.eval_expr(m.vector_selector.as_ref()));
                Expr::MatrixSelector(Box::new(m))
            }
            Expr::Subquery(s) => {
                let mut s = (**s).clone();
                if let Some(range) = &s.range_expr {
                    s.range_ns = self.eval_duration(range, false);
                    s.range_expr = None;
                }
                if let Some(step) = &s.step_expr {
                    s.step_ns = self.eval_duration(step, false);
                    s.step_expr = None;
                }
                if let Some(offset) = &s.original_offset_expr {
                    s.original_offset_ns = self.eval_duration(offset, true);
                    s.original_offset_expr = None;
                }
                if s.start_or_end == ItemType::Start {
                    s.timestamp = Some(self.start_ms);
                } else if s.start_or_end == ItemType::End {
                    s.timestamp = Some(self.end_ms);
                }
                s.expr = Box::new(self.eval_expr(&s.expr));
                Expr::Subquery(Box::new(s))
            }
            Expr::Duration(d) => Expr::Duration(Box::new((**d).clone())),
            other => map_children(other, &mut |child| self.eval_expr(child)),
        }
    }

    fn eval_duration(&mut self, expr: &Expr, allowed_negative: bool) -> i64 {
        let seconds = self.eval_seconds(expr);
        if self.error.is_some() {
            return 0;
        }
        let pos = expr.position_range();
        if seconds.is_nan() || seconds.is_infinite() {
            self.error = Some(format!(
                "{}:{}: duration is NaN or infinite",
                pos.start, pos.end
            ));
            return 0;
        }
        if seconds <= 0.0 && !allowed_negative {
            self.error = Some(format!(
                "{}:{}: duration must be greater than 0",
                pos.start, pos.end
            ));
            return 0;
        }
        if !(-9_223_372_036.854_776e9..=9_223_372_036.854_776e9).contains(&seconds) {
            self.error = Some(format!(
                "{}:{}: duration is out of range",
                pos.start, pos.end
            ));
            return 0;
        }
        (seconds * 1000.0) as i64 * 1_000_000
    }

    fn eval_seconds(&mut self, expr: &Expr) -> f64 {
        match expr {
            Expr::NumberLiteral(nl) => nl.val,
            Expr::Duration(d) => {
                let lhs = d.lhs.as_deref().map(|e| self.eval_seconds(e));
                let rhs = d.rhs.as_deref().map(|e| self.eval_seconds(e));
                if self.error.is_some() {
                    return 0.0;
                }
                match d.op {
                    ItemType::Step => self.step_ms as f64 / 1000.0,
                    ItemType::Range => (self.end_ms - self.start_ms) as f64 / 1000.0,
                    ItemType::MinOf => {
                        let lhs = lhs.unwrap_or(0.0);
                        let rhs = rhs.unwrap_or(0.0);
                        if lhs > rhs || lhs.is_nan() {
                            rhs
                        } else {
                            lhs
                        }
                    }
                    ItemType::MaxOf => {
                        let lhs = lhs.unwrap_or(0.0);
                        let rhs = rhs.unwrap_or(0.0);
                        if lhs < rhs || lhs.is_nan() {
                            rhs
                        } else {
                            lhs
                        }
                    }
                    ItemType::Add => match lhs {
                        Some(lhs) => lhs + rhs.unwrap_or(0.0),
                        None => rhs.unwrap_or(0.0),
                    },
                    ItemType::Sub => match lhs {
                        Some(lhs) => lhs - rhs.unwrap_or(0.0),
                        None => -rhs.unwrap_or(0.0),
                    },
                    ItemType::Mul => lhs.unwrap_or(0.0) * rhs.unwrap_or(0.0),
                    ItemType::Div => {
                        let rhs = rhs.unwrap_or(0.0);
                        if rhs == 0.0 {
                            self.error = Some(format!(
                                "{}:{}: division by zero",
                                expr.position_range().start,
                                expr.position_range().end
                            ));
                            return 0.0;
                        }
                        lhs.unwrap_or(0.0) / rhs
                    }
                    ItemType::Mod => {
                        let rhs = rhs.unwrap_or(0.0);
                        if rhs == 0.0 {
                            self.error = Some(format!(
                                "{}:{}: modulo by zero",
                                expr.position_range().start,
                                expr.position_range().end
                            ));
                            return 0.0;
                        }
                        lhs.unwrap_or(0.0) % rhs
                    }
                    ItemType::Pow => lhs.unwrap_or(0.0).powf(rhs.unwrap_or(0.0)),
                    other => {
                        self.error = Some(format!(
                            "unexpected duration expression operator {other:?} in query-frontend"
                        ));
                        0.0
                    }
                }
            }
            other => {
                self.error = Some(format!(
                    "unexpected duration expression type {other:?} in query-frontend"
                ));
                0.0
            }
        }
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

fn map_children(expr: &Expr, f: &mut impl FnMut(&Expr) -> Expr) -> Expr {
    match expr {
        Expr::Aggregate(a) => {
            let mut a = (**a).clone();
            a.expr = a.expr.as_ref().map(|e| Box::new(f(e)));
            a.param = a.param.as_ref().map(|e| Box::new(f(e)));
            Expr::Aggregate(Box::new(a))
        }
        Expr::Binary(b) => {
            let mut b = (**b).clone();
            b.lhs = Box::new(f(&b.lhs));
            b.rhs = Box::new(f(&b.rhs));
            Expr::Binary(Box::new(b))
        }
        Expr::Call(c) => {
            let mut c = (**c).clone();
            c.args.0 = c.args.0.iter().map(f).collect();
            Expr::Call(Box::new(c))
        }
        Expr::Paren(p) => {
            let mut p = (**p).clone();
            p.expr = Box::new(f(&p.expr));
            Expr::Paren(Box::new(p))
        }
        Expr::Unary(u) => {
            let mut u = (**u).clone();
            u.expr = Box::new(f(&u.expr));
            Expr::Unary(Box::new(u))
        }
        Expr::StepInvariant(s) => {
            let mut s = (**s).clone();
            s.expr = Box::new(f(&s.expr));
            Expr::StepInvariant(Box::new(s))
        }
        other => other.clone(),
    }
}

pub fn inspect_duration_exprs(expr: &Expr) -> Result<(), String> {
    let mut checker = DurationChecker { error: None };
    checker.check(expr);
    checker.error.map_or(Ok(()), Err)
}
