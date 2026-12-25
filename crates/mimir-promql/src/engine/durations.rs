//! Ported from github.com/prometheus/prometheus/promql/durations.go
//!
//! Evaluates duration expressions in offset, range and subquery AST nodes.

use std::time::Duration;

use crate::ast::{DurationExpr, Expr};
use crate::lex::ItemType;

#[derive(Clone, Debug)]
pub struct DurationVisitor {
    pub step: Duration,
    pub query_range: Duration,
}

impl DurationVisitor {
    pub fn new(step: Duration, query_range: Duration) -> Self {
        Self { step, query_range }
    }

    /// Resolve every duration expression in the tree, matching the upstream
    /// visitor. The Rust AST is mutable in place because `walk` clones children.
    pub fn visit(&mut self, expr: &mut Expr) -> Result<(), String> {
        match expr {
            Expr::VectorSelector(vs) => {
                if let Some(offset_expr) = &vs.original_offset_expr {
                    vs.original_offset_ns = self.calculate_duration(offset_expr, true)?;
                }
            }
            Expr::MatrixSelector(ms) => {
                if let Some(range_expr) = &ms.range_expr {
                    ms.range_ns = self.calculate_duration(range_expr, false)?;
                }
                self.visit(&mut ms.vector_selector)?;
            }
            Expr::Subquery(sq) => {
                let offset = match &sq.original_offset_expr {
                    Some(expr) => Some(self.calculate_duration(expr, true)?),
                    None => None,
                };
                let step = match &sq.step_expr {
                    Some(expr) => Some(self.calculate_duration(expr, false)?),
                    None => None,
                };
                let range = match &sq.range_expr {
                    Some(expr) => Some(self.calculate_duration(expr, false)?),
                    None => None,
                };
                if let Some(offset) = offset {
                    sq.original_offset_ns = offset;
                }
                if let Some(step) = step {
                    sq.step_ns = step;
                }
                if let Some(range) = range {
                    sq.range_ns = range;
                }
                self.visit(&mut sq.expr)?;
            }
            Expr::Aggregate(a) => {
                if let Some(inner) = &mut a.expr {
                    self.visit(inner)?;
                }
                if let Some(param) = &mut a.param {
                    self.visit(param)?;
                }
            }
            Expr::Binary(b) => {
                self.visit(&mut b.lhs)?;
                self.visit(&mut b.rhs)?;
            }
            Expr::Call(c) => {
                for arg in &mut c.args.0 {
                    self.visit(arg)?;
                }
            }
            Expr::Paren(p) => self.visit(&mut p.expr)?,
            Expr::Unary(u) => self.visit(&mut u.expr)?,
            Expr::StepInvariant(s) => self.visit(&mut s.expr)?,
            Expr::Duration(d) => {
                if let Some(lhs) = &mut d.lhs {
                    self.visit(lhs)?;
                }
                if let Some(rhs) = &mut d.rhs {
                    self.visit(rhs)?;
                }
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) => {}
        }
        Ok(())
    }

    /// Calculate a duration expression. The result is nanoseconds, matching
    /// Go's signed time.Duration; offsets and expressions may be negative.
    pub fn calculate_duration(&self, expr: &Expr, allowed_negative: bool) -> Result<i64, String> {
        let duration = self.evaluate_duration_expr(expr)?;
        let pos = expr.position_range();
        if duration.is_nan() || duration.is_infinite() {
            return Err(format!(
                "{}:{}: duration is NaN or infinite",
                pos.start, pos.end
            ));
        }
        if duration <= 0.0 && !allowed_negative {
            return Err(format!(
                "{}:{}: duration must be greater than 0",
                pos.start, pos.end
            ));
        }
        // Upstream compares against math.MaxInt64/1e9 before converting to
        // time.Duration through milliseconds.
        const LIMIT_SECONDS: f64 = 9_223_372_036.854_776;
        if duration > LIMIT_SECONDS || duration < -LIMIT_SECONDS {
            return Err(format!(
                "{}:{}: duration is out of range",
                pos.start, pos.end
            ));
        }
        Ok((duration * 1000.0) as i64 * 1_000_000)
    }

    fn evaluate_duration_expr(&self, expr: &Expr) -> Result<f64, String> {
        match expr {
            Expr::NumberLiteral(n) => Ok(n.val),
            Expr::Duration(d) => self.evaluate_duration_expr_node(expr, d),
            _ => Err(format!(
                "unexpected duration expression type {}",
                expr.value_type()
            )),
        }
    }

    fn evaluate_duration_expr_node(&self, expr: &Expr, d: &DurationExpr) -> Result<f64, String> {
        let mut lhs = 0.0;
        let mut rhs = 0.0;
        if let Some(left) = &d.lhs {
            lhs = self.evaluate_duration_expr(left)?;
        }
        if let Some(right) = &d.rhs {
            rhs = self.evaluate_duration_expr(right)?;
        }
        match d.op {
            ItemType::Step => Ok(self.step.as_secs_f64()),
            ItemType::Range => Ok(self.query_range.as_secs_f64()),
            ItemType::MinOf => {
                if lhs > rhs || lhs.is_nan() {
                    lhs = rhs;
                }
                Ok(lhs)
            }
            ItemType::MaxOf => {
                if lhs < rhs || lhs.is_nan() {
                    lhs = rhs;
                }
                Ok(lhs)
            }
            ItemType::Add => {
                if d.lhs.is_none() {
                    Ok(rhs)
                } else {
                    Ok(lhs + rhs)
                }
            }
            ItemType::Sub => {
                if d.lhs.is_none() {
                    Ok(-rhs)
                } else {
                    Ok(lhs - rhs)
                }
            }
            ItemType::Mul => Ok(lhs * rhs),
            ItemType::Div => {
                if rhs == 0.0 {
                    let pos = expr.position_range();
                    return Err(format!("{}:{}: division by zero", pos.start, pos.end));
                }
                Ok(lhs / rhs)
            }
            ItemType::Mod => {
                if rhs == 0.0 {
                    let pos = expr.position_range();
                    return Err(format!("{}:{}: modulo by zero", pos.start, pos.end));
                }
                Ok(lhs % rhs)
            }
            ItemType::Pow => Ok(mimir_common::math_util::pow(lhs, rhs)),
            other => Err(format!("unexpected duration expression operator {other:?}")),
        }
    }
}

pub fn calculate_duration(
    step: Duration,
    query_range: Duration,
    expr: &Expr,
    allowed_negative: bool,
) -> Result<i64, String> {
    DurationVisitor::new(step, query_range).calculate_duration(expr, allowed_negative)
}
