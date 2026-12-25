//! Expression preprocessing and conversion from the PromQL AST to MQE plans.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/planning.go and
//! the relevant parts of Prometheus' promql/engine.go preprocessing.

use std::time::Duration;

use mimir_promql::lex::ItemType as LexItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{Expr, ItemType, ValueType, VectorMatchCardinality, VectorMatching};

use crate::optimize::plan::core_passes;
use crate::planning::core::{
    label_matcher_from_prometheus, AggregateExpression, BinaryExpression, DataLabelSelector,
    DeduplicateAndMerge, DropName, EvaluationRoot, FunctionCall, MatrixSelector, NumberLiteral,
    StepInvariantExpression, StringLiteral, Subquery, UnaryExpression, VectorSelector,
};
use crate::planning::{
    Node, NodeType, QueryParameters, QueryPlan, QueryPlanOptimizationPass, QueryPlanVersion,
};
use crate::types::{MimirQueryOpts, QueryTimeRange};

pub const DEFAULT_LOOKBACK_DELTA_MS: i64 = 5 * 60 * 1000;

#[derive(Clone, Debug, Default)]
pub struct QueryLimits {
    pub enable_delayed_name_removal: bool,
    pub max_estimated_memory_consumption_per_query: u64,
    pub max_fetched_series_per_query: u64,
}

pub trait QueryLimitsProvider: Send + Sync {
    fn enable_delayed_name_removal(&self) -> bool {
        false
    }

    fn max_estimated_memory_consumption_per_query(&self) -> u64 {
        0
    }
}

impl QueryLimitsProvider for QueryLimits {
    fn enable_delayed_name_removal(&self) -> bool {
        self.enable_delayed_name_removal
    }

    fn max_estimated_memory_consumption_per_query(&self) -> u64 {
        self.max_estimated_memory_consumption_per_query
    }
}

pub const DEFAULT_EVALUATION_INTERVAL_MS: i64 = 60_000;

#[derive(Clone)]
pub struct NoStepSubqueryIntervalFn(pub std::sync::Arc<dyn Fn(i64) -> i64 + Send + Sync>);

impl std::fmt::Debug for NoStepSubqueryIntervalFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NoStepSubqueryIntervalFn(..)")
    }
}

impl Default for NoStepSubqueryIntervalFn {
    fn default() -> Self {
        Self(std::sync::Arc::new(|_| DEFAULT_EVALUATION_INTERVAL_MS))
    }
}

#[derive(Clone, Debug)]
pub struct EngineOptions {
    pub lookback_delta_ms: i64,
    pub no_step_subquery_interval_fn: NoStepSubqueryIntervalFn,
    pub metrics_registry: Option<prometheus::Registry>,
    pub metrics_const_labels: std::collections::HashMap<String, String>,
    pub enable_delayed_name_removal: bool,
    pub enable_per_step_stats: bool,
    pub enable_common_subexpression_elimination: bool,
    pub enable_subset_selector_elimination: bool,
    pub enable_narrow_binary_selectors: bool,
    pub enable_multi_aggregation: bool,
    pub enable_eliminate_deduplicate_and_merge: bool,
    pub enable_remove_statically_empty_expressions: bool,
    pub enable_propagate_matchers: bool,
    pub enable_reduce_matchers: bool,
    pub enable_range_query_range_vector_cse: bool,
    pub pedantic: bool,
    pub eager_load_selectors: bool,
    pub maximum_supported_plan_version: QueryPlanVersion,
    pub explain: Vec<String>,
    pub range_vector_splitting: RangeVectorSplittingOptions,
    pub query_post_processors: QueryPostProcessors,
}

/// Go `streamingpromql.RangeVectorSplittingConfig`, without the cache client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeVectorSplittingOptions {
    pub enabled: bool,
    pub split_interval: Duration,
    pub enable_subquery_splitting: bool,
}

impl Default for RangeVectorSplittingOptions {
    fn default() -> Self {
        Self {
            enabled: false,
            split_interval: Duration::from_secs(2 * 60 * 60),
            enable_subquery_splitting: false,
        }
    }
}

/// Go `EngineOpts.QueryPostProcessors`.
#[derive(Clone, Default)]
pub struct QueryPostProcessors(pub Vec<std::sync::Arc<dyn crate::query::QueryPostProcessor>>);

impl std::fmt::Debug for QueryPostProcessors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "QueryPostProcessors({})", self.0.len())
    }
}

impl EngineOptions {
    /// The range vector splitting checks Go's `NewQueryPlanner` makes.
    pub fn validate_range_vector_splitting(&self) -> Result<(), String> {
        if !self.range_vector_splitting.enabled {
            return Ok(());
        }
        if self.range_vector_splitting.split_interval.is_zero() {
            return Err(
                "range vector splitting is enabled but split interval is not greater than 0".into(),
            );
        }
        if self.enable_common_subexpression_elimination && !self.enable_range_query_range_vector_cse
        {
            return Err("range vector splitting and common subexpression elimination are enabled but range query range vector common subexpression elimination is not enabled".into());
        }
        if self.range_vector_splitting.enable_subquery_splitting
            && !self.enable_common_subexpression_elimination
        {
            return Err("cannot enable subquery splitting in range vector splitting without common subexpression elimination".into());
        }
        Ok(())
    }

    pub fn with_engine_label(mut self, engine: impl Into<String>) -> Self {
        self.metrics_const_labels
            .insert("engine".to_string(), engine.into());
        self
    }

    pub fn with_no_step_subquery_interval_fn<F>(mut self, f: F) -> Self
    where
        F: Fn(i64) -> i64 + Send + Sync + 'static,
    {
        self.no_step_subquery_interval_fn = NoStepSubqueryIntervalFn(std::sync::Arc::new(f));
        self
    }
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            lookback_delta_ms: DEFAULT_LOOKBACK_DELTA_MS,
            no_step_subquery_interval_fn: NoStepSubqueryIntervalFn::default(),
            metrics_registry: None,
            metrics_const_labels: std::collections::HashMap::new(),
            enable_delayed_name_removal: false,
            enable_per_step_stats: false,
            enable_common_subexpression_elimination: true,
            enable_subset_selector_elimination: true,
            enable_narrow_binary_selectors: false,
            enable_multi_aggregation: true,
            enable_eliminate_deduplicate_and_merge: true,
            enable_remove_statically_empty_expressions: true,
            enable_propagate_matchers: false,
            enable_reduce_matchers: true,
            enable_range_query_range_vector_cse: true,
            pedantic: false,
            eager_load_selectors: false,
            maximum_supported_plan_version: crate::planning::MAXIMUM_SUPPORTED_QUERY_PLAN_VERSION,
            explain: Vec::new(),
            range_vector_splitting: RangeVectorSplittingOptions::default(),
            query_post_processors: QueryPostProcessors::default(),
        }
    }
}

pub fn parse_expression(query: &str) -> Result<Expr, String> {
    let mut opts = mimir_promql::promqlext::new_promql_parser_options();
    opts.enable_unquoted_utf8_names = true;
    let mut functions = opts
        .functions
        .take()
        .unwrap_or_else(mimir_promql::promqlext::extend_promql);
    for (name, argument_type, return_type, variadic) in [
        (
            "__vector_evaluation_root__",
            mimir_promql::ValueType::Vector,
            mimir_promql::ValueType::Vector,
            0,
        ),
        (
            "__scalar_evaluation_root__",
            mimir_promql::ValueType::Scalar,
            mimir_promql::ValueType::Scalar,
            0,
        ),
        (
            "__sharded_concat__",
            mimir_promql::ValueType::Vector,
            mimir_promql::ValueType::Vector,
            -1,
        ),
        (
            "__sharded_avg__",
            mimir_promql::ValueType::Vector,
            mimir_promql::ValueType::Vector,
            0,
        ),
    ] {
        functions
            .entry(name)
            .or_insert_with(|| mimir_promql::Function {
                name: name.to_string(),
                arg_types: vec![argument_type],
                variadic,
                return_type,
                experimental: false,
            });
    }
    opts.functions = Some(functions);
    let parser = mimir_promql::new_parser(opts);
    use mimir_promql::Parser;
    let (expr, errors) = parser.parse_expr(query);
    if let Err(failure) = errors {
        return Err(failure.error_string());
    }
    let mut expr = expr.ok_or_else(|| "expression is empty".to_string())?;
    crate::string_literal::preserve_raw_string_literals(&mut expr, query);
    Ok(expr)
}

pub fn default_step_for_subquery(_range_ms: i64) -> i64 {
    DEFAULT_EVALUATION_INTERVAL_MS
}

fn anchored_safe_function(name: &str) -> bool {
    matches!(name, "changes" | "delta" | "increase" | "rate" | "resets")
}

fn smoothed_safe_function(name: &str) -> bool {
    matches!(name, "delta" | "increase" | "rate")
}

fn create_labels_for_absent_function(expr: &Expr) -> mimir_tsdb::labels::Labels {
    let matchers = match expr {
        Expr::VectorSelector(v) => &v.label_matchers,
        Expr::MatrixSelector(m) => match m.vector_selector.as_ref() {
            Expr::VectorSelector(v) => &v.label_matchers,
            _ => return mimir_tsdb::labels::Labels::empty(),
        },
        _ => return mimir_tsdb::labels::Labels::empty(),
    };
    let mut builder = mimir_tsdb::labels::LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
    let mut has: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for matcher in matchers {
        if matches!(matcher.name.as_str(), "__name__" | "__type__" | "__unit__") {
            continue;
        }
        let name = matcher.name.as_str();
        let matches_equal = matcher.match_type == mimir_tsdb::matcher::MatchType::Equal;
        if matches_equal && !has.contains(name) {
            builder.del(&[name]);
            if !matcher.value.is_empty() {
                builder.set(name, &matcher.value);
            }
            has.insert(name);
        } else {
            builder.del(&[name]);
        }
    }
    builder.labels()
}

fn at_modifier_dynamic_functions(name: &str) -> bool {
    matches!(
        name,
        "days_in_month"
            | "day_of_month"
            | "day_of_week"
            | "day_of_year"
            | "end"
            | "hour"
            | "minute"
            | "month"
            | "year"
            | "predict_linear"
            | "range"
            | "start"
            | "step"
            | "time"
            | "timestamp"
    )
}

pub fn ensure_subquery_steps(expr: &mut Expr) {
    ensure_subquery_steps_with_fn(expr, &default_step_for_subquery);
}

pub fn ensure_subquery_steps_with_fn(expr: &mut Expr, f: &(dyn Fn(i64) -> i64 + Send + Sync)) {
    match expr {
        Expr::Subquery(s) => {
            if s.step_ns == 0 {
                let range_ms = s.range_ns / 1_000_000;
                s.step_ns = f(range_ms).max(1) * 1_000_000;
            }
            ensure_subquery_steps_with_fn(&mut s.expr, f);
        }
        Expr::Aggregate(a) => {
            if let Some(e) = &mut a.expr {
                ensure_subquery_steps_with_fn(e, f);
            }
            if let Some(p) = &mut a.param {
                ensure_subquery_steps_with_fn(p, f);
            }
        }
        Expr::Binary(b) => {
            ensure_subquery_steps_with_fn(&mut b.lhs, f);
            ensure_subquery_steps_with_fn(&mut b.rhs, f);
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                ensure_subquery_steps_with_fn(arg, f);
            }
        }
        Expr::MatrixSelector(m) => ensure_subquery_steps_with_fn(&mut m.vector_selector, f),
        Expr::Paren(p) => ensure_subquery_steps_with_fn(&mut p.expr, f),
        Expr::Unary(u) => ensure_subquery_steps_with_fn(&mut u.expr, f),
        Expr::StepInvariant(s) => ensure_subquery_steps_with_fn(&mut s.expr, f),
        Expr::Duration(d) => {
            if let Some(lhs) = &mut d.lhs {
                ensure_subquery_steps_with_fn(lhs, f);
            }
            if let Some(rhs) = &mut d.rhs {
                ensure_subquery_steps_with_fn(rhs, f);
            }
        }
        _ => {}
    }
}

fn unwrap_paren(expr: &mut Box<Expr>) {
    while let Expr::Paren(p) = expr.as_ref() {
        *expr = p.expr.clone();
    }
}

#[derive(Clone, Copy, Debug)]
struct PreprocessResult {
    is_step_invariant: bool,
    should_wrap: bool,
}

fn evaluate_duration_expr(
    expr: &Expr,
    step_seconds: f64,
    range_seconds: f64,
) -> Result<f64, String> {
    match expr {
        Expr::NumberLiteral(n) => Ok(n.val),
        Expr::Duration(d) => {
            let lhs = d
                .lhs
                .as_deref()
                .map(|e| evaluate_duration_expr(e, step_seconds, range_seconds))
                .transpose()?
                .unwrap_or(0.0);
            let rhs = d
                .rhs
                .as_deref()
                .map(|e| evaluate_duration_expr(e, step_seconds, range_seconds))
                .transpose()?
                .unwrap_or(0.0);
            match d.op {
                ItemType::Step => Ok(step_seconds),
                ItemType::Range => Ok(range_seconds),
                ItemType::MinOf => Ok(if lhs > rhs || lhs.is_nan() { rhs } else { lhs }),
                ItemType::MaxOf => Ok(if lhs < rhs || lhs.is_nan() { rhs } else { lhs }),
                ItemType::Add => Ok(if d.lhs.is_none() { rhs } else { lhs + rhs }),
                ItemType::Sub => Ok(if d.lhs.is_none() { -rhs } else { lhs - rhs }),
                ItemType::Mul => Ok(lhs * rhs),
                ItemType::Div => {
                    if rhs == 0.0 {
                        Err("division by zero".to_string())
                    } else {
                        Ok(lhs / rhs)
                    }
                }
                ItemType::Mod => {
                    if rhs == 0.0 {
                        Err("modulo by zero".to_string())
                    } else {
                        Ok(lhs % rhs)
                    }
                }
                ItemType::Pow => Ok(mimir_common::math_util::pow(lhs, rhs)),
                other => Err(format!("unexpected duration expression operator {other}")),
            }
        }
        _ => Err("unexpected duration expression type".to_string()),
    }
}

fn evaluate_duration(
    expr: &Expr,
    allowed_negative: bool,
    step_seconds: f64,
    range_seconds: f64,
) -> Result<i64, String> {
    let duration = evaluate_duration_expr(expr, step_seconds, range_seconds)?;
    if duration.is_nan() || duration.is_infinite() {
        return Err("duration is NaN or infinite".to_string());
    }
    if duration <= 0.0 && !allowed_negative {
        return Err("duration must be greater than 0".to_string());
    }
    let limit = i64::MAX as f64 / 1e9;
    if duration > limit || duration < -limit {
        return Err("duration is out of range".to_string());
    }
    Ok((duration * 1000.0) as i64 * 1_000_000)
}

fn evaluate_duration_expressions(
    expr: &mut Expr,
    step_seconds: f64,
    range_seconds: f64,
) -> Result<(), String> {
    match expr {
        Expr::VectorSelector(v) => {
            if let Some(offset) = &v.original_offset_expr {
                v.original_offset_ns =
                    evaluate_duration(offset, true, step_seconds, range_seconds)?;
            }
        }
        Expr::MatrixSelector(m) => {
            if let Some(range) = &m.range_expr {
                m.range_ns = evaluate_duration(range, false, step_seconds, range_seconds)?;
            }
            evaluate_duration_expressions(&mut m.vector_selector, step_seconds, range_seconds)?;
        }
        Expr::Subquery(s) => {
            if let Some(offset) = &s.original_offset_expr {
                s.original_offset_ns =
                    evaluate_duration(offset, true, step_seconds, range_seconds)?;
            }
            if let Some(range) = &s.range_expr {
                s.range_ns = evaluate_duration(range, false, step_seconds, range_seconds)?;
            }
            if let Some(step) = &s.step_expr {
                s.step_ns = evaluate_duration(step, false, step_seconds, range_seconds)?;
            }
            evaluate_duration_expressions(&mut s.expr, step_seconds, range_seconds)?;
        }
        Expr::Aggregate(a) => {
            if let Some(inner) = &mut a.expr {
                evaluate_duration_expressions(inner, step_seconds, range_seconds)?;
            }
            if let Some(param) = &mut a.param {
                evaluate_duration_expressions(param, step_seconds, range_seconds)?;
            }
        }
        Expr::Binary(b) => {
            evaluate_duration_expressions(&mut b.lhs, step_seconds, range_seconds)?;
            evaluate_duration_expressions(&mut b.rhs, step_seconds, range_seconds)?;
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                evaluate_duration_expressions(arg, step_seconds, range_seconds)?;
            }
        }
        Expr::Paren(p) => evaluate_duration_expressions(&mut p.expr, step_seconds, range_seconds)?,
        Expr::Unary(u) => evaluate_duration_expressions(&mut u.expr, step_seconds, range_seconds)?,
        Expr::StepInvariant(s) => {
            evaluate_duration_expressions(&mut s.expr, step_seconds, range_seconds)?
        }
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => {}
    }
    Ok(())
}

/// Rewrites calls to start(), end(), range(), and step() into number literals,
/// since their values are constant for a given query execution.
/// Ported from Prometheus' foldQueryContextFunctions in promql/engine.go.
fn fold_query_context_functions(expr: &mut Expr, start_ms: i64, end_ms: i64, step_ms: i64) {
    if let Expr::Call(call) = expr {
        let value = match call.func.name.as_str() {
            "start" => Some(start_ms as f64 / 1000.0),
            "end" => Some(end_ms as f64 / 1000.0),
            "range" => Some((end_ms - start_ms) as f64 / 1000.0),
            "step" => Some(if start_ms != end_ms {
                step_ms as f64 / 1000.0
            } else {
                0.0
            }),
            _ => None,
        };
        if let Some(value) = value {
            *expr = Expr::NumberLiteral(mimir_promql::NumberLiteral {
                val: value,
                duration: false,
                pos_range: call.pos_range,
            });
            return;
        }
    }
    match expr {
        Expr::Binary(b) => {
            fold_query_context_functions(&mut b.lhs, start_ms, end_ms, step_ms);
            fold_query_context_functions(&mut b.rhs, start_ms, end_ms, step_ms);
        }
        Expr::Call(c) => {
            for arg in &mut c.args.0 {
                fold_query_context_functions(arg, start_ms, end_ms, step_ms);
            }
        }
        Expr::Aggregate(a) => {
            if let Some(inner) = &mut a.expr {
                fold_query_context_functions(inner, start_ms, end_ms, step_ms);
            }
            if let Some(param) = &mut a.param {
                fold_query_context_functions(param, start_ms, end_ms, step_ms);
            }
        }
        Expr::Unary(u) => fold_query_context_functions(&mut u.expr, start_ms, end_ms, step_ms),
        Expr::Paren(p) => fold_query_context_functions(&mut p.expr, start_ms, end_ms, step_ms),
        Expr::Subquery(s) => {
            fold_query_context_functions(&mut s.expr, start_ms, end_ms, step_ms);
        }
        Expr::MatrixSelector(_)
        | Expr::VectorSelector(_)
        | Expr::NumberLiteral(_)
        | Expr::StringLiteral(_)
        | Expr::Duration(_)
        | Expr::StepInvariant(_) => {}
    }
}

pub fn preprocess_expr(
    expr: &mut Expr,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
) -> Result<(), String> {
    fold_query_context_functions(expr, start_ms, end_ms, step_ms);
    evaluate_duration_expressions(
        expr,
        step_ms as f64 / 1000.0,
        (end_ms - start_ms) as f64 / 1000.0,
    )?;
    let result = preprocess_expr_helper(expr, start_ms, end_ms, step_ms)?;
    if result.should_wrap {
        *expr = Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
            expr: Box::new(expr.clone()),
        }));
    }
    Ok(())
}

fn preprocess_expr_helper(
    expr: &mut Expr,
    start_ms: i64,
    end_ms: i64,
    _step_ms: i64,
) -> Result<PreprocessResult, String> {
    match expr {
        Expr::VectorSelector(v) => {
            match v.start_or_end {
                ItemType::Start => v.timestamp = Some(start_ms),
                ItemType::End => v.timestamp = Some(end_ms),
                _ => {}
            }
            let invariant = v.timestamp.is_some();
            Ok(PreprocessResult {
                is_step_invariant: invariant,
                should_wrap: invariant,
            })
        }
        Expr::MatrixSelector(m) => {
            let result =
                preprocess_expr_helper(&mut m.vector_selector, start_ms, end_ms, _step_ms)?;
            Ok(PreprocessResult {
                is_step_invariant: result.is_step_invariant,
                should_wrap: false,
            })
        }
        Expr::Aggregate(a) => {
            if let Some(inner) = &mut a.expr {
                unwrap_paren(inner);
            }
            if let Some(param) = &mut a.param {
                unwrap_paren(param);
            }
            match &mut a.expr {
                Some(inner) => preprocess_expr_helper(inner, start_ms, end_ms, _step_ms),
                None => Ok(PreprocessResult {
                    is_step_invariant: true,
                    should_wrap: false,
                }),
            }
        }
        Expr::Binary(b) => {
            let lhs = preprocess_expr_helper(&mut b.lhs, start_ms, end_ms, _step_ms)?;
            let rhs = preprocess_expr_helper(&mut b.rhs, start_ms, end_ms, _step_ms)?;
            if lhs.is_step_invariant && rhs.is_step_invariant {
                return Ok(PreprocessResult {
                    is_step_invariant: true,
                    should_wrap: true,
                });
            }
            if lhs.should_wrap {
                *b.lhs = Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
                    expr: b.lhs.clone(),
                }));
            }
            if rhs.should_wrap {
                *b.rhs = Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
                    expr: b.rhs.clone(),
                }));
            }
            Ok(PreprocessResult {
                is_step_invariant: false,
                should_wrap: false,
            })
        }
        Expr::Call(c) => {
            let mut is_step_invariant = !at_modifier_dynamic_functions(&c.func.name);
            let mut timestamp_safe = c.func.name == "timestamp";
            let mut wrap = Vec::with_capacity(c.args.0.len());
            for (idx, arg) in c.args.0.iter_mut().enumerate() {
                let mut boxed = Box::new(arg.clone());
                unwrap_paren(&mut boxed);
                *arg = *boxed;
                let result = preprocess_expr_helper(arg, start_ms, end_ms, _step_ms)?;
                if c.func.name == "info" && idx == 1 {
                    // The data label selector is syntax, not an evaluated vector, so it must
                    // remain a bare vector selector for the info() operator.
                    wrap.push(false);
                    continue;
                }
                wrap.push(result.should_wrap);
                is_step_invariant &= result.is_step_invariant;
                if !result.is_step_invariant || !matches!(arg, Expr::VectorSelector(_)) {
                    timestamp_safe = false;
                }
            }
            if c.func.name == "info" {
                is_step_invariant &= info_uniform_reference(&c.args.0[0]);
            }
            if is_step_invariant || timestamp_safe {
                return Ok(PreprocessResult {
                    is_step_invariant: true,
                    should_wrap: true,
                });
            }
            for (idx, should_wrap) in wrap.into_iter().enumerate() {
                if should_wrap {
                    let arg = c.args.0[idx].clone();
                    c.args.0[idx] =
                        Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
                            expr: Box::new(arg),
                        }));
                }
            }
            Ok(PreprocessResult {
                is_step_invariant: false,
                should_wrap: false,
            })
        }
        Expr::Subquery(s) => {
            let inner = preprocess_expr_helper(&mut s.expr, start_ms, end_ms, _step_ms)?;
            if inner.is_step_invariant {
                *s.expr = Expr::StepInvariant(Box::new(mimir_promql::StepInvariantExpr {
                    expr: s.expr.clone(),
                }));
            }
            match s.start_or_end {
                ItemType::Start => s.timestamp = Some(start_ms),
                ItemType::End => s.timestamp = Some(end_ms),
                _ => {}
            }
            Ok(PreprocessResult {
                is_step_invariant: s.timestamp.is_some(),
                should_wrap: false,
            })
        }
        Expr::Paren(p) => preprocess_expr_helper(&mut p.expr, start_ms, end_ms, _step_ms),
        Expr::Unary(u) => preprocess_expr_helper(&mut u.expr, start_ms, end_ms, _step_ms),
        Expr::StepInvariant(s) => preprocess_expr_helper(&mut s.expr, start_ms, end_ms, _step_ms),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Duration(_) => {
            Ok(PreprocessResult {
                is_step_invariant: true,
                should_wrap: false,
            })
        }
    }
}

fn set_matrix_selector_modifiers(node: Box<dyn Node>, function_name: &str) -> Box<dyn Node> {
    let Some(matrix) = node.as_any().downcast_ref::<MatrixSelector>() else {
        return node;
    };
    let mut matrix = matrix.clone();
    if matrix.details.smoothed {
        matrix.details.counter_aware = matches!(function_name, "rate" | "increase");
    }
    if matrix.details.anchored {
        matrix.details.anchored_resets_changes = matches!(function_name, "resets" | "changes");
    }
    Box::new(matrix)
}

fn info_uniform_reference(expr: &Expr) -> bool {
    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Reference {
        timestamp_ms: Option<i64>,
        offset_ms: i64,
    }

    fn add_selector(
        timestamp_ms: Option<i64>,
        mut offset_ms: i64,
        enclosing: &[(Option<i64>, i64)],
        first: &mut Option<Reference>,
        uniform: &mut bool,
    ) {
        let mut timestamp_ms = timestamp_ms;
        for (subquery_ts, subquery_offset) in enclosing.iter().rev() {
            if timestamp_ms.is_none() {
                offset_ms += *subquery_offset;
                timestamp_ms = *subquery_ts;
            }
        }
        let reference = Reference {
            timestamp_ms,
            offset_ms,
        };
        match first {
            None => *first = Some(reference),
            Some(existing) => {
                let equal = match (existing.timestamp_ms, reference.timestamp_ms) {
                    (None, None) => existing.offset_ms == reference.offset_ms,
                    (Some(_), None) | (None, Some(_)) => false,
                    (Some(a), Some(b)) => a - existing.offset_ms == b - reference.offset_ms,
                };
                if !equal {
                    *uniform = false;
                }
            }
        }
    }

    fn inspect(
        expr: &Expr,
        enclosing: &mut Vec<(Option<i64>, i64)>,
        first: &mut Option<Reference>,
        uniform: &mut bool,
        reference_free: &mut bool,
    ) -> bool {
        match expr.value_type() {
            mimir_promql::ValueType::Vector | mimir_promql::ValueType::Matrix => {}
            _ => return false,
        }
        match expr {
            Expr::VectorSelector(v) => {
                add_selector(
                    v.timestamp,
                    v.original_offset_ns / 1_000_000,
                    enclosing,
                    first,
                    uniform,
                );
                true
            }
            Expr::MatrixSelector(m) => {
                if let Expr::VectorSelector(v) = m.vector_selector.as_ref() {
                    add_selector(
                        v.timestamp,
                        v.original_offset_ns / 1_000_000,
                        enclosing,
                        first,
                        uniform,
                    );
                    return true;
                }
                false
            }
            Expr::Subquery(s) => {
                enclosing.push((s.timestamp, s.original_offset_ns / 1_000_000));
                let has_selector = inspect(&s.expr, enclosing, first, uniform, reference_free);
                enclosing.pop();
                if !has_selector {
                    *reference_free = true;
                }
                has_selector
            }
            Expr::Paren(p) => inspect(&p.expr, enclosing, first, uniform, reference_free),
            Expr::Unary(u) => inspect(&u.expr, enclosing, first, uniform, reference_free),
            Expr::StepInvariant(s) => inspect(&s.expr, enclosing, first, uniform, reference_free),
            Expr::Aggregate(a) => {
                if let Some(inner) = a.expr.as_deref() {
                    let has_selector = inspect(inner, enclosing, first, uniform, reference_free);
                    if !has_selector {
                        *reference_free = true;
                    }
                    return has_selector;
                }
                *reference_free = true;
                false
            }
            Expr::Binary(b) => {
                let lhs = inspect(&b.lhs, enclosing, first, uniform, reference_free);
                let rhs = inspect(&b.rhs, enclosing, first, uniform, reference_free);
                if !lhs && !rhs {
                    *reference_free = true;
                }
                lhs || rhs
            }
            Expr::Call(c) => {
                let mut has_selector = false;
                for (idx, arg) in c.args.0.iter().enumerate() {
                    if c.func.name == "info" && idx == 1 {
                        continue;
                    }
                    if inspect(arg, enclosing, first, uniform, reference_free) {
                        has_selector = true;
                    }
                }
                if !has_selector {
                    *reference_free = true;
                }
                has_selector
            }
            _ => {
                *reference_free = true;
                false
            }
        }
    }

    let mut first = None;
    let mut uniform = true;
    let mut reference_free = false;
    let mut enclosing = Vec::new();
    let found = inspect(
        expr,
        &mut enclosing,
        &mut first,
        &mut uniform,
        &mut reference_free,
    );
    found && uniform && !reference_free
}

pub fn node_from_expr(expr: &Expr, time_range: QueryTimeRange) -> Result<Box<dyn Node>, String> {
    match expr {
        Expr::VectorSelector(v) => {
            let details = mimir_proto::streamingpromqlpb::core::VectorSelectorDetails {
                matchers: v
                    .label_matchers
                    .iter()
                    .map(label_matcher_from_prometheus)
                    .collect(),
                timestamp: crate::planning::core::timestamp_to_proto(v.timestamp),
                offset: mimir_proto::well_known::GoDuration(v.original_offset_ns),
                expression_position: position_range_to_proto(v.pos_range),
                return_sample_timestamps: false,
                skip_histogram_buckets: false,
                smoothed: v.smoothed,
                return_sample_timestamps_preserve_histograms: false,
                subsets: Vec::new(),
            };
            Ok(Box::new(VectorSelector {
                node_id: 0,
                details,
            }))
        }
        Expr::MatrixSelector(m) => {
            let Expr::VectorSelector(v) = m.vector_selector.as_ref() else {
                return Err("expected matrix selector's vector selector".into());
            };
            let details = mimir_proto::streamingpromqlpb::core::MatrixSelectorDetails {
                matchers: v
                    .label_matchers
                    .iter()
                    .map(label_matcher_from_prometheus)
                    .collect(),
                timestamp: crate::planning::core::timestamp_to_proto(v.timestamp),
                offset: mimir_proto::well_known::GoDuration(v.original_offset_ns),
                range: mimir_proto::well_known::GoDuration(m.range_ns),
                expression_position: position_range_to_proto(expr.position_range()),
                skip_histogram_buckets: false,
                smoothed: v.smoothed,
                anchored: v.anchored,
                counter_aware: false,
                subsets: Vec::new(),
                anchored_resets_changes: false,
            };
            Ok(Box::new(MatrixSelector {
                node_id: 0,
                details,
            }))
        }
        Expr::Aggregate(a) => {
            let inner = a
                .expr
                .as_deref()
                .ok_or_else(|| "aggregate has no expression".to_string())?;
            let inner = node_from_expr(inner, time_range)?;
            let param = match &a.param {
                Some(param) => Some(node_from_expr(param, time_range)?),
                None => None,
            };
            Ok(Box::new(AggregateExpression {
                node_id: 0,
                details: mimir_proto::streamingpromqlpb::core::AggregateExpressionDetails {
                    op: aggregation_op_to_proto(a.op)?,
                    grouping: a.grouping.clone(),
                    without: a.without,
                    expression_position: position_range_to_proto(a.pos_range),
                },
                inner: Some(inner),
                param,
            }))
        }
        Expr::Binary(b) => {
            if b.vector_matching
                .as_ref()
                .is_some_and(|vm| vm.fill_values.lhs.is_some() || vm.fill_values.rhs.is_some())
            {
                if let Some(vm) = &b.vector_matching {
                    if vm.card != VectorMatchCardinality::OneToOne {
                        return Err("not supported by streaming engine: 'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)".into());
                    }
                    if vm.on && vm.matching_labels.iter().any(|l| l == "__name__") {
                        return Err("not supported by streaming engine: 'fill' modifier with __name__ in the 'on' clause".into());
                    }
                }
            }
            let lhs = node_from_expr(&b.lhs, time_range)?;
            let rhs = node_from_expr(&b.rhs, time_range)?;
            let op = binary_op_to_proto(b.op)?;
            let binary = BinaryExpression {
                node_id: 0,
                details: mimir_proto::streamingpromqlpb::core::BinaryExpressionDetails {
                    op,
                    vector_matching: b.vector_matching.as_ref().map(vector_matching_to_proto),
                    return_bool: b.return_bool,
                    expression_position: position_range_to_proto(expr.position_range()),
                    hints: None,
                },
                lhs: Some(lhs),
                rhs: Some(rhs),
            };
            if b.op == ItemType::Lor {
                return Ok(Box::new(DeduplicateAndMerge {
                    node_id: 0,
                    details: Default::default(),
                    inner: Some(Box::new(binary)),
                }));
            }
            let lhs_type = b.lhs.value_type();
            let rhs_type = b.rhs.value_type();
            let is_vector_scalar = (lhs_type == mimir_promql::ValueType::Vector
                && rhs_type == mimir_promql::ValueType::Scalar)
                || (lhs_type == mimir_promql::ValueType::Scalar
                    && rhs_type == mimir_promql::ValueType::Vector);
            if is_vector_scalar
                && !mimir_promql::promqlext::retains_metric_name(b.op, b.return_bool)
            {
                return Ok(Box::new(DeduplicateAndMerge {
                    node_id: 0,
                    details: Default::default(),
                    inner: Some(Box::new(binary)),
                }));
            }
            Ok(Box::new(binary))
        }
        Expr::Call(c) => {
            if c.func.name == "__vector_evaluation_root__"
                || c.func.name == "__scalar_evaluation_root__"
            {
                let inner = c
                    .args
                    .0
                    .first()
                    .ok_or_else(|| "evaluation root expects one argument".to_string())?;
                return Ok(Box::new(EvaluationRoot {
                    node_id: 0,
                    details: Default::default(),
                    inner: Some(node_from_expr(inner, time_range)?),
                }));
            }
            let function = function_to_proto(&c.func.name)?;
            for arg in &c.args.0 {
                let Expr::MatrixSelector(matrix_selector) = arg else {
                    continue;
                };
                let Expr::VectorSelector(vector_selector) =
                    matrix_selector.vector_selector.as_ref()
                else {
                    continue;
                };
                if vector_selector.anchored && !anchored_safe_function(&c.func.name) {
                    return Err(format!(
                        "anchored modifier can only be used with: changes, delta, increase, rate, resets - not with {}",
                        c.func.name
                    ));
                }
                if vector_selector.smoothed && !smoothed_safe_function(&c.func.name) {
                    return Err(format!(
                        "smoothed modifier can only be used with: delta, increase, rate - not with {}",
                        c.func.name
                    ));
                }
            }
            let mut args = Vec::with_capacity(c.args.0.len());
            for (idx, arg) in c.args.0.iter().enumerate() {
                if function
                    == mimir_proto::streamingpromqlpb::functions::Function::FUNCTION_INFO as i32
                    && idx == 1
                {
                    let Expr::VectorSelector(v) = arg else {
                        return Err(
                            "expected second argument of info() to be a vector selector".into()
                        );
                    };
                    args.push(Box::new(DataLabelSelector {
                        node_id: 0,
                        details: mimir_proto::streamingpromqlpb::core::DataLabelSelectorDetails {
                            matchers: v
                                .label_matchers
                                .iter()
                                .map(label_matcher_from_prometheus)
                                .collect(),
                            expression_position: position_range_to_proto(v.pos_range),
                        },
                    }) as Box<dyn Node>);
                } else {
                    let node = node_from_expr(arg, time_range)?;
                    args.push(set_matrix_selector_modifiers(node, &c.func.name));
                }
            }
            let mut absent_labels = Vec::new();
            if function == mimir_proto::streamingpromqlpb::functions::Function::FUNCTION_ABSENT as i32
                || function
                    == mimir_proto::streamingpromqlpb::functions::Function::FUNCTION_ABSENT_OVER_TIME
                        as i32
            {
                if let Some(first) = c.args.0.first() {
                    absent_labels = create_labels_for_absent_function(first)
                        .iter()
                        .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                            name: name.to_string(),
                            value: value.to_string(),
                        })
                        .collect();
                }
            }
            let mut node = FunctionCall {
                node_id: 0,
                details: mimir_proto::streamingpromqlpb::core::FunctionCallDetails {
                    function,
                    absent_labels,
                    expression_position: position_range_to_proto(c.pos_range),
                },
                args,
            };
            if c.func.name == "timestamp" && node.args.len() == 1 {
                let step_invariant = node.args[0]
                    .as_any()
                    .downcast_ref::<StepInvariantExpression>()
                    .and_then(|s| s.inner.as_deref());
                let selector = step_invariant
                    .unwrap_or(node.args[0].as_ref())
                    .as_any()
                    .downcast_ref::<VectorSelector>()
                    .cloned();
                if let Some(mut selector) = selector {
                    let is_step_invariant = step_invariant.is_some();
                    selector.details.return_sample_timestamps = true;
                    node.args[0] = Box::new(selector);
                    if is_step_invariant {
                        return Ok(Box::new(StepInvariantExpression {
                            node_id: 0,
                            details: Default::default(),
                            inner: Some(Box::new(DeduplicateAndMerge {
                                node_id: 0,
                                details: Default::default(),
                                inner: Some(Box::new(node)),
                            })),
                        }));
                    }
                }
            }
            let result_type = c.func.return_type;
            let should_dedup = function_needs_deduplication(&c.func.name)
                && result_type != mimir_promql::ValueType::Scalar
                && result_type != mimir_promql::ValueType::String;
            if should_dedup {
                Ok(Box::new(DeduplicateAndMerge {
                    node_id: 0,
                    details: Default::default(),
                    inner: Some(Box::new(node)),
                }))
            } else {
                Ok(Box::new(node))
            }
        }
        Expr::Subquery(s) => {
            let child_range = crate::planning::core::subquery_children_time_range_with_offset_ms(
                time_range,
                Duration::from_nanos(s.range_ns.max(0) as u64),
                Duration::from_nanos(s.step_ns.max(1) as u64),
                s.original_offset_ns / 1_000_000,
                s.timestamp,
            );
            let inner = node_from_expr(&s.expr, child_range)?;
            let details = mimir_proto::streamingpromqlpb::core::SubqueryDetails {
                timestamp: crate::planning::core::timestamp_to_proto(s.timestamp),
                offset: mimir_proto::well_known::GoDuration(s.original_offset_ns),
                range: mimir_proto::well_known::GoDuration(s.range_ns),
                step: mimir_proto::well_known::GoDuration(s.step_ns),
                expression_position: position_range_to_proto(s.position_range()),
            };
            Ok(Box::new(Subquery {
                node_id: 0,
                details,
                inner: Some(inner),
            }))
        }
        Expr::Unary(u) => {
            let inner = node_from_expr(&u.expr, time_range)?;
            if u.op == ItemType::Add {
                return Ok(inner);
            }
            let unary = UnaryExpression {
                node_id: 0,
                details: mimir_proto::streamingpromqlpb::core::UnaryExpressionDetails {
                    op: mimir_proto::streamingpromqlpb::core::UnaryOperation::UNARY_SUB as i32,
                    expression_position: position_range_to_proto(u.position_range()),
                },
                inner: Some(inner),
            };
            if u.expr.value_type() == mimir_promql::ValueType::Vector {
                Ok(Box::new(DeduplicateAndMerge {
                    node_id: 0,
                    details: Default::default(),
                    inner: Some(Box::new(unary)),
                }))
            } else {
                Ok(Box::new(unary))
            }
        }
        Expr::NumberLiteral(n) => Ok(Box::new(NumberLiteral {
            node_id: 0,
            details: mimir_proto::streamingpromqlpb::core::NumberLiteralDetails {
                value: n.val,
                expression_position: position_range_to_proto(n.pos_range),
            },
        })),
        Expr::StringLiteral(s) => Ok(Box::new(StringLiteral {
            node_id: 0,
            details: mimir_proto::streamingpromqlpb::core::StringLiteralDetails {
                value: s.val.clone(),
                expression_position: position_range_to_proto(s.pos_range),
            },
        })),
        Expr::Paren(p) => node_from_expr(&p.expr, time_range),
        Expr::StepInvariant(s) => {
            let inner = node_from_expr(&s.expr, time_range)?;
            if time_range.start_t >= time_range.end_t {
                return Ok(inner);
            }
            match inner.result_type()? {
                mimir_promql::ValueType::Vector | mimir_promql::ValueType::Scalar => {
                    crate::planning::metrics::record_step_invariant_expression(
                        time_range.step_count,
                    );
                    Ok(Box::new(StepInvariantExpression {
                        node_id: 0,
                        details: Default::default(),
                        inner: Some(inner),
                    }))
                }
                _ => Ok(inner),
            }
        }
        Expr::Duration(d) => {
            if let Some(lhs) = &d.lhs {
                node_from_expr(lhs, time_range)
            } else {
                Err("duration expression has no value".into())
            }
        }
    }
}

fn position_range_to_proto(
    pos: PositionRange,
) -> mimir_proto::streamingpromqlpb::core::PositionRange {
    mimir_proto::streamingpromqlpb::core::PositionRange {
        start: pos.start,
        end: pos.end,
    }
}

fn aggregation_op_to_proto(op: ItemType) -> Result<i32, String> {
    use mimir_proto::streamingpromqlpb::core::AggregationOperation as A;
    Ok(match op {
        ItemType::Sum => A::AGGREGATION_SUM as i32,
        ItemType::Avg => A::AGGREGATION_AVG as i32,
        ItemType::Count => A::AGGREGATION_COUNT as i32,
        ItemType::Min => A::AGGREGATION_MIN as i32,
        ItemType::Max => A::AGGREGATION_MAX as i32,
        ItemType::Group => A::AGGREGATION_GROUP as i32,
        ItemType::Stddev => A::AGGREGATION_STDDEV as i32,
        ItemType::Stdvar => A::AGGREGATION_STDVAR as i32,
        ItemType::TopK => A::AGGREGATION_TOPK as i32,
        ItemType::BottomK => A::AGGREGATION_BOTTOMK as i32,
        ItemType::CountValues => A::AGGREGATION_COUNT_VALUES as i32,
        ItemType::Quantile => A::AGGREGATION_QUANTILE as i32,
        ItemType::LimitK => A::AGGREGATION_LIMITK as i32,
        ItemType::LimitRatio => A::AGGREGATION_LIMIT_RATIO as i32,
        _ => {
            return Err(format!(
                "{}: unknown aggregation operation: {}",
                crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
                op.as_str()
            ))
        }
    })
}

fn binary_op_to_proto(op: ItemType) -> Result<i32, String> {
    use mimir_proto::streamingpromqlpb::core::BinaryOperation as B;
    Ok(match op {
        ItemType::Add => B::BINARY_ADD as i32,
        ItemType::Sub => B::BINARY_SUB as i32,
        ItemType::Mul => B::BINARY_MUL as i32,
        ItemType::Div => B::BINARY_DIV as i32,
        ItemType::Mod => B::BINARY_MOD as i32,
        ItemType::Pow => B::BINARY_POW as i32,
        ItemType::Atan2 => B::BINARY_ATAN2 as i32,
        ItemType::Eqlc => B::BINARY_EQLC as i32,
        ItemType::Neq => B::BINARY_NEQ as i32,
        ItemType::Lss => B::BINARY_LSS as i32,
        ItemType::Gtr => B::BINARY_GTR as i32,
        ItemType::Lte => B::BINARY_LTE as i32,
        ItemType::Gte => B::BINARY_GTE as i32,
        ItemType::Land => B::BINARY_LAND as i32,
        ItemType::Lor => B::BINARY_LOR as i32,
        ItemType::Lunless => B::BINARY_LUNLESS as i32,
        ItemType::TrimUpper => B::BINARY_TRIM_UPPER as i32,
        ItemType::TrimLower => B::BINARY_TRIM_LOWER as i32,
        _ => {
            return Err(format!(
                "{}: unknown binary operation: {}",
                crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
                op.as_str()
            ))
        }
    })
}

fn function_to_proto(name: &str) -> Result<i32, String> {
    use mimir_proto::streamingpromqlpb::functions::Function;
    let normalized = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect::<String>();
    let enum_name = format!("FUNCTION_{normalized}");
    for value in Function::FUNCTION_UNKNOWN as i32..=Function::FUNCTION_HISTOGRAM_QUANTILES as i32 {
        if let Ok(function) = Function::try_from(value) {
            if format!("{function:?}") == enum_name {
                return Ok(value);
            }
        }
    }
    match name {
        "__vector_evaluation_root__" | "__scalar_evaluation_root__" => {
            Ok(Function::FUNCTION_UNKNOWN as i32)
        }
        "__sharded_concat__" => Ok(Function::FUNCTION_SHARDING_CONCAT as i32),
        "__sharded_avg__" => Ok(Function::FUNCTION_SHARDING_AVG as i32),
        _ => Err(format!(
            "not supported by streaming engine: '{name}' function"
        )),
    }
}

pub fn function_needs_deduplication(name: &str) -> bool {
    matches!(
        name,
        // Functions that need deduplication (manipulate labels).
        "day_of_month"
            | "day_of_week"
            | "day_of_year"
            | "days_in_month"
            | "hour"
            | "minute"
            | "month"
            | "year"
            | "avg_over_time"
            | "changes"
            | "count_over_time"
            | "delta"
            | "deriv"
            | "idelta"
            | "increase"
            | "irate"
            | "mad_over_time"
            | "max_over_time"
            | "min_over_time"
            | "present_over_time"
            | "quantile_over_time"
            | "rate"
            | "resets"
            | "stddev_over_time"
            | "stdvar_over_time"
            | "sum_over_time"
            | "ts_of_first_over_time"
            | "ts_of_last_over_time"
            | "ts_of_max_over_time"
            | "ts_of_min_over_time"
            | "abs"
            | "acos"
            | "acosh"
            | "asin"
            | "asinh"
            | "atan"
            | "atanh"
            | "ceil"
            | "cos"
            | "cosh"
            | "deg"
            | "exp"
            | "floor"
            | "ln"
            | "log10"
            | "log2"
            | "rad"
            | "sgn"
            | "sin"
            | "sinh"
            | "sqrt"
            | "tan"
            | "tanh"
            | "clamp"
            | "clamp_max"
            | "clamp_min"
            | "round"
            | "predict_linear"
            | "timestamp"
            | "double_exponential_smoothing"
            | "histogram_avg"
            | "histogram_count"
            | "histogram_fraction"
            | "histogram_quantile"
            | "histogram_quantiles"
            | "histogram_stddev"
            | "histogram_stdvar"
            | "histogram_sum"
            | "label_join"
            | "label_replace"
            | "adaptive_metrics_reserved_1"
            | "adaptive_metrics_reserved_2"
    )
}

fn vector_matching_to_proto(
    vm: &VectorMatching,
) -> mimir_proto::streamingpromqlpb::core::VectorMatching {
    let card = match vm.card {
        VectorMatchCardinality::OneToOne => 0,
        VectorMatchCardinality::ManyToOne => 1,
        VectorMatchCardinality::OneToMany => 2,
        VectorMatchCardinality::ManyToMany => 3,
    };
    mimir_proto::streamingpromqlpb::core::VectorMatching {
        card,
        matching_labels: vm.matching_labels.clone(),
        on: vm.on,
        include: vm.include.clone(),
        fill_values: mimir_proto::streamingpromqlpb::core::VectorMatchFillValues {
            rhs: vm.fill_values.rhs.unwrap_or_default(),
            lhs: vm.fill_values.lhs.unwrap_or_default(),
            rhs_set: vm.fill_values.rhs.is_some(),
            lhs_set: vm.fill_values.lhs.is_some(),
        },
    }
}

fn should_wrap_in_dedup_and_merge(node: &dyn Node) -> Result<bool, String> {
    match node.type_name() {
        "NumberLiteral" | "StringLiteral" | "MatrixSelector" => Ok(false),
        "BinaryExpression" => {
            let binary = node
                .as_any()
                .downcast_ref::<BinaryExpression>()
                .ok_or_else(|| "binary node has wrong type".to_string())?;
            let lhs_type = binary
                .lhs
                .as_deref()
                .ok_or_else(|| "binary node has no LHS".to_string())?
                .result_type()?;
            if lhs_type == mimir_promql::ValueType::Scalar {
                let rhs_type = binary
                    .rhs
                    .as_deref()
                    .ok_or_else(|| "binary node has no RHS".to_string())?
                    .result_type()?;
                if rhs_type == mimir_promql::ValueType::Scalar {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        "FunctionCall" => Ok(node.result_type()? != mimir_promql::ValueType::Scalar),
        "StepInvariantExpression" => {
            let step = node
                .as_any()
                .downcast_ref::<StepInvariantExpression>()
                .ok_or_else(|| "step invariant node has wrong type".to_string())?;
            match &step.inner {
                Some(inner) => should_wrap_in_dedup_and_merge(inner.as_ref()),
                None => Ok(true),
            }
        }
        _ => Ok(true),
    }
}

fn insert_drop_name_operator(root: Box<dyn Node>) -> Result<Box<dyn Node>, String> {
    if let Some(dedup) = root.as_any().downcast_ref::<DeduplicateAndMerge>() {
        let mut replacement = dedup.clone();
        if let Some(inner) = replacement.inner {
            replacement.inner = Some(Box::new(DropName {
                node_id: 0,
                details: Default::default(),
                inner: Some(inner),
            }));
        }
        return Ok(Box::new(replacement));
    }

    if root.result_type()? == mimir_promql::ValueType::Matrix {
        if root.as_any().is::<MatrixSelector>() {
            return Ok(root);
        }
        return Ok(Box::new(DropName {
            node_id: 0,
            details: Default::default(),
            inner: Some(root),
        }));
    }

    if should_wrap_in_dedup_and_merge(root.as_ref())? {
        return Ok(Box::new(DeduplicateAndMerge {
            node_id: 0,
            details: Default::default(),
            inner: Some(Box::new(DropName {
                node_id: 0,
                details: Default::default(),
                inner: Some(root),
            })),
        }));
    }
    Ok(root)
}

fn histogram_stats_safe_function(function: i32) -> bool {
    use crate::operators::functions::registry::Function;
    matches!(
        Function::from_i32(function),
        Some(
            Function::Rate
                | Function::Increase
                | Function::Irate
                | Function::Delta
                | Function::Idelta
                | Function::SumOverTime
                | Function::AvgOverTime
                | Function::FirstOverTime
                | Function::LastOverTime
                | Function::CountOverTime
                | Function::PresentOverTime
                | Function::AbsentOverTime
                | Function::TsOfFirstOverTime
                | Function::TsOfLastOverTime
                | Function::LabelReplace
                | Function::LabelJoin
                | Function::SortByLabel
                | Function::SortByLabelDesc
                | Function::Info
                | Function::ShardingConcat
                | Function::ShardingAvg
        )
    )
}

fn can_skip_histogram_buckets_below(node: &dyn Node, skip_histogram_buckets: bool) -> bool {
    use mimir_proto::streamingpromqlpb::core::{AggregationOperation, BinaryOperation};
    match node.node_type() {
        NodeType::FunctionCall => {
            let Some(call) = node.as_any().downcast_ref::<FunctionCall>() else {
                return false;
            };
            use crate::operators::functions::registry::Function;
            match Function::from_i32(call.details.function) {
                Some(
                    Function::HistogramCount | Function::HistogramSum | Function::HistogramAvg,
                ) => true,
                _ => skip_histogram_buckets && histogram_stats_safe_function(call.details.function),
            }
        }
        NodeType::AggregateExpression => {
            let Some(aggregate) = node.as_any().downcast_ref::<AggregateExpression>() else {
                return false;
            };
            skip_histogram_buckets
                && matches!(
                    aggregate.details.op,
                    x if x == AggregationOperation::AGGREGATION_SUM as i32
                        || x == AggregationOperation::AGGREGATION_AVG as i32
                        || x == AggregationOperation::AGGREGATION_COUNT as i32
                        || x == AggregationOperation::AGGREGATION_GROUP as i32
                        || x == AggregationOperation::AGGREGATION_LIMITK as i32
                        || x == AggregationOperation::AGGREGATION_LIMIT_RATIO as i32
                )
        }
        NodeType::BinaryExpression => {
            let Some(binary) = node.as_any().downcast_ref::<BinaryExpression>() else {
                return false;
            };
            skip_histogram_buckets
                && matches!(
                    binary.details.op,
                    x if x == BinaryOperation::BINARY_MUL as i32
                        || x == BinaryOperation::BINARY_DIV as i32
                        || x == BinaryOperation::BINARY_LAND as i32
                        || x == BinaryOperation::BINARY_LOR as i32
                        || x == BinaryOperation::BINARY_LUNLESS as i32
                        || x == BinaryOperation::BINARY_ADD as i32
                        || x == BinaryOperation::BINARY_SUB as i32
                )
        }
        NodeType::DeduplicateAndMerge
        | NodeType::DropName
        | NodeType::EvaluationRoot
        | NodeType::StepInvariantExpression
        | NodeType::UnaryExpression => skip_histogram_buckets,
        _ => false,
    }
}

/// Ported from Mimir's SkipHistogramDecodingOptimizationPass.
///
/// Marks selectors whose histogram buckets can be skipped, so the selector
/// iterator's histogram-stats path detects counter resets on the fly.
fn apply_skip_histogram_decoding(
    node: Box<dyn Node>,
    skip_histogram_buckets: bool,
) -> Box<dyn Node> {
    match node.node_type() {
        NodeType::VectorSelector => {
            let Some(selector) = node.as_any().downcast_ref::<VectorSelector>() else {
                return node;
            };
            let mut selector = selector.clone();
            selector.details.skip_histogram_buckets = skip_histogram_buckets;
            return Box::new(selector);
        }
        NodeType::MatrixSelector => {
            let Some(selector) = node.as_any().downcast_ref::<MatrixSelector>() else {
                return node;
            };
            let mut selector = selector.clone();
            selector.details.skip_histogram_buckets = skip_histogram_buckets;
            return Box::new(selector);
        }
        _ => {}
    }

    let child_skip = can_skip_histogram_buckets_below(node.as_ref(), skip_histogram_buckets);
    let children: Vec<Box<dyn Node>> = (0..node.child_count())
        .filter_map(|idx| {
            node.child(idx)
                .map(|child| apply_skip_histogram_decoding(child.clone_box(), child_skip))
        })
        .collect();
    let mut node = node;
    let _ = node.set_children(children);
    node
}

pub fn build_plan(
    expression: &str,
    time_range: QueryTimeRange,
    lookback_delta_ms: i64,
    enable_delayed_name_removal: bool,
    explain: Vec<String>,
) -> Result<QueryPlan, String> {
    let opts = EngineOptions {
        enable_common_subexpression_elimination: false,
        enable_subset_selector_elimination: false,
        enable_narrow_binary_selectors: false,
        enable_multi_aggregation: false,
        enable_eliminate_deduplicate_and_merge: false,
        enable_remove_statically_empty_expressions: false,
        enable_propagate_matchers: false,
        enable_reduce_matchers: false,
        enable_range_query_range_vector_cse: false,
        ..EngineOptions::default()
    };
    build_plan_with_options(
        expression,
        time_range,
        lookback_delta_ms,
        enable_delayed_name_removal,
        explain,
        &opts,
        &mut |_, _, _| {},
    )
}

pub fn build_plan_with_options(
    expression: &str,
    time_range: QueryTimeRange,
    lookback_delta_ms: i64,
    enable_delayed_name_removal: bool,
    explain: Vec<String>,
    options: &EngineOptions,
    on_stage: &mut dyn FnMut(&str, &str, Duration),
) -> Result<QueryPlan, String> {
    build_plan_with_extensions(
        expression,
        time_range,
        lookback_delta_ms,
        enable_delayed_name_removal,
        explain,
        options,
        &crate::planning::PlannerExtensions::default(),
        None,
        on_stage,
    )
}

/// Go `QueryPlanner.NewQueryPlan`: the built-in passes, then the passes registered on the
/// planner, with the maximum plan version from its version provider.
#[allow(clippy::too_many_arguments)]
pub fn build_plan_with_extensions(
    expression: &str,
    time_range: QueryTimeRange,
    lookback_delta_ms: i64,
    enable_delayed_name_removal: bool,
    explain: Vec<String>,
    options: &EngineOptions,
    extensions: &crate::planning::PlannerExtensions,
    ctx: Option<&crate::planning::QueryContext>,
    on_stage: &mut dyn FnMut(&str, &str, Duration),
) -> Result<QueryPlan, String> {
    let maximum_supported_plan_version = match &extensions.version_provider {
        Some(provider) => provider
            .get_maximum_supported_query_plan_version(ctx)
            .map_err(|err| {
                format!("could not determine maximum supported query plan version: {err}")
            })?,
        None => options.maximum_supported_plan_version,
    };
    let parameters = QueryParameters {
        original_expression: expression.to_string(),
        time_range,
        enable_delayed_name_removal,
        lookback_delta: Duration::from_millis(lookback_delta_ms.max(0) as u64),
        explain: explain
            .iter()
            .filter_map(|v| {
                if v.eq_ignore_ascii_case("cost") {
                    Some(
                        mimir_proto::streamingpromqlpb::types::ExplainValue::EXPLAIN_VALUE_COST
                            as i32,
                    )
                } else {
                    None
                }
            })
            .collect(),
        cache_disabled: ctx.is_some_and(|ctx| ctx.cache_disabled()),
    };

    let t0 = std::time::Instant::now();
    let mut expr = parse_expression(expression)?;
    on_stage("ast", "Parsing", t0.elapsed());

    if !time_range.is_instant && !matches!(expr.value_type(), ValueType::Vector | ValueType::Scalar)
    {
        return Err(format!(
            "query expression produces a {}, but expression for range queries must produce an instant vector or scalar",
            mimir_promql::documented_type(expr.value_type())
        ));
    }

    let t0 = std::time::Instant::now();
    let step_ms = if time_range.is_instant {
        0
    } else {
        time_range.interval_milliseconds
    };
    ensure_subquery_steps_with_fn(&mut expr, options.no_step_subquery_interval_fn.0.as_ref());
    preprocess_expr(&mut expr, time_range.start_t, time_range.end_t, step_ms)?;
    on_stage("ast", "Pre-processing", t0.elapsed());

    let t0 = std::time::Instant::now();
    crate::optimize::ast::InsertOmittedTargetInfoSelector.apply_expr(&mut expr)?;
    on_stage(
        "ast",
        crate::optimize::ast::InsertOmittedTargetInfoSelector.name(),
        t0.elapsed(),
    );

    let t0 = std::time::Instant::now();
    expr = crate::optimize::ast::CollapseConstants.apply_expr(expr);
    on_stage(
        "ast",
        crate::optimize::ast::CollapseConstants.name(),
        t0.elapsed(),
    );

    if options.enable_propagate_matchers {
        let t0 = std::time::Instant::now();
        let mut pass = crate::optimize::ast::PropagateMatchers::new();
        pass.apply_expr(&mut expr)?;
        on_stage("ast", pass.name(), t0.elapsed());
    }

    if options.enable_reduce_matchers {
        let t0 = std::time::Instant::now();
        let pass = crate::optimize::ast::ReduceMatchers;
        let reduced = pass.apply_expr_reporting(&mut expr);
        crate::planning::metrics::with_optimization_pass_metrics(|m| {
            if let Some(counters) = &m.reduce_matchers {
                counters.record(matches!(reduced, Ok(true)));
            }
        });
        reduced?;
        on_stage("ast", pass.name(), t0.elapsed());
    }

    let t0 = std::time::Instant::now();
    let sort_pass = crate::optimize::ast::SortLabelsAndMatchers;
    sort_pass.apply_expr(&mut expr)?;
    on_stage("ast", sort_pass.name(), t0.elapsed());

    for pass in &extensions.ast_passes {
        let t0 = std::time::Instant::now();
        expr = pass.apply(ctx, expr, &parameters)?;
        on_stage("ast", pass.name(), t0.elapsed());
    }

    let t0 = std::time::Instant::now();
    let mut root = node_from_expr(&expr, time_range)?;
    if enable_delayed_name_removal {
        root = insert_drop_name_operator(root)?;
    }
    on_stage("planning", "Original plan", t0.elapsed());

    if options.enable_eliminate_deduplicate_and_merge {
        let t0 = std::time::Instant::now();
        let mut eliminated = 0usize;
        root = core_passes::eliminate_deduplicate_and_merge(
            root,
            enable_delayed_name_removal,
            &mut eliminated,
        );
        crate::planning::metrics::with_optimization_pass_metrics(|m| {
            if let Some(counters) = &m.eliminate_dedupe {
                counters.record(eliminated > 0);
            }
        });
        on_stage("planning", "Eliminate DeduplicateAndMerge", t0.elapsed());
    }

    if options.enable_remove_statically_empty_expressions
        && maximum_supported_plan_version >= crate::planning::QUERY_PLAN_V10
    {
        let t0 = std::time::Instant::now();
        let mut modified = false;
        root = core_passes::remove_statically_empty_expressions(root, &parameters, &mut modified)?;
        crate::planning::metrics::with_optimization_pass_metrics(|m| {
            if let Some(counters) = &m.remove_statically_empty_expressions {
                counters.record(modified);
            }
        });
        on_stage(
            "planning",
            "Remove statically empty expressions",
            t0.elapsed(),
        );
    }

    let mut plan = QueryPlan {
        root: Some(root),
        parameters: Some(parameters),
        version: QueryPlanVersion::default(),
    };
    // Range vector splitting must run before skip histogram decoding.
    if let Some(pass) = &extensions.range_vector_splitting {
        let t0 = std::time::Instant::now();
        plan = crate::planning::QueryPlanOptimizationPass::apply(
            pass.as_ref(),
            ctx,
            plan,
            maximum_supported_plan_version,
        )?;
        on_stage(
            "planning",
            crate::planning::QueryPlanOptimizationPass::name(pass.as_ref()),
            t0.elapsed(),
        );
    }
    let mut root = plan
        .root
        .take()
        .ok_or_else(|| "query plan has no root node".to_string())?;
    let parameters = plan
        .parameters
        .take()
        .ok_or_else(|| "query plan has no parameters".to_string())?;

    let t0 = std::time::Instant::now();
    root = apply_skip_histogram_decoding(root, false);
    on_stage("planning", "Skip Histogram Decoding", t0.elapsed());

    if options.enable_common_subexpression_elimination {
        let t0 = std::time::Instant::now();
        let pass =
            crate::optimize::plan::commonsubexpressionelimination::plan_pass::OptimizationPass::new(
                options.enable_subset_selector_elimination,
                options.enable_range_query_range_vector_cse,
            );
        root = apply_builtin_plan_pass(&pass, root, &parameters, maximum_supported_plan_version)?;
        on_stage("planning", pass.name(), t0.elapsed());
    }

    if options.enable_multi_aggregation && options.enable_common_subexpression_elimination {
        let t0 = std::time::Instant::now();
        let pass = crate::optimize::plan::multiaggregation::plan_pass::OptimizationPass::new();
        root = apply_builtin_plan_pass(&pass, root, &parameters, maximum_supported_plan_version)?;
        on_stage("planning", pass.name(), t0.elapsed());
    }

    if options.enable_narrow_binary_selectors {
        let t0 = std::time::Instant::now();
        root = core_passes::narrow_selectors(root);
        on_stage("planning", "Narrow selectors", t0.elapsed());
    }

    let mut plan = QueryPlan {
        root: Some(root),
        parameters: Some(parameters),
        version: QueryPlanVersion::default(),
    };
    for pass in &extensions.plan_passes {
        let t0 = std::time::Instant::now();
        plan = pass.apply(ctx, plan, maximum_supported_plan_version)?;
        on_stage("planning", pass.name(), t0.elapsed());
    }
    plan.determine_plan_version()?;
    // With a version provider, Go only logs a warning here: nodes above the supported version may
    // be evaluated by this process only.
    if extensions.version_provider.is_none() && plan.version > maximum_supported_plan_version {
        return Err(format!(
            "{}: query plan version {} exceeds maximum supported version {}",
            crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
            plan.version,
            maximum_supported_plan_version
        ));
    }
    if let Some(root) = plan.root.as_mut() {
        assign_node_ids_mut(root.as_mut());
    }
    Ok(plan)
}

fn apply_builtin_plan_pass(
    pass: &dyn crate::planning::QueryPlanOptimizationPass,
    root: Box<dyn Node>,
    parameters: &crate::planning::QueryParameters,
    maximum_supported_plan_version: QueryPlanVersion,
) -> Result<Box<dyn Node>, String> {
    let plan = QueryPlan {
        root: Some(root),
        parameters: Some(parameters.clone()),
        version: QueryPlanVersion::default(),
    };
    pass.apply(None, plan, maximum_supported_plan_version)?
        .root
        .ok_or_else(|| format!("optimization pass {} removed the plan root", pass.name()))
}

/// Go `assignNodeIdentifiers`: depth-first, each shared node (every clone with the same graph
/// identity) gets one identifier, the first time it is reached.
pub fn assign_node_ids_mut(root: &mut dyn Node) {
    fn assign(
        node: &mut dyn Node,
        next: &mut i64,
        shared: &mut std::collections::HashMap<usize, Box<dyn Node>>,
    ) {
        if node.get_node_id() == 0 {
            node.set_node_id(*next);
            *next += 1;
        }
        let mut children = Vec::with_capacity(node.child_count());
        for idx in 0..node.child_count() {
            if let Some(child) = node.child(idx) {
                children.push(child.clone_box());
            }
        }
        for child in &mut children {
            let graph_id = child.graph_id();
            if graph_id != 0 {
                if let Some(assigned) = shared.get(&graph_id) {
                    *child = assigned.clone_box();
                    continue;
                }
            }
            assign(child.as_mut(), next, shared);
            if graph_id != 0 {
                shared.insert(graph_id, child.clone_box());
            }
        }
        let _ = node.set_children(children);
    }
    let mut next = 1;
    assign(root, &mut next, &mut std::collections::HashMap::new());
}

pub fn default_mimir_query_opts() -> MimirQueryOpts {
    MimirQueryOpts::new(false, 0, None, Vec::new())
}

pub fn lex_item_type_is_comparison(op: LexItemType) -> bool {
    op.is_comparison_operator()
}

pub fn core_module() -> &'static str {
    "planning::core"
}

pub fn core_expression_position(node: &dyn Node) -> Result<PositionRange, String> {
    node.expression_position()
}
