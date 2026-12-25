//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/eliminate_deduplicate_and_merge.go,
//! github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/remove_statically_empty_expressions.go and
//! github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/narrow_selectors.go,
//! over the plan nodes the engine evaluates.

use std::collections::{BTreeSet, HashMap};

use mimir_promql::ValueType;
use mimir_proto::streamingpromqlpb::core::{
    BinaryExpressionHints, BinaryOperation, LabelMatcher, NoOpDetails, VectorMatching,
};
use mimir_proto::streamingpromqlpb::functions::Function;
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::MatchType;

use crate::optimize::inspect::inspect_node_selectors;
use crate::planning::core::{
    AggregateExpression, BinaryExpression, FunctionCall, MatrixSelector, NoOp, NumberLiteral,
    StringLiteral, VectorSelector,
};
use crate::planning::{children_iter, Node, NodeType, QueryParameters};

fn cast<T: 'static>(node: &dyn Node) -> Option<&T> {
    node.as_any().downcast_ref::<T>()
}

fn function_of(call: &FunctionCall) -> Option<Function> {
    Function::try_from(call.details.function).ok()
}

fn binary_op_of(binary: &BinaryExpression) -> Option<BinaryOperation> {
    BinaryOperation::try_from(binary.details.op).ok()
}

fn child_of(child: &Option<Box<dyn Node>>) -> Result<&dyn Node, String> {
    child
        .as_deref()
        .ok_or_else(|| "query plan node is missing a child".to_string())
}

pub(crate) fn eliminate_deduplicate_and_merge(
    mut node: Box<dyn Node>,
    delayed_name_removal: bool,
    eliminated: &mut usize,
) -> Box<dyn Node> {
    let children: Vec<Box<dyn Node>> = children_iter(node.as_ref())
        .map(|child| {
            eliminate_deduplicate_and_merge(child.clone_box(), delayed_name_removal, eliminated)
        })
        .collect();
    let _ = node.set_children(children);

    if node.node_type() != NodeType::DeduplicateAndMerge {
        return node;
    }
    let Some(inner) = node.child(0) else {
        return node;
    };
    let can_eliminate = if delayed_name_removal {
        can_eliminate_delayed_name_removal(inner)
    } else {
        can_eliminate(inner)
    };
    if can_eliminate {
        *eliminated += 1;
        return inner.clone_box();
    }
    node
}

fn can_eliminate_delayed_name_removal(node: &dyn Node) -> bool {
    if let Some(binary) = cast::<BinaryExpression>(node) {
        return binary_op_of(binary) != Some(BinaryOperation::BINARY_LOR);
    }
    if node.node_type() == NodeType::DropName {
        return are_series_unique_drop_name(node);
    }
    if let Some(call) = cast::<FunctionCall>(node) {
        return !is_label_modifying_function(node)
            && call
                .args
                .iter()
                .all(|arg| can_eliminate_delayed_name_removal(arg.as_ref()));
    }
    true
}

fn can_eliminate(node: &dyn Node) -> bool {
    match node.node_type() {
        NodeType::VectorSelector | NodeType::MatrixSelector => {
            selector_matchers(node).is_some_and(has_exact_name_matcher)
        }
        NodeType::FunctionCall => {
            !is_label_modifying_function(node)
                && children_iter(node).all(can_eliminate)
                && are_series_unique_function_call(node)
        }
        NodeType::Subquery | NodeType::UnaryExpression => node.child(0).is_some_and(can_eliminate),
        NodeType::DeduplicateAndMerge | NodeType::AggregateExpression => true,
        NodeType::BinaryExpression => {
            let Some(binary) = cast::<BinaryExpression>(node) else {
                return false;
            };
            if binary_op_of(binary) == Some(BinaryOperation::BINARY_LOR) {
                return false;
            }
            let side = |side: &Option<Box<dyn Node>>| side.as_deref()?.result_type().ok();
            let (lhs, rhs) = (side(&binary.lhs), side(&binary.rhs));
            let is_vector_scalar = lhs != rhs && [lhs, rhs].contains(&Some(ValueType::Scalar));
            !is_vector_scalar
        }
        _ => false,
    }
}

fn are_series_unique_function_call(node: &dyn Node) -> bool {
    all_selector_paths(node, &|mut dedupe_needed, path| {
        for ancestor in path.iter().rev() {
            match ancestor.node_type() {
                NodeType::FunctionCall if is_label_modifying_function(*ancestor) => {
                    // One DeduplicateAndMerge for the rewritten labels, and one more for when
                    // __name__ is dropped afterwards.
                    dedupe_needed += if dedupe_needed == 0 { 2 } else { 1 };
                }
                NodeType::BinaryExpression
                    if cast::<BinaryExpression>(*ancestor).and_then(binary_op_of)
                        == Some(BinaryOperation::BINARY_LOR) =>
                {
                    dedupe_needed += 1;
                }
                NodeType::DeduplicateAndMerge => dedupe_needed -= 1,
                _ => {}
            }
        }
        dedupe_needed <= 0
    })
}

fn are_series_unique_drop_name(node: &dyn Node) -> bool {
    all_selector_paths(node, &|mut dedupe_needed, path| {
        for ancestor in path.iter().rev() {
            match ancestor.node_type() {
                NodeType::FunctionCall if is_label_modifying_function(*ancestor) => {
                    dedupe_needed += 1;
                }
                NodeType::BinaryExpression => dedupe_needed += 1,
                NodeType::DeduplicateAndMerge => dedupe_needed -= 1,
                _ => {}
            }
        }
        dedupe_needed <= 0
    })
}

/// Go `walkToSelectors`.
fn all_selector_paths(node: &dyn Node, examine: &dyn Fn(i32, &[&dyn Node]) -> bool) -> bool {
    fn walk<'a>(
        node: &'a dyn Node,
        path: &mut Vec<&'a dyn Node>,
        examine: &dyn Fn(i32, &[&dyn Node]) -> bool,
    ) -> bool {
        if let Some(matchers) = selector_matchers(node) {
            return examine(i32::from(!has_exact_name_matcher(matchers)), path);
        }
        path.push(node);
        let unique = children_iter(node).all(|child| walk(child, path, examine));
        path.pop();
        unique
    }
    walk(node, &mut Vec::new(), examine)
}

fn selector_matchers(node: &dyn Node) -> Option<&[LabelMatcher]> {
    if let Some(selector) = cast::<VectorSelector>(node) {
        return Some(&selector.details.matchers);
    }
    cast::<MatrixSelector>(node).map(|selector| selector.details.matchers.as_slice())
}

fn is_label_modifying_function(node: &dyn Node) -> bool {
    matches!(
        cast::<FunctionCall>(node).and_then(function_of),
        Some(
            Function::FUNCTION_LABEL_REPLACE
                | Function::FUNCTION_LABEL_JOIN
                | Function::FUNCTION_HISTOGRAM_QUANTILES
        )
    )
}

fn has_exact_name_matcher(matchers: &[LabelMatcher]) -> bool {
    matchers
        .iter()
        .any(|m| m.name == METRIC_NAME && m.r#type == MatchType::Equal as i64)
}

pub(crate) fn remove_statically_empty_expressions(
    mut node: Box<dyn Node>,
    params: &QueryParameters,
    modified: &mut bool,
) -> Result<Box<dyn Node>, String> {
    let child_params = child_parameters(node.as_ref(), params);
    let children = children_iter(node.as_ref())
        .map(|child| {
            remove_statically_empty_expressions(child.clone_box(), &child_params, modified)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !children.is_empty() {
        node.set_children(children)?;
    }

    let selector = unwrap(node.as_ref());
    if selector_matchers(selector).is_some_and(has_conflicting_equals_matchers) {
        *modified = true;
        return Ok(no_op(selector.node_type() == NodeType::MatrixSelector));
    }

    if is_always_empty(node.as_ref(), params)? {
        *modified = true;
        return match node.result_type()? {
            ValueType::Vector => Ok(no_op(false)),
            ValueType::Matrix => Ok(no_op(true)),
            other => Err(format!("unsupported result type {other:?} for NoOp")),
        };
    }

    if let Some(replacement) = simplify(node.as_ref()) {
        *modified = true;
        return Ok(replacement);
    }

    Ok(node)
}

fn no_op(matrix_selector: bool) -> Box<dyn Node> {
    Box::new(NoOp {
        node_id: 0,
        details: NoOpDetails { matrix_selector },
    })
}

fn child_parameters(parent: &dyn Node, params: &QueryParameters) -> QueryParameters {
    let mut child = params.clone();
    child.time_range = parent.children_time_range(params.time_range);
    child
}

fn is_always_empty(node: &dyn Node, params: &QueryParameters) -> Result<bool, String> {
    let node = unwrap(node);
    let child_params = child_parameters(node, params);
    match node.node_type() {
        NodeType::NoOp => Ok(true),
        NodeType::AggregateExpression => cast::<AggregateExpression>(node).map_or(Ok(false), |a| {
            is_always_empty(child_of(&a.inner)?, &child_params)
        }),
        NodeType::BinaryExpression => cast::<BinaryExpression>(node).map_or(Ok(false), |b| {
            is_always_empty_binary_expression(b, &child_params)
        }),
        NodeType::FunctionCall => cast::<FunctionCall>(node).map_or(Ok(false), |f| {
            is_always_empty_function_call(f, &child_params)
        }),
        NodeType::UnaryExpression | NodeType::Subquery => node
            .child(0)
            .map_or(Ok(false), |inner| is_always_empty(inner, &child_params)),
        _ => Ok(false),
    }
}

fn is_always_empty_function_call(
    call: &FunctionCall,
    child_params: &QueryParameters,
) -> Result<bool, String> {
    use Function as F;
    let function = function_of(call).unwrap_or(F::FUNCTION_UNKNOWN);
    let arg_empty = |minimum: usize, words: &str, idx: usize| {
        if call.args.len() < minimum {
            return Err(format!(
                "invalid function arguments: expected at least {words} in call to {function:?}, got {} (this is a bug)",
                call.args.len()
            ));
        }
        is_always_empty(call.args[idx].as_ref(), child_params)
    };
    match function {
        F::FUNCTION_ABS
        | F::FUNCTION_ADAPTIVE_METRICS_RESERVED_1
        | F::FUNCTION_ADAPTIVE_METRICS_RESERVED_2
        | F::FUNCTION_ACOS
        | F::FUNCTION_ACOSH
        | F::FUNCTION_ASIN
        | F::FUNCTION_ASINH
        | F::FUNCTION_ATAN
        | F::FUNCTION_ATANH
        | F::FUNCTION_AVG_OVER_TIME
        | F::FUNCTION_CEIL
        | F::FUNCTION_CHANGES
        | F::FUNCTION_CLAMP
        | F::FUNCTION_CLAMP_MAX
        | F::FUNCTION_CLAMP_MIN
        | F::FUNCTION_COS
        | F::FUNCTION_COSH
        | F::FUNCTION_COUNT_OVER_TIME
        | F::FUNCTION_DEG
        | F::FUNCTION_DELTA
        | F::FUNCTION_DERIV
        | F::FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING
        | F::FUNCTION_EXP
        | F::FUNCTION_FIRST_OVER_TIME
        | F::FUNCTION_FLOOR
        | F::FUNCTION_HISTOGRAM_AVG
        | F::FUNCTION_HISTOGRAM_COUNT
        | F::FUNCTION_HISTOGRAM_STDDEV
        | F::FUNCTION_HISTOGRAM_STDVAR
        | F::FUNCTION_HISTOGRAM_SUM
        | F::FUNCTION_IDELTA
        | F::FUNCTION_INCREASE
        | F::FUNCTION_INFO
        | F::FUNCTION_IRATE
        | F::FUNCTION_LABEL_JOIN
        | F::FUNCTION_LABEL_REPLACE
        | F::FUNCTION_LAST_OVER_TIME
        | F::FUNCTION_LN
        | F::FUNCTION_LOG10
        | F::FUNCTION_LOG2
        | F::FUNCTION_MAD_OVER_TIME
        | F::FUNCTION_MAX_OVER_TIME
        | F::FUNCTION_MIN_OVER_TIME
        | F::FUNCTION_PREDICT_LINEAR
        | F::FUNCTION_PRESENT_OVER_TIME
        | F::FUNCTION_RAD
        | F::FUNCTION_RATE
        | F::FUNCTION_RESETS
        | F::FUNCTION_ROUND
        | F::FUNCTION_SGN
        | F::FUNCTION_SIN
        | F::FUNCTION_SINH
        | F::FUNCTION_SHARDING_AVG
        | F::FUNCTION_SORT
        | F::FUNCTION_SORT_BY_LABEL
        | F::FUNCTION_SORT_BY_LABEL_DESC
        | F::FUNCTION_SORT_DESC
        | F::FUNCTION_SQRT
        | F::FUNCTION_STDDEV_OVER_TIME
        | F::FUNCTION_STDVAR_OVER_TIME
        | F::FUNCTION_SUM_OVER_TIME
        | F::FUNCTION_TAN
        | F::FUNCTION_TANH
        | F::FUNCTION_TIMESTAMP
        | F::FUNCTION_TS_OF_FIRST_OVER_TIME
        | F::FUNCTION_TS_OF_LAST_OVER_TIME
        | F::FUNCTION_TS_OF_MAX_OVER_TIME
        | F::FUNCTION_TS_OF_MIN_OVER_TIME => arg_empty(1, "one argument", 0),
        F::FUNCTION_HISTOGRAM_QUANTILE | F::FUNCTION_QUANTILE_OVER_TIME => {
            arg_empty(2, "two arguments", 1)
        }
        F::FUNCTION_HISTOGRAM_FRACTION => arg_empty(3, "three arguments", 2),
        F::FUNCTION_HISTOGRAM_QUANTILES => arg_empty(3, "three arguments", 0),
        F::FUNCTION_SHARDING_CONCAT => {
            for arg in &call.args {
                if !is_always_empty(arg.as_ref(), child_params)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        F::FUNCTION_ABSENT
        | F::FUNCTION_ABSENT_OVER_TIME
        | F::FUNCTION_DAYS_IN_MONTH
        | F::FUNCTION_DAY_OF_MONTH
        | F::FUNCTION_DAY_OF_WEEK
        | F::FUNCTION_DAY_OF_YEAR
        | F::FUNCTION_HOUR
        | F::FUNCTION_MAX_OF
        | F::FUNCTION_MIN_OF
        | F::FUNCTION_MINUTE
        | F::FUNCTION_MONTH
        | F::FUNCTION_VECTOR
        | F::FUNCTION_YEAR
        | F::FUNCTION_PI
        | F::FUNCTION_SCALAR
        | F::FUNCTION_TIME => Ok(false),
        _ => Err(format!(
            "unknown function: function call {function:?} is unexpected (this is a bug)"
        )),
    }
}

fn has_conflicting_equals_matchers(matchers: &[LabelMatcher]) -> bool {
    let mut equals: HashMap<&str, &str> = HashMap::new();
    matchers
        .iter()
        .filter(|m| m.r#type == MatchType::Equal as i64)
        .any(|m| {
            equals
                .insert(&m.name, &m.value)
                .is_some_and(|previous| previous != m.value)
        })
}

fn is_always_empty_binary_expression(
    binary: &BinaryExpression,
    child_params: &QueryParameters,
) -> Result<bool, String> {
    use BinaryOperation as B;
    if binary.details.return_bool {
        return Ok(false);
    }
    let (lhs, rhs) = (child_of(&binary.lhs)?, child_of(&binary.rhs)?);
    let timestamp_comparison_empty = match binary_op_of(binary) {
        Some(
            B::BINARY_ADD
            | B::BINARY_ATAN2
            | B::BINARY_DIV
            | B::BINARY_MOD
            | B::BINARY_MUL
            | B::BINARY_POW
            | B::BINARY_SUB,
        ) => false,
        Some(B::BINARY_LAND) => {
            return Ok(is_always_empty(lhs, child_params)? || is_always_empty(rhs, child_params)?)
        }
        Some(B::BINARY_LOR) => {
            return Ok(is_always_empty(lhs, child_params)? && is_always_empty(rhs, child_params)?)
        }
        Some(B::BINARY_LUNLESS) => return is_always_empty(lhs, child_params),
        Some(B::BINARY_EQLC) => {
            if let Some(empty) = constant_vector_comparison_empty(binary) {
                return Ok(empty);
            }
            false
        }
        Some(B::BINARY_LSS) => timestamp_comparison_empty(lhs, rhs, false, child_params)?,
        Some(B::BINARY_LTE) => timestamp_comparison_empty(lhs, rhs, true, child_params)?,
        Some(B::BINARY_GTR) => timestamp_comparison_empty(rhs, lhs, false, child_params)?,
        Some(B::BINARY_GTE) => timestamp_comparison_empty(rhs, lhs, true, child_params)?,
        _ => return Ok(false),
    };
    if timestamp_comparison_empty {
        return Ok(true);
    }

    // A fill modifier synthesises a value for the covered side, so that side being empty does not
    // make the result empty.
    let fill = binary
        .details
        .vector_matching
        .as_ref()
        .map(|matching| &matching.fill_values);
    let lhs_filled = fill.is_some_and(|fill| fill.lhs_set);
    let rhs_filled = fill.is_some_and(|fill| fill.rhs_set);
    Ok((is_always_empty(lhs, child_params)? && !lhs_filled)
        || (is_always_empty(rhs, child_params)? && !rhs_filled))
}

/// Go `isAlwaysEmptyTimestampComparison`.
fn timestamp_comparison_empty(
    timestamp_side: &dyn Node,
    constant_side: &dyn Node,
    inclusive: bool,
    params: &QueryParameters,
) -> Result<bool, String> {
    let Some(call) = cast::<FunctionCall>(unwrap(timestamp_side))
        .filter(|call| function_of(call) == Some(Function::FUNCTION_TIMESTAMP))
    else {
        return Ok(false);
    };
    let Some(constant) = find_constant(constant_side) else {
        return Ok(false);
    };
    let Some(arg) = call.args.first() else {
        return Err("expected at least one argument in call to timestamp(), got 0".into());
    };

    let earliest_ms = match cast::<VectorSelector>(arg.as_ref()) {
        Some(selector) => {
            selector
                .queried_time_range(params.time_range, params.lookback_delta)?
                .min_t
        }
        None => params.time_range.start_t,
    } as f64;
    let constant_ms = constant * 1000.0;
    Ok(if inclusive {
        earliest_ms > constant_ms
    } else {
        earliest_ms >= constant_ms
    })
}

fn find_constant(node: &dyn Node) -> Option<f64> {
    cast::<NumberLiteral>(unwrap(node)).map(|literal| literal.details.value)
}

fn find_constant_vector(node: &dyn Node) -> Option<f64> {
    let call = cast::<FunctionCall>(unwrap(node))?;
    if function_of(call) != Some(Function::FUNCTION_VECTOR) || call.args.len() != 1 {
        return None;
    }
    find_constant(call.args[0].as_ref())
}

/// Go `constantVectorComparisonEmpty`: `None` when the expression is not a constant comparison.
fn constant_vector_comparison_empty(binary: &BinaryExpression) -> Option<bool> {
    if binary_op_of(binary) != Some(BinaryOperation::BINARY_EQLC) || binary.details.return_bool {
        return None;
    }
    let (lhs, rhs) = (binary.lhs.as_deref()?, binary.rhs.as_deref()?);
    let compare = |vector: &dyn Node, number: &dyn Node| {
        Some(find_constant_vector(vector)? != find_constant(number)?)
    };
    compare(lhs, rhs).or_else(|| compare(rhs, lhs))
}

fn simplify(node: &dyn Node) -> Option<Box<dyn Node>> {
    let is_no_op = |side: &Option<Box<dyn Node>>| {
        side.as_deref()
            .is_some_and(|side| side.node_type() == NodeType::NoOp)
    };
    let replace_with = |side: &Option<Box<dyn Node>>| side.as_deref().map(Node::clone_box);

    if node.node_type() == NodeType::DeduplicateAndMerge {
        let inner = cast::<BinaryExpression>(node.child(0)?)?;
        if binary_op_of(inner) != Some(BinaryOperation::BINARY_LOR) {
            return None;
        }
        if is_no_op(&inner.lhs) {
            return replace_with(&inner.rhs);
        }
        if is_no_op(&inner.rhs) {
            return replace_with(&inner.lhs);
        }
        return None;
    }

    let binary = cast::<BinaryExpression>(node)?;
    match binary_op_of(binary)? {
        BinaryOperation::BINARY_LUNLESS if is_no_op(&binary.rhs) => replace_with(&binary.lhs),
        BinaryOperation::BINARY_LAND => {
            let matching = binary.details.vector_matching.as_ref()?;
            if !matching.on || !matching.matching_labels.is_empty() {
                return None;
            }
            let guard = cast::<BinaryExpression>(unwrap(binary.rhs.as_deref()?))?;
            if constant_vector_comparison_empty(guard)? {
                return None;
            }
            replace_with(&binary.lhs)
        }
        _ => None,
    }
}

fn unwrap(mut node: &dyn Node) -> &dyn Node {
    loop {
        let inner = match node.node_type() {
            NodeType::DeduplicateAndMerge
            | NodeType::DropName
            | NodeType::EvaluationRoot
            | NodeType::StepInvariantExpression => node.child(0),
            NodeType::FunctionCall => match cast::<FunctionCall>(node).and_then(function_of) {
                Some(
                    Function::FUNCTION_ADAPTIVE_METRICS_RESERVED_1
                    | Function::FUNCTION_ADAPTIVE_METRICS_RESERVED_2,
                ) => node.child(0),
                _ => None,
            },
            _ => None,
        };
        match inner {
            Some(inner) => node = inner,
            None => return node,
        }
    }
}

pub(crate) fn narrow_selectors(root: Box<dyn Node>) -> Box<dyn Node> {
    let selectors = inspect_node_selectors(root.as_ref());
    if !selectors.has_selectors || selectors.is_rewritten_by_middleware {
        return root;
    }
    add_hints(root)
}

fn add_hints(mut node: Box<dyn Node>) -> Box<dyn Node> {
    let children: Vec<Box<dyn Node>> = children_iter(node.as_ref())
        .map(|child| add_hints(child.clone_box()))
        .collect();
    let _ = node.set_children(children);

    let Some(binary) = cast::<BinaryExpression>(node.as_ref()) else {
        return node;
    };
    let Some(matching) = binary.details.vector_matching.as_ref() else {
        return node;
    };
    if binary_op_of(binary) == Some(BinaryOperation::BINARY_LOR)
        || matching.fill_values.lhs_set
        || matching.fill_values.rhs_set
    {
        return node;
    }

    let mut created = BTreeSet::new();
    collect_created_labels(node.as_ref(), &mut created);
    let lhs = binary.lhs.as_deref();
    let mut hints = binary.details.hints.clone().unwrap_or_default();
    if matching.on {
        let include = filter_labels_for_default_matching(&matching.matching_labels, &created);
        if include.is_empty() {
            return node;
        }
        hints.include = include;
    } else {
        set_hints_for_ignoring(&mut hints, lhs, matching, &created);
    }

    let mut updated = binary.clone();
    updated.details.hints = Some(hints);
    Box::new(updated)
}

fn set_hints_for_ignoring(
    hints: &mut BinaryExpressionHints,
    lhs: Option<&dyn Node>,
    matching: &VectorMatching,
    created: &BTreeSet<String>,
) {
    let mut include = lhs.map_or_else(Vec::new, |lhs| include_from_lhs(lhs, created));
    include.retain(|label| !matching.matching_labels.contains(label));
    if !include.is_empty() {
        hints.include = include;
        return;
    }

    let mut exclude = matching.matching_labels.clone();
    for label in created {
        if !exclude.contains(label) {
            exclude.push(label.clone());
        }
    }
    exclude.sort();
    hints.exclude = exclude;
}

fn include_from_lhs(node: &dyn Node, created: &BTreeSet<String>) -> Vec<String> {
    match node.node_type() {
        NodeType::AggregateExpression => match cast::<AggregateExpression>(node) {
            Some(aggregate) if !aggregate.details.without => {
                filter_labels_for_default_matching(&aggregate.details.grouping, created)
            }
            _ => Vec::new(),
        },
        NodeType::DeduplicateAndMerge
        | NodeType::StepInvariantExpression
        | NodeType::UnaryExpression => node
            .child(0)
            .map_or_else(Vec::new, |inner| include_from_lhs(inner, created)),
        _ => Vec::new(),
    }
}

fn filter_labels_for_default_matching(
    labels: &[String],
    created: &BTreeSet<String>,
) -> Vec<String> {
    labels
        .iter()
        .filter(|label| label.as_str() != METRIC_NAME && !created.contains(*label))
        .cloned()
        .collect()
}

fn collect_created_labels(node: &dyn Node, created: &mut BTreeSet<String>) {
    if is_label_modifying_function(node) {
        let label = cast::<FunctionCall>(node)
            .and_then(|call| call.args.get(1))
            .and_then(|arg| cast::<StringLiteral>(arg.as_ref()));
        if let Some(label) = label {
            created.insert(label.details.value.clone());
        }
    }
    for child in children_iter(node) {
        collect_created_labels(child, created);
    }
}
