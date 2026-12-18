//! Ported from github.com/grafana/mimir/pkg/util/promqlext/promqlext.go
//!
//! Mimir-specific PromQL extensions and default parser options.

use std::collections::HashMap;

use crate::functions::{Function, FUNCTIONS};
use crate::lex::ItemType;
use crate::parse::{new_parser, Options, PromQLParser};

/// Extends PromQL with Mimir extensions.
///
/// The function registry is immutable in Rust, so the extended set is
/// returned rather than mutating a global map. Consumers should pass it via
/// `Options::functions`.
pub fn extend_promql() -> HashMap<&'static str, Function> {
    let mut funcs = FUNCTIONS.clone();
    if let Some(f) = funcs.get_mut("double_exponential_smoothing") {
        f.experimental = false;
    }
    if let Some(f) = funcs.get("double_exponential_smoothing").cloned() {
        // Go assigns parser.Functions["holt_winters"] = parser.Functions["double_exponential_smoothing"]
        // (the same *Function), so calls through the alias keep the original name.
        let mut alias = f;
        alias.name = "double_exponential_smoothing".to_string();
        alias.experimental = false;
        funcs.insert("holt_winters", alias);
    }
    funcs
}

/// Returns the default PromQL parser options used in Mimir (both query-frontend and querier).
pub fn new_promql_parser_options() -> Options {
    Options {
        // Experimental functions are always enabled globally for all engines. Access to them
        // is controlled by an experimental functions query-frontend middleware that reads per-tenant settings.
        enable_experimental_functions: true,

        // Enabled globally. Access is controlled by the experimental features middleware
        // via the per-tenant query-frontend.enabled-promql-binop-fill-modifiers setting.
        enable_binop_fill_modifiers: true,

        ..Default::default()
    }
}

/// Returns a new parser with the default PromQL parser options used in Mimir.
pub fn new_promql_parser() -> PromQLParser {
    new_parser(new_promql_parser_options())
}

/// `promqlext.NewPromQLParser().ParseExpr(input)`.
pub fn parse_expr(input: &str) -> (Option<crate::Expr>, Result<(), crate::parse::ParseFailure>) {
    crate::parse::Parser::parse_expr(&new_promql_parser(), input)
}

/// Returns true if a binary operation with the given operator and bool modifier
/// retains the metric name of its (left/vector) operand rather than dropping __name__.
pub fn retains_metric_name(op: ItemType, return_bool: bool) -> bool {
    (op.is_comparison_operator() && !return_bool)
        || op == ItemType::TrimUpper
        || op == ItemType::TrimLower
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::Parser;

    #[test]
    fn test_retains_metric_name() {
        assert!(retains_metric_name(ItemType::Eqlc, false));
        assert!(!retains_metric_name(ItemType::Eqlc, true));
        assert!(retains_metric_name(ItemType::TrimUpper, false));
        assert!(retains_metric_name(ItemType::TrimLower, false));
        assert!(!retains_metric_name(ItemType::Add, false));
    }

    #[test]
    fn test_extend_promql() {
        let funcs = extend_promql();
        let hw = funcs
            .get("holt_winters")
            .unwrap_or_else(|| panic!("holt_winters missing"));
        assert_eq!(hw.name, "double_exponential_smoothing");
        assert!(!hw.experimental);
        assert!(funcs.contains_key("rate"));
    }

    #[test]
    fn test_new_promql_parser() {
        let p = new_promql_parser();
        let (expr, err) = p.parse_expr("rate(foo[1m])");
        assert!(err.is_ok(), "{err:?}");
        assert!(expr.is_some());
    }
}
