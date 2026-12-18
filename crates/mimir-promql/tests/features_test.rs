//! Ported from github.com/prometheus/prometheus/promql/parser/features_test.go and
//! github.com/grafana/mimir/pkg/util/promqlext/promqlext.go

use std::collections::HashMap;

use mimir_promql::features::{FeatureRegistry, PROMQL, PROMQL_FUNCTIONS};
use mimir_promql::promqlext::{
    extend_promql, new_promql_parser, new_promql_parser_options, retains_metric_name,
};
use mimir_promql::{new_parser, Function, ItemType, Options, Parser, ValueType, FUNCTIONS};

fn custom_function(name: &str, experimental: bool) -> Function {
    Function {
        name: name.to_string(),
        arg_types: vec![ValueType::Matrix],
        variadic: 0,
        return_type: ValueType::Vector,
        experimental,
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/features_test.go::TestRegisterFeaturesCustomFunctions
fn test_register_features_custom_functions() {
    let mut custom = HashMap::new();
    custom.insert("custom_func", custom_function("custom_func", false));
    custom.insert(
        "experimental_func",
        custom_function("experimental_func", true),
    );
    let mut registry = FeatureRegistry::new();
    new_parser(Options {
        functions: Some(custom),
        ..Default::default()
    })
    .register_features(&mut registry);
    let functions = &registry.get()[PROMQL_FUNCTIONS];
    assert!(functions["custom_func"]);
    assert!(!functions["experimental_func"]);

    let mut registry = FeatureRegistry::new();
    new_parser(Options::default()).register_features(&mut registry);
    let features = registry.get();
    assert!(!features[PROMQL_FUNCTIONS].contains_key("custom_func"));
    assert!(features[PROMQL_FUNCTIONS]["rate"]);
    assert!(!features[PROMQL]["unquoted_utf8_names"]);
}

#[test]
// Upstream: github.com/grafana/mimir/pkg/util/promqlext/promqlext.go::ExtendPromQL
fn test_extend_promql() {
    let functions = extend_promql();
    let holt_winters = functions.get("holt_winters").expect("holt_winters");
    let source = functions
        .get("double_exponential_smoothing")
        .expect("double_exponential_smoothing");
    assert_eq!(holt_winters.name, source.name);
    assert_eq!(holt_winters.arg_types, source.arg_types);
    assert_eq!(holt_winters.return_type, source.return_type);
    assert!(!holt_winters.experimental);
    assert!(!source.experimental);
    assert!(functions.contains_key("rate"));
    // Upstream's ExtendPromQL mutates the shared parser.Functions map, so the alias is present
    // in the base registry too.
    assert!(FUNCTIONS.contains_key("holt_winters"));
    assert!(!FUNCTIONS["double_exponential_smoothing"].experimental);
}

#[test]
// Upstream: github.com/grafana/mimir/pkg/util/promqlext/promqlext.go::NewPromQLParser
fn test_new_promql_parser() {
    let options = new_promql_parser_options();
    assert!(options.enable_experimental_functions);
    assert!(options.enable_binop_fill_modifiers);
    assert!(!options.enable_unquoted_utf8_names);

    let parser = new_promql_parser();
    let (expr, err) = parser.parse_expr("double_exponential_smoothing(foo[5m], 0.5, 0.5)");
    assert!(err.is_ok(), "experimental function: {err:?}");
    assert!(expr.is_some());
    let (expr, err) = parser.parse_expr("a + fill(1) b");
    assert!(err.is_ok(), "fill modifier: {err:?}");
    assert!(expr.is_some());
}

#[test]
// Upstream: github.com/grafana/mimir/pkg/util/promqlext/promqlext.go::RetainsMetricName
fn test_retains_metric_name() {
    assert!(retains_metric_name(ItemType::Eqlc, false));
    assert!(retains_metric_name(ItemType::Neq, false));
    assert!(retains_metric_name(ItemType::Lss, false));
    assert!(retains_metric_name(ItemType::Lte, false));
    assert!(retains_metric_name(ItemType::Gtr, false));
    assert!(retains_metric_name(ItemType::Gte, false));
    assert!(!retains_metric_name(ItemType::Eqlc, true));
    assert!(retains_metric_name(ItemType::TrimUpper, false));
    assert!(retains_metric_name(ItemType::TrimLower, false));
    assert!(!retains_metric_name(ItemType::Add, false));
    assert!(!retains_metric_name(ItemType::Mul, true));
}
