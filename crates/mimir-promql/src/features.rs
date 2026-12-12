//! Ported from github.com/prometheus/prometheus/util/features/features.go and
//! github.com/prometheus/prometheus/promql/parser/features.go
//!
//! Minimal feature registry used by the PromQL parser.

use std::collections::{BTreeMap, HashMap};

use crate::functions::{Function, FUNCTIONS};
use crate::lex::{key_map, ItemType};
use crate::parse::PromQLParser;

pub const PROMETHEUS: &str = "prometheus";
pub const PROMQL: &str = "promql";
pub const PROMQL_FUNCTIONS: &str = "promql_functions";
pub const PROMQL_OPERATORS: &str = "promql_operators";
pub const RULES: &str = "rules";
pub const SCRAPE: &str = "scrape";
pub const TSDB: &str = "tsdb";
pub const UI: &str = "ui";

pub type FeatureMap = BTreeMap<String, BTreeMap<String, bool>>;

/// Collects feature states by category.
#[derive(Clone, Debug, Default)]
pub struct FeatureRegistry {
    features: FeatureMap,
}

impl FeatureRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn enable(&mut self, category: &str, name: &str) {
        self.set(category, name, true);
    }

    pub fn disable(&mut self, category: &str, name: &str) {
        self.set(category, name, false);
    }

    pub fn set(&mut self, category: &str, name: &str, enabled: bool) {
        self.features
            .entry(category.to_string())
            .or_default()
            .insert(name.to_string(), enabled);
    }

    pub fn get(&self) -> FeatureMap {
        self.features.clone()
    }
}

fn functions_for(options: &crate::parse::Options) -> HashMap<&'static str, Function> {
    match &options.functions {
        Some(functions) => functions.clone(),
        None => FUNCTIONS.clone(),
    }
}

impl PromQLParser {
    /// Registers all PromQL features with the feature registry.
    pub fn register_features(&self, registry: &mut FeatureRegistry) {
        let options = self.options();

        for (keyword, item_type) in key_map() {
            if item_type.is_keyword() {
                let enabled = match *item_type {
                    ItemType::Fill | ItemType::FillLeft | ItemType::FillRight => {
                        options.enable_binop_fill_modifiers
                    }
                    _ => true,
                };
                registry.set(PROMQL, keyword, enabled);
            }
        }

        for operator in [
            ItemType::Add,
            ItemType::Div,
            ItemType::Eqlc,
            ItemType::EqlRegex,
            ItemType::Gte,
            ItemType::Gtr,
            ItemType::TrimUpper,
            ItemType::TrimLower,
            ItemType::Land,
            ItemType::Lor,
            ItemType::Lss,
            ItemType::Lte,
            ItemType::Lunless,
            ItemType::Mod,
            ItemType::Mul,
            ItemType::Neq,
            ItemType::NeqRegex,
            ItemType::Pow,
            ItemType::Sub,
            ItemType::At,
            ItemType::Atan2,
            ItemType::BitAnd,
            ItemType::BitOr,
            ItemType::BitXor,
        ] {
            registry.set(PROMQL_OPERATORS, &operator.to_string(), true);
        }

        for aggregator in [
            ItemType::Avg,
            ItemType::BottomK,
            ItemType::Count,
            ItemType::CountValues,
            ItemType::Group,
            ItemType::Max,
            ItemType::Min,
            ItemType::Quantile,
            ItemType::Stddev,
            ItemType::Stdvar,
            ItemType::Sum,
            ItemType::TopK,
            ItemType::LimitK,
            ItemType::LimitRatio,
        ] {
            let experimental =
                aggregator.is_experimental_aggregator() && !options.enable_experimental_functions;
            registry.set(PROMQL_OPERATORS, &aggregator.to_string(), !experimental);
        }

        for (name, function) in functions_for(options) {
            registry.set(
                PROMQL_FUNCTIONS,
                name,
                !function.experimental || options.enable_experimental_functions,
            );
        }

        registry.enable(PROMQL, "duration_expr");
        registry.set(
            PROMQL,
            "unquoted_utf8_names",
            options.enable_unquoted_utf8_names,
        );
    }
}
