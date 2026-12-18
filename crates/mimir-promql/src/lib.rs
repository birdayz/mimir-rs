//! PromQL lexer, parser, AST, visitor, functions registry, and pretty-printer.
//!
//! Ported from github.com/prometheus/prometheus/promql/parser/ and
//! github.com/grafana/mimir/pkg/util/promqlext/.
//!
//! This crate is a drop-in compatible PromQL parser matching the Prometheus
//! version vendored by Mimir. Position ranges are byte offsets into the input
//! query, identical to the Go implementation.

// Go APIs expose String() on every AST node; the port keeps those inherent methods
// even though the Rust types also implement Display.
#![allow(clippy::inherent_to_string, clippy::inherent_to_string_shadow_display)]

pub mod ast;
pub mod features;
pub mod functions;
pub mod lex;
pub mod parse;
pub mod posrange;
pub mod value;

pub use ast::{
    extract_selectors, inspect, prettify, set_max_characters_per_line, tree, walk, AggregateExpr,
    BinaryExpr, Call, DurationExpr, EvalStmt, Expr, Expressions, MatrixSelector, Node,
    NumberLiteral, ParenExpr, StepInvariantExpr, StringLiteral, SubqueryExpr, UnaryExpr,
    VectorMatchCardinality, VectorMatchFillValues, VectorMatching, VectorSelector, Visitor,
};
pub use features::FeatureRegistry;
pub use functions::{Function, FUNCTIONS};
pub use lex::{keywords, Item, ItemType, Lexer};
pub use mimir_tsdb::go_regexp_syntax;
pub use parse::{
    new_parser, parse_expr, parse_metric, parse_metric_selector, FloatHistogram, Options, ParseErr,
    ParseErrors, ParseFailure, Parser, PromQLParser, SequenceValue, Span, ERR_UNEXPECTED,
};
pub use posrange::{Pos, PositionRange};
pub use value::{documented_type, ValueType};

/// Re-exported label types used by the parser API.
pub mod labels {
    pub use mimir_tsdb::labels::{Label, Labels, LabelsBuilder, ValidationScheme, METRIC_NAME};
    pub use mimir_tsdb::matcher::{LabelMatcher, MatchType};
}

pub mod promqlext;

pub mod engine;
