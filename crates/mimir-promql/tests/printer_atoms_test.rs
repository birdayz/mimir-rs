//! Ported from github.com/prometheus/prometheus/promql/parser/printer_test.go

use mimir_promql::labels::{LabelMatcher, MatchType};
use mimir_promql::{
    new_parser, BinaryExpr, Expr, ItemType, MatrixSelector, NumberLiteral, ParenExpr, Parser,
    PositionRange, StepInvariantExpr, UnaryExpr, VectorMatchCardinality, VectorMatchFillValues,
    VectorMatching, VectorSelector,
};

fn vs(name: &str, matchers: Vec<LabelMatcher>) -> VectorSelector {
    VectorSelector {
        unquoted_utf8_names: false,
        name: name.to_string(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: ItemType::Eof,
        label_matchers: matchers,
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: PositionRange::default(),
    }
}

fn lm(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap_or_else(|e| panic!("{e}"))
}

fn num(val: f64) -> Expr {
    Expr::NumberLiteral(NumberLiteral {
        val,
        duration: false,
        pos_range: PositionRange::default(),
    })
}

fn binary(op: ItemType, lhs: Expr, rhs: Expr) -> Expr {
    Expr::Binary(Box::new(BinaryExpr {
        unquoted_utf8_names: false,
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        vector_matching: Some(VectorMatching {
            card: VectorMatchCardinality::OneToOne,
            matching_labels: Vec::new(),
            on: false,
            include: Vec::new(),
            fill_values: VectorMatchFillValues::default(),
        }),
        return_bool: false,
    }))
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/printer_test.go::TestVectorSelector_String
fn test_vector_selector_string() {
    let cases = [
        ("empty value", vs("", vec![]), ""),
        ("no matchers with name", vs("foobar", vec![]), "foobar"),
        (
            "one matcher with name",
            vs("foobar", vec![lm("a", "x")]),
            "foobar{a=\"x\"}",
        ),
        (
            "two matchers with name",
            vs("foobar", vec![lm("a", "x"), lm("b", "y")]),
            "foobar{a=\"x\",b=\"y\"}",
        ),
        (
            "two matchers without name",
            vs("", vec![lm("a", "x"), lm("b", "y")]),
            "{a=\"x\",b=\"y\"}",
        ),
        (
            "name matcher and name",
            vs("foobar", vec![lm("__name__", "foobar")]),
            "foobar",
        ),
        (
            "name matcher only",
            vs("", vec![lm("__name__", "foobar")]),
            "{__name__=\"foobar\"}",
        ),
        (
            "empty name matcher",
            vs("", vec![lm("__name__", ""), lm("a", "x")]),
            "{__name__=\"\",a=\"x\"}",
        ),
        (
            "name outside legacy syntax",
            vs("温度", vec![lm("場所", "東京"), lm("__name__", "温度")]),
            "{\"場所\"=\"東京\",__name__=\"温度\"}",
        ),
    ];
    for (name, selector, expected) in cases {
        assert_eq!(selector.to_string(), expected, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/printer_test.go::TestMatrixSelector_String
fn test_matrix_selector_string() {
    let cases = [
        (
            "vector selector",
            MatrixSelector {
                vector_selector: Box::new(Expr::VectorSelector(Box::new(vs("foobar", vec![])))),
                range_ns: 5 * 60 * 1_000_000_000,
                range_expr: None,
                end_pos: 0,
            },
            "foobar[5m]",
            "[5m]",
        ),
        (
            "non-vector operand",
            MatrixSelector {
                vector_selector: Box::new(num(1.0)),
                range_ns: 5 * 60 * 1_000_000_000,
                range_expr: None,
                end_pos: 0,
            },
            "1[5m]",
            "[5m]",
        ),
    ];
    for (name, selector, expected, expected_short) in cases {
        assert_eq!(selector.to_string(), expected, "{name}");
        assert_eq!(selector.short_string(), expected_short, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/printer_test.go::TestBinaryExpr_String
fn test_binary_expr_string() {
    let mut nested = num(2.0);
    let mut nested_str = "2".to_string();
    for _ in 0..40 {
        nested = binary(
            ItemType::Pow,
            Expr::Paren(Box::new(ParenExpr {
                expr: Box::new(nested),
                pos_range: PositionRange::default(),
            })),
            num(2.0),
        );
        nested_str = format!("({nested_str}) ^ 2");
    }
    let cases = [
        (
            "positive infinity on the left of ^",
            binary(ItemType::Pow, num(f64::INFINITY), num(2.0)),
            "(+Inf) ^ 2".to_string(),
        ),
        (
            "negative number on the left of ^",
            binary(ItemType::Pow, num(-2.0), num(2.0)),
            "(-2) ^ 2".to_string(),
        ),
        (
            "unary expression on the left of ^",
            binary(
                ItemType::Pow,
                Expr::Unary(Box::new(UnaryExpr {
                    op: ItemType::Sub,
                    expr: Box::new(Expr::VectorSelector(Box::new(vs("foo", vec![])))),
                    start_pos: 0,
                })),
                num(2.0),
            ),
            "(-foo) ^ 2".to_string(),
        ),
        (
            "step invariant negative number on the left of ^",
            binary(
                ItemType::Pow,
                Expr::StepInvariant(Box::new(StepInvariantExpr {
                    expr: Box::new(num(-2.0)),
                })),
                num(2.0),
            ),
            "(-2) ^ 2".to_string(),
        ),
        (
            "negative number on the left of another operator",
            binary(ItemType::Mul, num(-2.0), num(2.0)),
            "-2 * 2".to_string(),
        ),
        ("deeply nested powers", nested, nested_str),
    ];
    for (name, expr, expected) in cases {
        assert_eq!(expr.to_string(), expected, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/printer_test.go::TestBinaryExprUTF8Labels
fn test_binary_expr_utf8_labels() {
    let cases = [
        (
            "UTF-8 labels in on clause",
            "foo / on(\"äää\") bar",
            "foo / on (\"äää\") bar",
        ),
        (
            "UTF-8 labels in ignoring clause",
            "foo / ignoring(\"üüü\") bar",
            "foo / ignoring (\"üüü\") bar",
        ),
        (
            "UTF-8 labels in group_left clause",
            "foo / on(\"äää\") group_left(\"ööö\") bar",
            "foo / on (\"äää\") group_left (\"ööö\") bar",
        ),
        (
            "UTF-8 labels in group_right clause",
            "foo / on(\"äää\") group_right(\"ööö\") bar",
            "foo / on (\"äää\") group_right (\"ööö\") bar",
        ),
        (
            "Mixed legacy and UTF-8 labels",
            "foo / on(legacy, \"üüü\") bar",
            "foo / on (legacy, \"üüü\") bar",
        ),
        (
            "Legacy labels only (should not quote)",
            "foo / on(job, instance) bar",
            "foo / on (job, instance) bar",
        ),
    ];
    let parser = new_parser(Default::default());
    for (name, input, expected) in cases {
        let (expr, err) = parser.parse_expr(input);
        assert!(err.is_ok(), "{name}: {err:?}");
        assert_eq!(expr.expect("expr").to_string(), expected, "{name}");
    }
}
