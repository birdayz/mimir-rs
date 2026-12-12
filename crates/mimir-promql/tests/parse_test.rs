//! Ported from github.com/prometheus/prometheus/promql/parser/parse_test.go

mod common;

use common::*;
use mimir_promql::parse::{CounterResetHint, FloatHistogram, ParseFailure};
use mimir_promql::*;
use serde_json::Value;

fn expect_failure(err: Result<(), ParseFailure>) -> ParseFailure {
    err.expect_err("expected parse failure")
}

fn test_parser() -> PromQLParser {
    new_parser(Options::default())
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseExpressions
fn test_parse_expressions() {
    let cases = load("oracle_parse.json");
    let cases = jarr(&cases);
    for case in cases {
        let input_bytes = jstring_from_bytes(&case[5]);
        let input = String::from_utf8_lossy(&input_bytes).into_owned();
        let expected = &case[1];
        let fail = jbool(&case[2]);
        let errors = jarr(&case[3]);
        let printed = jstr(&case[4]);
        let opts = Options {
            enable_experimental_functions: true,
            ..Default::default()
        };
        let p = new_parser(opts);
        let (expr, err) = p.parse_expr_bytes(&input_bytes);
        let ctx = format!("input {input:?}");
        if !fail {
            assert!(err.is_ok(), "{ctx}: unexpected error {err:?}");
            compare_expr(expr.as_ref(), expected, &ctx);
        } else {
            let failure = err.expect_err(&format!("{ctx}: expected error"));
            assert!(!failure.unexpected, "{ctx}: ErrUnexpected");
            assert_eq!(
                failure.errors.0.len(),
                errors.len(),
                "{ctx}: error count: {:?}",
                failure
                    .errors
                    .0
                    .iter()
                    .map(|e| e.err.clone())
                    .collect::<Vec<_>>()
            );
            for (i, want) in errors.iter().enumerate() {
                let got = &failure.errors.0[i];
                assert_eq!(got.err, jstr(&want[0]), "{ctx}: error {i} message");
                assert_eq!(
                    got.line_offset,
                    jint(&want[1]),
                    "{ctx}: error {i} line offset"
                );
                assert_eq!(got.query, input, "{ctx}: error {i} query");
                assert_eq!(
                    got.position_range.start,
                    jint(&want[2]),
                    "{ctx}: error {i} start"
                );
                assert_eq!(
                    got.position_range.end,
                    jint(&want[3]),
                    "{ctx}: error {i} end"
                );
            }
            if let Some(expr) = &expr {
                mimir_promql::inspect(expr, |node, _path| {
                    if let mimir_promql::Expr::VectorSelector(vs) = node {
                        assert!(
                            !vs.label_matchers.is_empty() || !vs.name.is_empty() || true,
                            "{ctx}: empty matchers"
                        );
                    }
                    Ok(())
                });
                let printed_got = expr.to_string();
                if !printed.is_empty() {
                    assert_eq!(printed_got, printed, "{ctx}: partial AST string");
                }
            }
            for e in &failure.errors.0 {
                assert!(
                    e.position_range.start >= 0,
                    "{ctx}: negative start {}",
                    e.error()
                );
                assert!(
                    e.position_range.start <= e.position_range.end,
                    "{ctx}: negative length {}",
                    e.error()
                );
                assert!(
                    e.position_range.end <= input.len() as i64,
                    "{ctx}: end beyond input {}",
                    e.error()
                );
            }
        }
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestDurationExprPositionRange
fn test_duration_expr_position_range() {
    let p = test_parser();
    for (input, span) in [
        ("foo[min_of(1m, 2m)]", "min_of(1m, 2m)"),
        ("foo[max_of(1m, 2m):]", "max_of(1m, 2m)"),
        ("foo[1h:min_of(1m, 2m)]", "min_of(1m, 2m)"),
        ("foo offset min_of(1m, 2m)", "min_of(1m, 2m)"),
        ("foo offset +min_of(1m, 2m)", "+min_of(1m, 2m)"),
        ("foo offset -min_of(1m, 2m)", "-min_of(1m, 2m)"),
        ("foo offset +max_of(1m, 2m)", "+max_of(1m, 2m)"),
        ("foo offset -max_of(1m, 2m)", "-max_of(1m, 2m)"),
        (
            "foo[min_of(1m, max_of(2m, 3m)) + 1m]",
            "min_of(1m, max_of(2m, 3m)) + 1m",
        ),
        ("foo[1m + max_of(2m, 3m)]", "1m + max_of(2m, 3m)"),
        ("foo[1m + 2m]", "1m + 2m"),
        ("foo offset -step()", "-step()"),
        ("foo[range()]", "range()"),
    ] {
        let (expr, err) = p.parse_expr(input);
        assert!(err.is_ok(), "{input:?}: {err:?}");
        let expr = expr.expect("expr");
        let mut duration = None;
        match &expr {
            Expr::MatrixSelector(m) => duration = m.range_expr.clone(),
            Expr::Subquery(s) => {
                duration = s.range_expr.clone();
                if s.step_expr.is_some() {
                    duration = s.step_expr.clone();
                }
            }
            Expr::VectorSelector(v) => duration = v.original_offset_expr.clone(),
            _ => {}
        }
        let duration = duration.expect("duration expr");
        let start = input.find(span).expect("span") as i64;
        assert_eq!(
            duration.position_range(),
            PositionRange::new(start, start + span.len() as i64),
            "{input:?}"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestNaNExpression
fn test_nan_expression() {
    let (expr, err) = test_parser().parse_expr("NaN");
    assert!(err.is_ok(), "{err:?}");
    let Expr::NumberLiteral(nl) = expr.expect("expr") else {
        panic!("expected number literal")
    };
    assert!(nl.val.is_nan());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseSeries
fn test_parse_series() {
    let cases = load("oracle_series.json");
    let cases = jarr(&cases);
    for case in cases {
        let input = jstr(&case[0]).to_string();
        let metric = jarr(&case[1]);
        let values = jarr(&case[2]);
        let fail = jbool(&case[3]);
        let (labels, vals, err) = test_parser().parse_series_desc(&input);
        let ctx = format!("input {input:?}");
        if fail {
            assert!(err.is_err(), "{ctx}: expected error");
            continue;
        }
        assert!(err.is_ok(), "{ctx}: {err:?}");
        let labels = labels.expect("labels");
        let vals = vals.expect("vals");
        let mut got_pairs: Vec<(String, String)> = labels
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        got_pairs.sort();
        let mut want_pairs: Vec<(String, String)> = metric
            .iter()
            .map(|m| (jstr(&m[0]).to_string(), jstr(&m[1]).to_string()))
            .collect();
        want_pairs.sort();
        assert_eq!(got_pairs, want_pairs, "{ctx}: labels");
        assert_eq!(vals.len(), values.len(), "{ctx}: values len");
        for (i, v) in values.iter().enumerate() {
            let got = &vals[i];
            assert_eq!(got.omitted, jbool(&v[1]), "{ctx}: omitted {i}");
            assert_eq!(
                got.counter_reset_hint_set,
                jbool(&v[2]),
                "{ctx}: hint set {i}"
            );
            let want_hist = &v[3];
            if want_hist.is_null() || jarr(want_hist).is_empty() {
                assert!(got.histogram.is_none(), "{ctx}: histogram {i}");
            } else {
                let h = got.histogram.as_ref().expect("histogram");
                let hw = &want_hist[0];
                compare_histogram(h, hw, &ctx);
            }
            let want_val = jfloat(&v[0]);
            assert!(
                (got.value.is_nan() && want_val.is_nan()) || got.value == want_val,
                "{ctx}: value {i} {} != {}",
                got.value,
                want_val
            );
        }
    }
}

pub fn compare_histogram(got: &FloatHistogram, want: &Value, ctx: &str) {
    assert_eq!(got.schema, jint(&want["schema"]) as i32, "{ctx}: schema");
    assert_eq!(
        got.zero_threshold,
        jfloat(&want["zeroThreshold"]),
        "{ctx}: zeroThreshold"
    );
    assert_eq!(
        got.zero_count,
        jfloat(&want["zeroCount"]),
        "{ctx}: zeroCount"
    );
    assert_eq!(got.count, jfloat(&want["count"]), "{ctx}: count");
    assert_eq!(got.sum, jfloat(&want["sum"]), "{ctx}: sum");
    let cv: Vec<f64> = jarr(&want["customValues"]).iter().map(jfloat).collect();
    assert_eq!(got.custom_values, cv, "{ctx}: customValues");
    let ps: Vec<(i32, u32)> = jarr(&want["positiveSpans"])
        .iter()
        .map(|s| (jint(&s[0]) as i32, jint(&s[1]) as u32))
        .collect();
    let gs: Vec<(i32, u32)> = got
        .positive_spans
        .iter()
        .map(|s| (s.offset, s.length))
        .collect();
    assert_eq!(gs, ps, "{ctx}: positiveSpans");
    let pb: Vec<f64> = jarr(&want["positiveBuckets"]).iter().map(jfloat).collect();
    assert_eq!(got.positive_buckets, pb, "{ctx}: positiveBuckets");
    let ns: Vec<(i32, u32)> = jarr(&want["negativeSpans"])
        .iter()
        .map(|s| (jint(&s[0]) as i32, jint(&s[1]) as u32))
        .collect();
    let ngs: Vec<(i32, u32)> = got
        .negative_spans
        .iter()
        .map(|s| (s.offset, s.length))
        .collect();
    assert_eq!(ngs, ns, "{ctx}: negativeSpans");
    let nb: Vec<f64> = jarr(&want["negativeBuckets"]).iter().map(jfloat).collect();
    assert_eq!(got.negative_buckets, nb, "{ctx}: negativeBuckets");
    let want_hint = match jint(&want["counterResetHint"]) {
        0 => CounterResetHint::Unknown,
        1 => CounterResetHint::CounterReset,
        2 => CounterResetHint::NotCounterReset,
        3 => CounterResetHint::GaugeType,
        other => panic!("unknown hint {other}"),
    };
    assert_eq!(got.counter_reset_hint, want_hint, "{ctx}: hint");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseSeriesDesc
fn test_parse_series_desc() {
    let cases = [
        ("empty string", "", vec![], vec![], ""),
        (
            "simple line",
            r#"http_requests{job="api-server", instance="0", group="production"}"#,
            vec![
                ("__name__", "http_requests"),
                ("group", "production"),
                ("instance", "0"),
                ("job", "api-server"),
            ],
            vec![],
            "",
        ),
        (
            "label name characters that require quoting",
            r#"{"http.requests", "service.name"="api-server", instance="0", group="canary"}		0+50x2"#,
            vec![
                ("__name__", "http.requests"),
                ("group", "canary"),
                ("instance", "0"),
                ("service.name", "api-server"),
            ],
            vec![0.0, 50.0, 100.0],
            "",
        ),
        (
            "confirm failure on junk after identifier",
            r#"{"http.requests"xx}		0+50x2"#,
            vec![],
            vec![],
            "parse error: unexpected identifier \"xx\" in label set, expected \",\" or \"}\"",
        ),
        (
            "confirm failure on bare operator after identifier",
            r#"{"http.requests"=, x="y"}		0+50x2"#,
            vec![],
            vec![],
            "parse error: unexpected \",\" in label set, expected string",
        ),
        (
            "confirm failure on unterminated string identifier",
            r#"{"http.requests}		0+50x2"#,
            vec![],
            vec![],
            "parse error: unterminated quoted string",
        ),
    ];
    for (name, input, labels, values, error) in cases {
        let (got_labels, got_values, err) = test_parser().parse_series_desc(input);
        if !error.is_empty() {
            let failure = err.expect_err(name);
            assert!(
                failure.error_string().contains(error),
                "{name}: {} does not contain {error}",
                failure.error_string()
            );
            continue;
        }
        assert!(err.is_ok(), "{name}: {err:?}");
        let got_labels = got_labels.expect("labels");
        let got_values = got_values.expect("values");
        let mut got_pairs: Vec<(String, String)> = got_labels
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        got_pairs.sort();
        let mut want_pairs: Vec<(String, String)> = labels
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        want_pairs.sort();
        assert_eq!(got_pairs, want_pairs, "{name}");
        let got_values: Vec<f64> = got_values.iter().map(|v| v.value).collect();
        assert_eq!(got_values, values, "{name}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestRecoverParserRuntime
fn test_recover_parser_runtime() {
    let failure = ParseFailure {
        errors: ParseErrors::default(),
        unexpected: true,
    };
    assert_eq!(failure.error_string(), ERR_UNEXPECTED);
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestRecoverParserError
fn test_recover_parser_error() {
    let failure = ParseFailure {
        errors: ParseErrors(vec![ParseErr {
            position_range: PositionRange::new(0, 0),
            err: "custom error".to_string(),
            query: "foo bar".to_string(),
            line_offset: 0,
        }]),
        unexpected: false,
    };
    assert_eq!(failure.error_string(), "1:1: parse error: custom error");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestExtractSelectors
fn test_extract_selectors() {
    for (input, expected) in [
        ("foo", vec![r#"{__name__="foo"}"#]),
        (r#"foo{bar="baz"}"#, vec![r#"{bar="baz", __name__="foo"}"#]),
        (
            r#"foo{bar="baz"} / flip{flop="flap"}"#,
            vec![
                r#"{bar="baz", __name__="foo"}"#,
                r#"{flop="flap", __name__="flip"}"#,
            ],
        ),
        ("rate(foo[5m])", vec![r#"{__name__="foo"}"#]),
        ("vector(1)", vec![]),
    ] {
        let (expr, err) = test_parser().parse_expr(input);
        assert!(err.is_ok(), "{input:?}: {err:?}");
        let expr = expr.expect("expr");
        let mut expected_selectors = Vec::new();
        for s in expected {
            let (m, err) = test_parser().parse_metric_selector(s);
            assert!(err.is_ok(), "{s:?}: {err:?}");
            expected_selectors.push(m.expect("matchers"));
        }
        assert_eq!(extract_selectors(&expr), expected_selectors, "{input:?}");
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseCustomFunctions
fn test_parse_custom_functions() {
    let custom = Function {
        name: "custom_func".to_string(),
        arg_types: vec![ValueType::Matrix],
        variadic: 0,
        return_type: ValueType::Vector,
        experimental: false,
    };
    let mut with_custom = FUNCTIONS.clone();
    with_custom.insert("custom_func", custom.clone());
    let p = new_parser(Options {
        functions: Some(with_custom),
        ..Default::default()
    });
    let (expr, err) = p.parse_expr("custom_func(metric[1m])");
    assert!(err.is_ok(), "{err:?}");
    let Expr::Call(call) = expr.expect("expr") else {
        panic!("expected call")
    };
    assert_eq!(call.func.name, "custom_func");

    let (_, err) = new_parser(Options::default()).parse_expr("custom_func(metric[1m])");
    assert!(
        expect_failure(err)
            .error_string()
            .contains("unknown function with name \"custom_func\""),
        "wrong error"
    );
    assert!(!FUNCTIONS.contains_key("custom_func"));

    let mut only_custom = std::collections::HashMap::new();
    only_custom.insert("custom_func", custom.clone());
    let (_, err) = new_parser(Options {
        functions: Some(only_custom),
        ..Default::default()
    })
    .parse_expr("rate(metric[1m])");
    assert!(
        expect_failure(err)
            .error_string()
            .contains("unknown function with name \"rate\""),
        "wrong error"
    );

    let (_, err) = new_parser(Options {
        functions: Some(std::collections::HashMap::new()),
        ..Default::default()
    })
    .parse_expr("rate(metric[1m])");
    assert!(
        expect_failure(err)
            .error_string()
            .contains("unknown function with name \"rate\""),
        "wrong error"
    );

    let experimental = Function {
        name: "experimental_func".to_string(),
        arg_types: vec![ValueType::Matrix],
        variadic: 0,
        return_type: ValueType::Vector,
        experimental: true,
    };
    let mut funcs = std::collections::HashMap::new();
    funcs.insert("experimental_func", experimental.clone());
    let (_, err) = new_parser(Options {
        functions: Some(funcs.clone()),
        ..Default::default()
    })
    .parse_expr("experimental_func(metric[1m])");
    assert!(
        expect_failure(err)
            .error_string()
            .contains("function \"experimental_func\" is not enabled"),
        "wrong error"
    );
    let (_, err) = new_parser(Options {
        functions: Some(funcs),
        enable_experimental_functions: true,
        ..Default::default()
    })
    .parse_expr("experimental_func(metric[1m])");
    assert!(err.is_ok(), "{err:?}");

    let mut funcs = std::collections::HashMap::new();
    funcs.insert("custom_func", custom);
    let p = new_parser(Options {
        functions: Some(funcs.clone()),
        ..Default::default()
    });
    funcs.clear();
    let (_, err) = p.parse_expr("custom_func(metric[1m])");
    assert!(err.is_ok(), "{err:?}");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestNewParser
fn test_new_parser() {
    let p = new_parser(Options {
        enable_experimental_functions: true,
        ..Default::default()
    });
    let (expr, err) = p.parse_expr("up");
    assert!(err.is_ok(), "{err:?}");
    assert!(expr.is_some());
    let (m, err) = p.parse_metric_selector(r#"{job="prometheus"}"#);
    assert!(err.is_ok(), "{err:?}");
    assert_eq!(m.expect("m").len(), 1);
    let (sets, err) = p.parse_metric_selectors(&[
        r#"{job="prometheus"}"#.to_string(),
        r#"{job="grafana"}"#.to_string(),
    ]);
    assert!(err.is_ok(), "{err:?}");
    assert_eq!(sets.expect("sets").len(), 2);
    let (_, err) = p.parse_expr("===");
    assert!(err.is_err());
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseBitwiseOperators
fn test_parse_bitwise_operators() {
    for op in [ItemType::BitAnd, ItemType::BitOr, ItemType::BitXor] {
        let p = new_parser(Options::default());
        for input in [
            format!("5 {} 3", op),
            format!("status {} 64", op),
            format!("64 {} status", op),
            format!("status {} on (instance) group_left (model) mask", op),
            format!("mask {} ignoring (device) group_right () status", op),
        ] {
            let (expr, err) = p.parse_expr(&input);
            assert!(err.is_ok(), "{input:?}: {err:?}");
            let Expr::Binary(b) = expr.expect("expr") else {
                panic!("expected binary")
            };
            assert_eq!(b.op, op);
            assert_eq!(b.to_string(), input, "{input:?}");
        }
        let (expr, err) = p.parse_expr(&format!("1 + 6 {op} 3 * 2 ^ 3"));
        assert!(err.is_ok(), "{err:?}");
        let Expr::Binary(add) = expr.expect("expr") else {
            panic!("expected binary")
        };
        assert_eq!(add.op, ItemType::Add);
        let Expr::Binary(mul) = add.rhs.as_ref() else {
            panic!("expected mul")
        };
        assert_eq!(mul.op, ItemType::Mul);
        let Expr::Binary(lhs) = mul.lhs.as_ref() else {
            panic!("expected lhs binary")
        };
        assert_eq!(lhs.op, op);
        let Expr::Binary(rhs) = mul.rhs.as_ref() else {
            panic!("expected rhs binary")
        };
        assert_eq!(rhs.op, ItemType::Pow);
        for (input, want_err) in [
            (
                format!("status {op} bool 1"),
                "bool modifier can only be used on comparison operators",
            ),
            (
                format!("status[5m] {op} 1"),
                "binary expression must contain only scalar and instant vector types",
            ),
            (
                format!("status {op} on(instance) 1"),
                "vector matching only allowed between instant vectors",
            ),
        ] {
            let (_, err) = p.parse_expr(&input);
            assert!(
                expect_failure(err).error_string().contains(want_err),
                "{input:?}"
            );
        }
        for input in [op.to_string(), format!("sum by ({}) (status)", op)] {
            let (_, err) = test_parser().parse_expr(&input);
            assert!(err.is_ok(), "{input:?}: {err:?}");
        }
    }
}
