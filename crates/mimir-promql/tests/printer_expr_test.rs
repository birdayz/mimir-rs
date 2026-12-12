//! Ported from github.com/prometheus/prometheus/promql/parser/printer_test.go

use mimir_promql::{new_parser, Options, Parser};

fn check_string(input: &str, out: &str) {
    let parser = new_parser(Options {
        enable_binop_fill_modifiers: true,
        ..Default::default()
    });
    let (expr, err) = parser.parse_expr(input);
    assert!(err.is_ok(), "{input:?}: {err:?}");
    let expected = if out.is_empty() { input } else { out };
    assert_eq!(expected, expr.expect("expr").to_string(), "{input:?}");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/printer_test.go::TestExprString
fn test_expr_string() {
    for (input, out) in [
        (
            "sum by() (task:errors:rate10s{job=\"s\"})",
            "sum(task:errors:rate10s{job=\"s\"})",
        ),
        (
            "sum by(code) (task:errors:rate10s{job=\"s\"})",
            "sum by (code) (task:errors:rate10s{job=\"s\"})",
        ),
        (
            "sum without() (task:errors:rate10s{job=\"s\"})",
            "sum without () (task:errors:rate10s{job=\"s\"})",
        ),
        (
            "sum without(instance) (task:errors:rate10s{job=\"s\"})",
            "sum without (instance) (task:errors:rate10s{job=\"s\"})",
        ),
        (
            "sum by(\"foo.bar\") (task:errors:rate10s{job=\"s\"})",
            "sum by (\"foo.bar\") (task:errors:rate10s{job=\"s\"})",
        ),
        (
            "sum without(\"foo.bar\") (task:errors:rate10s{job=\"s\"})",
            "sum without (\"foo.bar\") (task:errors:rate10s{job=\"s\"})",
        ),
        ("topk(5, task:errors:rate10s{job=\"s\"})", ""),
        (
            "count_values(\"value\", task:errors:rate10s{job=\"s\"})",
            "",
        ),
        ("a - on() c", "a - on () c"),
        ("a - on(b) c", "a - on (b) c"),
        ("a - on(b) group_left(x) c", "a - on (b) group_left (x) c"),
        (
            "a - on(b) group_left(x, y) c",
            "a - on (b) group_left (x, y) c",
        ),
        ("a - on(b) group_left c", "a - on (b) group_left () c"),
        ("a - on(b) group_left() (c)", "a - on (b) group_left () (c)"),
        ("a - ignoring(b) c", "a - ignoring (b) c"),
        ("a - ignoring() c", "a - c"),
        (
            "a - ignoring() group_left(__metric__) c",
            "a - ignoring () group_left (__metric__) c",
        ),
        (
            "a - ignoring() group_left c",
            "a - ignoring () group_left () c",
        ),
        ("Inf ^ 2", "(+Inf) ^ 2"),
        ("-Inf ^ 2", "-(+Inf) ^ 2"),
        ("Inf ^ 2 ^ 3", "(+Inf) ^ 2 ^ 3"),
        ("(Inf) ^ 2", "(+Inf) ^ 2"),
        ("(+Inf) ^ 2", ""),
        ("(+inf) ^ 2", "(+Inf) ^ 2"),
        ("(-Inf) ^ 2", ""),
        ("((Inf)) ^ 2", "((+Inf)) ^ 2"),
        ("-(Inf) ^ 2", "-(+Inf) ^ 2"),
        ("2 ^ -Inf", ""),
        ("+Inf * 2", ""),
        ("(-2) ^ 2", ""),
        ("a + fill(-23) b", "a + fill (-23) b"),
        ("a + fill_left(-23) b", "a + fill_left (-23) b"),
        ("a + fill_right(42) b", "a + fill_right (42) b"),
        (
            "a + fill_left(-23) fill_right(42) b",
            "a + fill_left (-23) fill_right (42) b",
        ),
        ("a + fill_left(5) fill_right(5) b", "a + fill (5) b"),
        (
            "a + on(b) group_left fill(-23) c",
            "a + on (b) group_left () fill (-23) c",
        ),
        ("up > bool 0", ""),
        ("a offset 1m", ""),
        ("a offset -7m", ""),
        ("a{c=\"d\"}[5m] offset 1m", ""),
        ("a[5m] offset 1m", ""),
        ("a[12m] offset -3m", ""),
        ("a[1h:5m] offset 1m", ""),
        ("a anchored", ""),
        ("a[5m] anchored", ""),
        ("a{b=\"c\"}[5m] anchored", ""),
        ("a{b=\"c\"}[5m] anchored offset 1m", ""),
        ("a{b=\"c\"}[5m] anchored @ start() offset 1m", ""),
        ("a smoothed", ""),
        ("a[5m] smoothed", ""),
        ("a{b=\"c\"}[5m] smoothed", ""),
        ("a{b=\"c\"}[5m] smoothed offset 1m", ""),
        ("a{b=\"c\"}[5m] smoothed @ start() offset 1m", ""),
        ("{__name__=\"a\"}", ""),
        ("a{b!=\"c\"}[1m]", ""),
        ("a{b=~\"c\"}[1m]", ""),
        ("a{b!~\"c\"}[1m]", ""),
        ("a @ 10", "a @ 10.000"),
        ("a[1m] @ 10", "a[1m] @ 10.000"),
        ("a @ start()", ""),
        ("a @ end()", ""),
        ("a[1m] @ start()", ""),
        ("a[1m] @ end()", ""),
        ("{__name__=\"\",a=\"x\"}", ""),
        ("{\"a.b\"=\"c\"}", "{\"a.b\"=\"c\"}"),
        ("{\"0\"=\"1\"}", ""),
        ("{\"_0\"=\"1\"}", "{_0=\"1\"}"),
        ("{\"\"=\"0\"}", ""),
        ("{``=\"0\"}", "{\"\"=\"0\"}"),
        ("1048576", "1048576"),
        ("foo[step()]", ""),
        ("foo[-step()]", ""),
        ("foo[(step())]", ""),
        ("foo[-(step())]", ""),
        ("foo offset step()", ""),
        ("foo offset -step()", ""),
        ("foo offset (step())", ""),
        ("foo offset -(step())", ""),
        ("foo offset +(5)", "foo offset (5)"),
        ("foo offset -(5)", ""),
        ("foo offset (5)", ""),
        ("foo offset (5m)", ""),
        ("foo[(5s)]", ""),
        ("foo[(5m):(1m)]", ""),
        ("foo offset (1s1ms)", ""),
        ("foo offset (-1s1ms)", ""),
        ("foo[(1s3ms)]", ""),
        ("foo offset (11574d1h46m40s5ms)", ""),
        (
            "foo offset +min_of(10s, 20s)",
            "foo offset min_of(10s, 20s)",
        ),
        ("foo offset -min_of(10s, 20s)", ""),
        (
            "foo offset -min_of(10s, +max_of(step() ^ 2, 2))",
            "foo offset -min_of(10s, max_of(step() ^ 2, 2))",
        ),
        (
            "foo[200-min_of(-step()^+step(),1)]",
            "foo[200 - min_of(-step() ^ step(), 1)]",
        ),
        (
            "foo[200 - min_of(step() + 10s, -max_of(step() ^ 2, 3))]",
            "",
        ),
        ("foo[range()]", ""),
        ("foo[-range()]", ""),
        ("foo offset range()", ""),
        ("foo offset -range()", ""),
        ("foo[max_of(range(), 5s)]", ""),
        ("predict_linear(foo[1h], 3000)", ""),
        ("sum by(\"üüü\") (foo)", "sum by (\"üüü\") (foo)"),
        ("sum without(\"äää\") (foo)", "sum without (\"äää\") (foo)"),
        (
            "count by(\"ööö\", job) (foo)",
            "count by (\"ööö\", job) (foo)",
        ),
    ] {
        check_string(input, out);
    }
}
