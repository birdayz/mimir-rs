//! Ported from github.com/prometheus/prometheus/promql/parser/prettier_test.go

use mimir_promql::{new_parser, prettify, set_max_characters_per_line, Parser};

fn check_pretty(input: &str, expected: &str) {
    let (expr, err) = new_parser(Default::default()).parse_expr(input);
    assert!(err.is_ok(), "{input:?}: {err:?}");
    set_max_characters_per_line(10);
    assert_eq!(prettify(&expr.expect("expr")), expected, "{input:?}");
}

#[test]
fn test_max_characters_per_line_is_thread_local() {
    let (expr, _) = new_parser(Default::default()).parse_expr("sum by(job) (rate(foo[1m]))");
    let expr = expr.expect("expr");
    set_max_characters_per_line(100);
    assert_eq!(prettify(&expr), "sum by (job) (rate(foo[1m]))");
    std::thread::spawn(|| {
        let (expr, _) = new_parser(Default::default()).parse_expr("sum by(job) (rate(foo[1m]))");
        set_max_characters_per_line(10);
        assert_eq!(
            prettify(&expr.expect("expr")),
            "sum by (job) (\n  rate(\n    foo[1m]\n  )\n)"
        );
    })
    .join()
    .expect("thread");
    assert_eq!(prettify(&expr), "sum by (job) (rate(foo[1m]))");
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestAggregateExprPretty
fn test_test_aggregate_expr_pretty() {
    for (input, expected) in [
        ("sum(foo)", "sum(foo)"),
        ("sum by() (task:errors:rate10s{job=\"s\"})", "sum(\n  task:errors:rate10s{job=\"s\"}\n)"),
        ("sum without(job,foo) (task:errors:rate10s{job=\"s\"})", "sum without (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"),
        ("sum(task:errors:rate10s{job=\"s\"}) without(job,foo)", "sum without (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"),
        ("sum by(job,foo) (task:errors:rate10s{job=\"s\"})", "sum by (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"),
        ("sum (task:errors:rate10s{job=\"s\"}) by(job,foo)", "sum by (job, foo) (\n  task:errors:rate10s{job=\"s\"}\n)"),
        ("topk(10, ask:errors:rate10s{job=\"s\"})", "topk(\n  10,\n  ask:errors:rate10s{job=\"s\"}\n)"),
        ("sum by(job,foo) (sum by(job,foo) (task:errors:rate10s{job=\"s\"}))", "sum by (job, foo) (\n  sum by (job, foo) (\n    task:errors:rate10s{job=\"s\"}\n  )\n)"),
        ("sum by(job,foo) (sum by(job,foo) (sum by(job,foo) (task:errors:rate10s{job=\"s\"})))", "sum by (job, foo) (\n  sum by (job, foo) (\n    sum by (job, foo) (\n      task:errors:rate10s{job=\"s\"}\n    )\n  )\n)"),
        ("sum by(job,foo)\n(sum by(job,foo) (task:errors:rate10s{job=\"s\"}))", "sum by (job, foo) (\n  sum by (job, foo) (\n    task:errors:rate10s{job=\"s\"}\n  )\n)"),
        ("sum by(job,foo)\n(sum(task:errors:rate10s{job=\"s\"}) without(job,foo))", "sum by (job, foo) (\n  sum without (job, foo) (\n    task:errors:rate10s{job=\"s\"}\n  )\n)"),
        ("sum by(job,foo) # Comment 1.\n(sum by(job,foo) ( # Comment 2.\ntask:errors:rate10s{job=\"s\"}))", "sum by (job, foo) (\n  sum by (job, foo) (\n    task:errors:rate10s{job=\"s\"}\n  )\n)"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestBinaryExprPretty
fn test_test_binary_expr_pretty() {
    for (input, expected) in [
        ("a+b", "a + b"),
        ("a == bool 1", "  a\n== bool\n  1"),
        ("a + ignoring(job) b", "  a\n+ ignoring (job)\n  b"),
        ("foo_1 + foo_2", "  foo_1\n+\n  foo_2"),
        ("Inf ^ foo_1", "  (+Inf)\n^\n  foo_1"),
        ("foo_1 + foo_2 + foo_3", "    foo_1\n  +\n    foo_2\n+\n  foo_3"),
        ("foo + baar + foo_3", "  foo + baar\n+\n  foo_3"),
        ("foo_1 + foo_2 + foo_3 + foo_4", "      foo_1\n    +\n      foo_2\n  +\n    foo_3\n+\n  foo_4"),
        ("foo_1 + ignoring(foo) foo_2 + ignoring(job) group_left foo_3 + on(instance) group_right foo_4", "      foo_1\n    + ignoring (foo)\n      foo_2\n  + ignoring (job) group_left ()\n    foo_3\n+ on (instance) group_right ()\n  foo_4"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestCallExprPretty
fn test_test_call_expr_pretty() {
    for (input, expected) in [
        ("rate(foo[1m])", "rate(\n  foo[1m]\n)"),
        ("sum_over_time(foo[1m])", "sum_over_time(\n  foo[1m]\n)"),
        ("rate(long_vector_selector[10m:1m] @ start() offset 1m)", "rate(\n  long_vector_selector[10m:1m] @ start() offset 1m\n)"),
        ("histogram_quantile(0.9, rate(foo[1m]))", "histogram_quantile(\n  0.9,\n  rate(\n    foo[1m]\n  )\n)"),
        ("max_over_time(rate(demo_api_request_duration_seconds_count[1m])[1m:] @ start() offset 1m)", "max_over_time(\n  rate(\n    demo_api_request_duration_seconds_count[1m]\n  )[1m:] @ start() offset 1m\n)"),
        ("label_replace(up{job=\"api-server\",service=\"a:c\"}, \"foo\", \"$1\", \"service\", \"(.*):.*\")", "label_replace(\n  up{job=\"api-server\",service=\"a:c\"},\n  \"foo\",\n  \"$1\",\n  \"service\",\n  \"(.*):.*\"\n)"),
        ("label_replace(label_replace(up{job=\"api-server\",service=\"a:c\"}, \"foo\", \"$1\", \"service\", \"(.*):.*\"), \"foo\", \"$1\", \"service\", \"(.*):.*\")", "label_replace(\n  label_replace(\n    up{job=\"api-server\",service=\"a:c\"},\n    \"foo\",\n    \"$1\",\n    \"service\",\n    \"(.*):.*\"\n  ),\n  \"foo\",\n  \"$1\",\n  \"service\",\n  \"(.*):.*\"\n)"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestParenExprPretty
fn test_test_paren_expr_pretty() {
    for (input, expected) in [
        ("(foo)", "(foo)"),
        ("(_foo_long_)", "(\n  _foo_long_\n)"),
        ("((foo_long))", "(\n  (foo_long)\n)"),
        ("((_foo_long_))", "(\n  (\n    _foo_long_\n  )\n)"),
        ("(((foo_long)))", "(\n  (\n    (foo_long)\n  )\n)"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestStepInvariantExpr
fn test_test_step_invariant_expr() {
    for (input, expected) in [
        ("a @ 1", "a @ 1.000"),
        ("a @ start()", "a @ start()"),
        ("vector_selector @ start()", "vector_selector @ start()"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestUnaryPretty
fn test_test_unary_pretty() {
    for (input, expected) in [
        ("-1", "-1"),
        ("-vector_selector", "-vector_selector"),
        ("(-vector_selector)", "(\n  -vector_selector\n)"),
        ("-histogram_quantile(0.9,rate(foo[1m]))", "-histogram_quantile(\n  0.9,\n  rate(\n    foo[1m]\n  )\n)"),
        ("-histogram_quantile(0.99, sum by (le) (rate(foo[1m])))", "-histogram_quantile(\n  0.99,\n  sum by (le) (\n    rate(\n      foo[1m]\n    )\n  )\n)"),
        ("-histogram_quantile(0.9, -rate(foo[1m] @ start()))", "-histogram_quantile(\n  0.9,\n  -rate(\n    foo[1m] @ start()\n  )\n)"),
        ("(-histogram_quantile(0.9, -rate(foo[1m] @ start())))", "(\n  -histogram_quantile(\n    0.9,\n    -rate(\n      foo[1m] @ start()\n    )\n  )\n)"),
    ] {
        check_pretty(input, expected);
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/prettier_test.go::TestDurationExprPretty
fn test_test_duration_expr_pretty() {
    for (input, expected) in [
        ("rate(foo[2*1h])", "rate(\n  foo[2 * 1h]\n)"),
        ("rate(foo[2*1h])", "rate(\n  foo[2 * 1h]\n)"),
        ("rate(foo[-5m+35m])", "rate(\n  foo[-5m + 35m]\n)"),
    ] {
        check_pretty(input, expected);
    }
}
