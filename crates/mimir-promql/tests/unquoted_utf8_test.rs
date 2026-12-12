//! Ported from github.com/prometheus/prometheus/promql/parser/unquoted_utf8_test.go

use mimir_promql::features::{FeatureRegistry, PROMQL};
use mimir_promql::parse::SequenceValue;
use mimir_promql::{new_parser, Expr, Options, Parser};

fn parser(unquoted_utf8_names: bool) -> mimir_promql::PromQLParser {
    new_parser(Options {
        enable_unquoted_utf8_names: unquoted_utf8_names,
        ..Default::default()
    })
}

fn parse(parser: &mimir_promql::PromQLParser, input: &str) -> Expr {
    let (expr, err) = parser.parse_expr(input);
    assert!(err.is_ok(), "{input:?}: {err:?}");
    expr.unwrap_or_else(|| panic!("{input:?}: no expression"))
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/unquoted_utf8_test.go::TestUnquotedUTF8Names
fn test_unquoted_utf8_names() {
    let enabled = parser(true);
    let disabled = parser(false);
    for name in [
        "Björn",
        "温度",
        "θερμοκρασία",
        "температура",
        "حرارة",
        "𐐀",
        "a𐐀9",
        "http.server.request.duration",
        "foo..bar",
        "foo.",
        "_:温度.total",
        "rate.total",
        "Inf.total",
        "NaN.total",
        "on.total",
        "sum.total",
        "resource.k8s.namespace",
        "target.info",
        "histogram.count",
        "İnf",
        "а",
        "ö",
    ] {
        let expr = parse(&enabled, name);
        let Expr::VectorSelector(vs) = &expr else {
            panic!("{name:?}: expected vector selector, got {expr:?}");
        };
        assert_eq!(vs.name, name, "{name:?}");
        assert_eq!(expr.to_string(), name, "{name:?}");
        let (actual, err) = enabled.parse_metric_selector(name);
        assert!(err.is_ok(), "{name:?}: selector: {err:?}");
        let quoted = format!("{{\"{name}\"}}");
        let (expected, err) = disabled.parse_metric_selector(&quoted);
        assert!(err.is_ok(), "{quoted:?}: selector: {err:?}");
        assert_eq!(actual, expected, "{name:?}");
        let (_, err) = disabled.parse_expr(name);
        assert!(
            err.is_err(),
            "{name:?}: disabled parser unexpectedly succeeded"
        );
        let (reparsed, err) = enabled.parse_expr(&expr.to_string());
        assert!(err.is_ok(), "{name:?}: reparse: {err:?}");
        assert!(reparsed.is_some());
    }

    for input in [
        "foo{service.name=\"api\"}",
        "温度{場所=\"東京\"}",
        "sum by (service.name, équipe) (http.server.requests)",
        "sum without (service.name, équipe) (http.server.requests)",
        "requests_total + on (service.name) group_left (équipe) service_info",
        "requests_total + ignoring (service.name) group_right (équipe) service_info",
        "foo{a..=\"b\", __名=~\"東京.*\"}",
        "rate(http.server.requests[5m])",
        "http.server.requests[5m:1m]",
        "http.server.requests offset 5m",
        "http.server.requests @ 0.5",
        "http.server.requests + .5",
        "Inf.total + Inf",
        "NaN.total or foo",
    ] {
        let expr = parse(&enabled, input);
        let printed = expr.to_string();
        let round_trip = parse(&enabled, &printed);
        assert_eq!(round_trip.to_string(), printed, "{input:?}");
        let (_, err) = disabled.parse_expr(input);
        assert!(
            err.is_err(),
            "{input:?}: disabled parser unexpectedly succeeded"
        );
    }

    for input in [
        ".foo",
        "5foo",
        "foo{.label=\"x\"}",
        "foo{5label=\"x\"}",
        "foo{a:b=\"x\"}",
        "foo😀",
        "foo١",
        "foo²",
        "o\u{0308}",
        "foo·bar",
        "foo\u{200d}bar",
        "foo\u{fffd}",
        "sum by (o\u{0308}) (foo)",
        "foo{é😀=\"x\"}",
        "rate.total(foo)",
        "温度(foo)",
        "on",
        "bool",
        "foo[5m.foo]",
        "my.metric.name{\"my.metric.name\"}",
        "my.metric.name{__name__=\"my.metric.name\"}",
    ] {
        let (_, err) = enabled.parse_expr(input);
        assert!(err.is_err(), "{input:?}: unexpectedly succeeded");
    }
    let (_, err) = enabled.parse_expr_bytes(b"foo\xff");
    assert!(err.is_err(), "invalid UTF-8 name unexpectedly succeeded");

    for input in [
        ".5", "5.", "1.5", "1e3", "0x10", "Inf", "inf", "NaN", "nan", "5m",
    ] {
        let expr = parse(&enabled, input);
        assert!(matches!(expr, Expr::NumberLiteral(_)), "{input:?}");
        let (expected, err) = disabled.parse_expr(input);
        assert!(err.is_ok(), "{input:?}: {err:?}");
        assert_eq!(
            expr.to_string(),
            expected.expect("expr").to_string(),
            "{input:?}"
        );
    }

    for name in [".5", "5", "5foo", ".foo", "Inf", "inf", "NaN", "nan", "5m"] {
        let (_, err) = enabled.parse_metric_selector(name);
        assert!(err.is_err(), "{name:?}: selector unexpectedly succeeded");
        let quoted = format!("{{\"{name}\"}}");
        let (matchers, err) = enabled.parse_metric_selector(&quoted);
        assert!(err.is_ok(), "{quoted:?}: {err:?}");
        let matchers = matchers.expect("matchers");
        assert_eq!(matchers[0].value, name, "{quoted:?}");
    }

    let (metric, err) = enabled.parse_metric("温度{場所=\"東京\"}");
    assert!(err.is_ok(), "metric: {err:?}");
    let metric = metric.expect("metric");
    let mut actual_pairs: Vec<(String, String)> = metric
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    actual_pairs.sort();
    assert_eq!(
        actual_pairs,
        vec![
            ("__name__".to_string(), "温度".to_string()),
            ("場所".to_string(), "東京".to_string()),
        ]
    );

    let (series, values, err) = enabled.parse_series_desc("温度{場所=\"東京\"} 1+1x2");
    assert!(err.is_ok(), "series: {err:?}");
    assert_eq!(series.expect("series"), metric);
    let values = values.expect("values");
    let expected_values = [
        SequenceValue {
            value: 1.0,
            omitted: false,
            histogram: None,
            counter_reset_hint_set: false,
        },
        SequenceValue {
            value: 2.0,
            omitted: false,
            histogram: None,
            counter_reset_hint_set: false,
        },
        SequenceValue {
            value: 3.0,
            omitted: false,
            histogram: None,
            counter_reset_hint_set: false,
        },
    ];
    assert_eq!(values, expected_values);
    assert!(values.iter().all(|v| v.histogram.is_none()));

    for enabled_flag in [false, true] {
        let mut registry = FeatureRegistry::new();
        parser(enabled_flag).register_features(&mut registry);
        assert_eq!(
            registry.get()[PROMQL]["unquoted_utf8_names"],
            enabled_flag,
            "unquoted_utf8_names feature"
        );
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/unquoted_utf8_test.go::TestUnquotedUTF8NamesPrinting
fn test_unquoted_utf8_names_printing() {
    let cases = [
        (
            "foo{\"service.name\"=\"api\"}",
            "foo{\"service.name\"=\"api\"}",
            "foo{service.name=\"api\"}",
        ),
        (
            "sum by (\"service.name\", \"équipe\") (foo)",
            "sum by (\"service.name\", \"équipe\") (foo)",
            "sum by (service.name, équipe) (foo)",
        ),
        (
            "sum without (\"service.name\") (foo)",
            "sum without (\"service.name\") (foo)",
            "sum without (service.name) (foo)",
        ),
        (
            "foo + on (\"service.name\") group_left (\"équipe\") bar",
            "foo + on (\"service.name\") group_left (\"équipe\") bar",
            "foo + on (service.name) group_left (équipe) bar",
        ),
        (
            "foo + ignoring (\"service.name\") group_right (\"équipe\") bar",
            "foo + ignoring (\"service.name\") group_right (\"équipe\") bar",
            "foo + ignoring (service.name) group_right (équipe) bar",
        ),
        (
            "foo{\".name\"=\"x\", \"ö\"=\"y\", \"😀\"=\"z\"}",
            "foo{\".name\"=\"x\",\"ö\"=\"y\",\"😀\"=\"z\"}",
            "foo{\".name\"=\"x\",\"ö\"=\"y\",\"😀\"=\"z\"}",
        ),
        (
            "sum by (a:b) (foo)",
            "sum by (\"a:b\") (foo)",
            "sum by (\"a:b\") (foo)",
        ),
        (
            "foo + on (a:b) bar",
            "foo + on (\"a:b\") bar",
            "foo + on (\"a:b\") bar",
        ),
        (
            "foo:bar{job=\"api\"}",
            "foo:bar{job=\"api\"}",
            "foo:bar{job=\"api\"}",
        ),
    ];
    for enabled in [false, true] {
        let parser = parser(enabled);
        for (input, conservative, unquoted) in cases {
            let expected = if enabled { unquoted } else { conservative };
            let expr = parse(&parser, input);
            assert_eq!(expr.to_string(), expected, "{enabled}: {input:?}");
            let round_trip = parse(&parser, &expr.to_string());
            assert_eq!(round_trip.to_string(), expected, "{enabled}: {input:?}");
        }
    }
}
