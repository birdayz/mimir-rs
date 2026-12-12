//! Ported from github.com/prometheus/prometheus/promql/parser/parse_test.go

use mimir_promql::parse::{CounterResetHint, FloatHistogram, Span};
use mimir_promql::{new_parser, Options, Parser};

fn test_parser() -> mimir_promql::PromQLParser {
    new_parser(Options::default())
}

fn span(offset: i32, length: u32) -> Span {
    Span { offset, length }
}

fn buckets(values: &[f64], offset: i32) -> (Vec<f64>, Vec<Span>) {
    if values.is_empty() {
        return (Vec::new(), Vec::new());
    }
    (values.to_vec(), vec![span(offset, values.len() as u32)])
}

#[allow(clippy::too_many_arguments)]
fn hist(
    schema: i32,
    sum: f64,
    count: f64,
    zero_count: f64,
    zero_threshold: f64,
    positive_buckets: &[f64],
    positive_spans: Vec<Span>,
    negative_buckets: &[f64],
    negative_spans: Vec<Span>,
    counter_reset_hint: CounterResetHint,
) -> FloatHistogram {
    FloatHistogram {
        schema,
        sum,
        count,
        zero_count,
        zero_threshold,
        positive_buckets: positive_buckets.to_vec(),
        positive_spans,
        negative_buckets: negative_buckets.to_vec(),
        negative_spans,
        custom_values: Vec::new(),
        counter_reset_hint,
    }
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestHistogramTestExpression
fn test_histogram_test_expression() {
    let (pb, ps) = buckets(&[5.1, 10.0, 7.0], -3);
    let (nb, ns) = buckets(&[4.1, 5.0], -5);
    let cases = [
        (
            "single positive and negative span",
            hist(1, -0.3, 3.1, 7.1, 0.05, &pb, ps.clone(), &nb, ns.clone(), CounterResetHint::Unknown),
            "{{schema:1 count:3.1 sum:-0.3 z_bucket:7.1 z_bucket_w:0.05 offset:-3 buckets:[5.1 10 7] n_offset:-5 n_buckets:[4.1 5]}}",
        ),
        (
            "multiple positive and negative spans",
            hist(
                0, 0.0, 0.0, 0.0, 0.0,
                &[5.1, 10.0, 7.0],
                vec![span(-3, 1), span(4, 2)],
                &[4.1, 5.0, 7.0, 8.0, 9.0],
                vec![span(-1, 2), span(2, 3)],
                CounterResetHint::Unknown,
            ),
            "{{offset:-3 buckets:[5.1 0 0 0 0 10 7] n_offset:-1 n_buckets:[4.1 5 0 0 7 8 9]}}",
        ),
        (
            "known counter reset hint",
            hist(1, -0.3, 3.1, 7.1, 0.05, &pb, ps, &nb, ns, CounterResetHint::CounterReset),
            "{{schema:1 count:3.1 sum:-0.3 z_bucket:7.1 z_bucket_w:0.05 counter_reset_hint:reset offset:-3 buckets:[5.1 10 7] n_offset:-5 n_buckets:[4.1 5]}}",
        ),
    ];
    for (name, input, expected) in cases {
        let expression = input.test_expression();
        assert_eq!(expression, expected, "{name}");
        let (_, values, err) = test_parser().parse_series_desc(&format!("{{}} {expression}"));
        assert!(err.is_ok(), "{name}: {err:?}");
        let values = values.expect("values");
        assert_eq!(values.len(), 1, "{name}");
        let canonical = values[0].histogram.as_ref().expect("histogram");
        assert_eq!(canonical.test_expression(), expected, "{name}");
    }
}
