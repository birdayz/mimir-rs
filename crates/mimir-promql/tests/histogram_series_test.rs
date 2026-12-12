//! Ported from github.com/prometheus/prometheus/promql/parser/parse_test.go

use mimir_promql::parse::{CounterResetHint, FloatHistogram, Span};
use mimir_promql::{new_parser, Options, Parser, SequenceValue};

fn test_parser() -> mimir_promql::PromQLParser {
    new_parser(Options::default())
}

fn span(offset: i32, length: u32) -> Span {
    Span { offset, length }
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

fn empty() -> FloatHistogram {
    FloatHistogram::default()
}

fn count_sum(sum: f64) -> FloatHistogram {
    hist(
        0,
        sum,
        0.0,
        0.0,
        0.0,
        &[],
        Vec::new(),
        &[],
        Vec::new(),
        CounterResetHint::Unknown,
    )
}

fn three_buckets(offset: i32) -> FloatHistogram {
    hist(
        1,
        0.0,
        0.0,
        0.0,
        0.0,
        &[5.0, 10.0, 7.0],
        vec![span(offset, 3)],
        &[],
        Vec::new(),
        CounterResetHint::Unknown,
    )
}

#[test]
// Upstream: github.com/prometheus/prometheus/promql/parser/parse_test.go::TestParseHistogramSeries
fn test_parse_histogram_series() {
    let all = hist(
        1,
        0.3,
        3.1,
        7.1,
        0.05,
        &[5.1, 10.0, 7.0],
        vec![span(3, 3)],
        &[4.1, 5.0],
        vec![span(5, 2)],
        CounterResetHint::GaugeType,
    );
    let spaced = hist(
        1,
        0.3,
        3.0,
        7.0,
        5.0,
        &[5.0, 10.0, 7.0],
        vec![span(-3, 3)],
        &[4.0, 5.0],
        vec![span(5, 2)],
        CounterResetHint::GaugeType,
    );
    let negative = hist(
        1,
        -0.3,
        -3.1,
        -7.1,
        0.05,
        &[-5.1, -10.0, -7.0],
        vec![span(-3, 3)],
        &[-4.1, -5.0],
        vec![span(-5, 2)],
        CounterResetHint::GaugeType,
    );
    let static_hist = three_buckets(0);
    let inc = hist(
        1,
        0.0,
        0.0,
        0.0,
        0.0,
        &[1.0, 2.0, 3.0],
        vec![span(0, 3)],
        &[],
        Vec::new(),
        CounterResetHint::Unknown,
    );
    let cases: Vec<(&str, &str, Vec<FloatHistogram>)> = vec![
        ("empty histogram", "{} {{}}", vec![empty()]),
        ("empty histogram with space", "{} {{ }}", vec![empty()]),
        (
            "all properties used",
            "{} {{schema:1 sum:0.3 count:3.1 z_bucket:7.1 z_bucket_w:0.05 buckets:[5.1 10 7] offset:3 n_buckets:[4.1 5] n_offset:5 counter_reset_hint:gauge}}",
            vec![all],
        ),
        (
            "all properties used - with spaces",
            "{} {{schema:1  sum:0.3  count:3  z_bucket:7 z_bucket_w:5 buckets:[5 10  7  ] offset:-3  n_buckets:[4 5]  n_offset:5  counter_reset_hint:gauge  }}",
            vec![spaced],
        ),
        (
            "all properties used, with negative values where supported",
            "{} {{schema:1 sum:-0.3 count:-3.1 z_bucket:-7.1 z_bucket_w:0.05 buckets:[-5.1 -10 -7] offset:-3 n_buckets:[-4.1 -5] n_offset:-5 counter_reset_hint:gauge}}",
            vec![negative],
        ),
        (
            "static series",
            "{} {{buckets:[5 10 7] schema:1}}x2",
            vec![static_hist.clone(), static_hist.clone(), static_hist.clone()],
        ),
        (
            "static series - x0",
            "{} {{buckets:[5 10 7] schema:1}}x0",
            vec![static_hist.clone()],
        ),
        (
            "2 histograms stated explicitly",
            "{} {{buckets:[5 10 7] schema:1}} {{buckets:[1 2 3] schema:1}}",
            vec![static_hist.clone(), inc.clone()],
        ),
        (
            "series with increment - with different schemas",
            "{} {{buckets:[5] schema:0}}+{{buckets:[1 2] schema:1}}x2",
            vec![
                hist(0, 0.0, 0.0, 0.0, 0.0, &[5.0], vec![span(0, 1)], &[], Vec::new(), CounterResetHint::Unknown),
                hist(0, 0.0, 0.0, 0.0, 0.0, &[6.0, 2.0], vec![span(0, 2)], &[], Vec::new(), CounterResetHint::Unknown),
                hist(0, 0.0, 0.0, 0.0, 0.0, &[7.0, 4.0], vec![span(0, 2)], &[], Vec::new(), CounterResetHint::Unknown),
            ],
        ),
        (
            "series with two different increments",
            "{} {{sum:1}}+{{sum:1}}x2 {{sum:2}}+{{sum:2}}x2",
            vec![count_sum(1.0), count_sum(2.0), count_sum(3.0), count_sum(2.0), count_sum(4.0), count_sum(6.0)],
        ),
        (
            "series with decrement",
            "{} {{buckets:[5 10 7] schema:1}}-{{buckets:[1 2 3] schema:1}}x2",
            vec![
                static_hist.clone(),
                hist(1, 0.0, 0.0, 0.0, 0.0, &[4.0, 8.0, 4.0], vec![span(0, 3)], &[], Vec::new(), CounterResetHint::Unknown),
                hist(1, 0.0, 0.0, 0.0, 0.0, &[3.0, 6.0, 1.0], vec![span(0, 3)], &[], Vec::new(), CounterResetHint::Unknown),
            ],
        ),
        (
            "series with increment - 0x",
            "{} {{buckets:[5 10 7] schema:1}}+{{buckets:[1 2 3] schema:1}}x0",
            vec![static_hist.clone()],
        ),
        (
            "different order",
            "{} {{buckets:[5 10 7] schema:1}}",
            vec![static_hist],
        ),
        (
            "'unknown' counter reset hint value",
            "{} {{counter_reset_hint:unknown}}",
            vec![hist(0, 0.0, 0.0, 0.0, 0.0, &[], Vec::new(), &[], Vec::new(), CounterResetHint::Unknown)],
        ),
        (
            "'reset' counter reset hint value",
            "{} {{counter_reset_hint:reset}}",
            vec![hist(0, 0.0, 0.0, 0.0, 0.0, &[], Vec::new(), &[], Vec::new(), CounterResetHint::CounterReset)],
        ),
        (
            "'not_reset' counter reset hint value",
            "{} {{counter_reset_hint:not_reset}}",
            vec![hist(0, 0.0, 0.0, 0.0, 0.0, &[], Vec::new(), &[], Vec::new(), CounterResetHint::NotCounterReset)],
        ),
        (
            "'gauge' counter reset hint value",
            "{} {{counter_reset_hint:gauge}}",
            vec![hist(0, 0.0, 0.0, 0.0, 0.0, &[], Vec::new(), &[], Vec::new(), CounterResetHint::GaugeType)],
        ),
    ];
    for (name, input, expected) in cases {
        let (_, values, err) = test_parser().parse_series_desc(input);
        assert!(err.is_ok(), "{name}: {err:?}");
        let values: Vec<FloatHistogram> = values
            .expect("values")
            .into_iter()
            .map(|value: SequenceValue| value.histogram.expect("histogram"))
            .collect();
        assert_eq!(values, expected, "{name}");
    }
    check_parse_histogram_series_errors();
}

fn check_parse_histogram_series_errors() {
    let cases = [
        (
            "series with different schemas - second one is smaller",
            "{} {{buckets:[5 10 7] schema:1}}+{{buckets:[1 2 3] schema:0}}x2",
            "1:63: parse error: error combining histograms: cannot merge from schema 0 to 1",
        ),
        (
            "double property",
            "{} {{schema:1 schema:1}}",
            "1:1: parse error: duplicate key \"schema\" in histogram",
        ),
        (
            "unknown property",
            "{} {{foo:1}}",
            "1:6: parse error: bad histogram descriptor found: \"foo\"",
        ),
        (
            "space before :",
            "{} {{schema :1}}",
            "1:6: parse error: missing `:` for histogram descriptor",
        ),
        (
            "space after :",
            "{} {{schema: 1}}",
            "1:13: parse error: unexpected \" \" in series values",
        ),
        (
            "space after [",
            "{} {{buckets:[ 1]}}",
            "1:15: parse error: unexpected \" \" in series values",
        ),
        (
            "space after {{",
            "{} {{ schema:1}}",
            "1:7: parse error: unexpected \"<Item 57372>\" \"schema\" in series values",
        ),
        (
            "invalid counter reset hint value",
            "{} {{counter_reset_hint:foo}}",
            "1:25: parse error: bad histogram descriptor found: \"foo\"",
        ),
    ];
    for (name, input, expected) in cases {
        let (_, _, err) = test_parser().parse_series_desc(input);
        let failure = err.expect_err(name);
        assert_eq!(failure.error_string(), expected, "{name}");
    }
}
