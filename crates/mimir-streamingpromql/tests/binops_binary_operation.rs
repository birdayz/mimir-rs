// Upstream: pkg/streamingpromql/operators/binops/binary_operation_test.go::TestBuildMatchers
// Upstream: pkg/streamingpromql/operators/binops/binary_operation_test.go::TestTrimOperatorsRespectMutability

#[allow(dead_code, unused_imports)]
mod binops_common;

use std::sync::Arc;

use binops_common::{labels, metadata, tracker};
use mimir_promql::lex::ItemType;
use mimir_streamingpromql::operators::binops::{
    arithmetic_and_comparison_operation_func, build_matchers as upstream_build_matchers, Hints,
};
use mimir_streamingpromql::types::pool::{get_hpoint_slice, put_hpoint_slice};
use mimir_tsdb::chunkenc::{FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::METRIC_NAME;

fn series(name: &str, count: usize) -> Vec<mimir_streamingpromql::types::SeriesMetadata> {
    let mut out = Vec::new();
    for i in 0..count {
        let container = match i % 3 {
            0 => "querier",
            1 => "query-frontend",
            _ => "store-gateway",
        };
        out.push(mimir_streamingpromql::types::SeriesMetadata {
            labels: mimir_tsdb::labels::Labels::from_pairs([
                (METRIC_NAME, name),
                ("container", container),
                ("pod", &format!("{container}-{i}")),
                ("region", &format!("prod-test-{}", i % 3 + 1)),
            ]),
            drop_name: false,
        });
    }
    out
}

#[test]
fn build_matchers_test() {
    let expected = |names: &[(&str, &str)]| {
        names
            .iter()
            .map(|(name, value)| mimir_streamingpromql::types::Matcher {
                match_type: mimir_tsdb::matcher::MatchType::RegexMatch,
                name: (*name).to_string(),
                value: (*value).to_string(),
            })
            .collect::<Vec<_>>()
    };

    let three = series("http_requests_total", 3);
    assert_eq!(
        expected(&[("container", "querier|query-frontend|store-gateway")]),
        upstream_build_matchers(
            &three,
            Some(&Hints {
                include: vec!["container".into()],
                exclude: vec![]
            })
        )
    );
    assert_eq!(
        expected(&[
            ("container", "querier|query-frontend|store-gateway"),
            ("region", "prod-test-1|prod-test-2|prod-test-3"),
        ]),
        upstream_build_matchers(
            &three,
            Some(&Hints {
                include: vec!["container".into(), "region".into()],
                exclude: vec![],
            })
        )
    );
    assert!(upstream_build_matchers(
        &series("http_requests_total", 128),
        Some(&Hints {
            include: vec!["pod".into()],
            exclude: vec![],
        })
    )
    .is_empty());
    assert_eq!(
        expected(&[("container", "querier|query-frontend|store-gateway")]),
        upstream_build_matchers(
            &series("http_requests_total", 128),
            Some(&Hints {
                include: vec!["pod".into(), "container".into()],
                exclude: vec![],
            })
        )
    );
    assert!(upstream_build_matchers(&three, None).is_empty());
    assert_eq!(
        expected(&[
            ("container", "querier|query-frontend|store-gateway"),
            ("pod", "querier-0|query-frontend-1|store-gateway-2"),
            ("region", "prod-test-1|prod-test-2|prod-test-3"),
        ]),
        upstream_build_matchers(&three, Some(&Hints::default()))
    );
    assert_eq!(
        expected(&[("container", "querier|query-frontend|store-gateway")]),
        upstream_build_matchers(
            &three,
            Some(&Hints {
                include: vec![],
                exclude: vec!["pod".into(), "region".into()],
            })
        )
    );
    assert!(upstream_build_matchers(&[], Some(&Hints::default())).is_empty());
    let many =
        upstream_build_matchers(&series("http_requests_total", 128), Some(&Hints::default()));
    assert_eq!(2, many.len());
    assert_eq!("container", many[0].name);
    assert_eq!("region", many[1].name);
    assert_eq!(
        expected(&[("env", "prod"), ("region", "|us-east"),]),
        upstream_build_matchers(
            &[
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(&[("env", "prod"), ("region", "us-east")]),
                    drop_name: false,
                },
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(&[("env", "prod")]),
                    drop_name: false,
                },
            ],
            Some(&Hints::default())
        )
    );
    assert!(upstream_build_matchers(
        &three,
        Some(&Hints {
            include: vec![],
            exclude: vec!["container".into(), "pod".into(), "region".into()],
        })
    )
    .is_empty());
    assert_eq!(
        expected(&[
            ("entity_type", "Node|Service"),
            ("env", "prod"),
            ("node", "|host-1|host-2"),
            ("service", "|checkout|payments"),
        ]),
        upstream_build_matchers(
            &[
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(&[
                        ("entity_type", "Service"),
                        ("env", "prod"),
                        ("service", "checkout"),
                    ]),
                    drop_name: false,
                },
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(&[
                        ("entity_type", "Service"),
                        ("env", "prod"),
                        ("service", "payments"),
                    ]),
                    drop_name: false,
                },
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(
                        &[("entity_type", "Node"), ("env", "prod"), ("node", "host-1"),]
                    ),
                    drop_name: false,
                },
                mimir_streamingpromql::types::SeriesMetadata {
                    labels: labels(
                        &[("entity_type", "Node"), ("env", "prod"), ("node", "host-2"),]
                    ),
                    drop_name: false,
                },
            ],
            Some(&Hints::default())
        )
    );
    let _ = metadata(&[]);
}

#[test]
fn trim_operators_respect_mutability() {
    let make = || {
        Arc::new(FloatHistogram {
            schema: 0,
            count: 30.0,
            sum: 100.0,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![10.0, 10.0, 10.0],
            ..FloatHistogram::default()
        })
    };
    for (op, upper) in [(ItemType::TrimUpper, true), (ItemType::TrimLower, false)] {
        let f = arithmetic_and_comparison_operation_func(op).expect("trim operator exists");
        let expected = {
            let mut h = (*make()).clone();
            h.trim_buckets(2.0, upper);
            h
        };
        let tracker = tracker();
        let mut emit = |_| {};
        let input = make();
        let original = (*input).clone();
        let (_, result, keep, valid, err) =
            f(0.0, 2.0, Some(&input), None, false, false, &mut emit);
        assert!(err.is_none());
        assert!(keep);
        assert!(valid);
        let result = result.expect("histogram result");
        assert_eq!(expected, *result);
        assert!(!Arc::ptr_eq(&input, &result));
        assert_eq!(original, *input);
        let _ = (
            get_hpoint_slice(0, &tracker),
            put_hpoint_slice(&mut vec![], &tracker),
        );

        let input = make();
        let original = (*input).clone();
        let (_, result, _, _, _) = f(0.0, 2.0, Some(&input), None, true, false, &mut emit);
        let result = result.expect("histogram result");
        assert_eq!(expected, *result);
        assert_eq!(original, *input);
    }
}
