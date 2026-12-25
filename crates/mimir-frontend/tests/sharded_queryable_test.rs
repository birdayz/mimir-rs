//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/sharded_queryable_test.go.

use std::sync::Arc;

use mimir_frontend::querymiddleware::astmapper::embedded::{
    EmbeddedQuery, JsonCodec, EMBEDDED_QUERIES_LABEL_NAME, EMBEDDED_QUERIES_METRIC_NAME,
};
use mimir_frontend::querymiddleware::roundtrip::{
    Context, MetricsQueryHandler, MetricsQueryRequest, Response,
};
use mimir_frontend::querymiddleware::sharded_queryable::{
    new_series_set_from_embedded_queries_results, response_to_samples, ResponseHeadersTracker,
    ShardedQuerier, ShardedQueryable, STALE_NAN_BITS,
};
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{
    PrometheusData, PrometheusHeader, PrometheusResponse, SampleStream,
};

fn parsed(query: &str) -> mimir_promql::Expr {
    mimir_frontend::querymiddleware::parse_query(query).expect("parse")
}

fn embedded_query(query: &str) -> String {
    JsonCodec::encode(&[EmbeddedQuery::new(parsed(query), None)]).expect("encode")
}

fn handler_returning(response: PrometheusResponse) -> Arc<dyn MetricsQueryHandler> {
    Arc::new(move |_ctx: &Context, _req: &MetricsQueryRequest| {
        Ok(Response::Prometheus(response.clone()))
    })
}

fn querier_with(handler: Arc<dyn MetricsQueryHandler>) -> ShardedQuerier {
    ShardedQueryable::new(MetricsQueryRequest::Range(Default::default()), handler).querier()
}

fn label(name: &str, value: &str) -> LabelAdapter {
    LabelAdapter {
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn stream(labels: Vec<LabelAdapter>, samples: Vec<(f64, i64)>) -> SampleStream {
    SampleStream {
        labels,
        samples: samples
            .into_iter()
            .map(|(value, timestamp_ms)| FloatSample {
                value,
                timestamp_ms,
            })
            .collect(),
        histograms: vec![],
    }
}

fn select_with_embedded(querier: &ShardedQuerier, encoded: &str) -> Vec<SampleStream> {
    let set = querier.select(&[
        ("__name__", EMBEDDED_QUERIES_METRIC_NAME),
        (EMBEDDED_QUERIES_LABEL_NAME, encoded),
    ]);
    assert!(set.err().is_none(), "{:?}", set.err());
    set.series
        .into_iter()
        .map(|series| SampleStream {
            labels: series.labels,
            samples: series.samples,
            histograms: series.histograms,
        })
        .collect()
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select
#[test]
fn test_sharded_querier_select_errors_non_embedded_query() {
    let querier = querier_with(handler_returning(PrometheusResponse::default()));
    let set = querier.select(&[]);
    assert_eq!(
        set.err(),
        Some("shardedQuerier is expecting embedded queries but didn't find any")
    );
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select
#[test]
fn test_sharded_querier_select_replaces_query() {
    let seen = Arc::new(parking_lot::Mutex::new(String::new()));
    let handler: Arc<dyn MetricsQueryHandler> = Arc::new({
        let seen = seen.clone();
        move |_ctx: &Context, req: &MetricsQueryRequest| {
            *seen.lock() = req.get_query();
            Ok(Response::Prometheus(PrometheusResponse {
                status: "success".to_string(),
                data: Some(PrometheusData {
                    result_type: "vector".to_string(),
                    result: vec![],
                }),
                ..Default::default()
            }))
        }
    });
    let querier = querier_with(handler);
    let encoded = embedded_query(r#"http_requests_total{cluster="prod"}"#);
    let set = querier.select(&[
        ("__name__", EMBEDDED_QUERIES_METRIC_NAME),
        (EMBEDDED_QUERIES_LABEL_NAME, &encoded),
    ]);
    assert!(set.err().is_none(), "{:?}", set.err());
    assert_eq!(*seen.lock(), r#"http_requests_total{cluster="prod"}"#);
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select
#[test]
fn test_sharded_querier_select_propagates_response_error() {
    let querier = querier_with(handler_returning(PrometheusResponse {
        error: "SomeErr".to_string(),
        ..Default::default()
    }));
    let encoded = embedded_query(r#"http_requests_total{cluster="prod"}"#);
    let set = querier.select(&[
        ("__name__", EMBEDDED_QUERIES_METRIC_NAME),
        (EMBEDDED_QUERIES_LABEL_NAME, &encoded),
    ]);
    assert_eq!(set.err(), Some("SomeErr"));
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select
#[test]
fn test_sharded_querier_select_returns_series_set() {
    let response = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "vector".to_string(),
            result: vec![
                stream(
                    vec![label("a", "a1"), label("b", "b1")],
                    vec![(1.0, 1), (2.0, 2)],
                ),
                stream(
                    vec![label("a", "a1"), label("b", "b1")],
                    vec![(8.0, 1), (9.0, 2)],
                ),
            ],
        }),
        ..Default::default()
    };
    let querier = querier_with(handler_returning(response));
    let encoded = embedded_query(r#"http_requests_total{cluster="prod"}"#);
    let actual = select_with_embedded(&querier, &encoded);
    assert_eq!(actual.len(), 2);
    assert_eq!(actual[0].labels, vec![label("a", "a1"), label("b", "b1")]);
    assert_eq!(actual[0].samples[0].value, 1.0);
    assert_eq!(actual[0].samples[0].timestamp_ms, 1);
    assert_eq!(actual[1].samples[1].value, 9.0);
    assert_eq!(actual[1].samples[1].timestamp_ms, 2);
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select_ShouldConcurrentlyRunEmbeddedQueries
#[test]
fn test_sharded_querier_select_should_concurrently_run_embedded_queries() {
    let raw_queries = [
        r#"sum(rate(metric{__query_shard__="0_of_3"}[1m]))"#,
        r#"sum(rate(metric{__query_shard__="1_of_3"}[1m]))"#,
        r#"sum(rate(metric{__query_shard__="2_of_3"}[1m]))"#,
    ];
    let queries: Vec<EmbeddedQuery> = raw_queries
        .iter()
        .map(|query| EmbeddedQuery::new(parsed(query), None))
        .collect();
    let encoded = JsonCodec::encode(&queries).expect("encode");
    let barrier = Arc::new(std::sync::Barrier::new(raw_queries.len()));
    let handler: Arc<dyn MetricsQueryHandler> = Arc::new({
        let barrier = barrier.clone();
        move |_ctx: &Context, _req: &MetricsQueryRequest| {
            barrier.wait();
            Ok(Response::Prometheus(PrometheusResponse {
                data: Some(PrometheusData {
                    result_type: "vector".to_string(),
                    result: vec![stream(vec![label("a", "1")], vec![(1.0, 1)])],
                }),
                ..Default::default()
            }))
        }
    });
    let querier = querier_with(handler);
    let set = querier.select(&[
        ("__name__", EMBEDDED_QUERIES_METRIC_NAME),
        (EMBEDDED_QUERIES_LABEL_NAME, &encoded),
    ]);
    assert!(set.err().is_none(), "{:?}", set.err());
    assert_eq!(set.series.len(), 3);
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQueryable_GetResponseHeaders
#[test]
fn test_sharded_queryable_get_response_headers() {
    let queryable = ShardedQueryable::new(
        MetricsQueryRequest::Range(Default::default()),
        Arc::new(|_ctx: &Context, _req: &MetricsQueryRequest| {
            Ok(Response::Prometheus(PrometheusResponse::default()))
        }),
    );
    assert!(queryable.get_response_headers().is_empty());

    let querier = queryable.querier();
    querier.response_headers.merge_headers(&[
        PrometheusHeader {
            name: "content-type".to_string(),
            values: vec!["application/json".to_string()],
        },
        PrometheusHeader {
            name: "cache-control".to_string(),
            values: vec!["no-cache".to_string()],
        },
    ]);
    let mut headers = queryable.get_response_headers();
    headers.sort_by(|a, b| a.name.cmp(&b.name));
    assert_eq!(headers.len(), 2);
    assert_eq!(
        headers
            .iter()
            .find(|header| header.name == "cache-control")
            .map(|header| header.values.clone()),
        Some(vec!["no-cache".to_string()])
    );

    let querier = queryable.querier();
    querier.response_headers.merge_headers(&[
        PrometheusHeader {
            name: "content-type".to_string(),
            values: vec!["application/json".to_string()],
        },
        PrometheusHeader {
            name: "cache-control".to_string(),
            values: vec!["no-store".to_string()],
        },
    ]);
    let headers = queryable.get_response_headers();
    let cache_control = headers
        .iter()
        .find(|header| header.name == "cache-control")
        .expect("cache-control header");
    assert_eq!(cache_control.values, vec!["no-cache", "no-store"]);

    let tracker = ResponseHeadersTracker::new();
    tracker.merge_headers(&[PrometheusHeader {
        name: "x-test".to_string(),
        values: vec!["a".to_string(), "b".to_string()],
    }]);
    tracker.merge_headers(&[PrometheusHeader {
        name: "x-test".to_string(),
        values: vec!["b".to_string(), "c".to_string()],
    }]);
    assert_eq!(
        tracker.get_headers()[0].values,
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestNewSeriesSetFromEmbeddedQueriesResults
#[test]
fn test_new_series_set_from_embedded_queries_results() {
    let stale = f64::from_bits(STALE_NAN_BITS);
    let input = vec![
        stream(vec![label("a", "1")], vec![(1.0, 10), (4.0, 40), (9.0, 90)]),
        stream(vec![label("a", "b")], vec![(2.0, 20), (3.0, 30)]),
    ];
    let cases = [
        (
            "stale markers with step",
            10,
            vec![
                vec![
                    (1.0, 10),
                    (stale, 20),
                    (4.0, 40),
                    (stale, 50),
                    (9.0, 90),
                    (stale, 100),
                ],
                vec![(2.0, 20), (3.0, 30), (stale, 40)],
            ],
        ),
        (
            "no hints",
            0,
            vec![
                vec![(1.0, 10), (4.0, 40), (9.0, 90)],
                vec![(2.0, 20), (3.0, 30)],
            ],
        ),
    ];
    for (name, step, expected) in cases {
        let set = new_series_set_from_embedded_queries_results(std::slice::from_ref(&input), step);
        let actual = set
            .series
            .iter()
            .map(|series| {
                series
                    .samples
                    .iter()
                    .map(|sample| (sample.value, sample.timestamp_ms))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual.len(), expected.len(), "case {name}");
        for (actual_stream, expected_stream) in actual.iter().zip(&expected) {
            assert_eq!(actual_stream.len(), expected_stream.len(), "case {name}");
            for (actual_sample, expected_sample) in actual_stream.iter().zip(expected_stream) {
                assert_eq!(actual_sample.1, expected_sample.1, "case {name}");
                if expected_sample.0.is_nan() {
                    assert!(
                        actual_sample.0.to_bits() == expected_sample.0.to_bits()
                            || actual_sample.0.is_nan(),
                        "case {name}: expected {:?}, got {:?}",
                        expected_sample.0,
                        actual_sample.0
                    );
                } else {
                    assert_eq!(actual_sample.0, expected_sample.0, "case {name}");
                }
            }
        }
    }
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestResponseToSamples
#[test]
fn test_response_to_samples() {
    let response = PrometheusResponse {
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![
                stream(
                    vec![label("a", "a1"), label("b", "b1")],
                    vec![(1.0, 1), (2.0, 2)],
                ),
                stream(
                    vec![label("a", "a1"), label("b", "b1")],
                    vec![(8.0, 1), (9.0, 2)],
                ),
            ],
        }),
        ..Default::default()
    };
    let actual = response_to_samples(&response).expect("samples");
    assert_eq!(actual, response.data.expect("data").result);
    assert_eq!(
        response_to_samples(&PrometheusResponse {
            error: "boom".to_string(),
            ..Default::default()
        })
        .expect_err("error"),
        "boom"
    );
    assert_eq!(
        response_to_samples(&PrometheusResponse::default()).expect_err("nil data"),
        "response data is nil"
    );
}

// Upstream: pkg/frontend/querymiddleware/sharded_queryable_test.go::TestShardedQuerier_Select
#[test]
fn test_sharded_querier_missing_embedded_query() {
    let querier = querier_with(handler_returning(PrometheusResponse::default()));
    let set = querier.select(&[("__name__", EMBEDDED_QUERIES_METRIC_NAME)]);
    assert_eq!(set.err(), Some("missing embedded query"));
}

/// The encoded queries are a label value, which `absent` returns.
#[test]
fn embedded_queries_are_escaped_like_go_json() {
    let encoded = embedded_query("a < 1 > 2 and b{x=\"&\"}");
    assert_eq!(
        encoded,
        r#"{"Concat":[{"Expr":"a \u003c 1 \u003e 2 and b{x=\"\u0026\"}"}]}"#
    );
    let decoded = JsonCodec::decode(&encoded).expect("decode");
    assert_eq!(decoded[0].expr.to_string(), "a < 1 > 2 and b{x=\"&\"}");
}
