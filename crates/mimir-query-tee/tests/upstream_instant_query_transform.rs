//! Ported from github.com/grafana/mimir/tools/querytee/instant_query_transform_test.go

mod common;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use http::Request;
use mimir_query_tee::transform::add_missing_time_param;

// Upstream: tools/querytee/instant_query_transform_test.go::TestAddMissingTimeParam
#[test]
fn test_add_missing_time_param() {
    let now = || {
        Utc.with_ymd_and_hms(2024, 6, 10, 20, 30, 40)
            .single()
            .unwrap_or_else(Utc::now)
    };
    let logger = common::MockLogger::new();
    #[allow(clippy::type_complexity)]
    let cases: &[(
        &str,
        &str,
        &[(&str, &str)],
        &[(&str, &str)],
        &[(&str, &str)],
        &[(&str, &str)],
    )] = &[
        (
            "GET with time in URL",
            "GET",
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
            &[],
        ),
        (
            "GET without time in URL",
            "GET",
            &[("query", "sum(abc)"), ("timeout", "60s")],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-10T20:30:40Z"),
            ],
            &[],
        ),
        (
            "POST with time in body",
            "POST",
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
        ),
        (
            "POST without time in body",
            "POST",
            &[],
            &[("query", "sum(abc)"), ("timeout", "60s")],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-10T20:30:40Z"),
            ],
        ),
        (
            "POST with time in URL",
            "POST",
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-19T01:23:45Z"),
            ],
            &[],
        ),
        (
            "POST without time in URL",
            "POST",
            &[("query", "sum(abc)"), ("timeout", "60s")],
            &[],
            &[
                ("query", "sum(abc)"),
                ("timeout", "60s"),
                ("time", "2024-06-10T20:30:40Z"),
            ],
            &[],
        ),
        (
            "POST params both, no time",
            "POST",
            &[("query", "sum(abc)")],
            &[("timeout", "60s")],
            &[("query", "sum(abc)")],
            &[("timeout", "60s"), ("time", "2024-06-10T20:30:40Z")],
        ),
        (
            "POST params both, time in URL",
            "POST",
            &[("query", "sum(abc)"), ("time", "2024-06-19T01:23:45Z")],
            &[("timeout", "60s")],
            &[("query", "sum(abc)"), ("time", "2024-06-19T01:23:45Z")],
            &[("timeout", "60s")],
        ),
        (
            "POST params both, time in body",
            "POST",
            &[("query", "sum(abc)")],
            &[("time", "2024-06-19T01:23:45Z"), ("timeout", "60s")],
            &[("query", "sum(abc)")],
            &[("time", "2024-06-19T01:23:45Z"), ("timeout", "60s")],
        ),
    ];
    for &(name, method, url_params, body_params, expected_url, expected_body) in cases {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in url_params {
            serializer.append_pair(k, v);
        }
        let query = serializer.finish();
        let mut body_serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in body_params {
            body_serializer.append_pair(k, v);
        }
        let body = body_serializer.finish();
        let mut builder = Request::builder()
            .method(method)
            .uri(format!("/blah?{query}"));
        let request = if method == "GET" {
            builder
                .body(Bytes::new())
                .unwrap_or_else(|_| Request::new(Bytes::new()))
        } else {
            builder = builder.header("content-type", "application/x-www-form-urlencoded");
            builder = builder.header("content-length", body.len().to_string());
            builder
                .body(Bytes::from(body.clone()))
                .unwrap_or_else(|_| Request::new(Bytes::new()))
        };
        let input_body = if method == "GET" {
            Vec::new()
        } else {
            body.clone().into_bytes()
        };
        let (transformed, transformed_body) =
            add_missing_time_param(request, input_body, logger.as_ref(), now)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
        let mut actual_url: Vec<(String, String)> =
            url::form_urlencoded::parse(transformed.uri().query().unwrap_or("").as_bytes())
                .into_owned()
                .collect();
        let mut expected_url_sorted: Vec<(String, String)> = expected_url
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        actual_url.sort();
        expected_url_sorted.sort();
        assert_eq!(actual_url, expected_url_sorted, "{name}");
        assert_eq!(transformed.method().as_str(), method, "{name}");
        assert_eq!(transformed.uri().path(), "/blah", "{name}");
        if expected_body.is_empty() {
            assert!(transformed_body.is_empty(), "{name}");
        } else {
            let mut actual_body: Vec<(String, String)> =
                url::form_urlencoded::parse(&transformed_body)
                    .into_owned()
                    .collect();
            actual_body.sort();
            let mut expected_body_sorted: Vec<(String, String)> = expected_body
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            expected_body_sorted.sort();
            assert_eq!(actual_body, expected_body_sorted, "{name}");
            assert_eq!(
                transformed
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok()),
                Some(transformed_body.len().to_string()).as_deref(),
                "{name}"
            );
        }
    }
}
