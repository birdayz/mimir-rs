//! Ported upstream tests for `pkg/frontend/querymiddleware/model_extra.go`.

use mimir_proto::queryrangepb::{
    clone_headers, decode_cached_http_response, encode_cached_http_response,
    new_empty_prometheus_response, CachedHTTPHeader, PrometheusHeader, RawHttpResponse,
};

// Upstream: pkg/frontend/querymiddleware/model_extra.go::NewEmptyPrometheusResponse (custom helper coverage)
#[test]
fn upstream_querymiddleware_custom_new_empty_prometheus_response() {
    let response = new_empty_prometheus_response();
    assert_eq!(response.status, "success");
    let data = response.data.unwrap();
    assert_eq!(data.result_type, "matrix");
    assert!(data.result.is_empty());
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestEncodeAndDecodeCachedHTTPResponse
#[test]
fn upstream_querymiddleware_test_encode_and_decode_cached_http_response() {
    let cases = [
        (
            "HTTP response with 1 header value per name",
            RawHttpResponse {
                status_code: 200,
                headers: vec![
                    CachedHTTPHeader {
                        name: "first".to_string(),
                        value: "1".to_string(),
                    },
                    CachedHTTPHeader {
                        name: "second".to_string(),
                        value: "2".to_string(),
                    },
                ],
                body: b"hello world".to_vec(),
            },
        ),
        (
            "HTTP response with multiple header values per name",
            RawHttpResponse {
                status_code: 200,
                headers: vec![
                    CachedHTTPHeader {
                        name: "first".to_string(),
                        value: "1a".to_string(),
                    },
                    CachedHTTPHeader {
                        name: "first".to_string(),
                        value: "1b".to_string(),
                    },
                    CachedHTTPHeader {
                        name: "second".to_string(),
                        value: "2a".to_string(),
                    },
                    CachedHTTPHeader {
                        name: "second".to_string(),
                        value: "2b".to_string(),
                    },
                ],
                body: b"hello world".to_vec(),
            },
        ),
    ];

    for (name, response) in cases {
        let cached = encode_cached_http_response("test-cache-key", &response);
        assert_eq!(cached.cache_key, "test-cache-key", "case {name}");
        let decoded = decode_cached_http_response(&cached);
        assert_eq!(decoded, response, "case {name}");
        assert_eq!(decoded.body, b"hello world", "case {name}");
        assert_eq!(decoded.status_code, response.status_code, "case {name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/model_extra_test.go::TestMetricQueryRequestCloneHeaders
#[test]
fn upstream_querymiddleware_test_metric_query_request_clone_headers() {
    let original = vec![
        PrometheusHeader {
            name: "X-Test-Header".to_string(),
            values: vec!["test-value".to_string()],
        },
        PrometheusHeader {
            name: "Content-Type".to_string(),
            values: vec!["application/x-www-form-urlencoded".to_string()],
        },
    ];
    let cloned = clone_headers(&original);
    assert_eq!(cloned, original);
    for (original, cloned) in original.iter().zip(cloned.iter()) {
        assert_eq!(original.name, cloned.name);
        assert_eq!(original.values, cloned.values);
        assert_ne!(
            original.values.as_ptr(),
            cloned.values.as_ptr(),
            "cloned values must not share backing storage"
        );
    }
}
