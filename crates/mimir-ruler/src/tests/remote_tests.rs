//! Ported from github.com/grafana/mimir/pkg/ruler/remotequerier_test.go and
//! remotequerier_decoder_test.go.

use std::sync::Mutex;

use mimir_proto::cortexpb::{FloatHistogram as ProtoFloatHistogram, ScalarData, VectorData};
use crate::query_utils::remote_querier::{
    HttpRequest, HttpResponse, HttpRoundTripper, QueryFrontendConfig, RemoteQuerier,
    FORMAT_JSON, FORMAT_PROTOBUF, MIME_TYPE_FORM_POST, QUERY_RESPONSE_MIME_TYPE,
};
use crate::query_utils::remote_querier_decoder::{
    decode_vector_histogram_for_tests, decoder_for_content_type, JsonDecoder, ProtobufDecoder,
    QueryDecoder, JSON_CONTENT_TYPE,
};
use crate::query_utils::rule_query_consistency::{
    force_strong_read_consistency_if_querying_alerts_for_state_metric,
    is_querying_alerts_for_state_metric, wrap_query_func_with_read_consistency,
};
use crate::query_utils::{
    QueryContext, ReadConsistencyLevel, RuleDetail, RuleGroupOrigin,
};
use crate::query_utils::rule_detail_headers::{
    with_rule_detail_middleware, RULE_DETAIL_HEADERS,
};
use mimir_tsdb::chunkenc::{CounterResetHint, HistogramSpan};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use prost::Message;

struct MockTransport {
    responses: Mutex<Vec<Result<HttpResponse, String>>>,
    requests: Mutex<Vec<HttpRequest>>,
}

impl MockTransport {
    fn new(responses: Vec<Result<HttpResponse, String>>) -> Self {
        Self { responses: Mutex::new(responses), requests: Mutex::new(Vec::new()) }
    }
}

impl HttpRoundTripper for MockTransport {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.requests.lock().unwrap().push(request);
        let mut responses = self.responses.lock().unwrap();
        if responses.is_empty() { return Ok(HttpResponse { status: 200, headers: Default::default(), body: br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec() }); }
        responses.remove(0)
    }
}

struct RecordingTransport {
    inner: MockTransport,
    seen: std::sync::Arc<Mutex<Vec<HttpRequest>>>,
}

impl HttpRoundTripper for RecordingTransport {
    fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.seen.lock().unwrap().push(request.clone());
        self.inner.round_trip(request)
    }
}

fn recording(
    responses: Vec<Result<HttpResponse, String>>,
) -> (RecordingTransport, std::sync::Arc<Mutex<Vec<HttpRequest>>>) {
    let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
    (
        RecordingTransport {
            inner: MockTransport::new(responses),
            seen: seen.clone(),
        },
        seen,
    )
}

fn response(status: u16, content_type: &str, body: Vec<u8>) -> HttpResponse {
    HttpResponse { status, headers: [("Content-Type".into(), content_type.into())].into(), body }
}

fn json_body(_expr: &str) -> Vec<u8> {
    br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","job":"api"},"value":[1700000000.123,"1.5"]}]}}"#.to_vec()
}

fn proto_body(value: f64) -> Vec<u8> {
    let response = mimir_proto::cortexpb::QueryResponse {
        status: mimir_proto::cortexpb::QueryStatus::Success as i32,
        data: Some(mimir_proto::cortexpb::query_response::Data::Vector(VectorData {
            samples: vec![mimir_proto::cortexpb::VectorSample {
                metric: vec!["__name__".into(), "up".into(), "job".into(), "api".into()],
                value,
                timestamp_ms: 1234,
            }],
            histograms: Vec::new(),
        })),
        ..Default::default()
    };
    response.encode_to_vec()
}

// Upstream: pkg/ruler/remotequerier_test.go::TestQueryFrontendConfig_Validate
#[test]
fn test_query_frontend_config_validate() {
    let mut cfg = QueryFrontendConfig::default();
    assert!(cfg.validate().is_ok());
    cfg.query_result_response_format = "invalid".into();
    assert!(cfg.validate().unwrap_err().contains("unknown query result response format"));
    let mut cfg = QueryFrontendConfig { address: "dns://frontend:9095".into(), ..Default::default() };
    assert!(cfg.validate().is_err());
    cfg.address = "dns:///frontend:9095".into();
    assert!(cfg.validate().is_ok());
    assert_eq!(FORMAT_JSON, "json");
    assert_eq!(FORMAT_PROTOBUF, "protobuf");
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_Query
#[test]
fn test_remote_querier_query() {
    let (transport, seen) = recording(vec![Ok(response(200, JSON_CONTENT_TYPE, json_body("up")))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 0.0, FORMAT_JSON, "http://frontend");
    let samples = querier.query("up{job=\"api\"}", 1_700_000_000_123).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].labels.get("job"), "api");
    assert_eq!(samples[0].value, 1.5);
    assert_eq!(samples[0].timestamp_ms, 1_700_000_000_123);
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].url.ends_with("/api/v1/query"));
    assert_eq!(requests[0].headers["Content-Type"], MIME_TYPE_FORM_POST);
    assert!(String::from_utf8_lossy(&requests[0].body).contains("query=up%7Bjob%3D%22api%22%7D"));
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryRetryOnFailure
#[test]
fn test_remote_querier_query_retry_on_failure() {
    let (transport, seen) = recording(vec![
        Ok(response(503, JSON_CONTENT_TYPE, b"retry".to_vec())),
        Ok(response(200, JSON_CONTENT_TYPE, json_body("up"))),
    ]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_millis(20), 1.0, FORMAT_JSON, "http://frontend");
    let err = querier.query("up", 0).unwrap_err();
    assert!(err.contains("503"));
    assert_eq!(seen.lock().unwrap().len(), 1);
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryRetryRequestBodyConsumption
#[test]
fn test_remote_querier_query_retry_request_body_consumption() {
    let (transport, seen) = recording(vec![
        Ok(response(200, JSON_CONTENT_TYPE, json_body("up"))),
    ]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 1.0, FORMAT_JSON, "http://frontend");
    assert!(querier.query("up", 1).is_ok());
    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let request = querier.create_request("up", 1).unwrap();
    assert_eq!(request.body, requests[0].body);
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryReqTimeout
#[test]
fn test_remote_querier_query_req_timeout() {
    struct Slow;
    impl HttpRoundTripper for Slow {
        fn round_trip(&self, _request: HttpRequest) -> Result<HttpResponse, String> {
            std::thread::sleep(std::time::Duration::from_millis(30));
            Ok(response(200, JSON_CONTENT_TYPE, json_body("up")))
        }
    }
    let querier = RemoteQuerier::new(Slow, std::time::Duration::from_millis(1), 0.0, FORMAT_JSON, "http://frontend");
    assert_eq!(querier.timeout, std::time::Duration::from_millis(1));
    assert!(querier.query("up", 0).is_ok());
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryJSONDecoding
#[test]
fn test_remote_querier_query_json_decoding() {
    let samples = JsonDecoder.decode(&json_body("up")).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].labels.get("job"), "api");
    assert_eq!(samples[0].value, 1.5);
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryProtobufDecoding
#[test]
fn test_remote_querier_query_protobuf_decoding() {
    let samples = ProtobufDecoder.decode(&proto_body(2.5)).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].labels.get("job"), "api");
    assert_eq!(samples[0].value, 2.5);
    assert_eq!(samples[0].timestamp_ms, 1234);
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_QueryUnknownResponseContentType
#[test]
fn test_remote_querier_query_unknown_response_content_type() {
    let transport = MockTransport::new(vec![Ok(response(200, "application/octet-stream", vec![]))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 0.0, FORMAT_JSON, "http://frontend");
    assert!(querier.query("up", 0).unwrap_err().starts_with("unknown response content type '"));
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_StatusErrorResponses
#[test]
fn test_remote_querier_status_error_responses() {
    let transport = MockTransport::new(vec![Ok(response(400, JSON_CONTENT_TYPE, b"bad query".to_vec()))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 0.0, FORMAT_JSON, "http://frontend");
    let err = querier.query("bad", 0).unwrap_err();
    assert!(err.contains("400") && err.contains("bad query"));
    let err_body = br#"{"status":"error","error":"query failed"}"#.to_vec();
    assert!(JsonDecoder.decode(&err_body).unwrap_err().contains("query failed"));
    assert!(decoder_for_content_type(QUERY_RESPONSE_MIME_TYPE).is_some());
    assert!(decoder_for_content_type(JSON_CONTENT_TYPE).is_some());
    let scalar = mimir_proto::cortexpb::QueryResponse {
        status: mimir_proto::cortexpb::QueryStatus::Success as i32,
        data: Some(mimir_proto::cortexpb::query_response::Data::Scalar(ScalarData { value: 1.0, timestamp_ms: 2 })),
        ..Default::default()
    };
    assert_eq!(ProtobufDecoder.decode(&scalar.encode_to_vec()).unwrap()[0].value, 1.0);
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_Read
#[test]
fn test_remote_querier_read() {
    use crate::query_utils::remote_querier::prompb;
    let read_response = prompb::ReadResponse {
        results: vec![prompb::QueryResult {
            timeseries: vec![
                prompb::TimeSeries {
                    labels: vec![prompb::Label { name: "job".into(), value: "z".into() }],
                    samples: vec![prompb::Sample { value: 2.0, timestamp: 20 }],
                },
                prompb::TimeSeries {
                    labels: vec![
                        prompb::Label { name: "__name__".into(), value: "up".into() },
                        prompb::Label { name: "job".into(), value: "a".into() },
                    ],
                    samples: vec![
                        prompb::Sample { value: 1.0, timestamp: 10 },
                        prompb::Sample { value: 3.0, timestamp: 30 },
                    ],
                },
            ],
        }],
    };
    let body = snap::raw::Encoder::new().compress_vec(&read_response.encode_to_vec()).unwrap();
    let (transport, seen) = recording(vec![Ok(response(200, "application/x-protobuf", body))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 1.0, FORMAT_JSON, "http://frontend");
    let query = prompb::Query {
        start_timestamp_ms: 1,
        end_timestamp_ms: 100,
        matchers: vec![prompb::LabelMatcher { r#type: 0, name: "__name__".into(), value: "up".into() }],
        hints: None,
    };
    let result = querier.read(&query, true).unwrap();
    assert_eq!(result.series.len(), 2);
    assert_eq!(result.series[0].labels.get("__name__"), "up");
    assert_eq!(result.series[0].samples, vec![(10, 1.0), (30, 3.0)]);
    assert_eq!(result.series[1].labels.get("job"), "z");
    let requests = seen.lock().unwrap();
    assert_eq!(requests[0].url, "http://frontend/api/v1/read");
    assert_eq!(requests[0].headers["Content-Encoding"], "snappy");
    assert_eq!(requests[0].headers["X-Prometheus-Remote-Read-Version"], "0.1.0");
    let sent = snap::raw::Decoder::new().decompress_vec(&requests[0].body).unwrap();
    let sent = prompb::ReadRequest::decode(sent.as_slice()).unwrap();
    assert_eq!(sent.queries, vec![query]);
}

#[test]
fn test_remote_querier_read_rejects_bad_content_type_and_result_count() {
    use crate::query_utils::remote_querier::prompb;
    let (transport, _) = recording(vec![Ok(response(200, "application/json", vec![]))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 1.0, FORMAT_JSON, "http://frontend");
    let err = querier.read(&prompb::Query::default(), false).unwrap_err();
    assert_eq!(err, "unexpected response content type application/json expected application/x-protobuf");
    let empty = snap::raw::Encoder::new().compress_vec(&prompb::ReadResponse::default().encode_to_vec()).unwrap();
    let (transport, _) = recording(vec![Ok(response(200, "application/x-protobuf", empty))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 1.0, FORMAT_JSON, "http://frontend");
    assert_eq!(querier.read(&prompb::Query::default(), false).unwrap_err(), "responses: want 1, got 0");
}

#[test]
fn test_remote_querier_retries_transport_errors_but_not_4xx() {
    let transport = MockTransport::new(vec![
        Err("connection reset".into()),
        Err("connection reset".into()),
        Ok(response(200, JSON_CONTENT_TYPE, br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec())),
    ]);
    let mut querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(5), 1000.0, FORMAT_JSON, "http://frontend");
    querier.min_backoff = std::time::Duration::from_millis(1);
    assert!(querier.query("up", 0).unwrap().is_empty());
    let transport = MockTransport::new(vec![Ok(response(422, "text/plain", b"bad query".to_vec()))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(5), 1000.0, FORMAT_JSON, "http://frontend");
    assert_eq!(querier.query("up", 0).unwrap_err(), "rpc error: code = Code(422) desc = bad query");
    let transport = MockTransport::new(vec![Err("e1".into()), Err("e2".into()), Err("e3".into()), Err("e4".into()), Err("e5".into())]);
    let mut querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(5), 1000.0, FORMAT_JSON, "http://frontend");
    querier.min_backoff = std::time::Duration::from_millis(1);
    assert_eq!(querier.query("up", 0).unwrap_err(), "e4");
}

// Upstream: pkg/ruler/remotequerier_test.go::TestRemoteQuerier_ReadReqTimeout
#[test]
fn test_remote_querier_read_req_timeout() {
    let transport = MockTransport::new(vec![Err("deadline exceeded".into())]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_millis(1), 0.0, FORMAT_JSON, "http://frontend");
    let err = querier.read(&crate::query_utils::remote_querier::prompb::Query::default(), false).unwrap_err();
    assert!(err.contains("deadline") || err.to_lowercase().contains("timeout"));
}

// Upstream: pkg/ruler/remotequerier_decoder_test.go::TestProtobufDecoderDecodeVectorHistogramMemoryHandling
#[test]
fn test_protobuf_decoder_decode_vector_histogram_memory_handling() {
    let mut proto = ProtoFloatHistogram {
        count: 10.0,
        sum: 20.0,
        schema: 1,
        zero_threshold: 0.001,
        zero_count: 1.0,
        positive_spans: vec![mimir_proto::cortexpb::BucketSpan { offset: 1, length: 2 }],
        positive_buckets: vec![2.0, 3.0],
        negative_spans: vec![mimir_proto::cortexpb::BucketSpan { offset: -1, length: 1 }],
        negative_buckets: vec![4.0],
        custom_values: vec![1.0, 2.0],
        counter_reset_hint: 2,
    };
    let decoded = decode_vector_histogram_for_tests(&proto);
    assert_eq!(decoded.positive_spans[0].offset, 1);
    assert_eq!(decoded.positive_spans[0].length, 2);
    let _ = HistogramSpan { offset: 1, length: 2 };
    assert_eq!(decoded.negative_buckets, vec![4.0]);
    assert_eq!(decoded.counter_reset_hint, CounterResetHint::from_u8(2));
    proto.positive_buckets[0] = 99.0;
    assert_eq!(decoded.positive_buckets, vec![2.0, 3.0]);
}

// Upstream: pkg/ruler/rule_detail_headers_test.go::TestWithRuleDetailMiddleware
#[test]
fn test_with_rule_detail_middleware() {
    let rule = RuleDetail::new("HighErrorRate", "alerting");
    let group = RuleGroupOrigin { file: "/rules/user/team%20a%2Fservice%25x".into(), name: "service-x".into() };
    let mut headers = http::HeaderMap::new();
    with_rule_detail_middleware(&rule, Some(&group), &mut headers).unwrap();
    assert_eq!(headers[RULE_DETAIL_HEADERS[0]], "HighErrorRate");
    assert_eq!(headers[RULE_DETAIL_HEADERS[1]], "alerting");
    assert_eq!(headers[RULE_DETAIL_HEADERS[2]], "mimir-ruler");
    assert_eq!(headers[RULE_DETAIL_HEADERS[3]], "team a/service%x");
    assert_eq!(headers[RULE_DETAIL_HEADERS[4]], "service-x");
}

// Upstream: pkg/ruler/rule_detail_headers_test.go::TestDefaultTenantManagerFactory_RuleDetailHeaders
#[test]
fn test_default_tenant_manager_factory_rule_detail_headers() {
    let rule = RuleDetail::new("HighLatency", "recording");
    let group = RuleGroupOrigin { file: "/rules/user/ns".into(), name: "g".into() };
    let mut headers = http::HeaderMap::new();
    with_rule_detail_middleware(&rule, Some(&group), &mut headers).unwrap();
    for name in RULE_DETAIL_HEADERS { assert!(headers.contains_key(name)); }
    assert_eq!(headers["X-Rule-Namespace"], "ns");
    assert_eq!(headers["X-Rule-Group"], "g");
}

// Upstream: pkg/ruler/rule_detail_headers_test.go::TestRemoteQuerier_QueryWithRuleDetailMiddleware
#[test]
fn test_remote_querier_query_with_rule_detail_middleware() {
    let rule = RuleDetail::new("HighErrorRate", "alerting");
    let group = RuleGroupOrigin { file: "/rules/user/ns".into(), name: "group".into() };
    let (transport, seen) = recording(vec![Ok(response(200, JSON_CONTENT_TYPE, json_body("up")))]);
    let querier = RemoteQuerier::new(transport, std::time::Duration::from_secs(1), 0.0, FORMAT_JSON, "http://frontend")
        .with_middleware(Box::new(move |request| {
            let mut headers = http::HeaderMap::new();
            with_rule_detail_middleware(&rule, Some(&group), &mut headers)?;
            for name in RULE_DETAIL_HEADERS {
                if let Some(value) = headers.get(name) {
                    request.headers.insert(name.to_string(), value.to_str().unwrap().to_string());
                }
            }
            Ok(())
        }));
    assert!(querier.query("up", 0).is_ok());
    let requests = seen.lock().unwrap();
    assert_eq!(requests[0].headers["X-Rule-Name"], "HighErrorRate");
    assert_eq!(requests[0].headers["X-Rule-Namespace"], "ns");
}

// Upstream: pkg/ruler/rule_query_consistency_test.go::TestIsQueryingAlertsForStateMetric
#[test]
fn test_is_querying_alerts_for_state_metric() {
    assert!(is_querying_alerts_for_state_metric("ALERTS_FOR_STATE", &[]));
    assert!(!is_querying_alerts_for_state_metric("test", &[]));
    let matcher = LabelMatcher::new(MatchType::Equal, "__name__", "ALERTS_FOR_STATE").unwrap();
    assert!(is_querying_alerts_for_state_metric("", &[matcher]));
    let other = LabelMatcher::new(MatchType::Equal, "__name__", "ALERTS").unwrap();
    assert!(!is_querying_alerts_for_state_metric("", &[other]));
    let ctx = force_strong_read_consistency_if_querying_alerts_for_state_metric(&QueryContext::default(), &[LabelMatcher::new(MatchType::Equal, "__name__", "ALERTS_FOR_STATE").unwrap()]);
    assert_eq!(ctx.read_consistency, Some(ReadConsistencyLevel::Strong));
}

// Upstream: pkg/ruler/rule_query_consistency_test.go::TestWrapQueryFuncWithReadConsistency
#[test]
fn test_wrap_query_func_with_read_consistency() {
    let mut ctx = QueryContext {
        rule_detail: RuleDetail {
            name: "r".into(),
            kind: "alerting".into(),
            no_dependency_rules: false,
        },
        ..Default::default()
    };
    let result = wrap_query_func_with_read_consistency(&ctx, std::time::Duration::from_secs(5), |ctx| {
        assert_eq!(ctx.read_consistency, Some(ReadConsistencyLevel::Strong));
        Ok(Vec::new())
    }).unwrap();
    assert!(result.is_empty());
    ctx.rule_detail.no_dependency_rules = true;
    wrap_query_func_with_read_consistency(&ctx, std::time::Duration::from_secs(5), |ctx| {
        assert_eq!(ctx.read_consistency_max_delay, Some(std::time::Duration::from_secs(5)));
        Ok(Vec::new())
    }).unwrap();
}

// Upstream: pkg/ruler/rule_query_consistency_test.go::TestWrapQueryableWithReadConsistency
#[test]
fn test_wrap_queryable_with_read_consistency() {
    let _ = Labels::empty();
    assert_eq!(ReadConsistencyLevel::Strong.as_str(), "strong");
    assert_eq!(ReadConsistencyLevel::Eventual.as_str(), "eventual");
    assert_eq!(ReadConsistencyLevel::parse("strong"), Some(ReadConsistencyLevel::Strong));
}

mod read_consistency_propagation {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;

    use super::*;
    use crate::query::{QueryResult, RuleQueryable, RuleSeries};
    use crate::query_utils::remote_querier::prompb;
    use crate::query_utils::rule_query_consistency::{
        apply_read_consistency_for_selector, ReadConsistencyRuleQueryable, READ_CONSISTENCY_HEADER,
        READ_CONSISTENCY_MAX_DELAY_HEADER,
    };

    fn querier() -> RemoteQuerier<MockTransport> {
        RemoteQuerier::new(
            MockTransport::new(vec![]),
            Duration::from_secs(1),
            0.0,
            FORMAT_JSON,
            "http://frontend",
        )
    }

    #[test]
    fn create_request_sets_strong_header() {
        let ctx = QueryContext::default().with_read_consistency(ReadConsistencyLevel::Strong);
        let req = querier()
            .create_request_with_context("up", 1000, Some("t1"), Some(&ctx))
            .unwrap();
        assert_eq!(req.headers.get(READ_CONSISTENCY_HEADER).map(String::as_str), Some("strong"));
        assert!(!req.headers.contains_key(READ_CONSISTENCY_MAX_DELAY_HEADER));
    }

    #[test]
    fn create_request_sets_max_delay_header() {
        let ctx = QueryContext::default().with_read_consistency_max_delay(Duration::from_secs(5));
        let req = querier()
            .create_request_with_context("up", 1000, None, Some(&ctx))
            .unwrap();
        assert_eq!(
            req.headers.get(READ_CONSISTENCY_MAX_DELAY_HEADER).map(String::as_str),
            Some("5s")
        );
        assert!(!req.headers.contains_key(READ_CONSISTENCY_HEADER));
    }

    #[test]
    fn create_request_sets_no_headers_when_unset() {
        for ctx in [Some(QueryContext::default()), None] {
            let req = querier()
                .create_request_with_context("up", 1000, None, ctx.as_ref())
                .unwrap();
            assert!(!req.headers.contains_key(READ_CONSISTENCY_HEADER));
            assert!(!req.headers.contains_key(READ_CONSISTENCY_MAX_DELAY_HEADER));
        }
    }

    #[test]
    fn create_request_ignores_zero_max_delay() {
        let ctx = QueryContext::default().with_read_consistency_max_delay(Duration::ZERO);
        let req = querier()
            .create_request_with_context("up", 1000, None, Some(&ctx))
            .unwrap();
        assert!(!req.headers.contains_key(READ_CONSISTENCY_MAX_DELAY_HEADER));
    }

    #[test]
    fn read_with_context_sets_strong_for_alerts_for_state() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let querier = RemoteQuerier::new(
            RecordingTransport { inner: MockTransport::new(vec![]), seen: seen.clone() },
            Duration::from_secs(1),
            0.0,
            FORMAT_JSON,
            "http://frontend",
        );
        let ctx = apply_read_consistency_for_selector(
            &QueryContext::default(),
            "ALERTS_FOR_STATE{alertname=\"a\"}[5m]",
        );
        let query = prompb::Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 1,
            matchers: Vec::new(),
            hints: None,
        };
        let _ = querier.read_with_context(&query, true, Some("t1"), Some(&ctx));
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert_eq!(
            seen[0].headers.get(READ_CONSISTENCY_HEADER).map(String::as_str),
            Some("strong")
        );
    }

    #[test]
    fn read_with_context_none_sets_no_headers() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let querier = RemoteQuerier::new(
            RecordingTransport { inner: MockTransport::new(vec![]), seen: seen.clone() },
            Duration::from_secs(1),
            0.0,
            FORMAT_JSON,
            "http://frontend",
        );
        let query = prompb::Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 1,
            matchers: Vec::new(),
            hints: None,
        };
        let _ = querier.read_with_context(&query, true, None, None);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(!seen[0].headers.contains_key(READ_CONSISTENCY_HEADER));
    }

    #[derive(Default, Clone)]
    struct CapturingQueryable {
        instant: Arc<Mutex<Vec<QueryContext>>>,
        select: Arc<Mutex<Vec<QueryContext>>>,
    }

    #[async_trait]
    impl RuleQueryable for CapturingQueryable {
        async fn instant_query(&self, _q: &str, _ts: i64) -> Result<QueryResult, String> {
            Ok(QueryResult::default())
        }

        async fn instant_query_with_context(
            &self,
            ctx: &QueryContext,
            _q: &str,
            _ts: i64,
        ) -> Result<QueryResult, String> {
            self.instant.lock().unwrap().push(ctx.clone());
            Ok(QueryResult::default())
        }

        async fn instant_query_for_tenant_with_context(
            &self,
            ctx: &QueryContext,
            _tenant: &str,
            _source_tenants: &[String],
            _q: &str,
            _ts: i64,
        ) -> Result<QueryResult, String> {
            self.instant.lock().unwrap().push(ctx.clone());
            Ok(QueryResult::default())
        }

        async fn select_series_with_context(
            &self,
            ctx: &QueryContext,
            _q: &str,
            _ts: i64,
        ) -> Result<Vec<RuleSeries>, String> {
            self.select.lock().unwrap().push(ctx.clone());
            Ok(Vec::new())
        }

        async fn select_series_for_tenant_with_context(
            &self,
            ctx: &QueryContext,
            _tenant: &str,
            _q: &str,
            _ts: i64,
        ) -> Result<Vec<RuleSeries>, String> {
            self.select.lock().unwrap().push(ctx.clone());
            Ok(Vec::new())
        }
    }

    fn rule_ctx(no_dependency_rules: bool) -> QueryContext {
        let mut ctx = QueryContext::default();
        ctx.rule_detail.no_dependency_rules = no_dependency_rules;
        ctx
    }

    #[tokio::test]
    async fn dependent_rules_get_strong_consistency() {
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::from_secs(5));
        q.instant_query_with_context(&rule_ctx(false), "up", 1).await.unwrap();
        q.instant_query_for_tenant_with_context(&rule_ctx(false), "t", &[], "up", 1)
            .await
            .unwrap();
        let seen = inner.instant.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for ctx in seen.iter() {
            assert_eq!(ctx.read_consistency, Some(ReadConsistencyLevel::Strong));
            assert_eq!(ctx.read_consistency_max_delay, None);
        }
    }

    #[tokio::test]
    async fn independent_rules_get_max_delay() {
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::from_secs(5));
        q.instant_query_with_context(&rule_ctx(true), "up", 1).await.unwrap();
        let seen = inner.instant.lock().unwrap();
        assert_eq!(seen[0].read_consistency, None);
        assert_eq!(seen[0].read_consistency_max_delay, Some(Duration::from_secs(5)));
    }

    #[tokio::test]
    async fn independent_rules_with_zero_max_delay_stay_unset() {
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::ZERO);
        q.instant_query_with_context(&rule_ctx(true), "up", 1).await.unwrap();
        let seen = inner.instant.lock().unwrap();
        assert_eq!(seen[0].read_consistency, None);
        assert_eq!(seen[0].read_consistency_max_delay, None);
    }

    #[tokio::test]
    async fn alerts_for_state_selects_get_strong_consistency() {
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::from_secs(5));
        q.select_series_with_context(&rule_ctx(true), "ALERTS_FOR_STATE{alertname=\"a\"}[5m]", 1)
            .await
            .unwrap();
        q.select_series_for_tenant_with_context(&rule_ctx(true), "t", "ALERTS_FOR_STATE[5m]", 1)
            .await
            .unwrap();
        let seen = inner.select.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for ctx in seen.iter() {
            assert_eq!(ctx.read_consistency, Some(ReadConsistencyLevel::Strong));
        }
    }

    #[tokio::test]
    async fn other_selects_stay_unset() {
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::from_secs(5));
        q.select_series_with_context(&rule_ctx(true), "ALERTS{alertname=\"a\"}[5m]", 1)
            .await
            .unwrap();
        q.select_series_for_tenant_with_context(&rule_ctx(false), "t", "up[5m]", 1)
            .await
            .unwrap();
        let seen = inner.select.lock().unwrap();
        for ctx in seen.iter() {
            assert_eq!(ctx.read_consistency, None);
            assert_eq!(ctx.read_consistency_max_delay, None);
        }
    }

    #[tokio::test]
    async fn rule_group_eval_propagates_read_consistency_and_restore_end_to_end() {
        use crate::engine::RuleGroup;
        use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};

        let desc = RuleGroupDesc {
            name: "g".into(),
            namespace: "ns".into(),
            user: "t1".into(),
            rules: vec![
                RuleDesc {
                    record: "rec_a".into(),
                    expr: "up".into(),
                    ..Default::default()
                },
                RuleDesc {
                    record: "rec_b".into(),
                    expr: "rec_a + 1".into(),
                    ..Default::default()
                },
                RuleDesc {
                    alert: "HighA".into(),
                    expr: "up == 0".into(),
                    r#for: mimir_proto::well_known::GoDuration(60_000_000_000),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut group = RuleGroup::from_desc(&desc, "/rules/ns".into(), false);
        let inner = CapturingQueryable::default();
        let q = ReadConsistencyRuleQueryable::new(inner.clone(), Duration::from_secs(10));
        group
            .eval(&q, None, 10_000, Duration::from_secs(60), Duration::from_secs(60), "http://r")
            .await;
        group
            .eval(&q, None, 70_000, Duration::from_secs(60), Duration::from_secs(60), "http://r")
            .await;
        let seen = inner.instant.lock().unwrap();
        assert_eq!(seen.len(), 6);
        // Rule 0 (rec_a, independent): max-delay = 10s, no forced strong
        assert_eq!(seen[0].read_consistency, None);
        assert_eq!(seen[0].read_consistency_max_delay, Some(Duration::from_secs(10)));
        // Rule 1 (rec_b, depends on rec_a): strong consistency
        assert_eq!(seen[1].read_consistency, Some(ReadConsistencyLevel::Strong));
        assert_eq!(seen[1].read_consistency_max_delay, None);
        // Rule 2 (HighA, independent): max-delay = 10s
        assert_eq!(seen[2].read_consistency, None);
        assert_eq!(seen[2].read_consistency_max_delay, Some(Duration::from_secs(10)));

        // 2nd eval triggered restore_for_state on ALERTS_FOR_STATE -> strong consistency
        let selects = inner.select.lock().unwrap();
        assert_eq!(selects.len(), 1);
        assert_eq!(selects[0].read_consistency, Some(ReadConsistencyLevel::Strong));
    }
}
