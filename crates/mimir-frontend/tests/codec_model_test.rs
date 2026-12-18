//! Tests ported from codec_test.go.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_frontend::querymiddleware::codec::{
    self, Codec, CodecContext, DEFAULT_LOOKBACK_DELTA, FORMAT_JSON, ORG_ID_HEADER_NAME,
};
use mimir_frontend::querymiddleware::model_extra::{
    PrometheusInstantQueryRequest, PrometheusRangeQueryRequest,
};
use mimir_frontend::querymiddleware::roundtrip::{
    APIErrorType, Context, MetricsQueryRequest, Response,
};

const USER: &str = "user-1";

fn test_codec() -> Codec {
    Codec::new(DEFAULT_LOOKBACK_DELTA, FORMAT_JSON, &[])
}

fn ctx() -> CodecContext {
    CodecContext::default().with_user_id("user-1")
}

fn parse(query: &str) -> mimir_promql::Expr {
    let (expr, result) = mimir_promql::parse_expr(query);
    result.unwrap_or_else(|err| panic!("parse {query}: {err}"));
    expr.unwrap_or_else(|| panic!("no expression for {query}"))
}

#[allow(clippy::too_many_arguments)]
fn range_request(
    path: &str,
    start: i64,
    end: i64,
    step: i64,
    lookback: Duration,
    query: &str,
    stats: &str,
    explain: Vec<String>,
) -> MetricsQueryRequest {
    MetricsQueryRequest::Range(PrometheusRangeQueryRequest::new(
        path.to_string(),
        Vec::new(),
        start,
        end,
        step,
        lookback,
        Some(parse(query)),
        Default::default(),
        None,
        stats.to_string(),
        explain,
    ))
}

fn instant_request(
    path: &str,
    time: i64,
    lookback: Duration,
    query: &str,
    stats: &str,
    explain: Vec<String>,
) -> MetricsQueryRequest {
    MetricsQueryRequest::Instant(PrometheusInstantQueryRequest::new(
        path.to_string(),
        Vec::new(),
        time,
        lookback,
        Some(parse(query)),
        Default::default(),
        None,
        stats.to_string(),
        explain,
    ))
}

fn request(method: &str, uri: &str, body: &str) -> http::Request<Vec<u8>> {
    http::Request::builder()
        .method(method)
        .uri(uri)
        .body(body.as_bytes().to_vec())
        .unwrap_or_else(|err| panic!("request: {err}"))
}

fn header_values(req: &http::Request<Vec<u8>>, name: &str) -> Vec<String> {
    req.headers()
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok().map(str::to_string))
        .collect()
}

fn assert_metrics_request_eq(expected: &MetricsQueryRequest, actual: &MetricsQueryRequest) {
    assert_eq!(expected.get_path(), actual.get_path());
    assert_eq!(expected.get_start(), actual.get_start());
    assert_eq!(expected.get_end(), actual.get_end());
    assert_eq!(expected.get_step(), actual.get_step());
    assert_eq!(expected.get_lookback_delta(), actual.get_lookback_delta());
    assert_eq!(expected.get_query(), actual.get_query());
    assert_eq!(expected.get_min_t(), actual.get_min_t());
    assert_eq!(expected.get_max_t(), actual.get_max_t());
    assert_eq!(expected.get_options(), actual.get_options());
    assert_eq!(expected.get_hints(), actual.get_hints());
    let (expected_stats, expected_explain) = match expected {
        MetricsQueryRequest::Range(r) => (r.stats.clone(), r.explain.clone()),
        MetricsQueryRequest::Instant(r) => (r.stats.clone(), r.explain.clone()),
        MetricsQueryRequest::RemoteRead(_) => (String::new(), Vec::new()),
    };
    let (actual_stats, actual_explain) = match actual {
        MetricsQueryRequest::Range(r) => (r.stats.clone(), r.explain.clone()),
        MetricsQueryRequest::Instant(r) => (r.stats.clone(), r.explain.clone()),
        MetricsQueryRequest::RemoteRead(_) => (String::new(), Vec::new()),
    };
    assert_eq!(expected_stats, actual_stats);
    assert_eq!(expected_explain, actual_explain);
}

struct CloseTracker {
    inner: mimir_frontend::querymiddleware::codec::CodecResponse,
    closed: Arc<AtomicBool>,
}

impl CloseTracker {
    fn new(response: Response) -> Self {
        let closed = Arc::new(AtomicBool::new(false));
        let flag = closed.clone();
        let inner = mimir_frontend::querymiddleware::codec::CodecResponse::new(response)
            .with_close_hook(Arc::new(move || flag.store(true, Ordering::Release)));
        Self { inner, closed }
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn response(&self) -> &mimir_frontend::querymiddleware::codec::CodecResponse {
        &self.inner
    }
}

fn matrix_response() -> Response {
    Response::Prometheus(mimir_proto::queryrangepb::PrometheusResponse {
        status: "success".to_string(),
        data: Some(mimir_proto::queryrangepb::PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![],
        }),
        ..Default::default()
    })
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_EncodeMetricsQueryRequest_Roundtrip
#[test]
fn test_codec_encode_metrics_query_request_roundtrip() {
    let codec = Codec::new(Duration::from_secs(6 * 60), FORMAT_JSON, &[]);
    let lookback = Duration::from_secs(6 * 60);
    let range_url = "/api/v1/query_range?end=1536716880&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&step=120";
    let range_encoded =
        "/api/v1/query_range?end=1536716880&lookback_delta=360&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&step=120";
    let stats_url = "/api/v1/query_range?end=1536716880&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&stats=all&step=120";
    let stats_encoded =
        "/api/v1/query_range?end=1536716880&lookback_delta=360&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&stats=all&step=120";
    let explicit_range_url = "/api/v1/query_range?end=1536716880&lookback_delta=182&query=sum+by+%28namespace%29+%28container_memory_rss%29&start=1536673680&step=120";
    let instant_url =
        "/api/v1/query?query=sum+by+%28namespace%29+%28container_memory_rss%29&time=1536716880";
    let instant_encoded =
        "/api/v1/query?lookback_delta=360&query=sum+by+%28namespace%29+%28container_memory_rss%29&time=1536716880";
    let explicit_instant_url =
        "/api/v1/query?lookback_delta=182&query=sum+by+%28namespace%29+%28container_memory_rss%29&time=1536716880";
    let explicit_explain_url =
        "/api/v1/query?explain=cost&lookback_delta=182&query=sum+by+%28namespace%29+%28container_memory_rss%29&time=1536716880";

    let cases = vec![
        (
            range_url,
            range_encoded,
            range_request(
                "/api/v1/query_range",
                1_536_673_680_000,
                1_536_716_880_000,
                120_000,
                lookback,
                "sum(container_memory_rss) by (namespace)",
                "",
                vec![],
            ),
        ),
        (
            stats_url,
            stats_encoded,
            range_request(
                "/api/v1/query_range",
                1_536_673_680_000,
                1_536_716_880_000,
                120_000,
                lookback,
                "sum(container_memory_rss) by (namespace)",
                "all",
                vec![],
            ),
        ),
        (
            explicit_range_url,
            explicit_range_url,
            range_request(
                "/api/v1/query_range",
                1_536_673_680_000,
                1_536_716_880_000,
                120_000,
                Duration::from_secs(182),
                "sum(container_memory_rss) by (namespace)",
                "",
                vec![],
            ),
        ),
        (
            instant_url,
            instant_encoded,
            instant_request(
                "/api/v1/query",
                1_536_716_880_000,
                lookback,
                "sum(container_memory_rss) by (namespace)",
                "",
                vec![],
            ),
        ),
        (
            explicit_instant_url,
            explicit_instant_url,
            instant_request(
                "/api/v1/query",
                1_536_716_880_000,
                Duration::from_secs(182),
                "sum(container_memory_rss) by (namespace)",
                "",
                vec![],
            ),
        ),
        (
            explicit_explain_url,
            explicit_explain_url,
            instant_request(
                "/api/v1/query",
                1_536_716_880_000,
                Duration::from_secs(182),
                "sum(container_memory_rss) by (namespace)",
                "",
                vec!["cost".to_string()],
            ),
        ),
    ];
    for (url, expected_url, expected) in cases {
        let req = request("GET", url, "");
        let decoded = codec
            .decode_metrics_query_request(&req)
            .unwrap_or_else(|err| panic!("decode {url}: {err}"));
        assert_metrics_request_eq(&expected, &decoded);
        let encoded = codec
            .encode_metrics_query_request(&ctx(), &decoded)
            .unwrap_or_else(|err| panic!("encode {url}: {err}"));
        assert_eq!(encoded.uri().to_string(), expected_url, "{url}");
        assert_eq!(
            header_values(&encoded, ORG_ID_HEADER_NAME),
            vec![USER.to_string()]
        );
    }

    for (url, expected_error) in [
        (
            "/api/v1/query_range?start=foo",
            "invalid parameter \"start\": cannot parse \"foo\" to a valid timestamp",
        ),
        (
            "/api/v1/query_range?start=123&end=bar",
            "invalid parameter \"end\": cannot parse \"bar\" to a valid timestamp",
        ),
        (
            "/api/v1/query_range?start=123&end=0",
            "invalid parameter \"end\": end timestamp must not be before start time",
        ),
        (
            "/api/v1/query_range?start=123&end=456&step=baz",
            "invalid parameter \"step\": cannot parse \"baz\" to a valid duration",
        ),
        (
            "/api/v1/query_range?start=123&end=456&step=2m&lookback_delta=baz",
            "invalid parameter \"lookback_delta\": cannot parse \"baz\" to a valid duration",
        ),
        (
            "/api/v1/query_range?start=123&end=456&step=2m&lookback_delta=-1",
            "invalid parameter \"lookback_delta\": must be greater than 0, got -1",
        ),
        (
            "/api/v1/query_range?start=123&end=456&step=-1",
            "invalid parameter \"step\": zero or negative query resolution step widths are not accepted. Try a positive integer",
        ),
        (
            "/api/v1/query_range?start=0&end=11001&step=1",
            "exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)",
        ),
        (
            "/api/v1/query?time=123&lookback_delta=baz",
            "invalid parameter \"lookback_delta\": cannot parse \"baz\" to a valid duration",
        ),
        (
            "/api/v1/query?time=123&lookback_delta=-1",
            "invalid parameter \"lookback_delta\": must be greater than 0, got -1",
        ),
    ] {
        let err = codec
            .decode_metrics_query_request(&request("GET", url, ""))
            .err()
            .unwrap_or_else(|| panic!("expected error for {url}"));
        let api = err.into_api_error(APIErrorType::Internal);
        assert_eq!(api.error_type, APIErrorType::BadData, "{url}");
        assert_eq!(api.message, expected_error, "{url}");
    }

    for (url, expected_error) in [
        (
            "/api/v1/query_range?end=456&query=up&start=123&step=2m",
            "invalid Sharding-Control header: strconv.ParseInt: parsing \"foo\": invalid syntax",
        ),
        (
            "/api/v1/query?query=up&time=123",
            "invalid Sharding-Control header: strconv.ParseInt: parsing \"foo\": invalid syntax",
        ),
    ] {
        let mut req = request("GET", url, "");
        req.headers_mut().insert(
            "Sharding-Control",
            "foo".parse().unwrap_or_else(|err| panic!("header: {err}")),
        );
        let err = codec
            .decode_metrics_query_request(&req)
            .err()
            .unwrap_or_else(|| panic!("expected error for {url}"));
        let api = err.into_api_error(APIErrorType::Internal);
        assert_eq!(api.error_type, APIErrorType::BadData, "{url}");
        assert_eq!(api.message, expected_error, "{url}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestCodec_MergeResponse_TransfersOwnershipOnSuccess
#[test]
fn test_codec_merge_response_transfers_ownership_on_success() {
    let codec = test_codec();
    let in1 = CloseTracker::new(matrix_response());
    let in2 = CloseTracker::new(matrix_response());
    let merged = codec
        .merge_response(&[in1.response().clone(), in2.response().clone()])
        .unwrap_or_else(|err| panic!("merge: {err}"));
    assert!(
        !in1.closed(),
        "input must not be closed before merged response is closed"
    );
    assert!(
        !in2.closed(),
        "input must not be closed before merged response is closed"
    );
    merged.close();
    assert!(
        in1.closed(),
        "closing the merged response must close each input"
    );
    assert!(
        in2.closed(),
        "closing the merged response must close each input"
    );
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestContextHeaderPropagation
#[test]
fn test_context_header_propagation() {
    let ctx = Context::background();
    assert!(codec::headers_to_propagate_from_context(&ctx).is_none());
    let ctx = codec::context_with_headers_to_propagate(
        ctx,
        HashMap::from([("Some-Header".to_string(), vec!["Some-Value".to_string()])]),
    );
    assert_eq!(
        codec::headers_to_propagate_from_context(&ctx),
        Some(HashMap::from([(
            "Some-Header".to_string(),
            vec!["Some-Value".to_string()]
        )]))
    );
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestDecodeRangeQueryTimeParams
#[test]
fn test_decode_range_query_time_params() {
    let success = BTreeMap::from([
        ("start".to_string(), "1997-08-29T12:00:00Z".to_string()),
        ("end".to_string(), "1997-08-29T18:00:00Z".to_string()),
        ("step".to_string(), "5m".to_string()),
    ]);
    let (start, end, step) = codec::decode_range_query_time_params(&success)
        .unwrap_or_else(|err| panic!("decode: {err}"));
    assert_eq!(start, 872_856_000_000);
    assert_eq!(end, 872_877_600_000);
    assert_eq!(step, 300_000);
    for (name, values, expected) in [
        (
            "missing start",
            BTreeMap::from([
                ("end".to_string(), "1997-08-29T18:00:00Z".to_string()),
                ("step".to_string(), "5m".to_string()),
            ]),
            "missing required parameter \"start\"",
        ),
        (
            "missing end",
            BTreeMap::from([
                ("start".to_string(), "1997-08-29T12:00:00Z".to_string()),
                ("step".to_string(), "5m".to_string()),
            ]),
            "missing required parameter \"end\"",
        ),
        (
            "missing step",
            BTreeMap::from([
                ("start".to_string(), "1997-08-29T12:00:00Z".to_string()),
                ("end".to_string(), "1997-08-29T18:00:00Z".to_string()),
            ]),
            "missing required parameter \"step\"",
        ),
    ] {
        let err = codec::decode_range_query_time_params(&values)
            .err()
            .unwrap_or_else(|| panic!("expected error for {name}"));
        let api = err.into_api_error(APIErrorType::Internal);
        assert_eq!(api.error_type, APIErrorType::BadData, "{name}");
        assert_eq!(api.message, expected, "{name}");
    }
}

// Upstream: pkg/frontend/querymiddleware/codec_test.go::TestMetricsQuery_WithStartEnd_TransformConsistency
#[test]
fn test_metrics_query_with_start_end_transform_consistency() {
    let start = time_ms(2024, 2, 21, 0, -8);
    let end = time_ms(2024, 2, 22, 0, -8);
    let updated_start = time_ms(2024, 2, 21, 0, 0);
    let updated_end = time_ms(2024, 2, 22, 0, 0);
    let range = range_request(
        "/api/v1/query_range",
        start,
        end,
        60_000,
        Duration::ZERO,
        "go_goroutines{}",
        "",
        vec![],
    );
    let instant = instant_request(
        "/api/v1/query",
        end,
        Duration::ZERO,
        "go_goroutines{}",
        "",
        vec![],
    );
    let updated_range = range
        .with_start_end(updated_start, updated_end)
        .unwrap_or_else(|err| panic!("range: {err}"));
    assert_eq!(updated_range.get_min_t(), updated_start + 1);
    assert_eq!(updated_range.get_max_t(), updated_end);
    let updated_instant = instant
        .with_start_end(updated_end, updated_end)
        .unwrap_or_else(|err| panic!("instant: {err}"));
    assert_eq!(updated_instant.get_min_t(), updated_end + 1);
    assert_eq!(updated_instant.get_max_t(), updated_end);
}

fn time_ms(year: i32, month: u32, day: u32, hour: u32, offset_hours: i32) -> i64 {
    use chrono::{FixedOffset, TimeZone};
    let offset = FixedOffset::east_opt(offset_hours * 3600)
        .unwrap_or_else(|| panic!("offset {offset_hours}"));
    offset
        .with_ymd_and_hms(year, month, day, hour, 0, 0)
        .single()
        .unwrap_or_else(|| panic!("time"))
        .timestamp_millis()
}
