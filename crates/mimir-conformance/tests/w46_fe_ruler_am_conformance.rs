//! W46 query-frontend, ruler and Alertmanager conformance.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware,
//! github.com/grafana/mimir/pkg/ruler,
//! github.com/prometheus/prometheus/rules and
//! github.com/prometheus/alertmanager.
//!
//! Oracle inputs and expected values come from tests/go-oracle/w46_fe_ruler_am_oracles.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use chrono::{DateTime, TimeZone, Utc};
use http_body_util::BodyExt;
use mimir_alertmanager::api::v2::models::{
    AlertmanagerStatus, ClusterStatus, Config as StatusConfig, VersionInfo,
};
use mimir_alertmanager::api::v2::{
    router as am_v2_router, AlertGroup, AlertQuery, ApiError, Engine as AmEngine, GettableAlert,
    GettableSilence, PostableAlert, PostableSilence, Receiver, SilenceQuery,
};
use mimir_alertmanager::notify::{
    Alert as NotifyAlert, NotifyContext, TemplateData, WebhookMessage,
};
use mimir_alertmanager::template::Template;
use mimir_cmd::targets_ruler::mimir_querier;
use mimir_cmd::targets_ruler::mimir_ruler::query::{
    RuleQueryable, RuleSample, RuleWrite, RuleWriteResponse,
};
use mimir_cmd::targets_ruler::mimir_ruler::{QueryResult, RuleGroup, RulePusher};
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use mimir_frontend::querymiddleware::codec::{Codec, CodecMetrics, TOTAL_SHARDS_CONTROL_HEADER};
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::request_metrics::QueryMiddlewareMetrics;
use mimir_frontend::querymiddleware::roundtrip::{Context, Response, RoundTripper};
use mimir_frontend::querymiddleware::shard_active_native_histogram_metrics::ShardActiveNativeHistogramMetricsMiddleware;
use mimir_frontend::querymiddleware::shard_by_series_base::TOTAL_SHARDS_CONTROL_HEADER as SHARD_HEADER;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};
use mimir_streamingpromql::optimize::plan::splitandcache::planning::ResultsCacheMetrics;
use prometheus::Registry;
use serde::Deserialize;
use serde_json::json;
use tower::ServiceExt;

#[derive(Debug, Deserialize)]
struct AmTemplateDataOut {
    receiver: String,
    url: String,
    webhook_json: String,
    fingerprint: String,
}

#[derive(Debug, Deserialize)]
struct AnhOut {
    status: u16,
    content_type: String,
    #[serde(default)]
    content_encoding: String,
    body_b64: String,
}

#[derive(Debug, Deserialize)]
struct CodecResponseOut {
    json: String,
}

#[derive(Debug, Deserialize)]
struct CorsPreflightOut {
    status: u16,
    headers: BTreeMap<String, String>,
}

fn go_cors_preflight(
    method: &str,
    origin: &str,
    request_method: &str,
    request_headers: &[&str],
) -> CorsPreflightOut {
    invoke_oracle(
        "am-cors-preflight",
        &json!({
            "method": method,
            "origin": origin,
            "request_method": request_method,
            "request_headers": request_headers,
        }),
    )
    .expect("am-cors-preflight")
}

fn cors_headers(response: &http::Response<axum::body::Body>) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    for name in [
        "vary",
        "access-control-allow-origin",
        "access-control-allow-methods",
        "access-control-allow-headers",
        "access-control-expose-headers",
        "access-control-allow-credentials",
        "access-control-max-age",
        "cache-control",
    ] {
        if let Some(value) = response.headers().get(name) {
            headers.insert(name.to_string(), value.to_str().unwrap().to_string());
        }
    }
    headers
}

fn go_cors_headers(out: &CorsPreflightOut) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    for (name, value) in &out.headers {
        let lower = name.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "vary"
                | "access-control-allow-origin"
                | "access-control-allow-methods"
                | "access-control-allow-headers"
                | "access-control-expose-headers"
                | "access-control-allow-credentials"
                | "access-control-max-age"
                | "cache-control"
        ) {
            headers.insert(lower, value.clone());
        }
    }
    headers
}

#[derive(Debug, Deserialize)]
struct RestoreOut {
    query_calls: usize,
    restored: bool,
    should_restore: bool,
    first_eval_samples: usize,
    samples: Vec<RestoreSample>,
}

#[derive(Debug, Deserialize)]
struct RestoreSample {
    labels: Vec<LabelJson>,
    timestamp_ms: i64,
    value: f64,
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct LabelJson {
    name: String,
    value: String,
}

fn label(name: &str, value: &str) -> LabelAdapter {
    LabelAdapter {
        name: name.to_string(),
        value: value.to_string(),
    }
}

struct StaticQueryable {
    fail_once: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl RuleQueryable for StaticQueryable {
    async fn instant_query(&self, _query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        let mut labels =
            mimir_tsdb::labels::LabelsBuilder::new(mimir_tsdb::labels::Labels::empty());
        labels.set("__name__", "up");
        labels.set("job", "test");
        Ok(QueryResult {
            samples: vec![RuleSample::float(labels.labels(), 1.0, timestamp_ms)],
            ..Default::default()
        })
    }

    async fn select_series(
        &self,
        _query: &str,
        _timestamp_ms: i64,
    ) -> Result<Vec<mimir_cmd::targets_ruler::mimir_ruler::query::RuleSeries>, String> {
        if self
            .fail_once
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("restore failed once".into());
        }
        Ok(Vec::new())
    }
}

#[derive(Clone, Default)]
struct CapturingPusher {
    writes: Arc<parking_lot::Mutex<Vec<Vec<RuleSample>>>>,
}

#[async_trait::async_trait]
impl RulePusher for CapturingPusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        self.writes.lock().push(write.samples);
        Ok(RuleWriteResponse {
            accepted_samples: 0,
        })
    }

    async fn push_for_tenant(
        &self,
        _tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String> {
        self.push(write).await
    }
}

fn alertmanager_alert() -> NotifyAlert {
    NotifyAlert {
        labels: BTreeMap::from([
            ("alertname".to_string(), "TestAlert".to_string()),
            ("team".to_string(), "ops".to_string()),
        ]),
        annotations: BTreeMap::from([("summary".to_string(), "hello".to_string())]),
        starts_at: Utc.with_ymd_and_hms(2020, 1, 2, 3, 4, 5).unwrap(),
        ends_at: mimir_alertmanager::util::go_zero_time(),
        generator_url: "http://generator.example/graph?g0.expr=up".to_string(),
        updated_at: Utc.with_ymd_and_hms(2020, 1, 2, 3, 4, 5).unwrap(),
        timeout: false,
    }
}

fn alertmanager_data(receiver: &str) -> TemplateData {
    let mut ctx = NotifyContext::new("{}:{alertname=\"TestAlert\"}", receiver);
    ctx.group_labels
        .insert("alertname".to_string(), "TestAlert".to_string());
    ctx.route_labels
        .insert("route".to_string(), "default".to_string());
    ctx.external_url = "http://am.example".to_string();
    ctx.notification_reason = "unknown".to_string();
    ctx.data(&[alertmanager_alert()])
}

#[test]
fn alertmanager_receiver_quote_meta_webhook_bytes_and_url_match_go() {
    ensure_go_oracle_built().expect("build go oracle");
    let template = Template::new("tenant").expect("template");
    for receiver in [
        "a+b", "a.b", "team-a", "a#b", "a{b}", "a\\b", "team.ops", "plain",
    ] {
        let go: AmTemplateDataOut =
            invoke_oracle("am-template-data", &json!({ "receiver": receiver }))
                .expect("am-template-data");
        let data = alertmanager_data(receiver);
        assert_eq!(data.receiver, go.receiver, "receiver {receiver}");

        let template_data: mimir_alertmanager::template::Data = (&data).into();
        let url = template
            .execute_template("__alertmanagerURL", &template_data)
            .expect("render url");
        assert_eq!(url, go.url, "url for {receiver}");

        let msg = WebhookMessage {
            data,
            version: "4".to_string(),
            group_key: "{}:{alertname=\"TestAlert\"}".to_string(),
            truncated_alerts: 0,
        };
        let mut payload = serde_json::to_vec(&msg).expect("webhook json");
        payload.push(b'\n');
        assert_eq!(
            String::from_utf8(payload).unwrap(),
            go.webhook_json,
            "webhook bytes for {receiver}"
        );
        let parsed: serde_json::Value = serde_json::from_str(&go.webhook_json).unwrap();
        assert_eq!(
            parsed["alerts"][0]["fingerprint"].as_str().unwrap(),
            go.fingerprint
        );
    }
}

fn anh_upstream(body: Vec<u8>) -> Arc<dyn RoundTripper> {
    Arc::new(move |_: &http::Request<Vec<u8>>| {
        Ok(http::Response::builder()
            .status(200)
            .body(body.clone())
            .unwrap_or_else(|_| http::Response::new(Vec::new())))
    })
}

fn anh_request(encoding: Option<&str>) -> http::Request<Vec<u8>> {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("selector", "{__name__=~\".+\"}")
        .finish();
    let mut req = http::Request::builder()
        .method("POST")
        .uri(format!(
            "/api/v1/cardinality/active_native_histogram_metrics?{query}"
        ))
        .header(SHARD_HEADER, "2")
        .body(Vec::new())
        .unwrap();
    if let Some(encoding) = encoding {
        req.headers_mut()
            .insert("Accept-Encoding", encoding.parse().unwrap());
    }
    req
}

fn anh_body(series: u64, buckets: u64) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "data": [{
            "metric": "metric_1",
            "series_count": series,
            "bucket_count": buckets,
            "avg_bucket_count": 0.0,
            "min_bucket_count": 1,
            "max_bucket_count": 2,
        }]
    }))
    .unwrap()
}

fn anh_rust_response(body: Vec<u8>, encoding: Option<&str>) -> (u16, String, Vec<u8>) {
    let middleware = ShardActiveNativeHistogramMetricsMiddleware::new(
        anh_upstream(body),
        0,
        Arc::new(MockLimits {
            total_shards: 2,
            max_sharded_queries: 128,
            ..Default::default()
        }),
    );
    let response = middleware
        .round_trip(
            &Context::background().with_tenant("test"),
            &anh_request(encoding),
        )
        .expect("merge response");
    let content_encoding = response
        .headers()
        .get("Content-Encoding")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let mut body = response.body().clone();
    if content_encoding == "snappy" {
        body = snap::raw::Decoder::new().decompress_vec(&body).unwrap();
    }
    (response.status().as_u16(), content_encoding, body)
}

#[test]
fn active_native_histogram_merge_bytes_match_go() {
    ensure_go_oracle_built().expect("build go oracle");
    for (series, buckets) in [(3, 1), (2, 10), (0, 0), (0, 3)] {
        for encoding in [None, Some("snappy")] {
            let partial = String::from_utf8(anh_body(series, buckets)).unwrap();
            let go: AnhOut = invoke_oracle(
                "anh-marshal",
                &json!({
                    // The request fans out to two shards, both returning this body.
                    "partials": [partial, partial],
                    "encoding": encoding.unwrap_or("json"),
                }),
            )
            .expect("anh-marshal");
            let mut go_body = B64.decode(go.body_b64).unwrap();
            if go.content_encoding == "snappy" {
                go_body = snap::raw::Decoder::new().decompress_vec(&go_body).unwrap();
            }
            let (status, content_encoding, rust_body) =
                anh_rust_response(partial.into_bytes(), encoding);
            assert_eq!(status, go.status, "status for {series}/{buckets}");
            assert_eq!(go.content_type, "application/json");
            assert_eq!(content_encoding, go.content_encoding);
            assert_eq!(
                String::from_utf8_lossy(&rust_body),
                String::from_utf8_lossy(&go_body),
                "body for {series}/{buckets} encoding {encoding:?}"
            );
        }
    }
}

#[test]
fn active_native_histogram_partial_order_and_missing_data_match_go() {
    ensure_go_oracle_built().expect("build go oracle");
    for partial in [
        r#"{"data":[],"error":"late"}"#,
        r#"{"error":"early","data":[]}"#,
        r#"{"unexpected":"response"}"#,
        r#"{"status":"error","data":[],"error":"late"}"#,
    ] {
        for encoding in [None, Some("snappy")] {
            let go: AnhOut = invoke_oracle(
                "anh-marshal",
                &json!({
                    "partials": [partial],
                    "encoding": encoding.unwrap_or("json"),
                }),
            )
            .expect("anh-marshal partial");
            let mut go_body = B64.decode(go.body_b64).unwrap();
            if go.content_encoding == "snappy" {
                go_body = snap::raw::Decoder::new().decompress_vec(&go_body).unwrap();
            }
            let (status, content_encoding, rust_body) =
                anh_rust_response(partial.as_bytes().to_vec(), encoding);
            assert_eq!(status, go.status, "partial {partial}");
            assert_eq!(content_encoding, go.content_encoding);
            assert_eq!(
                String::from_utf8_lossy(&rust_body),
                String::from_utf8_lossy(&go_body),
                "partial {partial} encoding {encoding:?}"
            );
        }
    }
}

#[test]
fn query_range_fractional_step_and_timestamp_bytes_match_go() {
    ensure_go_oracle_built().expect("build go oracle");
    let req = http::Request::builder()
        .uri("/prometheus/api/v1/query_range?query=up&start=1700000000&end=1700000030&step=15.5")
        .body(Vec::new())
        .unwrap();
    let decoded =
        mimir_frontend::querymiddleware::codec::decode_metrics_query_request(&req, 300_000)
            .expect("decode query_range");
    assert_eq!(decoded.get_step(), 15_500);

    let go: CodecResponseOut = invoke_oracle(
        "codec-query-response",
        &json!({
            "status": "success",
            "result_type": "matrix",
            "labels": [
                {"name": "__name__", "value": "up"},
                {"name": "instance", "value": "a"}
            ],
            "timestamp_ms": 1_700_000_015_500_i64,
            "value": 1.5,
        }),
    )
    .expect("codec-query-response");
    let response = PrometheusResponse {
        status: "success".to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![SampleStream {
                labels: vec![label("__name__", "up"), label("instance", "a")],
                samples: vec![FloatSample {
                    value: 1.5,
                    timestamp_ms: 1_700_000_015_500,
                }],
                histograms: Vec::new(),
            }],
        }),
        ..Default::default()
    };
    let (_, body) = mimir_frontend::querymiddleware::codec::encode_metrics_query_response(
        &Response::Prometheus(response),
        "application/json",
    )
    .expect("encode response");
    assert_eq!(String::from_utf8(body).unwrap(), go.json);
    assert!(go.json.contains("1700000015.500"));
}

#[test]
fn codec_json_string_escaping_matches_go_jsoniter() {
    ensure_go_oracle_built().expect("build go oracle");
    let special_name = "line\u{2028}para\u{2029}back\u{0008}form\u{000c}";
    let special_value = "\u{2028}\u{2029}\u{0008}\u{000c}\"\\ <tag> & héllo";
    let special_status = "success-\u{2028}-\u{2029}-\u{0008}-\u{000c}";
    let go: CodecResponseOut = invoke_oracle(
        "codec-query-response",
        &json!({
            "status": special_status,
            "result_type": "matrix",
            "labels": [
                {"name": "__name__", "value": "up"},
                {"name": special_name, "value": special_value}
            ],
            "timestamp_ms": 1_700_000_015_500_i64,
            "value": 1.5,
        }),
    )
    .expect("codec-query-response");
    let response = PrometheusResponse {
        status: special_status.to_string(),
        data: Some(PrometheusData {
            result_type: "matrix".to_string(),
            result: vec![SampleStream {
                labels: vec![label("__name__", "up"), label(special_name, special_value)],
                samples: vec![FloatSample {
                    value: 1.5,
                    timestamp_ms: 1_700_000_015_500,
                }],
                histograms: Vec::new(),
            }],
        }),
        ..Default::default()
    };
    let actual = mimir_frontend::querymiddleware::codec_json::encode_query_response(&response)
        .expect("encode response");
    assert_eq!(String::from_utf8(actual).unwrap(), go.json);
    assert!(
        !go.json.contains("\\u2028"),
        "U+2028 must stay literal: {}",
        go.json
    );
    assert!(
        !go.json.contains("\\u2029"),
        "U+2029 must stay literal: {}",
        go.json
    );
    assert!(
        go.json.contains("\\u0008"),
        "backspace must be \\u0008: {}",
        go.json
    );
    assert!(
        go.json.contains("\\u000c"),
        "form feed must be \\u000c: {}",
        go.json
    );
}

#[test]
fn active_native_histogram_non_finite_first_metric_matches_go() {
    ensure_go_oracle_built().expect("build go oracle");
    // The non-finite metric is deliberately FIRST. jsoniter keeps encoding
    // after the failure, so later metrics wrap the error with their field and
    // container names.
    for (name, series, buckets) in [
        ("metric_a", 0, 0), // 0/0 = NaN
        ("metric_a", 0, 3), // 3/0 = +Inf
    ] {
        let items = json!([
            {"metric": name, "series_count": series, "bucket_count": buckets},
            {"metric": "metric_b", "series_count": 1, "bucket_count": 2},
            {"metric": "metric_c", "series_count": 4, "bucket_count": 2},
        ]);
        let go: AnhOut = invoke_oracle(
            "anh-non-finite",
            &json!({"items": items.clone(), "encoding": "json"}),
        )
        .expect("anh-non-finite");
        let mut go_body = B64.decode(go.body_b64).unwrap();
        if go.content_encoding == "snappy" {
            go_body = snap::raw::Decoder::new().decompress_vec(&go_body).unwrap();
        }
        let partial = serde_json::to_vec(&json!({"data": items})).unwrap();
        let (status, content_encoding, rust_body) = anh_rust_response(partial, None);
        assert_eq!(go.status, 500, "Go must fail marshaling {name}");
        assert_eq!(status, go.status, "status for {name}");
        assert_eq!(content_encoding, go.content_encoding);
        assert_eq!(
            String::from_utf8(rust_body).unwrap(),
            String::from_utf8(go_body).unwrap(),
            "error body for {name}"
        );
    }
}

#[test]
fn sharding_control_error_uses_go_strconv_text() {
    let req = http::Request::builder()
        .uri("/prometheus/api/v1/query_range?query=up&start=1700000000&end=1700000030&step=15")
        .header(TOTAL_SHARDS_CONTROL_HEADER, "2_of_2")
        .body(Vec::new())
        .unwrap();
    let err = Codec::default()
        .decode_metrics_query_request(&req)
        .expect_err("invalid Sharding-Control");
    assert_eq!(
        err.to_string(),
        r#"invalid Sharding-Control header: strconv.ParseInt: parsing "2_of_2": invalid syntax"#
    );
}

#[derive(Debug, Deserialize)]
struct ExponentialBucketsOut {
    bucket_bits: Vec<u64>,
}

#[test]
fn exponential_buckets_match_go_math_pow_bits() {
    ensure_go_oracle_built().expect("build go oracle");
    for (min, max, count) in [(1.0, 2000.0, 10), (1024.0, 512.0 * 1024.0 * 1024.0, 10)] {
        let go: ExponentialBucketsOut = invoke_oracle(
            "prometheus-exponential-buckets",
            &json!({"min": min, "max": max, "count": count}),
        )
        .expect("prometheus-exponential-buckets");
        let rust = mimir_common::native_histogram::exponential_buckets_range(min, max, count);
        assert_eq!(rust.len(), go.bucket_bits.len());
        for (i, (actual, expected_bits)) in rust.iter().zip(&go.bucket_bits).enumerate() {
            assert_eq!(
                actual.to_bits(),
                *expected_bits,
                "bucket {i} for {min}..{max} count {count}: {actual} != {}",
                f64::from_bits(*expected_bits)
            );
        }
    }
}

#[test]
fn codec_metrics_are_registered_with_go_buckets() {
    let registry = Registry::new();
    let metrics = CodecMetrics::new(&registry);
    metrics.duration.with_label_values(&["encode", "json"]);
    metrics.size.with_label_values(&["encode", "json"]);
    for (name, count) in [
        ("cortex_frontend_query_response_codec_duration_seconds", 10),
        ("cortex_frontend_query_response_codec_payload_bytes", 10),
    ] {
        let family = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        let metric = family.get_metric()[0].get_histogram();
        assert_eq!(metric.get_bucket().len(), count, "{name}");
        assert!(metric.get_bucket()[0].get_upper_bound() > 0.0);
    }
}

fn gather_histogram(registry: &Registry, name: &str) -> prometheus::proto::Histogram {
    registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == name)
        .unwrap_or_else(|| panic!("missing {name}"))
        .get_metric()[0]
        .get_histogram()
        .clone()
}

#[test]
fn native_histogram_metric_families_have_go_shape() {
    let registry = Registry::new();
    let middleware = QueryMiddlewareMetrics::new(&registry);
    middleware
        .query_expression_bytes
        .with_label_values(&["tenant"])
        .observe(1.0);
    let expression = gather_histogram(&registry, "cortex_query_frontend_queries_expression_bytes");
    assert!(expression.get_bucket().is_empty());

    let results = ResultsCacheMetrics::new("range", Some(&registry)).unwrap();
    results
        .unconsumed_series_read
        .with_label_values(&[])
        .observe(1.0);
    let unconsumed = gather_histogram(
        &registry,
        "cortex_frontend_query_result_cache_unconsumed_series_read",
    );
    assert!(unconsumed.get_bucket().is_empty());

    let request = mimir_querier::dispatcher::RequestMetrics::new(Some(&registry));
    request
        .nodes_per_query_evaluation_request
        .as_ref()
        .unwrap()
        .observe(7.0);
    let nodes = gather_histogram(
        &registry,
        "cortex_querier_nodes_per_query_evaluation_request",
    );
    assert!(nodes.get_bucket().is_empty());
}

#[tokio::test]
async fn ruler_failed_restore_marks_rule_restored_and_emits_alerts() {
    ensure_go_oracle_built().expect("build go oracle");
    let go: RestoreOut = invoke_oracle("ruler-restore", &json!({})).expect("ruler-restore");
    assert_eq!(go.query_calls, 1);
    assert!(go.restored);
    assert!(!go.should_restore);
    assert_eq!(go.first_eval_samples, 0);
    assert_eq!(go.samples.len(), 2);

    let mut desc = mimir_proto::rulespb::RuleGroupDesc {
        name: "g".to_string(),
        namespace: "ns".to_string(),
        user: "user".to_string(),
        interval: mimir_proto::well_known::GoDuration(60_000_000_000),
        ..Default::default()
    };
    desc.rules.push(mimir_proto::rulespb::RuleDesc {
        alert: "TestAlert".to_string(),
        expr: "up".to_string(),
        r#for: mimir_proto::well_known::GoDuration(0),
        labels: vec![mimir_proto::compat::LabelAdapter {
            name: "job".to_string(),
            value: "test".to_string(),
        }],
        annotations: vec![mimir_proto::compat::LabelAdapter {
            name: "severity".to_string(),
            value: "page".to_string(),
        }],
        ..Default::default()
    });

    let queryable = StaticQueryable {
        fail_once: std::sync::atomic::AtomicBool::new(true),
    };
    let mut group = RuleGroup::from_desc(&desc, "f".to_string(), false);
    let pusher = CapturingPusher::default();
    let ts0 = 1_700_000_000_000;
    group
        .eval(
            &queryable,
            Some(&pusher),
            ts0,
            std::time::Duration::from_secs(60),
            std::time::Duration::ZERO,
            "http://external.example",
        )
        .await;
    assert!(pusher.writes.lock().iter().all(Vec::is_empty));

    group.restore_for_state(&queryable, ts0).await;
    assert!(!group.should_restore);
    assert!(group.rules[0].as_alerting().unwrap().restored());

    group
        .eval(
            &queryable,
            Some(&pusher),
            ts0 + 60_000,
            std::time::Duration::from_secs(60),
            std::time::Duration::ZERO,
            "http://external.example",
        )
        .await;

    let samples: Vec<RuleSample> = pusher.writes.lock().iter().flatten().cloned().collect();
    assert_eq!(samples.len(), go.samples.len());
    let mut got = samples
        .iter()
        .map(|sample| {
            let mut pairs = Vec::new();
            sample.labels.range(|name, value| {
                pairs.push((name.to_string(), value.to_string()));
            });
            pairs.sort();
            (pairs, sample.timestamp_ms, sample.value)
        })
        .collect::<Vec<_>>();
    let mut expected = go
        .samples
        .iter()
        .map(|sample| {
            let mut pairs = sample
                .labels
                .iter()
                .map(|label| (label.name.clone(), label.value.clone()))
                .collect::<Vec<_>>();
            pairs.sort();
            (pairs, sample.timestamp_ms, sample.value)
        })
        .collect::<Vec<_>>();
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    expected.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(got, expected);
}

struct TestAmEngine;

#[async_trait::async_trait]
impl AmEngine for TestAmEngine {
    async fn alerts(&self, _: AlertQuery) -> Result<Vec<GettableAlert>, ApiError> {
        Ok(vec![])
    }
    async fn post_alerts(&self, _: Vec<PostableAlert>) -> Result<(), ApiError> {
        Ok(())
    }
    async fn alert_groups(&self, _: AlertQuery) -> Result<Vec<AlertGroup>, ApiError> {
        Ok(vec![])
    }
    async fn silences(&self, _: SilenceQuery) -> Result<Vec<GettableSilence>, ApiError> {
        Ok(vec![])
    }
    async fn silence(&self, _: String) -> Result<GettableSilence, ApiError> {
        Err(ApiError::NotFound("silence".into()))
    }
    async fn set_silence(&self, _: PostableSilence) -> Result<String, ApiError> {
        Ok("id".into())
    }
    async fn delete_silence(&self, _: String) -> Result<(), ApiError> {
        Ok(())
    }
    async fn receivers(&self, _: Vec<String>) -> Result<Vec<Receiver>, ApiError> {
        Ok(vec![Receiver {
            labels: BTreeMap::from([("a".to_string(), "b".to_string())]),
            name: "r".to_string(),
        }])
    }
    async fn status(&self) -> Result<AlertmanagerStatus, ApiError> {
        Ok(AlertmanagerStatus {
            cluster: ClusterStatus {
                name: String::new(),
                peers: vec![],
                status: "disabled".to_string(),
            },
            config: StatusConfig {
                original: String::new(),
            },
            uptime: DateTime::<Utc>::UNIX_EPOCH,
            version_info: VersionInfo {
                version: "0.34.1".to_string(),
                revision: String::new(),
                branch: String::new(),
                build_user: String::new(),
                build_date: String::new(),
                go_version: String::new(),
            },
        })
    }
}

async fn response_body(response: axum::response::Response) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes()
        .to_vec()
}

#[tokio::test]
async fn alertmanager_v2_cors_cache_headers_and_receiver_bytes() {
    let app = am_v2_router(Arc::new(TestAmEngine));
    let response = app
        .clone()
        .oneshot(
            http::Request::builder()
                .uri("/api/v2/status")
                .header("Origin", "https://grafana.example")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let go = go_cors_preflight("GET", "https://grafana.example", "", &[]);
    assert_eq!(response.status(), go.status);
    assert_eq!(cors_headers(&response), go_cors_headers(&go));
    assert_eq!(response.headers()["vary"], "Origin");
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    assert_eq!(response.headers()["cache-control"], "no-store");

    let response = app
        .clone()
        .oneshot(
            http::Request::builder()
                .method("OPTIONS")
                .uri("/api/v2/status")
                .header("Origin", "https://grafana.example")
                .header("Access-Control-Request-Method", "GET")
                .header("Access-Control-Request-Headers", "x-scope-orgid")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let go = go_cors_preflight(
        "OPTIONS",
        "https://grafana.example",
        "GET",
        &["x-scope-orgid"],
    );
    assert_eq!(response.status(), go.status);
    assert_eq!(cors_headers(&response), go_cors_headers(&go));
    assert_eq!(response.status(), 204);
    assert_eq!(
        response.headers()["vary"],
        "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"
    );
    for header in [
        "access-control-allow-origin",
        "access-control-allow-methods",
        "access-control-allow-headers",
    ] {
        assert!(!response.headers().contains_key(header), "{header}");
    }
    assert!(!response.headers().contains_key("cache-control"));

    // cors.Default() allows the simple request headers by default.
    let response = app
        .clone()
        .oneshot(
            http::Request::builder()
                .method("OPTIONS")
                .uri("/api/v2/status")
                .header("Origin", "https://grafana.example")
                .header("Access-Control-Request-Method", "GET")
                .header(
                    "Access-Control-Request-Headers",
                    "accept, content-type, x-requested-with",
                )
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let go = go_cors_preflight(
        "OPTIONS",
        "https://grafana.example",
        "GET",
        &["accept, content-type, x-requested-with"],
    );
    assert_eq!(response.status(), go.status);
    assert_eq!(cors_headers(&response), go_cors_headers(&go));
    assert_eq!(response.status(), 204);
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    assert_eq!(response.headers()["access-control-allow-methods"], "GET");
    assert_eq!(
        response.headers()["access-control-allow-headers"],
        "accept, content-type, x-requested-with"
    );

    let response = app
        .oneshot(
            http::Request::builder()
                .uri("/api/v2/receivers")
                .header("Origin", "https://grafana.example")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = response_body(response).await;
    assert_eq!(
        String::from_utf8(body).unwrap(),
        "[{\"labels\":{\"a\":\"b\"},\"name\":\"r\"}]\n"
    );
}

#[test]
fn alertmanager_config_missing_tenant_uses_go_plain_text() {
    let resp = mimir_alertmanager::api::ApiResponse::text(401, "no org id");
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, b"no org id\n");
    assert_eq!(
        resp.headers.get("Content-Type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    assert_eq!(
        resp.headers
            .get("X-Content-Type-Options")
            .map(String::as_str),
        Some("nosniff")
    );
}

#[derive(Debug, Deserialize)]
struct AmConfigErrorOut {
    error: String,
}

#[test]
fn alertmanager_config_parse_errors_match_go_yaml_v2() {
    ensure_go_oracle_built().expect("build go oracle");
    let inputs = [
        "route:
  receiver: default
  routes:
  - receiver: x
    matchers:
    - a=\"b\"
  bad
receivers:
- name: default
",
        "route:
  receiver: default
receivers:
- name: default
  webhook_configs:
  - url: http://example.com
    bogus: [
",
    ];
    for input in inputs {
        let go: AmConfigErrorOut = invoke_oracle("am-config-load-error", &json!({"config": input}))
            .expect("am-config-load-error");
        let rust = mimir_alertmanager::config::Config::load(input)
            .err()
            .unwrap_or_default();
        assert_eq!(rust, go.error, "config input:\n{input}");
    }
}

#[test]
fn oracle_sanity_for_used_commands() {
    ensure_go_oracle_built().expect("build go oracle");
    let _: AmTemplateDataOut =
        invoke_oracle("am-template-data", &json!({"receiver":"a+b"})).expect("am oracle");
    let _: AnhOut = invoke_oracle(
        "anh-marshal",
        &json!({"series_count":3,"bucket_count":1,"min_bucket_count":1,"max_bucket_count":2}),
    )
    .expect("anh oracle");
    let _: CodecResponseOut = invoke_oracle(
        "codec-query-response",
        &json!({"timestamp_ms":1,"value":1.0}),
    )
    .expect("codec oracle");
    let _: RestoreOut = invoke_oracle("ruler-restore", &json!({})).expect("ruler oracle");
}
