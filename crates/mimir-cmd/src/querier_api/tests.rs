//! Regression tests for the querier HTTP API against the upstream Go behaviour.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::HeaderMap;
use futures::StreamExt as _;
use mimir_config::{LimitsConfig, MimirConfig, Overrides};
use mimir_promql::engine as classic;
use mimir_storage::lazyquery::{
    Annotations, Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
};
use mimir_storage::series::{
    new_concrete_series, ConcreteSeriesSet, Labels, SamplePair, Series, SeriesSet,
};
use mimir_tsdb::matcher::LabelMatcher;
use prost::Message;

use super::*;
use crate::targets_querier::QuerierModule;

#[derive(Default)]
struct Seen {
    tenants: Mutex<Vec<String>>,
}

struct FakeQueryable {
    series: Vec<(Labels, Vec<SamplePair>)>,
    seen: Arc<Seen>,
    select_err: Option<mimir_storage::series::StorageError>,
}

struct FakeQuerier {
    series: Vec<(Labels, Vec<SamplePair>)>,
    seen: Arc<Seen>,
    select_err: Option<mimir_storage::series::StorageError>,
}

impl Queryable for FakeQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(FakeQuerier {
            series: self.series.clone(),
            seen: Arc::clone(&self.seen),
            select_err: self.select_err.clone(),
        }))
    }
}

struct ErrSet(mimir_storage::series::StorageError);

impl SeriesSet for ErrSet {
    fn next(&mut self) -> bool {
        false
    }
    fn at(&mut self) -> Option<Arc<dyn Series>> {
        None
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        Some(self.0.clone())
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

impl FakeQuerier {
    fn record(&self, ctx: &LazyContext) {
        self.seen
            .tenants
            .lock()
            .unwrap()
            .push(ctx.tenant_id.clone().unwrap_or_default());
    }

    fn matching(&self, matchers: &[LabelMatcher]) -> Vec<(Labels, Vec<SamplePair>)> {
        self.series
            .iter()
            .filter(|(labels, _)| matchers.iter().all(|m| m.matches(labels.get(&m.name))))
            .cloned()
            .collect()
    }
}

impl Querier for FakeQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort: bool,
        _hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.record(ctx);
        if let Some(err) = &self.select_err {
            return Box::new(ErrSet(err.clone()));
        }
        let mut series: Vec<Arc<dyn Series>> = self
            .matching(matchers)
            .into_iter()
            .map(|(labels, samples)| {
                Arc::new(new_concrete_series(labels, samples, Vec::new())) as Arc<dyn Series>
            })
            .collect();
        series.sort_by_key(|s| s.labels());
        Box::new(ConcreteSeriesSet::from_sorted_series(series))
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        name: &str,
        _hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.record(ctx);
        let mut values: Vec<String> = self
            .matching(matchers)
            .iter()
            .map(|(labels, _)| labels.get(name).to_string())
            .filter(|v| !v.is_empty())
            .collect();
        values.sort();
        values.dedup();
        Ok((values, Annotations::new()))
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        _hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.record(ctx);
        let mut names: Vec<String> = self
            .matching(matchers)
            .iter()
            .flat_map(|(labels, _)| {
                labels
                    .iter()
                    .map(|(n, _)| n.to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        names.sort();
        names.dedup();
        Ok((names, Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

fn series(pairs: &[&str], samples: &[(i64, f64)]) -> (Labels, Vec<SamplePair>) {
    (
        Labels::from_strings(pairs),
        samples
            .iter()
            .map(|(t, v)| SamplePair::new(*t, *v))
            .collect(),
    )
}

pub(super) struct Harness {
    pub(super) module: Arc<QuerierModule>,
    seen: Arc<Seen>,
    pub(super) registry: prometheus::Registry,
}

fn histogram_samples(registry: &prometheus::Registry, name: &str) -> (u64, f64) {
    let families = registry.gather();
    let family = families
        .iter()
        .find(|f| f.get_name() == name)
        .unwrap_or_else(|| panic!("{name} not registered"));
    let histogram = family.get_metric()[0].get_histogram();
    (histogram.get_sample_count(), histogram.get_sample_sum())
}

pub(super) fn harness_with(
    cfg: MimirConfig,
    limits: LimitsConfig,
    engine: &str,
    select_err: Option<&str>,
    federation: bool,
) -> Harness {
    harness_with_error(
        cfg,
        limits,
        engine,
        select_err.map(mimir_storage::series::StorageError::msg),
        federation,
    )
}

fn harness_with_error(
    cfg: MimirConfig,
    limits: LimitsConfig,
    engine: &str,
    select_err: Option<mimir_storage::series::StorageError>,
    federation: bool,
) -> Harness {
    harness_full(cfg, limits, engine, select_err, federation, false)
}

fn harness_full(
    cfg: MimirConfig,
    limits: LimitsConfig,
    engine: &str,
    select_err: Option<mimir_storage::series::StorageError>,
    federation: bool,
    lbac: bool,
) -> Harness {
    let seen = Arc::new(Seen::default());
    let fake: Arc<dyn Queryable> = Arc::new(FakeQueryable {
        series: vec![
            series(
                &["__name__", "audit_counter", "job", "demo"],
                &[(1_000, 13.0)],
            ),
            series(
                &["__name__", "audit_counter", "job", "other"],
                &[(1_000, 7.0)],
            ),
        ],
        seen: Arc::clone(&seen),
        select_err,
    });
    harness_from(cfg, limits, engine, fake, seen, federation, lbac)
}

fn harness_from(
    cfg: MimirConfig,
    limits: LimitsConfig,
    engine: &str,
    fake: Arc<dyn Queryable>,
    seen: Arc<Seen>,
    federation: bool,
    lbac: bool,
) -> Harness {
    let ruler_queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::clone(&fake)),
    );
    let registry = prometheus::Registry::new();
    let search_queryable =
        crate::targets_querier::querier_search_queryable(fake, federation, lbac, Some(&registry))
            .unwrap();
    let queryable: Arc<dyn Queryable> = Arc::new(
        mimir_querier::error_translate_queryable::ErrorTranslateQueryable::new(Arc::clone(
            &search_queryable,
        )),
    );
    let mut streaming_opts = mimir_streamingpromql::EngineOptions::default();
    streaming_opts.lookback_delta_ms = 300_000;
    let streaming_engine = Arc::new(
        mimir_streamingpromql::Engine::new(
            streaming_opts,
            mimir_streamingpromql::QueryLimits::default(),
        )
        .unwrap(),
    );
    let mut classic_opts = classic::engine::EngineOpts::default();
    classic_opts.lookback_delta = std::time::Duration::from_secs(300);
    let module = QuerierModule {
        queryable,
        search_queryable,
        ruler_queryable,
        request_metrics: Arc::new(mimir_querier::dispatcher::RequestMetrics::new(Some(
            &prometheus::Registry::new(),
        ))),
        classic_engine: Arc::new(classic::Engine::new(classic_opts)),
        streaming_engine,
        service: mimir_common::services::basic_service(None, None, None),
        ring: None,
        extra_services: Vec::new(),
        engine: engine.to_string(),
        fallback: false,
        overrides: Overrides::new(limits),
        distributor: None,
        register_query_api: true,
        register_worker_module: false,
        register_querier_ring: false,
        tenant_federation_enabled: federation,
        tenant_federation_max_tenants: 0,
        label_access_control_enabled: lbac,
        exemplar_tenants_queried: federation.then(|| {
            mimir_querier::tenantfederation::new_exemplar_tenants_queried_histogram(
                &registry,
                Default::default(),
            )
            .unwrap()
        }),
        config: Arc::new(cfg),
        query_timeout: std::time::Duration::from_secs(120),
    };
    Harness {
        module: Arc::new(module),
        seen,
        registry,
    }
}

pub(super) fn harness_with_queryable(
    cfg: MimirConfig,
    limits: LimitsConfig,
    queryable: Arc<dyn Queryable>,
) -> Harness {
    harness_from(
        cfg,
        limits,
        "mimir",
        queryable,
        Arc::new(Seen::default()),
        false,
        false,
    )
}

pub(super) fn harness() -> Harness {
    harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    )
}

fn config(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
    cfg
}

pub(super) struct Captured {
    pub(super) status: u16,
    pub(super) headers: HeaderMap,
    body: Vec<u8>,
}

impl Captured {
    pub(super) fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
    fn content_type(&self) -> &str {
        self.headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    }
}

pub(super) async fn capture(response: Response) -> Captured {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    Captured {
        status,
        headers,
        body,
    }
}

pub(super) fn request(
    method: &str,
    uri: &str,
    org: Option<&str>,
    body: Option<(&str, Vec<u8>)>,
) -> Request {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(org) = org {
        builder = builder.header("X-Scope-OrgID", org);
    }
    let body = match body {
        Some((content_type, bytes)) => {
            builder = builder.header("Content-Type", content_type);
            Body::from(bytes)
        }
        None => Body::empty(),
    };
    builder.body(body).unwrap()
}

pub(super) async fn worker(h: &Harness, method: &str, uri: &str, org: Option<&str>) -> Captured {
    capture(route_query_request(Arc::clone(&h.module), request(method, uri, org, None)).await).await
}

async fn external(h: &Harness, req: Request) -> Captured {
    use tower::ServiceExt;
    let router = register_routes(axum::Router::new(), Arc::clone(&h.module));
    capture(router.oneshot(req).await.unwrap()).await
}

const T: &str = "time=21";

#[tokio::test(flavor = "multi_thread")]
async fn tenant_is_validated_before_any_read_route() {
    let h = harness();
    let missing = worker(&h, "GET", "/prometheus/api/v1/labels", None).await;
    assert_eq!(missing.status, 401);
    assert_eq!(missing.text(), "no org id\n");
    assert_eq!(missing.content_type(), "text/plain; charset=utf-8");

    let multi = worker(&h, "GET", "/prometheus/api/v1/labels", Some("a|b")).await;
    assert_eq!(multi.status, 422);
    assert_eq!(
        multi.text(),
        "too many tenant IDs present in the request. max: 1 actual: 2\n"
    );

    let unsafe_id = worker(&h, "GET", "/prometheus/api/v1/labels", Some("..")).await;
    assert_eq!(unsafe_id.status, 401);
    assert_eq!(unsafe_id.text(), "tenant ID is '.' or '..'\n");

    let ok = worker(&h, "GET", "/prometheus/api/v1/labels", Some("team:meta")).await;
    assert_eq!(ok.status, 200);
    assert_eq!(h.seen.tenants.lock().unwrap().last().unwrap(), "team");

    let federated = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        true,
    );
    let resp = worker(&federated, "GET", "/prometheus/api/v1/labels", Some("b|a")).await;
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":[\"__name__\",\"__tenant_id__\",\"job\"]}"
    );
    let mut seen_tenants = federated.seen.tenants.lock().unwrap().clone();
    seen_tenants.sort();
    assert_eq!(seen_tenants, vec!["a".to_string(), "b".to_string()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_federation_merges_series_with_tenant_label() {
    let federated = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        true,
    );
    let resp = worker(
        &federated,
        "GET",
        "/prometheus/api/v1/series?match%5B%5D=audit_counter%7Bjob%3D%22demo%22%7D",
        Some("b|a"),
    )
    .await;
    assert_eq!(resp.status, 200, "{}", resp.text());
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":[{\"__name__\":\"audit_counter\",\"__tenant_id__\":\"a\",\"job\":\"demo\"},{\"__name__\":\"audit_counter\",\"__tenant_id__\":\"b\",\"job\":\"demo\"}]}"
    );
    let only_b = worker(
        &federated,
        "GET",
        "/prometheus/api/v1/query?query=sum(audit_counter%7B__tenant_id__%3D%22b%22%7D)&time=21",
        Some("b|a"),
    )
    .await;
    assert_eq!(only_b.text(), "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[21,\"20\"]}]}}");

    let single = worker(
        &federated,
        "GET",
        "/prometheus/api/v1/series?match%5B%5D=audit_counter%7Bjob%3D%22demo%22%7D",
        Some("a"),
    )
    .await;
    assert_eq!(
        single.text(),
        "{\"status\":\"success\",\"data\":[{\"__name__\":\"audit_counter\",\"job\":\"demo\"}]}"
    );
    let (count, sum) = histogram_samples(
        &federated.registry,
        "cortex_querier_federation_tenants_queried",
    );
    assert!(count >= 3, "{count}");
    assert!(sum >= 5.0, "{sum}");
}

#[tokio::test]
async fn httpgrpc_stream_error_after_headers_is_a_500_not_an_empty_200() {
    let chunks: Vec<Result<bytes::Bytes, std::io::Error>> = vec![
        Ok(bytes::Bytes::from_static(b"{\"status\":\"succ")),
        Err(std::io::Error::other("series set failed mid-stream")),
    ];
    let response = response(
        200,
        Some("application/json"),
        Body::from_stream(futures::stream::iter(chunks)),
    );
    assert_eq!(response.status(), 200);

    let out = into_httpgrpc_response(response, 1024, None).await;
    let body = String::from_utf8_lossy(&out.body).into_owned();
    assert_eq!(out.code, 500, "{body}");
    assert!(body.contains("series set failed mid-stream"), "{body}");
    assert!(
        out.headers.is_empty(),
        "Go sends the 500 without a Content-Type: {:?}",
        out.headers
    );
}

#[tokio::test]
async fn httpgrpc_response_over_the_size_limit_is_a_413() {
    let ok =
        into_httpgrpc_response(response(200, Some("text/plain"), "0123456789"), 10, None).await;
    assert_eq!((ok.code, ok.body.len()), (200, 10));

    let over =
        into_httpgrpc_response(response(200, Some("text/plain"), "0123456789!"), 10, None).await;
    assert_eq!(over.code, 413);
    assert!(
        String::from_utf8_lossy(&over.body).contains("response larger than the max message size")
    );
    assert!(over.headers.is_empty(), "{:?}", over.headers);

    let Err(err) = mimir_frontend::querymiddleware::decode_metrics_query_response(
        over.code as u16,
        &axum::http::HeaderMap::new(),
        &over.body,
    ) else {
        panic!("a 413 is an error");
    };
    let api = err.api_error.expect("a 413 maps to an API error");
    assert_eq!(
        api.error_type,
        mimir_frontend::querymiddleware::APIErrorType::TooLargeEntry
    );
}

#[tokio::test]
async fn configured_httpgrpc_limit_is_honored() {
    let mut cfg = MimirConfig::default();
    assert_eq!(httpgrpc_max_response_bytes(&cfg), 100 * 1024 * 1024);
    cfg.server.grpc_server_max_send_msg_size = 8 * 1024 * 1024;
    assert_eq!(httpgrpc_max_response_bytes(&cfg), 100 * 1024 * 1024);
    cfg.extra_sections.insert(
        "frontend_worker".to_string(),
        serde_yaml::from_str("grpc_client_config:\n  max_send_msg_size: 268435456\n").unwrap(),
    );
    let limit = httpgrpc_max_response_bytes(&cfg);
    assert_eq!(limit, 256 * 1024 * 1024);

    let body = vec![b'x'; 140 * 1024 * 1024];
    let out = into_httpgrpc_response(response(200, Some("text/plain"), body), limit, None).await;
    assert_eq!((out.code, out.body.len()), (200, 140 * 1024 * 1024));
}

#[tokio::test]
async fn worker_response_over_the_server_send_limit_is_served_under_the_worker_limit() {
    let mut cfg = MimirConfig::default();
    cfg.server.grpc_server_max_send_msg_size = 8 * 1024 * 1024;
    let limit = httpgrpc_max_response_bytes(&cfg);
    let body = vec![b'x'; 10 * 1024 * 1024];
    let out = into_httpgrpc_response(response(200, Some("text/plain"), body), limit, None).await;
    assert_eq!((out.code, out.body.len()), (200, 10 * 1024 * 1024));
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_requests_longer_than_http_uri_allows_are_served_like_go() {
    let h = harness();
    for len in [100, 70_000, 200_000] {
        let url = format!(
            "/prometheus/api/v1/query?query=count%28audit_counter%7Bjob%21%3D%22{}%22%7D%29&{T}",
            "x".repeat(len)
        );
        let resp = serve_query_http(
            Arc::clone(&h.module),
            &HttpRequest {
                method: "GET".to_string(),
                url,
                headers: vec![HttpGrpcHeader {
                    key: "X-Scope-OrgID".to_string(),
                    values: vec!["a".to_string()],
                }],
                body: Default::default(),
            },
        )
        .await;
        let body = String::from_utf8_lossy(&resp.body).into_owned();
        assert_eq!(resp.code, 200, "len={len}: {body}");
        assert_eq!(
            body,
            "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[21,\"2\"]}]}}",
            "len={len}"
        );
    }
}

fn lbac_header(tenant: &str, selector: &str) -> String {
    let (matchers, result) = mimir_promql::parse::parse_metric_selector(selector);
    result.unwrap();
    mimir_querier::labelaccess::policy_to_header_value(
        tenant,
        &mimir_querier::labelaccess::LabelPolicy {
            selector: matchers.unwrap(),
        },
    )
    .unwrap()
}

async fn worker_with_policy(h: &Harness, uri: &str, org: &str, policies: &[String]) -> Captured {
    let mut req = request("GET", uri, Some(org), None);
    for policy in policies {
        req.headers_mut().append(
            mimir_querier::labelaccess::HTTP_HEADER_KEY,
            axum::http::HeaderValue::from_str(policy).unwrap(),
        );
    }
    capture(route_query_request(Arc::clone(&h.module), req).await).await
}

#[tokio::test(flavor = "multi_thread")]
async fn label_access_policies_filter_series_labels_and_queries() {
    let h = harness_full(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
        true,
    );
    let demo = [lbac_header("t", "{job=\"demo\"}")];

    let series = worker_with_policy(
        &h,
        "/prometheus/api/v1/series?match%5B%5D=audit_counter",
        "t",
        &demo,
    )
    .await;
    assert_eq!(
        series.text(),
        "{\"status\":\"success\",\"data\":[{\"__name__\":\"audit_counter\",\"job\":\"demo\"}]}"
    );
    let values = worker_with_policy(&h, "/prometheus/api/v1/label/job/values", "t", &demo).await;
    assert_eq!(
        values.text(),
        "{\"status\":\"success\",\"data\":[\"demo\"]}"
    );
    let query = worker_with_policy(
        &h,
        "/prometheus/api/v1/query?query=sum(audit_counter)&time=21",
        "t",
        &demo,
    )
    .await;
    assert_eq!(query.text(), "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[21,\"13\"]}]}}");

    let both = [
        lbac_header("t", "{job=\"demo\"}"),
        lbac_header("t", "{job=\"other\"}"),
    ];
    let union = worker_with_policy(
        &h,
        "/prometheus/api/v1/query?query=sum(audit_counter)&time=21",
        "t",
        &both,
    )
    .await;
    assert_eq!(union.text(), "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{},\"value\":[21,\"20\"]}]}}");

    let other_tenant =
        worker_with_policy(&h, "/prometheus/api/v1/label/job/values", "u", &demo).await;
    assert_eq!(
        other_tenant.text(),
        "{\"status\":\"success\",\"data\":[\"demo\",\"other\"]}"
    );
    let no_header = worker_with_policy(&h, "/prometheus/api/v1/label/job/values", "t", &[]).await;
    assert_eq!(
        no_header.text(),
        "{\"status\":\"success\",\"data\":[\"demo\",\"other\"]}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn label_access_middleware_rejects_invalid_policies_and_cardinality_endpoints() {
    let h = harness_full(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
        true,
    );
    let bad = worker_with_policy(
        &h,
        "/prometheus/api/v1/labels",
        "t",
        &["garbage".to_string()],
    )
    .await;
    assert_eq!(bad.status, 400);
    assert_eq!(
        bad.text(),
        "invalid label policy header value, unable to parse tenant and selector\n"
    );
    assert_eq!(bad.content_type(), "text/plain; charset=utf-8");

    let demo = [lbac_header("t", "{job=\"demo\"}")];
    let cardinality =
        worker_with_policy(&h, "/prometheus/api/v1/cardinality/label_names", "t", &demo).await;
    assert_eq!(cardinality.status, 400);
    assert_eq!(
        cardinality.text(),
        "/prometheus/api/v1/cardinality/label_names endpoint doesn't support access policies with label-based access control\n"
    );

    let disabled = harness();
    let ignored = worker_with_policy(
        &disabled,
        "/prometheus/api/v1/labels",
        "t",
        &["garbage".to_string()],
    )
    .await;
    assert_eq!(ignored.status, 200, "{}", ignored.text());
}

type SeenExemplarSelects = Arc<Mutex<Vec<(String, Vec<Vec<String>>)>>>;

struct FakeExemplars {
    seen: SeenExemplarSelects,
}

struct FakeExemplarQuerier {
    tenant: String,
    seen: SeenExemplarSelects,
}

impl query::TenantExemplarQueryable for FakeExemplars {
    type Querier = FakeExemplarQuerier;
    fn exemplar_querier(&self, tenant: &str) -> Result<FakeExemplarQuerier, String> {
        Ok(FakeExemplarQuerier {
            tenant: tenant.to_string(),
            seen: Arc::clone(&self.seen),
        })
    }
}

impl mimir_querier::tenantfederation::ExemplarQuerier for FakeExemplarQuerier {
    fn select(
        &self,
        _start: i64,
        _end: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<query::ExemplarQueryResult>, String> {
        self.seen.lock().unwrap().push((
            self.tenant.clone(),
            matchers
                .iter()
                .map(|set| set.iter().map(ToString::to_string).collect())
                .collect(),
        ));
        Ok(["demo", "other"]
            .iter()
            .map(|job| query::ExemplarQueryResult {
                series_labels: mimir_tsdb::labels::Labels::from_pairs([
                    ("__name__", "up"),
                    ("job", *job),
                ]),
                exemplars: vec![mimir_querier::labelaccess::Exemplar {
                    labels: mimir_tsdb::labels::Labels::from_pairs([("trace_id", "abc")]),
                    value: 1.0,
                    timestamp_ms: 1_000,
                }],
            })
            .collect())
    }
}

fn exemplar_series(results: &[query::ExemplarQueryResult]) -> Vec<String> {
    results
        .iter()
        .map(|r| r.series_labels.to_string())
        .collect()
}

#[test]
fn exemplar_queryable_chain_applies_federation_and_label_access() {
    let up = vec![vec![LabelMatcher::new(
        mimir_tsdb::matcher::MatchType::Equal,
        "__name__",
        "up",
    )
    .unwrap()]];
    let seen = Arc::new(Mutex::new(Vec::new()));
    let fake = || FakeExemplars {
        seen: Arc::clone(&seen),
    };
    let background = mimir_common::propagation::Context::background();

    let federated = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        true,
    );
    let results =
        query::select_exemplars(&federated.module, fake(), "a|b", &background, 0, 10, &up).unwrap();
    assert_eq!(
        exemplar_series(&results),
        vec![
            "{__name__=\"up\", __tenant_id__=\"a\", job=\"demo\"}",
            "{__name__=\"up\", __tenant_id__=\"a\", job=\"other\"}",
            "{__name__=\"up\", __tenant_id__=\"b\", job=\"demo\"}",
            "{__name__=\"up\", __tenant_id__=\"b\", job=\"other\"}",
        ]
    );
    let single =
        query::select_exemplars(&federated.module, fake(), "a", &background, 0, 10, &up).unwrap();
    assert_eq!(
        exemplar_series(&single),
        vec![
            "{__name__=\"up\", job=\"demo\"}",
            "{__name__=\"up\", job=\"other\"}"
        ]
    );
    assert_eq!(
        histogram_samples(
            &federated.registry,
            "cortex_querier_federation_exemplar_tenants_queried"
        ),
        (2, 3.0)
    );

    let lbac = harness_full(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
        true,
    );
    let err =
        query::select_exemplars(&lbac.module, fake(), "t", &background, 0, 10, &up).unwrap_err();
    assert_eq!(err, "no label matcher source");

    let mut headers = HeaderMap::new();
    headers.append(
        mimir_querier::labelaccess::HTTP_HEADER_KEY,
        lbac_header("t", "{job=\"demo\"}").parse().unwrap(),
    );
    let one = crate::targets_querier::query_propagation_with(&headers, true);
    seen.lock().unwrap().clear();
    query::select_exemplars(&lbac.module, fake(), "t", &one, 0, 10, &up).unwrap();
    assert_eq!(
        seen.lock().unwrap()[0].1,
        vec![vec![
            "__name__=\"up\"".to_string(),
            "job=\"demo\"".to_string()
        ]]
    );

    headers.append(
        mimir_querier::labelaccess::HTTP_HEADER_KEY,
        lbac_header("t", "{job=\"nope\"}").parse().unwrap(),
    );
    let two = crate::targets_querier::query_propagation_with(&headers, true);
    let filtered = query::select_exemplars(&lbac.module, fake(), "t", &two, 0, 10, &up).unwrap();
    assert_eq!(
        exemplar_series(&filtered),
        vec!["{__name__=\"up\", job=\"demo\"}"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_follow_prometheus_http_prefix_and_upstream_methods() {
    let h = harness();
    assert_eq!(
        worker(&h, "PUT", "/prometheus/api/v1/query?query=1", Some("t"))
            .await
            .status,
        405
    );
    assert_eq!(
        worker(&h, "POST", "/prometheus/api/v1/label/job/values", Some("t"))
            .await
            .status,
        405
    );
    assert_eq!(
        worker(&h, "GET", "/prometheus/api/v1/read", Some("t"))
            .await
            .status,
        405
    );
    let bare = worker(&h, "GET", "/api/v1/query?query=1", Some("t")).await;
    assert_eq!(bare.status, 404);
    assert_eq!(bare.text(), "404 page not found\n");
    assert_eq!(
        worker(&h, "GET", "/api/prom/api/v1/query?query=1", Some("t"))
            .await
            .status,
        404
    );

    let custom = harness_with(
        config("api:\n  prometheus_http_prefix: /prom\n"),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    );
    assert_eq!(
        worker(
            &custom,
            "GET",
            &format!("/prom/api/v1/query?query=1&{T}"),
            Some("t")
        )
        .await
        .status,
        200
    );
    assert_eq!(
        worker(
            &custom,
            "GET",
            &format!("/prometheus/api/v1/query?query=1&{T}"),
            Some("t")
        )
        .await
        .status,
        404
    );
    let ext = external(
        &custom,
        request(
            "GET",
            &format!("/prom/api/v1/query?query=1&{T}"),
            Some("t"),
            None,
        ),
    )
    .await;
    assert_eq!(ext.status, 200);
    let put = external(
        &custom,
        request("PUT", "/prom/api/v1/query?query=1", Some("t"), None),
    )
    .await;
    assert_eq!(put.status, 405);

    let names: Vec<String> = internal_routes(&h.module)
        .iter()
        .map(|r| r.template.clone())
        .collect();
    for suffix in [
        "cardinality/label_names",
        "cardinality/label_values",
        "cardinality/active_series",
        "cardinality/active_native_histogram_metrics",
        "search/metric_names",
        "search/label_names",
        "search/label_values",
        "read",
    ] {
        assert!(
            names.contains(&format!("/prometheus/api/v1/{suffix}")),
            "{suffix}"
        );
    }
    assert!(!names.iter().any(|n| n.ends_with("status/buildinfo")));
    let ext_names: Vec<String> = external_routes(&h.module)
        .iter()
        .map(|r| r.template.clone())
        .collect();
    assert!(ext_names.contains(&"/prometheus/api/v1/status/buildinfo".to_string()));
    assert_eq!(user_stats_route().template, "/api/v1/user_stats");
}

#[tokio::test(flavor = "multi_thread")]
async fn route_label_is_the_mux_route_name() {
    let h = harness();
    let routes = internal_routes(&h.module);
    let label_values = routes
        .iter()
        .find(|r| r.endpoint == Endpoint::LabelValues)
        .unwrap();
    assert_eq!(label_values.name, "prometheus_api_v1_label_name_values");
    worker(&h, "GET", "/prometheus/api/v1/label/job/values", Some("t")).await;
    worker(
        &h,
        "GET",
        "/prometheus/api/v1/label/instance/values",
        Some("t"),
    )
    .await;
    let metric = h.module.request_metrics.request_duration.as_ref().unwrap();
    assert_eq!(
        metric
            .with_label_values(&["GET", "prometheus_api_v1_label_name_values", "200", "false"])
            .get_sample_count(),
        2
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn buildinfo_reports_the_live_config() {
    let h = harness_with(config("ingest_storage:\n  enabled: true\n  kafka:\n    address: localhost:9092\n    topic: t\n"), LimitsConfig::default(), "mimir", None, false);
    let resp = external(
        &h,
        request("GET", "/prometheus/api/v1/status/buildinfo", None, None),
    )
    .await;
    assert_eq!(resp.status, 200);
    assert!(
        resp.text().contains("\"ingest_storage\":\"true\""),
        "{}",
        resp.text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lookback_delta_override_is_honoured_by_both_engines() {
    for engine in ["mimir", "prometheus"] {
        let h = harness_with(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            None,
            false,
        );
        let url = "/prometheus/api/v1/query?query=audit_counter%7Bjob%3D%22demo%22%7D&time=21";
        let default = worker(&h, "GET", url, Some("t")).await;
        assert_eq!(default.status, 200, "{engine}: {}", default.text());
        assert!(
            default.text().contains("\"13\""),
            "{engine}: {}",
            default.text()
        );
        let short = worker(&h, "GET", &format!("{url}&lookback_delta=1s"), Some("t")).await;
        assert_eq!(
            short.text(),
            "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[]}}",
            "{engine}"
        );
        let bad = worker(&h, "GET", &format!("{url}&lookback_delta=x"), Some("t")).await;
        assert_eq!(bad.status, 400);
        assert_eq!(bad.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"error parsing lookback delta duration: cannot parse \\\"x\\\" to a valid duration\"}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn limit_truncates_query_results_with_warning() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=21&limit=1",
        Some("t"),
    )
    .await;
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"__name__\":\"audit_counter\",\"job\":\"demo\"},\"value\":[21,\"13\"]}]},\"warnings\":[\"results truncated due to limit\"]}"
    );
    let range = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_range?query=audit_counter&start=1&end=2&step=1&limit=1",
        Some("t"),
    )
    .await;
    assert!(
        range
            .text()
            .contains("\"warnings\":[\"results truncated due to limit\"]"),
        "{}",
        range.text()
    );
    let bad = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=1&limit=abc",
        Some("t"),
    )
    .await;
    assert_eq!(bad.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"limit\\\": strconv.Atoi: parsing \\\"abc\\\": invalid syntax\"}");
}

#[tokio::test(flavor = "multi_thread")]
async fn form_post_bodies_are_read_with_go_precedence() {
    let h = harness();
    let form = |body: &str| {
        Some((
            "application/x-www-form-urlencoded",
            body.as_bytes().to_vec(),
        ))
    };
    let query = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/query?query=2",
                Some("t"),
                form("query=1%2B1&time=21"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        query.text(),
        "{\"status\":\"success\",\"data\":{\"resultType\":\"scalar\",\"result\":[21,\"2\"]}}"
    );
    let fmt = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/format_query",
                Some("t"),
                form("query=sum(up)"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(fmt.text(), "{\"status\":\"success\",\"data\":\"sum(up)\"}");
    let series = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/series",
                Some("t"),
                form("match%5B%5D=audit_counter%7Bjob%3D%22demo%22%7D"),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        series.text(),
        "{\"status\":\"success\",\"data\":[{\"__name__\":\"audit_counter\",\"job\":\"demo\"}]}"
    );
}

#[tokio::test]
async fn storage_errors_classify_as_internal_on_current_thread_runtime() {
    let storage = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        Some("store-gateway unavailable"),
        false,
    );
    let resp = worker(
        &storage,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 500, "{}", resp.text());
    assert!(
        resp.text().contains("\"errorType\":\"internal\""),
        "{}",
        resp.text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_errors_map_like_return_api_error() {
    let h = harness();
    let parse = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=1+%2B&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(parse.status, 400);
    assert_eq!(parse.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"query\\\": 1:4: parse error: unexpected end of input\"}");
    let unclosed = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=sum(vector(1)&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(unclosed.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"query\\\": 1:14: parse error: unclosed left parenthesis\"}");

    let storage = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        Some("store-gateway unavailable"),
        false,
    );
    let resp = worker(
        &storage,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 500, "{}", resp.text());
    assert!(
        resp.text().contains("\"errorType\":\"internal\""),
        "{}",
        resp.text()
    );

    let limit = harness_with_error(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        Some(mimir_storage::series::StorageError::new(
            mimir_config::limits::new_limit_error(
                "the query exceeded the maximum number of series (limit: 1 series) (err-mimir-max-series-per-query)",
            ),
        )),
        false,
    );
    let resp = worker(
        &limit,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 422, "{}", resp.text());
    assert!(
        resp.text().contains("\"errorType\":\"execution\""),
        "{}",
        resp.text()
    );

    let series = worker(
        &storage,
        "GET",
        "/prometheus/api/v1/series?match[]=audit_counter",
        Some("t"),
    )
    .await;
    assert_eq!(series.status, 500, "{}", series.text());
}

#[tokio::test(flavor = "multi_thread")]
async fn time_and_step_parameters_are_validated() {
    let h = harness();
    let no_start = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_range?query=up&end=1&step=60",
        Some("t"),
    )
    .await;
    assert_eq!(no_start.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"start\\\": cannot parse \\\"\\\" to a valid timestamp\"}");
    let no_step = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_range?query=up&start=0&end=1",
        Some("t"),
    )
    .await;
    assert_eq!(no_step.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"step\\\": cannot parse \\\"\\\" to a valid duration\"}");
    let inf = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_range?query=up&start=0&end=1&step=Inf",
        Some("t"),
    )
    .await;
    assert_eq!(inf.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"step\\\": cannot parse \\\"Inf\\\" to a valid duration. It overflows int64\"}");
    for path in [
        "labels",
        "label/job/values",
        "series?match[]=up&x=1",
        "query_exemplars?query=up&x=1",
    ] {
        let sep = if path.contains('?') { '&' } else { '?' };
        let resp = worker(
            &h,
            "GET",
            &format!("/prometheus/api/v1/{path}{sep}start=garbage"),
            Some("t"),
        )
        .await;
        assert_eq!(resp.status, 400, "{path}");
        assert!(
            resp.text().contains("invalid parameter \\\"start\\\": invalid time value for 'start': cannot parse \\\"garbage\\\" to a valid timestamp"),
            "{path}: {}",
            resp.text()
        );
    }
    let timeout = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=1&timeout=0",
        Some("t"),
    )
    .await;
    assert_eq!(timeout.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"timeout\\\": timeout must be positive, got 0s\"}");
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_matchers_are_rejected() {
    let h = harness();
    for path in [
        "series?match[]=%7Bfoo%3D%22%22%7D",
        "labels?match[]=%7B__name__%3D~%22.*%22%7D",
    ] {
        let resp = worker(&h, "GET", &format!("/prometheus/api/v1/{path}"), Some("t")).await;
        assert_eq!(resp.status, 400, "{path}");
        assert!(
            resp.text()
                .contains("match[] must contain at least one non-empty matcher"),
            "{}",
            resp.text()
        );
    }
}

#[test]
fn exemplars_use_prometheus_json_shape() {
    let series = mimir_proto::cortexpb::TimeSeries {
        labels: vec![mimir_proto::cortexpb::LabelPair::from_strs(
            "__name__", "up",
        )],
        exemplars: vec![mimir_proto::cortexpb::Exemplar {
            labels: vec![mimir_proto::cortexpb::LabelPair::from_strs(
                "trace_id", "abc",
            )],
            value: 1.5,
            timestamp_ms: 1_600_000_000_123,
        }],
        ..Default::default()
    };
    assert_eq!(
        query::exemplars_json(&[query::timeseries_to_exemplar_result(&series)]),
        "[{\"seriesLabels\":{\"__name__\":\"up\"},\"exemplars\":[{\"labels\":{\"trace_id\":\"abc\"},\"value\":\"1.5\",\"timestamp\":1600000000.123}]}]"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn exemplars_without_selectors_answer_no_content() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_exemplars?query=1",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 204);
    assert!(resp.body.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_parse_errors_use_the_metadata_error_body() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/metadata?limit=abc",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.text(),
        "{\"status\":\"error\",\"error\":\"limit must be a number\"}"
    );
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/metadata?limit_per_metric=1.5",
        Some("t"),
    )
    .await;
    assert_eq!(
        resp.text(),
        "{\"status\":\"error\",\"error\":\"limit_per_metric must be a number\"}"
    );
    let ok = worker(&h, "GET", "/prometheus/api/v1/metadata", Some("t")).await;
    assert_eq!(ok.text(), "{\"status\":\"success\",\"data\":{}}");
}

#[test]
fn native_histograms_are_encoded_like_json_codec() {
    use mimir_tsdb::chunkenc::{FloatHistogram, HistogramSpan};
    let h = FloatHistogram {
        schema: 0,
        count: 2.0,
        sum: 1.5,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![2.0],
        ..FloatHistogram::default()
    };
    let mut out = String::new();
    json::write_sample(
        &mut out,
        &Labels::from_strings(&["__name__", "h"]),
        1_500,
        0.0,
        Some(&h),
    );
    assert_eq!(
        out,
        "{\"metric\":{\"__name__\":\"h\"},\"histogram\":[1.500,{\"count\":\"2\",\"sum\":\"1.5\",\"buckets\":[[0,\"0.5\",\"1\",\"2\"]]}]}"
    );
    let mut matrix = String::new();
    json::write_series(
        &mut matrix,
        &Labels::from_strings(&["a", "b"]),
        std::iter::empty(),
        [(2_000, &h)].into_iter(),
    );
    assert!(
        matrix.starts_with("{\"metric\":{\"a\":\"b\"},\"histograms\":[[2,{"),
        "{matrix}"
    );
}

#[test]
fn float_strings_follow_go_formatting() {
    assert_eq!(
        json::scalar(21_000, 1.2e-12).unwrap(),
        "[21,\"0.0000000000012\"]"
    );
    assert_eq!(
        json::scalar(21_000, 1.2e21).unwrap(),
        "[21,\"1200000000000000000000\"]"
    );
    assert_eq!(json::scalar(21_000, f64::NAN).unwrap(), "[21,\"NaN\"]");
    let mut out = String::new();
    json::write_marshal_float(&mut out, 1.2e-7);
    json::write_marshal_float(&mut out, 1e21);
    json::write_marshal_float(&mut out, 0.00001);
    json::write_marshal_float(&mut out, f64::NEG_INFINITY);
    assert_eq!(out, "\"1.2e-07\"\"1e+21\"\"0.00001\"\"-Inf\"");
    // Floats exactly between two shortest decimals.
    out.clear();
    json::write_marshal_float(&mut out, 2f64.powi(-25));
    json::write_marshal_float(&mut out, 101_390_447_851_464.0 + 0.125);
    assert_eq!(out, "\"2.9802322387695312e-08\"\"101390447851464.12\"");
    let mut ts = String::new();
    json::write_timestamp(&mut ts, -1_500);
    assert_eq!(ts, "-1.500");
    assert_eq!(
        json::string("a<b>&\u{2028}\u{1}", json::Escape::Jsoniter),
        "\"a\\u003cb\\u003e\\u0026\\u2028\\u0001\""
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn format_query_uses_the_mimir_function_registry() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/format_query?query=holt_winters(up%5B5m%5D%2C0.2%2C0.4)",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 200, "{}", resp.text());
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":\"double_exponential_smoothing(up[5m], 0.2, 0.4)\"}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cardinality_routes_check_tenant_limits_and_decode_requests() {
    let h = harness();
    let disabled = worker(
        &h,
        "GET",
        "/prometheus/api/v1/cardinality/label_names",
        Some("t"),
    )
    .await;
    assert_eq!(disabled.status, 400);
    assert_eq!(
        disabled.text(),
        "cardinality analysis is disabled for the tenant: t\n"
    );

    let mut limits = LimitsConfig::default();
    limits.cardinality_analysis_enabled = true;
    limits.cardinality_analysis_max_results = 10;
    let enabled = harness_with(MimirConfig::default(), limits, "mimir", None, false);
    let bad_limit = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/cardinality/label_names?limit=x",
        Some("t"),
    )
    .await;
    assert_eq!(
        bad_limit.text(),
        "strconv.Atoi: parsing \"x\": invalid syntax\n"
    );
    let too_big = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/cardinality/label_names?limit=11",
        Some("t"),
    )
    .await;
    assert_eq!(
        too_big.text(),
        "'limit' param cannot be greater than '10'\n"
    );
    let no_names = worker(
        &enabled,
        "POST",
        "/prometheus/api/v1/cardinality/label_values",
        Some("t"),
    )
    .await;
    assert_eq!(no_names.text(), "'label_names[]' param is required\n");
    let no_selector = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/cardinality/active_series",
        Some("t"),
    )
    .await;
    assert_eq!(no_selector.text(), "missing 'selector' parameter\n");
    let bad_count = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/cardinality/label_names?count_method=x",
        Some("t"),
    )
    .await;
    assert_eq!(
        bad_count.text(),
        "invalid 'count_method' param 'x'. valid options are: [active,inmemory]\n"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn search_routes_are_feature_gated() {
    let h = harness();
    let disabled = worker(
        &h,
        "GET",
        "/prometheus/api/v1/search/label_names",
        Some("t"),
    )
    .await;
    assert_eq!(disabled.status, 404);
    assert_eq!(disabled.text(), "{\"status\":\"error\",\"errorType\":\"feature_not_enabled\",\"error\":\"the experimental search API is not enabled\"}\n");
    let enabled = harness_with(
        config("querier:\n  experimental_search_api_enabled: true\n"),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    );
    let missing_label = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/search/label_values",
        Some("t"),
    )
    .await;
    assert_eq!(missing_label.status, 400);
    assert_eq!(missing_label.text(), "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"missing required parameter \\\"label\\\"\"}\n");
    let unsupported = worker(
        &enabled,
        "GET",
        "/prometheus/api/v1/search/metric_names",
        Some("t"),
    )
    .await;
    assert_eq!(unsupported.status, 500);
    assert!(
        unsupported.text().contains("\"errorType\":\"internal\""),
        "{}",
        unsupported.text()
    );
}

pub(super) fn read_request(response_types: Vec<i32>) -> Vec<u8> {
    use mimir_querier::remote_read::{Query, ReadRequest, RemoteLabelMatcher};
    let request = ReadRequest {
        queries: vec![Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 10_000,
            matchers: vec![RemoteLabelMatcher {
                r#type: 0,
                name: "job".to_string(),
                value: "demo".to_string(),
            }],
            hints: None,
        }],
        accepted_response_types: response_types,
    };
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_read_serves_samples_and_streamed_chunks() {
    let h = harness();
    let empty = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/read",
                Some("t"),
                Some(("application/x-protobuf", vec![0])),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(empty.status, 200, "{}", empty.text());
    assert_eq!(empty.content_type(), "application/x-protobuf");
    assert_eq!(empty.headers.get("content-encoding").unwrap(), "snappy");
    assert_eq!(empty.body, vec![0]);

    let samples = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/read",
                Some("t"),
                Some(("application/x-protobuf", read_request(vec![0]))),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(samples.status, 200, "{}", samples.text());
    let decoded = snap::raw::Decoder::new()
        .decompress_vec(&samples.body)
        .unwrap();
    let response = mimir_querier::remote_read::ReadResponse::decode(decoded.as_slice()).unwrap();
    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].timeseries.len(), 1);
    assert_eq!(response.results[0].timeseries[0].samples[0].value, 13.0);

    let streamed = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/read",
                Some("t"),
                Some(("application/x-protobuf", read_request(vec![1]))),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(streamed.status, 200, "{}", streamed.text());
    assert_eq!(
        streamed.content_type(),
        mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS
    );
    let frames = mimir_querier::remote_read::read_chunked_frames(&streamed.body, 1 << 20).unwrap();
    assert_eq!(frames.len(), 1);
    let frame =
        mimir_querier::remote_read::ChunkedReadResponse::decode(frames[0].as_slice()).unwrap();
    assert_eq!(frame.chunked_series.len(), 1);
    assert_eq!(frame.chunked_series[0].chunks.len(), 1);

    let garbage = capture(
        route_query_request(
            Arc::clone(&h.module),
            request(
                "POST",
                "/prometheus/api/v1/read",
                Some("t"),
                Some(("application/x-protobuf", b"zz".to_vec())),
            ),
        )
        .await,
    )
    .await;
    assert_eq!(garbage.status, 400);
    assert_eq!(garbage.content_type(), "text/plain; charset=utf-8");
}

#[tokio::test(flavor = "multi_thread")]
async fn label_values_unescape_utf8_names_and_series_rejects_delete() {
    assert_eq!(labels::unescape_name("U__foo_2e_bar"), "foo.bar");
    assert_eq!(labels::unescape_name("U__a__b"), "a_b");
    assert_eq!(labels::unescape_name("U__bad_zz_"), "U__bad_zz_");
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/label/U__job/values",
        Some("t"),
    )
    .await;
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":[\"demo\",\"other\"]}"
    );
    let delete = worker(
        &h,
        "DELETE",
        "/prometheus/api/v1/series?match[]=up",
        Some("t"),
    )
    .await;
    assert_eq!(delete.status, 405);
    assert_eq!(delete.text(), "Method Not Allowed\n");
}

#[test]
fn form_values_follow_net_http_semantics() {
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "application/x-www-form-urlencoded; charset=utf-8"
            .parse()
            .unwrap(),
    );
    let form = form::Form::parse(
        &axum::http::Method::POST,
        &headers,
        Some("a=query&b=%zz&a=q2"),
        b"a=body",
    );
    assert_eq!(form.all("a"), vec!["body", "query", "q2"]);
    assert_eq!(form.get("b"), "");
    assert_eq!(form.error.as_deref(), Some("invalid URL escape \"%zz\""));
    let get = form::Form::parse(&axum::http::Method::GET, &headers, Some("a=1"), b"a=body");
    assert_eq!(get.get("a"), "1");
    assert_eq!(form::parse_time("1.5").unwrap(), 1_500);
    assert_eq!(
        form::parse_time("-292273086-05-16T16:47:06Z").unwrap(),
        form::MIN_TIME_MS
    );
    assert_eq!(form::parse_duration("1m30s").unwrap(), 90_000_000_000);
    assert_eq!(
        path_join(&["", "/prometheus", "/api/v1"]),
        "/prometheus/api/v1"
    );
    assert_eq!(
        path_join(&["/base/", "prom/", "/api/v1"]),
        "/base/prom/api/v1"
    );
}

mod search_handler {
    use std::collections::BTreeMap;

    use mimir_proto::cortexpb::metric_metadata::MetricType;
    use mimir_proto::cortexpb::MetricMetadata;
    use mimir_storage::lazyquery::{
        MetricMetadataFetcher, SearchHints, SearchParams, SearchQuerier, SearchResult,
        SearchResultSet, VecSearchResultSet,
    };

    use super::*;

    #[derive(Default)]
    struct Fixture {
        results: Vec<SearchResult>,
        warnings: Vec<String>,
        err: Option<mimir_storage::series::StorageError>,
        metadata: Option<BTreeMap<String, MetricMetadata>>,
        last_name: Mutex<Option<String>>,
        last_hints: Mutex<Option<SearchHints>>,
        fetched: Mutex<Vec<Vec<String>>>,
    }

    struct SearchQueryable(Arc<Fixture>);

    impl Queryable for SearchQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(SearchFake(Arc::clone(&self.0))))
        }
    }

    struct SearchFake(Arc<Fixture>);

    impl SearchFake {
        fn set(&self, hints: Option<&SearchHints>) -> Box<dyn SearchResultSet> {
            *self.0.last_hints.lock().unwrap() = hints.cloned();
            Box::new(VecSearchResultSet::new(
                self.0.results.clone(),
                self.0.warnings.iter().cloned().collect(),
                self.0.err.clone(),
            ))
        }
    }

    impl Querier for SearchFake {
        fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
            Some(self)
        }
        fn as_metadata_fetcher(&self) -> Option<&dyn MetricMetadataFetcher> {
            self.0
                .metadata
                .as_ref()
                .map(|_| self as &dyn MetricMetadataFetcher)
        }
        fn select(
            &self,
            _: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    impl SearchQuerier for SearchFake {
        fn search_label_names(
            &self,
            _: &LazyContext,
            _: Option<&SearchParams>,
            hints: Option<&SearchHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SearchResultSet> {
            self.set(hints)
        }
        fn search_label_values(
            &self,
            _: &LazyContext,
            name: &str,
            _: Option<&SearchParams>,
            hints: Option<&SearchHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SearchResultSet> {
            *self.0.last_name.lock().unwrap() = Some(name.to_string());
            self.set(hints)
        }
    }

    impl MetricMetadataFetcher for SearchFake {
        fn fetch_metric_metadata(
            &self,
            _: &LazyContext,
            names: &[String],
            _: &[Vec<LabelMatcher>],
        ) -> Result<BTreeMap<String, MetricMetadata>, String> {
            self.0.fetched.lock().unwrap().push(names.to_vec());
            let md = self.0.metadata.clone().unwrap_or_default();
            Ok(names
                .iter()
                .filter_map(|n| md.get(n).map(|m| (n.clone(), m.clone())))
                .collect())
        }
    }

    fn sr(value: &str, score: f64) -> SearchResult {
        SearchResult {
            value: value.into(),
            score,
            metadata: None,
        }
    }

    fn values(values: &[&str]) -> Vec<SearchResult> {
        values.iter().map(|v| sr(v, 1.0)).collect()
    }

    fn search(fixture: &Arc<Fixture>) -> Harness {
        let cfg = config("querier:\n  experimental_search_api_enabled: true\n");
        harness_from(
            cfg,
            LimitsConfig::default(),
            "mimir",
            Arc::new(SearchQueryable(Arc::clone(fixture))),
            Arc::new(Seen::default()),
            false,
            false,
        )
    }

    async fn get(fixture: &Arc<Fixture>, uri: &str) -> Captured {
        worker(
            &search(fixture),
            "GET",
            &format!("/prometheus/api/v1/search/{uri}"),
            Some("test"),
        )
        .await
    }

    fn lines(c: &Captured) -> Vec<serde_json::Value> {
        c.text()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    // Upstream: pkg/querier/search_handler_test.go::TestSearchLabelNamesHandler_HappyPath
    #[tokio::test(flavor = "multi_thread")]
    async fn label_names_happy_path() {
        let fixture = Arc::new(Fixture {
            results: vec![sr("a", 1.0), sr("b", 0.9)],
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names").await;
        assert_eq!(c.status, 200);
        assert_eq!(c.content_type(), "application/x-ndjson; charset=utf-8");
        assert_eq!(
            c.headers.get("X-Mimir-Stream-Grpc-Response").unwrap(),
            "true"
        );
        assert_eq!(
            c.text(),
            "{\"results\":[{\"name\":\"a\"},{\"name\":\"b\"}]}\n{\"status\":\"success\",\"has_more\":false,\"returned\":2}\n"
        );
    }

    // Upstream: TestSearchLabelNamesHandler_IncludeScoreEmitsScore
    #[tokio::test(flavor = "multi_thread")]
    async fn label_names_include_score_emits_score() {
        let fixture = Arc::new(Fixture {
            results: vec![sr("a", 0.5)],
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names?include_score=true").await;
        assert_eq!(lines(&c)[0]["results"][0]["score"], 0.5);
    }

    // Upstream: TestSearchLabelNamesHandler_BatchBoundaries / ReturnedCountsEveryBatch
    #[tokio::test(flavor = "multi_thread")]
    async fn label_names_batch_boundaries() {
        let fixture = Arc::new(Fixture {
            results: values(&["a", "b", "c", "d", "e"]),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names?limit=10&batch_size=2").await;
        let l = lines(&c);
        assert_eq!(l.len(), 4);
        for (i, want) in [2, 2, 1].into_iter().enumerate() {
            assert_eq!(l[i]["results"].as_array().unwrap().len(), want, "batch {i}");
        }
        assert_eq!(l[3]["has_more"], false);
        assert_eq!(l[3]["returned"], 5);
    }

    // Upstream: TestSearchLabelNamesHandler_HasMoreWhenLimitHit / HasMoreFalseWhenDataExactlyFillsLimit
    #[tokio::test(flavor = "multi_thread")]
    async fn label_names_has_more_uses_the_limit_probe() {
        let fixture = Arc::new(Fixture {
            results: values(&["a", "b", "c"]),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names?limit=2").await;
        let l = lines(&c);
        assert_eq!(
            l[0]["results"].as_array().unwrap().len(),
            2,
            "probe record is dropped"
        );
        assert_eq!(l[1]["has_more"], true);
        assert_eq!(l[1]["returned"], 2);

        let fixture = Arc::new(Fixture {
            results: values(&["a", "b"]),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names?limit=2").await;
        assert_eq!(lines(&c)[1]["has_more"], false);
    }

    // Upstream: TestSearchLabelNamesHandler_ReturnedIsZeroForNoResults / HintsLimitIsLimitPlusOne
    #[tokio::test(flavor = "multi_thread")]
    async fn label_names_no_results_and_hints_limit_probe() {
        let fixture = Arc::new(Fixture::default());
        let c = get(&fixture, "label_names?limit=10").await;
        assert_eq!(
            c.text(),
            "{\"status\":\"success\",\"has_more\":false,\"returned\":0}\n"
        );
        assert_eq!(c.content_type(), "application/x-ndjson; charset=utf-8");
        get(&fixture, "label_names?limit=50").await;
        assert_eq!(
            fixture.last_hints.lock().unwrap().as_ref().unwrap().limit,
            51
        );
        get(&fixture, "label_names?limit=0").await;
        assert_eq!(
            fixture.last_hints.lock().unwrap().as_ref().unwrap().limit,
            0
        );
    }

    // Upstream: TestSearchLabelNamesHandler_WarningsRideOnTrailer / HasMoreWhenClampFires / UnrelatedLimitErrorDoesNotFlipHasMore
    #[tokio::test(flavor = "multi_thread")]
    async fn warnings_ride_on_the_trailer_and_only_search_clamps_flip_has_more() {
        let fixture = Arc::new(Fixture {
            results: values(&["a"]),
            warnings: vec!["source-warning".into()],
            ..Fixture::default()
        });
        let l = lines(&get(&fixture, "label_names").await);
        assert_eq!(l[1]["warnings"], serde_json::json!(["source-warning"]));
        assert_eq!(l[1]["has_more"], false);

        for (uri, flag) in [
            ("label_names?limit=10000", "querier.max-label-names-limit"),
            (
                "label_values?label=instance&limit=10000",
                "querier.max-label-values-limit",
            ),
        ] {
            let fixture = Arc::new(Fixture {
                results: values(&["a", "b", "c", "d", "e"]),
                warnings: vec![
                    mimir_querier::querier::new_max_limit_error(10_000, 5, flag).to_string()
                ],
                ..Fixture::default()
            });
            let l = lines(&get(&fixture, uri).await);
            assert_eq!(l[1]["has_more"], true, "{uri}");
            assert_eq!(l[1]["returned"], 5);
            assert!(l[1]["warnings"][0].as_str().unwrap().contains(flag));
        }

        let fixture = Arc::new(Fixture {
            results: values(&["a", "b", "c", "d", "e"]),
            warnings: vec![mimir_querier::querier::new_max_limit_error(
                10_000,
                5,
                "querier.max-series-query-limit",
            )
            .to_string()],
            ..Fixture::default()
        });
        let l = lines(&get(&fixture, "label_names?limit=10000").await);
        assert_eq!(l[1]["has_more"], false);
    }

    // Upstream: TestSearchLabelNamesHandler_MidStreamErrorRendersErrorTrailer
    #[tokio::test(flavor = "multi_thread")]
    async fn mid_stream_error_renders_an_error_trailer() {
        let fixture = Arc::new(Fixture {
            results: values(&["a"]),
            err: Some("midstream boom".into()),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names").await;
        assert_eq!(c.status, 200);
        assert_eq!(
            c.text(),
            "{\"results\":[{\"name\":\"a\"}]}\n{\"status\":\"error\",\"errorType\":\"internal\",\"error\":\"midstream boom\"}\n"
        );
    }

    // Upstream: TestSearchLabelNamesHandler_PreFlushErrorReturnsJSONEnvelope / PreFlushContextCanceledReturns499
    #[tokio::test(flavor = "multi_thread")]
    async fn pre_flush_errors_return_a_json_envelope() {
        let fixture = Arc::new(Fixture {
            err: Some("pre-flush boom".into()),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names").await;
        assert_eq!(c.status, 500);
        assert_eq!(c.content_type(), "application/json");
        assert!(c.headers.get("X-Mimir-Stream-Grpc-Response").is_none());
        assert_eq!(
            c.text(),
            "{\"status\":\"error\",\"errorType\":\"internal\",\"error\":\"pre-flush boom\"}\n"
        );

        let fixture = Arc::new(Fixture {
            err: Some(mimir_storage::series::StorageError::new(
                mimir_common::errors::ContextError::Canceled,
            )),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_names").await;
        assert_eq!(c.status, 499);
        assert_eq!(lines(&c)[0]["errorType"], "canceled");
    }

    // Upstream: TestSearchLabelValuesHandler_ForwardsLabel / TestSearchMetricNamesHandler_ForwardsMetricNameLabel
    #[tokio::test(flavor = "multi_thread")]
    async fn label_values_and_metric_names_forward_the_label() {
        let fixture = Arc::new(Fixture {
            results: values(&["prod"]),
            ..Fixture::default()
        });
        let c = get(&fixture, "label_values?label=env").await;
        assert_eq!(c.status, 200);
        assert_eq!(fixture.last_name.lock().unwrap().as_deref(), Some("env"));
        assert_eq!(lines(&c)[0]["results"][0]["value"], "prod");
        let c = get(&fixture, "metric_names").await;
        assert_eq!(c.status, 200);
        assert_eq!(
            fixture.last_name.lock().unwrap().as_deref(),
            Some("__name__")
        );
        assert_eq!(lines(&c)[0]["results"][0]["name"], "prod");
    }

    // Upstream: TestSearchMetricNamesHandler include_metadata enrichment, TestSearchLabelValuesHandler_NameLabelNotEnrichedWithMetadata
    #[tokio::test(flavor = "multi_thread")]
    async fn metric_names_include_metadata_enriches_results() {
        let md = MetricMetadata {
            r#type: MetricType::Histogram as i32,
            help: "Latency <ms> & more".into(),
            unit: "seconds".into(),
            ..MetricMetadata::default()
        };
        let fixture = Arc::new(Fixture {
            results: values(&["latency_bucket", "other"]),
            metadata: Some(BTreeMap::from([("latency".to_string(), md)])),
            ..Fixture::default()
        });
        let c = get(&fixture, "metric_names?include_metadata=true").await;
        assert_eq!(
            c.text(),
            "{\"results\":[{\"name\":\"latency_bucket\",\"type\":\"histogram\",\"help\":\"Latency <ms> & more\",\"unit\":\"seconds\"},{\"name\":\"other\"}]}\n{\"status\":\"success\",\"has_more\":false,\"returned\":2}\n"
        );
        assert_eq!(
            *fixture.fetched.lock().unwrap(),
            vec![vec!["latency_bucket", "latency", "other"]]
        );

        let c = get(&fixture, "metric_names").await;
        assert!(
            !c.text().contains("histogram"),
            "metadata is only fetched with include_metadata=true"
        );
        let c = get(
            &fixture,
            "label_values?label=__name__&include_metadata=true",
        )
        .await;
        assert!(
            !c.text().contains("histogram"),
            "label_values is never enriched"
        );
        assert_eq!(fixture.fetched.lock().unwrap().len(), 1);
        let c = get(&fixture, "metric_names?include_metadata=maybe").await;
        assert_eq!(c.status, 400);
    }

    // Upstream: searcherForRequest type-assertion failure
    #[tokio::test(flavor = "multi_thread")]
    async fn queryable_without_search_is_a_server_error() {
        let h = harness_full(
            config("querier:\n  experimental_search_api_enabled: true\n"),
            LimitsConfig::default(),
            "mimir",
            None,
            false,
            true,
        );
        let c = worker(
            &h,
            "GET",
            "/prometheus/api/v1/search/label_names",
            Some("test"),
        )
        .await;
        assert_eq!(c.status, 500);
        assert_eq!(
            c.text(),
            "{\"status\":\"error\",\"errorType\":\"internal\",\"error\":\"queryable does not support search (type *labelaccess.labelAccessQuerier)\"}\n"
        );
    }
}

// Regression test for Finding #1: sub-millisecond step must return 400 Bad Request, never divide-by-zero panic.
#[tokio::test(flavor = "multi_thread")]
async fn query_range_rejects_sub_millisecond_step() {
    for engine in ["mimir", "prometheus"] {
        let h = harness_with(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            None,
            false,
        );
        let resp = worker(
            &h,
            "GET",
            "/prometheus/api/v1/query_range?query=up&start=1&end=2&step=0.0005",
            Some("test"),
        )
        .await;
        assert_eq!(resp.status, 400, "engine={engine} body={}", resp.text());
        assert!(
            resp.text().contains("bad_data"),
            "engine={engine} body={}",
            resp.text()
        );
    }
}

// Regression test for Finding #8: -querier.enable-query-engine-fallback falls back to classic engine.
#[tokio::test(flavor = "multi_thread")]
async fn query_engine_fallback_runs_classic_on_unsupported_and_forced_header() {
    let make_harness = |fallback: bool| {
        let base = harness_with(
            MimirConfig::default(),
            LimitsConfig::default(),
            "mimir",
            None,
            false,
        );
        let mut streaming_opts = mimir_streamingpromql::EngineOptions::default();
        streaming_opts.lookback_delta_ms = 300_000;
        let streaming = mimir_streamingpromql::Engine::new(
            streaming_opts,
            mimir_streamingpromql::QueryLimits::default(),
        )
        .unwrap()
        .with_fallback_metrics(&base.registry)
        .unwrap();
        let mut classic_opts = classic::engine::EngineOpts::default();
        classic_opts.lookback_delta = std::time::Duration::from_secs(300);
        classic_opts.enable_binop_fill_modifiers = true;
        let mut module = (*base.module).clone();
        module.classic_engine = Arc::new(classic::Engine::new(classic_opts));
        module.streaming_engine = Arc::new(streaming);
        module.fallback = fallback;
        Harness {
            module: Arc::new(module),
            seen: base.seen,
            registry: base.registry,
        }
    };

    // 'fill' modifier with __name__ in on() is supported by classic PromQL and rejected as unsupported by MQE.
    let no_fallback = make_harness(false);
    let err_resp = worker(
        &no_fallback,
        "GET",
        "/prometheus/api/v1/query?query=up+%2B+on(__name__)+fill(0)+up&time=21",
        Some("test"),
    )
    .await;
    assert_eq!(
        err_resp.status,
        400,
        "expected error without fallback: {}",
        err_resp.text()
    );
    assert!(err_resp
        .text()
        .contains("not supported by streaming engine"));

    let with_fallback = make_harness(true);
    let ok_instant = worker(
        &with_fallback,
        "GET",
        "/prometheus/api/v1/query?query=up+%2B+on(__name__)+fill(0)+up&time=21",
        Some("test"),
    )
    .await;
    assert_eq!(
        ok_instant.status,
        200,
        "instant fallback failed: {}",
        ok_instant.text()
    );
    assert!(ok_instant.text().contains("\"status\":\"success\""));

    let ok_range = worker(
        &with_fallback,
        "GET",
        "/prometheus/api/v1/query_range?query=up+%2B+on(__name__)+fill(0)+up&start=10&end=21&step=10",
        Some("test"),
    )
    .await;
    assert_eq!(
        ok_range.status,
        200,
        "range fallback failed: {}",
        ok_range.text()
    );
    assert!(ok_range.text().contains("\"status\":\"success\""));

    // Explicit header forces fallback even for supported expressions.
    let mut forced_req = request(
        "GET",
        "/prometheus/api/v1/query?query=up&time=21",
        Some("test"),
        None,
    );
    forced_req.headers_mut().insert(
        mimir_streamingpromql::compat::FORCE_FALLBACK_HEADER_NAME,
        axum::http::HeaderValue::from_static("true"),
    );
    let forced_resp =
        capture(route_query_request(Arc::clone(&with_fallback.module), forced_req).await).await;
    assert_eq!(
        forced_resp.status,
        200,
        "forced fallback failed: {}",
        forced_resp.text()
    );

    let families = with_fallback.registry.gather();
    let unsupported_total: f64 = families
        .iter()
        .find(|f| f.get_name() == "cortex_mimir_query_engine_unsupported_queries_total")
        .map(|f| {
            f.get_metric()
                .iter()
                .map(|m| m.get_counter().get_value())
                .sum()
        })
        .unwrap_or(0.0);
    assert!(
        unsupported_total >= 3.0,
        "expected >=3 fallback observations, got {unsupported_total}"
    );
}

fn unsupported_query_reasons(registry: &prometheus::Registry) -> Vec<String> {
    registry
        .gather()
        .iter()
        .filter(|f| f.get_name() == "cortex_mimir_query_engine_unsupported_queries_total")
        .flat_map(|f| f.get_metric().iter())
        .flat_map(|m| m.get_label().iter().map(|l| l.get_value().to_string()))
        .collect()
}

#[test]
fn only_the_typed_not_supported_error_triggers_fallback_with_a_bounded_reason() {
    use query::not_supported_reason;
    let prefix = mimir_streamingpromql::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE;

    assert_eq!(
        not_supported_reason(&format!("{prefix}: aggregation operation with 'topk'")).as_deref(),
        Some("aggregation operation with 'topk'")
    );
    assert_eq!(
        not_supported_reason(&format!(
            "{prefix}: 'fill' modifier with __name__ in the 'on' clause"
        ))
        .as_deref(),
        Some("'fill' modifier with __name__ in the 'on' clause")
    );
    assert_eq!(
        not_supported_reason(&format!(
            "{prefix}: attacker-controlled free text {{tenant=\"x\"}}"
        ))
        .as_deref(),
        Some("unsupported")
    );

    for err in [
        "metric name \"my_metric is not supported\"",
        "label value \"is not supported\" rejected",
        "1:5: parse error: function is not supported",
        &format!("expanding series: {prefix}: aggregation operation with 'topk'"),
        &format!("{prefix}x: aggregation operation with 'topk'"),
    ] {
        assert_eq!(not_supported_reason(err), None, "{err}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_errors_spoofing_not_supported_text_never_fall_back() {
    let prefix = mimir_streamingpromql::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE;
    for text in [
        format!("{prefix}: 'fill' modifier with __name__ in the 'on' clause"),
        format!("{prefix}: 'evil_fn' function"),
    ] {
        let base = harness_with(
            MimirConfig::default(),
            LimitsConfig::default(),
            "mimir",
            Some(&text),
            false,
        );
        let streaming = mimir_streamingpromql::Engine::new(
            {
                let mut opts = mimir_streamingpromql::EngineOptions::default();
                opts.lookback_delta_ms = 300_000;
                opts
            },
            mimir_streamingpromql::QueryLimits::default(),
        )
        .unwrap()
        .with_fallback_metrics(&base.registry)
        .unwrap();
        let mut module = (*base.module).clone();
        module.streaming_engine = Arc::new(streaming);
        module.fallback = true;
        let h = Harness {
            module: Arc::new(module),
            seen: base.seen,
            registry: base.registry,
        };
        let resp = worker(
            &h,
            "GET",
            "/prometheus/api/v1/query?query=audit_counter&time=1",
            Some("test"),
        )
        .await;
        assert_eq!(resp.status, 500, "{}", resp.text());
        assert!(resp.text().contains(&text), "{}", resp.text());
        let reasons = unsupported_query_reasons(&h.registry);
        assert!(
            reasons.is_empty(),
            "no fallback may be recorded: {reasons:?}"
        );
    }
}

#[test]
fn dynamic_function_names_collapse_to_one_metric_label() {
    let registry = prometheus::Registry::new();
    let engine = mimir_streamingpromql::Engine::new(
        mimir_streamingpromql::EngineOptions::default(),
        mimir_streamingpromql::QueryLimits::default(),
    )
    .unwrap()
    .with_fallback_metrics(&registry)
    .unwrap();
    for f in [
        "'dyn_fn_1' function",
        "'dyn_fn_2' function",
        "'attacker_999' function",
    ] {
        query::record_unsupported_query(&engine, f);
    }
    assert_eq!(
        unsupported_query_reasons(&registry),
        vec!["unsupported function".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn consistency_check_errors_are_500_on_both_engines_and_limits_stay_422() {
    let blocks = "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: 00000000010000000000000000";
    let too_old = "the bucket index is too old (err-mimir-bucket-index-too-old)";
    let limit = "the query exceeded the maximum number of series (limit: 1 series) (err-mimir-max-series-per-query)";
    for engine in ["mimir", "prometheus"] {
        for (err, typed_err, status, kind) in [
            (
                blocks,
                mimir_storage::series::StorageError::msg(blocks),
                500,
                "internal",
            ),
            (
                too_old,
                mimir_storage::series::StorageError::msg(too_old),
                500,
                "internal",
            ),
            (
                limit,
                mimir_storage::series::StorageError::new(mimir_config::limits::new_limit_error(
                    limit,
                )),
                422,
                "execution",
            ),
        ] {
            let h = harness_with_error(
                MimirConfig::default(),
                LimitsConfig::default(),
                engine,
                Some(typed_err),
                false,
            );
            for uri in [
                "/prometheus/api/v1/query?query=audit_counter&time=21",
                "/prometheus/api/v1/query_range?query=audit_counter&start=0&end=60&step=15",
                "/prometheus/api/v1/series?match[]=audit_counter",
            ] {
                let resp = worker(&h, "GET", uri, Some("t")).await;
                assert_eq!(resp.status, status, "{engine} {uri}: {}", resp.text());
                assert!(
                    resp.text().contains(&format!("\"errorType\":\"{kind}\"")),
                    "{engine} {uri}: {}",
                    resp.text()
                );
                assert!(resp.text().contains(err), "{engine} {uri}: {}", resp.text());
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ordinary_errors_mentioning_is_not_supported_do_not_fall_back_or_pollute_the_metric() {
    let base = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        Some("series \"caller_text\" is not supported"),
        false,
    );
    let streaming = mimir_streamingpromql::Engine::new(
        {
            let mut opts = mimir_streamingpromql::EngineOptions::default();
            opts.lookback_delta_ms = 300_000;
            opts
        },
        mimir_streamingpromql::QueryLimits::default(),
    )
    .unwrap()
    .with_fallback_metrics(&base.registry)
    .unwrap();
    let mut module = (*base.module).clone();
    module.streaming_engine = Arc::new(streaming);
    module.fallback = true;
    let h = Harness {
        module: Arc::new(module),
        seen: base.seen,
        registry: base.registry,
    };

    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=1",
        Some("test"),
    )
    .await;
    assert_ne!(resp.status, 200, "{}", resp.text());
    assert!(
        resp.text().contains("caller_text"),
        "the original error must reach the caller: {}",
        resp.text()
    );
    let reasons = unsupported_query_reasons(&h.registry);
    assert!(
        reasons.iter().all(|r| !r.contains("caller_text")),
        "caller text leaked into the metric: {reasons:?}"
    );
    assert!(
        reasons.is_empty(),
        "no fallback may be recorded: {reasons:?}"
    );
}

// Regression test for Finding #5: streamed remote read streams frames incrementally without buffering all frames upfront.
#[tokio::test(flavor = "multi_thread")]
async fn remote_read_streamed_chunks_streams_incrementally() {
    use http_body_util::BodyExt;
    use mimir_querier::remote_read::{Query, ReadRequest, RemoteLabelMatcher};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingSeriesSet {
        series: Vec<Arc<dyn Series>>,
        idx: usize,
        pulled: Arc<AtomicUsize>,
    }
    impl SeriesSet for CountingSeriesSet {
        fn next(&mut self) -> bool {
            if self.idx >= self.series.len() {
                return false;
            }
            self.idx += 1;
            self.pulled.fetch_add(1, Ordering::SeqCst);
            true
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            self.idx
                .checked_sub(1)
                .and_then(|i| self.series.get(i).cloned())
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    struct CountingQuerier {
        series: Vec<Arc<dyn Series>>,
        pulled: Arc<AtomicUsize>,
    }
    impl Querier for CountingQuerier {
        fn select(
            &self,
            _ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            Box::new(CountingSeriesSet {
                series: self.series.clone(),
                idx: 0,
                pulled: Arc::clone(&self.pulled),
            })
        }
        fn label_values(
            &self,
            _ctx: &LazyContext,
            _name: &str,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _ctx: &LazyContext,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }
    struct CountingQueryable {
        series: Vec<Arc<dyn Series>>,
        pulled: Arc<AtomicUsize>,
    }
    impl Queryable for CountingQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(CountingQuerier {
                series: self.series.clone(),
                pulled: Arc::clone(&self.pulled),
            }))
        }
    }

    let pulled = Arc::new(AtomicUsize::new(0));
    let series: Vec<Arc<dyn Series>> = (0..12)
        .map(|i| {
            let inst = format!("inst-{i:02}");
            Arc::new(new_concrete_series(
                Labels::from_pairs([("__name__", "stream_metric"), ("instance", inst.as_str())]),
                vec![
                    SamplePair {
                        timestamp: 10_000,
                        value: i as f64,
                    },
                    SamplePair {
                        timestamp: 20_000,
                        value: (i + 1) as f64,
                    },
                ],
                Vec::new(),
            )) as Arc<dyn Series>
        })
        .collect();
    let q = Arc::new(CountingQueryable {
        series,
        pulled: Arc::clone(&pulled),
    });
    let h = harness_from(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        q,
        Arc::new(Seen::default()),
        false,
        false,
    );

    let req_pb = ReadRequest {
        queries: vec![Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 30_000,
            matchers: vec![RemoteLabelMatcher {
                r#type: 0,
                name: "__name__".to_string(),
                value: "stream_metric".to_string(),
            }],
            hints: None,
        }],
        accepted_response_types: vec![1], // STREAMED_XOR_CHUNKS
    };
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&req_pb.encode_to_vec())
        .unwrap();
    let req = request(
        "POST",
        "/prometheus/api/v1/read",
        Some("test"),
        Some(("application/x-protobuf", compressed)),
    );

    let resp = route_query_request(Arc::clone(&h.module), req).await;
    assert_eq!(resp.status().as_u16(), 200);
    // Handler must return immediately with a streaming body without draining all 12 series upfront.
    assert_eq!(
        pulled.load(Ordering::SeqCst),
        0,
        "remote_read eagerly buffered series before streaming body was polled"
    );

    let mut body = resp.into_body();
    let first_frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(!first_frame.is_empty());
    let pulled_after_first = pulled.load(Ordering::SeqCst);
    assert!(
        pulled_after_first < 12,
        "first streamed body chunk should not drain all 12 series (pulled={pulled_after_first})"
    );

    let mut all_bytes = first_frame.to_vec();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.unwrap().into_data() {
            all_bytes.extend_from_slice(&data);
        }
    }
    assert_eq!(pulled.load(Ordering::SeqCst), 12);
    let frames = mimir_querier::remote_read::read_chunked_frames(&all_bytes, 1 << 20).unwrap();
    assert_eq!(frames.len(), 12);
}

mod cancellation {
    use super::*;
    use http_body_util::BodyExt;
    use mimir_querier::block_streaming::StreamContext;
    use mimir_querier::query_context::query_cancellation;
    use mimir_querier::remote_read::{Query, ReadRequest, RemoteLabelMatcher};
    use mimir_querier::worker::context::WorkerContext;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    /// A backend that exposes the request's cancellation context, and can stall or be slow.
    #[derive(Default)]
    struct Probe {
        cancel: Mutex<Option<StreamContext>>,
        stall: bool,
        /// Truncate the series set once the request is cancelled, like a cancelled backend stream.
        cancel_aware: bool,
        select_delay: Duration,
        series: usize,
        released: AtomicBool,
        truncated: AtomicBool,
        pulled: AtomicUsize,
        iterated: AtomicUsize,
    }

    impl Probe {
        fn cancel(&self) -> Option<StreamContext> {
            self.cancel.lock().unwrap().clone()
        }
    }

    struct ProbeSeries {
        inner: Arc<dyn Series>,
        probe: Arc<Probe>,
    }

    impl Series for ProbeSeries {
        fn labels(&self) -> Labels {
            self.inner.labels()
        }
        fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
            self.probe.iterated.fetch_add(1, Ordering::SeqCst);
            self.inner.iterator()
        }
    }

    struct ProbeSet {
        probe: Arc<Probe>,
        idx: usize,
        series: Vec<Arc<dyn Series>>,
    }

    impl SeriesSet for ProbeSet {
        fn next(&mut self) -> bool {
            self.probe.pulled.fetch_add(1, Ordering::SeqCst);
            if self.probe.cancel_aware && self.probe.cancel().is_some_and(|ctx| ctx.is_cancelled())
            {
                self.probe.truncated.store(true, Ordering::SeqCst);
                return false;
            }
            if self.idx >= self.series.len() {
                return false;
            }
            self.idx += 1;
            true
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            self.idx
                .checked_sub(1)
                .and_then(|i| self.series.get(i).cloned())
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }

    struct ProbeQuerier(Arc<Probe>);

    impl Querier for ProbeQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let probe = &self.0;
            let cancel = query_cancellation(&ctx.propagation);
            *probe.cancel.lock().unwrap() = cancel.clone();
            if probe.stall {
                let cancel = cancel.expect("the request context must carry its cancellation");
                let deadline = Instant::now() + Duration::from_secs(10);
                while !cancel.wait_timeout(Duration::from_millis(5)) && Instant::now() < deadline {}
                probe
                    .released
                    .store(cancel.is_cancelled(), Ordering::SeqCst);
                return Box::new(ErrSet(mimir_storage::series::StorageError::new(
                    mimir_common::errors::ContextError::Canceled,
                )));
            }
            std::thread::sleep(probe.select_delay);
            let series = (0..probe.series.max(1))
                .map(|i| {
                    let inst = format!("inst-{i:02}");
                    Arc::new(ProbeSeries {
                        inner: Arc::new(new_concrete_series(
                            Labels::from_pairs([
                                ("__name__", "probe_metric"),
                                ("instance", inst.as_str()),
                            ]),
                            vec![SamplePair {
                                timestamp: 1_000,
                                value: i as f64,
                            }],
                            Vec::new(),
                        )),
                        probe: Arc::clone(probe),
                    }) as Arc<dyn Series>
                })
                .collect();
            Box::new(ProbeSet {
                probe: Arc::clone(probe),
                idx: 0,
                series,
            })
        }
        fn label_values(
            &self,
            _ctx: &LazyContext,
            _name: &str,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _ctx: &LazyContext,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    struct ProbeQueryable(Arc<Probe>);

    impl Queryable for ProbeQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(ProbeQuerier(Arc::clone(&self.0))))
        }
    }

    fn harness_for(
        engine: &str,
        probe: &Arc<Probe>,
        query_timeout: Duration,
    ) -> Arc<QuerierModule> {
        let h = harness_from(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            Arc::new(ProbeQueryable(Arc::clone(probe))),
            Arc::new(Seen::default()),
            false,
            false,
        );
        let mut module = (*h.module).clone();
        module.query_timeout = query_timeout;
        Arc::new(module)
    }

    fn remote_read_request() -> Request {
        let req_pb = ReadRequest {
            queries: vec![Query {
                start_timestamp_ms: 0,
                end_timestamp_ms: 30_000,
                matchers: vec![RemoteLabelMatcher {
                    r#type: 0,
                    name: "__name__".to_string(),
                    value: "probe_metric".to_string(),
                }],
                hints: None,
            }],
            accepted_response_types: vec![1], // STREAMED_XOR_CHUNKS
        };
        let compressed = snap::raw::Encoder::new()
            .compress_vec(&req_pb.encode_to_vec())
            .unwrap();
        request(
            "POST",
            "/prometheus/api/v1/read",
            Some("test"),
            Some(("application/x-protobuf", compressed)),
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streamed_remote_read_keeps_reading_its_backend_after_the_headers_are_returned() {
        let probe = Arc::new(Probe {
            series: 12,
            cancel_aware: true,
            ..Probe::default()
        });
        let module = harness_for("mimir", &probe, Duration::from_secs(120));
        let resp = route_query_request(module, remote_read_request()).await;
        assert_eq!(resp.status().as_u16(), 200);

        let mut body = resp.into_body();
        let mut all_bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.unwrap().into_data() {
                all_bytes.extend_from_slice(&data);
            }
            if let Some(ctx) = probe.cancel() {
                assert!(
                    !ctx.is_cancelled(),
                    "the backend was cancelled while the body was still streaming"
                );
            }
        }
        assert!(
            !probe.truncated.load(Ordering::SeqCst),
            "the backend stream was truncated"
        );
        let frames = mimir_querier::remote_read::read_chunked_frames(&all_bytes, 1 << 20).unwrap();
        assert_eq!(frames.len(), 12);
        drop(body);
        assert!(
            probe.cancel().unwrap().is_cancelled(),
            "finishing the body must release the backend"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_streamed_remote_read_body_cancels_the_backend() {
        let probe = Arc::new(Probe {
            series: 12,
            cancel_aware: true,
            ..Probe::default()
        });
        let module = harness_for("mimir", &probe, Duration::from_secs(120));
        let resp = route_query_request(module, remote_read_request()).await;
        let mut body = resp.into_body();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert!(!first.is_empty());
        assert!(!probe.cancel().unwrap().is_cancelled());
        drop(body);
        assert!(probe.cancel().unwrap().is_cancelled());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn querier_timeout_bounds_a_stalled_backend_without_a_timeout_parameter() {
        for engine in ["mimir", "prometheus"] {
            let probe = Arc::new(Probe {
                stall: true,
                ..Probe::default()
            });
            let module = harness_for(engine, &probe, Duration::from_millis(300));
            let started = Instant::now();
            let resp = capture(
                route_query_request(
                    module,
                    request(
                        "GET",
                        "/prometheus/api/v1/query?query=probe_metric&time=1",
                        Some("test"),
                        None,
                    ),
                )
                .await,
            )
            .await;
            if engine == "prometheus" {
                assert_eq!(resp.status, 503, "{engine}: {}", resp.text());
                assert!(
                    resp.text().contains("query timed out in query execution"),
                    "{engine}: {}",
                    resp.text()
                );
            } else {
                assert_eq!(resp.status, 500, "{engine}: {}", resp.text());
                assert!(
                    resp.text().contains("\"errorType\":\"internal\""),
                    "{engine}: {}",
                    resp.text()
                );
                assert!(
                    resp.text().contains("context deadline exceeded"),
                    "{engine}: {}",
                    resp.text()
                );
            }
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "{engine}: {:?}",
                started.elapsed()
            );
            let deadline = Instant::now() + Duration::from_secs(2);
            while !probe.released.load(Ordering::SeqCst) && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(
                probe.released.load(Ordering::SeqCst),
                "{engine}: the backend read was not cancelled"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancelling_a_query_stops_its_evaluation() {
        for engine in ["mimir", "prometheus"] {
            // Control: an uncancelled query consumes the backend's series.
            let control = Arc::new(Probe {
                select_delay: Duration::from_millis(100),
                series: 4,
                ..Probe::default()
            });
            let module = harness_for(engine, &control, Duration::from_secs(120));
            let resp = capture(
                route_query_request(
                    module,
                    request(
                        "GET",
                        "/prometheus/api/v1/query?query=probe_metric&time=1",
                        Some("test"),
                        None,
                    ),
                )
                .await,
            )
            .await;
            assert_eq!(resp.status, 200, "{engine}: {}", resp.text());
            assert_eq!(control.iterated.load(Ordering::SeqCst), 4, "{engine}");

            // The worker cancels while the backend is still answering the select.
            let probe = Arc::new(Probe {
                select_delay: Duration::from_millis(500),
                series: 4,
                ..Probe::default()
            });
            let module = harness_for(engine, &probe, Duration::from_secs(120));
            let worker = WorkerContext::background();
            let canceller = {
                let worker = worker.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    worker.cancel("context canceled");
                })
            };
            let resp = capture(
                route_query_request_with_context(
                    module,
                    request(
                        "GET",
                        "/prometheus/api/v1/query?query=probe_metric&time=1",
                        Some("test"),
                        None,
                    ),
                    Some(worker),
                )
                .await,
            )
            .await;
            canceller.await.unwrap();
            assert_eq!(resp.status, 499, "{engine}: {}", resp.text());
            tokio::time::sleep(Duration::from_millis(1200)).await;
            // The series already handed over by the backend when the cancellation lands may
            // still be read; the other three must not be.
            assert!(
                probe.iterated.load(Ordering::SeqCst) <= 1,
                "{engine}: the evaluation kept reading samples after the query was cancelled: {} series read",
                probe.iterated.load(Ordering::SeqCst)
            );
        }
    }
}

fn ref_write_string(s: &str, escape: json::Escape) -> String {
    let html = escape != json::Escape::StdNoHtml;
    let mut out = String::from("\"");
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' if escape != json::Escape::Jsoniter => out.push_str("\\b"),
            '\u{c}' if escape != json::Escape::Jsoniter => out.push_str("\\f"),
            '<' | '>' | '&' if html => out.push_str(&format!("\\u00{:02x}", ch as u8)),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u00{:02x}", c as u32)),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[test]
fn write_string_matches_char_loop_reference() {
    let inputs = [
        "",
        "plain_ascii",
        "a\"b\\c",
        "<a href=\"x\">&</a>",
        "tab\there\nnl\rcr\u{8}\u{c}\u{1}\u{1f}",
        "h\u{e9}llo w\u{f6}rld",
        "\u{2028}x\u{2029}",
        "\u{1F600} emoji",
        "mix\u{2028}<\u{e9}\"end",
    ];
    for escape in [
        json::Escape::Jsoniter,
        json::Escape::Std,
        json::Escape::StdNoHtml,
    ] {
        for s in inputs {
            let mut out = String::new();
            json::write_string(&mut out, s, escape);
            assert_eq!(out, ref_write_string(s, escape), "{s:?}");
        }
    }
}

#[test]
fn write_timestamp_matches_reference() {
    for t in [
        0i64,
        1,
        9,
        10,
        99,
        100,
        999,
        1000,
        1001,
        1010,
        1500,
        -1,
        -1500,
        -1000,
        123_456_789,
        i64::MAX,
        i64::MIN,
    ] {
        let mut out = String::new();
        json::write_timestamp(&mut out, t);
        let mut r = String::new();
        let mut v = t as i128;
        if v < 0 {
            r.push('-');
            v = -v;
        }
        r.push_str(&(v / 1000).to_string());
        let f = v % 1000;
        if f != 0 {
            r.push_str(&format!(".{f:03}"));
        }
        assert_eq!(out, r, "{t}");
    }
}

#[test]
fn write_marshal_float_matches_reference() {
    let values = [
        0.0,
        -0.0,
        1.0,
        -1.0,
        42.0,
        -42.0,
        1.5,
        -1.5,
        0.1,
        1e-6,
        9.99e-7,
        1.2e-7,
        -1.2e-7,
        1e20,
        1e21,
        -1e21,
        1.5e300,
        5e-324,
        9_007_199_254_740_991.0,
        9_007_199_254_740_992.0,
        123_456_789_012.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::MAX,
        f64::MIN_POSITIVE,
    ];
    for f in values {
        let abs = f.abs();
        let expected = if abs != 0.0 && (abs < 1e-6 || abs >= 1e21) {
            json::format_float_e(f)
        } else {
            json::format_float_f(f)
        };
        let mut out = String::new();
        json::write_marshal_float(&mut out, f);
        assert_eq!(out, format!("\"{expected}\""), "{f:e}");
    }
    let mut out = String::new();
    json::write_marshal_float(&mut out, -0.0);
    assert_eq!(out, "\"-0\"");
}

#[test]
fn write_prom_labels_matches_write_label_pairs() {
    let labels =
        mimir_proto::compat::PromLabels::from_strings(&["__name__", "m<", "a", "b\"\u{2028}"]);
    let pairs: Vec<(String, String)> = labels
        .labels
        .iter()
        .map(|l| (l.name.clone(), l.value.clone()))
        .collect();
    for escape in [json::Escape::Jsoniter, json::Escape::Std] {
        let mut a = String::new();
        let mut b = String::new();
        json::write_prom_labels(&mut a, &labels, escape);
        json::write_label_pairs(&mut b, &pairs, escape);
        assert_eq!(a, b);
    }
}

#[test]
fn envelope_tail_matches_success_envelope() {
    let w = vec!["w\"1".to_string()];
    let i = vec!["i1".to_string(), "i2".to_string()];
    let mut out = String::from("{\"status\":\"success\",\"data\":[1]");
    json::write_envelope_tail(&mut out, &w, &i);
    assert_eq!(out, json::success_envelope("[1]", &w, &i));
}

#[tokio::test]
async fn httpgrpc_response_with_a_stalled_body_returns_promptly_when_the_worker_is_cancelled() {
    let stalled = futures::stream::once(async {
        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"{\"status\":\"succ"))
    })
    .chain(futures::stream::pending());
    let response = response(200, Some("application/json"), Body::from_stream(stalled));
    let worker_ctx = WorkerContext::background();
    let canceller = worker_ctx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        canceller.cancel("context canceled");
    });
    let started = std::time::Instant::now();
    let out = tokio::time::timeout(
        Duration::from_secs(5),
        into_httpgrpc_response(response, 1024, Some(&worker_ctx)),
    )
    .await
    .expect("a stalled body wedged the worker after cancellation");
    assert!(
        started.elapsed() >= Duration::from_millis(80),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(out.code, 499, "{}", String::from_utf8_lossy(&out.body));
    assert!(String::from_utf8_lossy(&out.body).contains("canceled"));
}

#[tokio::test]
async fn httpgrpc_response_body_is_unaffected_by_an_uncancelled_worker_context() {
    let worker_ctx = WorkerContext::background();
    let out = into_httpgrpc_response(
        response(200, Some("text/plain"), "0123456789"),
        1024,
        Some(&worker_ctx),
    )
    .await;
    assert_eq!((out.code, out.body.len()), (200, 10));
}

struct InstrumentedQueryable {
    inner: Arc<dyn Queryable>,
    charge_bytes: u64,
}

struct InstrumentedQuerier {
    inner: Box<dyn Querier>,
    charge_bytes: u64,
}

impl Queryable for InstrumentedQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(InstrumentedQuerier {
            inner: self.inner.querier(mint, maxt)?,
            charge_bytes: self.charge_bytes,
        }))
    }
}

impl Querier for InstrumentedQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        sort: bool,
        hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        if let Some(stats) = mimir_querier::query_context::query_stats(&ctx.propagation) {
            stats.add_fetched_series(2);
            stats.add_fetched_chunks(2);
            stats.add_fetched_chunk_bytes(128);
        }
        if self.charge_bytes > 0 {
            match mimir_proto::client::streaming::memory_consumption_tracker_from_context() {
                Ok(tracker) => {
                    if let Err(err) = tracker.increase_memory_consumption_by_source(
                        self.charge_bytes,
                        mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
                    ) {
                        return Box::new(ErrSet(mimir_storage::series::StorageError::new(err)));
                    }
                }
                Err(err) => {
                    return Box::new(ErrSet(mimir_storage::series::StorageError::msg(
                        err.to_string(),
                    )))
                }
            }
        }
        self.inner.select(ctx, sort, hints, matchers)
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        name: &str,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.inner.label_values(ctx, name, hints, matchers)
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        hints: Option<&LabelHints>,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.inner.label_names(ctx, hints, matchers)
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.inner.close()
    }
}

fn instrumented_harness(engine: &str, charge_bytes: u64) -> Harness {
    let seen = Arc::new(Seen::default());
    let fake: Arc<dyn Queryable> = Arc::new(InstrumentedQueryable {
        inner: Arc::new(FakeQueryable {
            series: vec![
                series(
                    &["__name__", "audit_counter", "job", "demo"],
                    &[(1_000, 13.0)],
                ),
                series(
                    &["__name__", "audit_counter", "job", "other"],
                    &[(1_000, 7.0)],
                ),
            ],
            seen: Arc::clone(&seen),
            select_err: None,
        }),
        charge_bytes,
    });
    harness_from(
        MimirConfig::default(),
        LimitsConfig::default(),
        engine,
        fake,
        seen,
        false,
        false,
    )
}

fn http_request(method: &str, url: &str, headers: &[(&str, &str)], body: Vec<u8>) -> HttpRequest {
    HttpRequest {
        method: method.to_string(),
        url: url.to_string(),
        headers: headers
            .iter()
            .map(|(key, value)| HttpGrpcHeader {
                key: key.to_string(),
                values: vec![value.to_string()],
            })
            .collect(),
        body: body.into(),
    }
}

async fn serve_with_stats(
    h: &Harness,
    request: HttpRequest,
) -> (HttpResponse, Arc<mimir_querier::stats::SafeStats>) {
    let stats = Arc::new(mimir_querier::stats::SafeStats::default());
    let worker_ctx = WorkerContext::background().with_stats(Arc::clone(&stats));
    let response =
        serve_query_http_with_context(Arc::clone(&h.module), &request, Some(worker_ctx)).await;
    (response, stats)
}

fn assert_query_stats(stats: &mimir_querier::stats::SafeStats, context: &str) {
    assert!(
        stats.load_wall_time() > Duration::ZERO,
        "{context}: wall time"
    );
    assert!(
        stats.load_samples_processed() > 0,
        "{context}: samples processed"
    );
    assert!(stats.load_fetched_series() > 0, "{context}: fetched series");
    assert!(stats.load_fetched_chunks() > 0, "{context}: fetched chunks");
    assert!(
        stats.load_fetched_chunk_bytes() > 0,
        "{context}: fetched chunk bytes"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_query_stats_reach_storage_and_renderer_on_both_engines() {
    for engine in ["mimir", "prometheus"] {
        let h = instrumented_harness(engine, 0);
        let (response, stats) = serve_with_stats(
            &h,
            http_request(
                "GET",
                "/prometheus/api/v1/query?query=audit_counter&time=21",
                &[("X-Scope-OrgID", "t")],
                Vec::new(),
            ),
        )
        .await;
        assert_eq!(
            response.code,
            200,
            "{engine}: {}",
            String::from_utf8_lossy(&response.body)
        );
        assert_query_stats(&stats, engine);
        if engine == "mimir" {
            assert!(
                stats.load_physical_samples_read() > 0,
                "physical samples read"
            );
            let seen = stats
                .load_seen_selector_cardinalities()
                .expect("selector cardinality must reach the worker stats");
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].series_count, 2);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_remote_read_stats_reach_storage_and_wall_time() {
    let h = instrumented_harness("mimir", 0);
    for response_type in [0, 1] {
        let (response, stats) = serve_with_stats(
            &h,
            http_request(
                "POST",
                "/prometheus/api/v1/read",
                &[
                    ("X-Scope-OrgID", "t"),
                    ("Content-Type", "application/x-protobuf"),
                ],
                read_request(vec![response_type]),
            ),
        )
        .await;
        assert_eq!(
            response.code,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(stats.load_wall_time() > Duration::ZERO, "wall time");
        assert!(stats.load_fetched_series() > 0, "fetched series");
        assert!(stats.load_fetched_chunks() > 0, "fetched chunks");
        assert!(stats.load_fetched_chunk_bytes() > 0, "fetched chunk bytes");
        assert!(
            stats.load_physical_samples_read() > 0,
            "physical samples read"
        );
        assert!(
            stats.load_equivalent_samples_read() > 0,
            "equivalent samples read"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mqe_query_memory_tracker_is_charged_by_storage_selects() {
    let rejected = prometheus::CounterVec::new(
        prometheus::Opts::new("cortex_querier_queries_rejected_total", "rejected queries"),
        &["reason"],
    )
    .unwrap();
    let reason =
        mimir_proto::client::streaming::REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION;
    let counter = rejected.with_label_values(&[reason]);
    let factory = mimir_proto::client::streaming::InflightMemoryConsumptionTracker::new(
        None,
        Some(counter.clone()),
    );
    let base = instrumented_harness("mimir", 1_000_000);
    let mut streaming_opts = mimir_streamingpromql::EngineOptions::default();
    streaming_opts.lookback_delta_ms = 300_000;
    let streaming = mimir_streamingpromql::Engine::new(
        streaming_opts,
        mimir_streamingpromql::QueryLimits {
            max_estimated_memory_consumption_per_query: 1_000,
            ..Default::default()
        },
    )
    .unwrap()
    .with_memory_tracker_factory(factory);
    let mut module = (*base.module).clone();
    module.streaming_engine = Arc::new(streaming);
    let h = Harness {
        module: Arc::new(module),
        seen: base.seen,
        registry: base.registry,
    };
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=audit_counter&time=21",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 422, "{}", resp.text());
    assert!(
        resp.text()
            .contains("err-mimir-max-estimated-memory-consumption-per-query"),
        "{}",
        resp.text()
    );
    assert!(counter.get() >= 1.0, "rejection counter not incremented");
}

#[tokio::test(flavor = "multi_thread")]
async fn serve_query_http_canonicalizes_httpgrpc_response_headers() {
    let h = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    );
    let req = HttpRequest {
        method: "GET".to_string(),
        url: "/prometheus/api/v1/labels".to_string(),
        headers: vec![HttpGrpcHeader {
            key: "X-Scope-Orgid".to_string(),
            values: vec!["tenant-a".to_string()],
        }],
        body: Default::default(),
    };
    let resp = serve_query_http(Arc::clone(&h.module), &req).await;
    assert_eq!(resp.code, 200);
    assert!(
        resp.headers.iter().any(|hdr| hdr.key == "Content-Type"),
        "expected canonical Content-Type header in httpgrpc response, got {:?}",
        resp.headers.iter().map(|hdr| &hdr.key).collect::<Vec<_>>()
    );
    assert!(
        resp.headers
            .iter()
            .all(|hdr| hdr.key == mimir_proto::httpgrpcpb::canonical_header_key(&hdr.key)),
        "all httpgrpc response header keys must be canonical: {:?}",
        resp.headers.iter().map(|hdr| &hdr.key).collect::<Vec<_>>()
    );

    // Repeated response header values must group in order under a single canonical protobuf key.
    let multi_resp = axum::http::Response::builder()
        .status(axum::http::StatusCode::OK)
        .header("content-type", "application/json")
        .header("x-custom-multi", "first")
        .header("x-custom-multi", "second")
        .body(axum::body::Body::from("{}"))
        .unwrap();
    let converted = into_httpgrpc_response(multi_resp, 1024 * 1024, None).await;
    assert_eq!(converted.code, 200);
    let multi_entries: Vec<&HttpGrpcHeader> = converted
        .headers
        .iter()
        .filter(|h| h.key == "X-Custom-Multi")
        .collect();
    assert_eq!(multi_entries.len(), 1);
    assert_eq!(multi_entries[0].values, vec!["first", "second"]);
    assert!(!converted.headers.iter().any(|h| h.key == "x-custom-multi"));
}

#[tokio::test(flavor = "multi_thread")]
async fn querier_api_responses_emit_vary_origin_on_success_and_error() {
    let h = harness();
    let ok = worker(
        &h,
        "GET",
        &format!("/prometheus/api/v1/query?query=1&{T}"),
        Some("t"),
    )
    .await;
    assert_eq!(ok.status, 200);
    assert!(
        ok.headers
            .get_all(axum::http::header::VARY)
            .iter()
            .any(|v| v.to_str().ok() == Some("Origin")),
        "expected Vary: Origin on 200 response: {:?}",
        ok.headers
    );

    let err = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=invalid(((",
        Some("t"),
    )
    .await;
    assert_eq!(err.status, 400);
    assert!(
        err.headers
            .get_all(axum::http::header::VARY)
            .iter()
            .any(|v| v.to_str().ok() == Some("Origin")),
        "expected Vary: Origin on 400 error response: {:?}",
        err.headers
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn label_values_cardinality_limit_returns_http_400_without_newline() {
    use futures::future::BoxFuture;
    use futures::FutureExt;
    use mimir_distributor::distributor::{
        Config as DistributorConfig, Distributor, IngesterPushClient, IngesterPushPool,
    };
    use mimir_ring::kv::inmemory::InMemoryKv;
    use mimir_ring::ring::model::ring_desc_codec;
    use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
    use mimir_ring::ring::{Ring, RingSettings};

    struct NoopPushPool;
    impl IngesterPushPool for NoopPushPool {
        fn get_client_for_instance<'a>(
            &'a self,
            _: &'a mimir_proto::ringpb::InstanceDesc,
        ) -> BoxFuture<
            'a,
            Result<Arc<dyn IngesterPushClient>, Arc<dyn std::error::Error + Send + Sync>>,
        > {
            async {
                Err(Arc::new(std::io::Error::other("unused"))
                    as Arc<dyn std::error::Error + Send + Sync>)
            }
            .boxed()
        }
    }

    let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        "ingester",
        "ring",
        kv,
        Arc::new(DefaultReplicationStrategy),
        None,
    )
    .unwrap();
    let mut limits = LimitsConfig::default();
    limits.cardinality_analysis_enabled = true;
    limits.label_values_max_cardinality_label_names_per_request = 1;
    let overrides = Arc::new(Overrides::new(limits.clone()));
    let distributor = Arc::new(
        Distributor::builder(
            DistributorConfig::default(),
            overrides,
            ring,
            Arc::new(NoopPushPool),
        )
        .build(),
    );

    let mut h = harness_with(MimirConfig::default(), limits, "mimir", None, false);
    let mut module = (*h.module).clone();
    module.distributor = Some(distributor);
    h.module = Arc::new(module);

    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/cardinality/label_values?label_names[]=job&label_names[]=env",
        Some("tenant-a"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/plain; charset=utf-8")
    );
    assert!(
        resp.headers
            .get(axum::http::header::X_CONTENT_TYPE_OPTIONS)
            .is_none(),
        "Go respondFromError does not set nosniff on httpgrpc 400"
    );
    assert_eq!(
        resp.text(),
        "label values cardinality request label names limit (limit: 1 actual: 2) exceeded"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn metadata_endpoint_propagates_read_consistency_context_to_ingester() {
    use futures::future::BoxFuture;
    use futures::FutureExt;
    use mimir_distributor::distributor::{
        Config as DistributorConfig, Distributor, IngesterPushClient, IngesterPushPool, PushRing,
    };
    use mimir_distributor::query::{
        IngesterClientPool as QueryClientPool, IngesterQueryClient, MimirQueryRing, QueryError,
        ResponseStream,
    };
    use mimir_proto::client::streaming::QueryStreamClient;
    use mimir_proto::ingesterpb;
    use mimir_proto::ringpb::{Desc as RingDesc, InstanceDesc, InstanceState};
    use mimir_ring::kv::inmemory::InMemoryKv;
    use mimir_ring::kv::KvClient;
    use mimir_ring::ring::model::ring_desc_codec;
    use mimir_ring::ring::replication_set_tracker::RingContext;
    use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
    use mimir_ring::ring::{Ring, RingSettings};

    struct NoopPushPool;
    impl IngesterPushPool for NoopPushPool {
        fn get_client_for_instance<'a>(
            &'a self,
            _: &'a InstanceDesc,
        ) -> BoxFuture<
            'a,
            Result<Arc<dyn IngesterPushClient>, Arc<dyn std::error::Error + Send + Sync>>,
        > {
            async {
                Err(Arc::new(std::io::Error::other("unused"))
                    as Arc<dyn std::error::Error + Send + Sync>)
            }
            .boxed()
        }
    }

    #[derive(Default)]
    struct CapturedConsistency {
        items: Mutex<Vec<Option<mimir_querier::api::ReadConsistencyContext>>>,
    }

    struct CaptureQueryClient(Arc<CapturedConsistency>);
    impl IngesterQueryClient for CaptureQueryClient {
        fn query_stream<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::QueryRequest,
        ) -> BoxFuture<'a, Result<Box<dyn QueryStreamClient>, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn query_exemplars<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::ExemplarQueryRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::ExemplarQueryResponse, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn label_values<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::LabelValuesRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::LabelValuesResponse, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn label_names<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::LabelNamesRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::LabelNamesResponse, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn metrics_for_label_matchers<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::MetricsForLabelMatchersRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::MetricsForLabelMatchersResponse, QueryError>>
        {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn metrics_metadata<'a>(
            &'a self,
            ctx: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::MetricsMetadataRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::MetricsMetadataResponse, QueryError>> {
            let consistency = ctx
                .value::<
                    mimir_querier::api::ReadConsistencyContext,
                    mimir_querier::api::ReadConsistencyContext,
                >()
                .map(|c| (*c).clone());
            self.0.items.lock().unwrap().push(consistency);
            async { Ok(ingesterpb::MetricsMetadataResponse::default()) }.boxed()
        }
        fn label_names_and_values<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::LabelNamesAndValuesRequest,
        ) -> BoxFuture<
            'a,
            Result<Box<dyn ResponseStream<ingesterpb::LabelNamesAndValuesResponse>>, QueryError>,
        > {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn label_values_cardinality<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::LabelValuesCardinalityRequest,
        ) -> BoxFuture<
            'a,
            Result<Box<dyn ResponseStream<ingesterpb::LabelValuesCardinalityResponse>>, QueryError>,
        > {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn active_series<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::ActiveSeriesRequest,
        ) -> BoxFuture<
            'a,
            Result<Box<dyn ResponseStream<ingesterpb::ActiveSeriesResponse>>, QueryError>,
        > {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn search_label_names<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::SearchLabelNamesRequest,
        ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>
        {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn search_label_values<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::SearchLabelValuesRequest,
        ) -> BoxFuture<'a, Result<Box<dyn ResponseStream<ingesterpb::SearchResultBatch>>, QueryError>>
        {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn user_stats<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::UserStatsRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::UserStatsResponse, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
        fn all_user_stats<'a>(
            &'a self,
            _: &'a RingContext,
            _: &'a str,
            _: &'a ingesterpb::UserStatsRequest,
        ) -> BoxFuture<'a, Result<ingesterpb::UsersStatsResponse, QueryError>> {
            async { Err(QueryError::message("unused")) }.boxed()
        }
    }

    struct CaptureQueryPool(Arc<CapturedConsistency>);
    impl QueryClientPool for CaptureQueryPool {
        fn get_client_for_instance<'a>(
            &'a self,
            _: &'a InstanceDesc,
        ) -> BoxFuture<'a, Result<Arc<dyn IngesterQueryClient>, QueryError>> {
            let captured = Arc::clone(&self.0);
            async move { Ok(Arc::new(CaptureQueryClient(captured)) as Arc<dyn IngesterQueryClient>) }
                .boxed()
        }
    }

    let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let mut desc = RingDesc::default();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    desc.ingesters.insert(
        "ing-1".to_string(),
        InstanceDesc {
            addr: "127.0.0.1:9095".to_string(),
            timestamp: now,
            state: InstanceState::Active as i32,
            tokens: vec![1, 2, 3],
            zone: "zone-a".to_string(),
            registered_timestamp: now,
            ..Default::default()
        },
    );
    kv.cas(
        "ring",
        Box::new(move |_| Ok(mimir_ring::kv::CasOutcome::Update(Box::new(desc.clone())))),
    )
    .await
    .unwrap();
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: Duration::from_secs(60),
            replication_factor: 1,
            zone_awareness_enabled: false,
            excluded_zones: Vec::new(),
            subring_cache_disabled: false,
        },
        "ingester",
        "ring",
        kv,
        Arc::new(DefaultReplicationStrategy),
        None,
    )
    .unwrap();
    let ring_svc = Arc::clone(&ring).into_service();
    {
        use mimir_common::services::{Service as _, ServiceContext};
        ring_svc
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        ring_svc.await_running().await.unwrap();
    }
    let captured = Arc::new(CapturedConsistency::default());
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let push_ring: Arc<dyn PushRing> = ring.clone();
    let mut builder = Distributor::builder(
        DistributorConfig::default(),
        overrides,
        push_ring,
        Arc::new(NoopPushPool),
    );
    builder.query_ring = Some(Arc::new(MimirQueryRing::new(ring)));
    builder.query_client_pool = Some(Arc::new(CaptureQueryPool(Arc::clone(&captured))));
    let distributor = Arc::new(builder.build());

    let mut h = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    );
    let mut module = (*h.module).clone();
    module.distributor = Some(distributor);
    h.module = Arc::new(module);

    let req = Request::builder()
        .method("GET")
        .uri("/prometheus/api/v1/metadata")
        .header("X-Scope-OrgID", "tenant-a")
        .header("X-Read-Consistency", "strong")
        .header("X-Read-Consistency-Offsets", "v1=0:7")
        .header("X-Read-Consistency-Max-Delay", "10s")
        .body(Body::empty())
        .unwrap();
    let resp = route_query_request(Arc::clone(&h.module), req).await;
    assert_eq!(resp.status(), 200);

    {
        let items = captured.items.lock().unwrap();
        assert_eq!(items.len(), 1);
        let consistency = items[0]
            .as_ref()
            .expect("ReadConsistencyContext must be propagated to MetricsMetadata");
        assert_eq!(consistency.level.as_deref(), Some("strong"));
        assert_eq!(
            consistency.offsets.as_ref().map(|o| o.0.as_str()),
            Some("v1=0:7")
        );
        assert_eq!(consistency.max_delay, Some(Duration::from_secs(10)));
    }
    {
        use mimir_common::services::Service as _;
        ring_svc.stop_async();
        let _ = ring_svc.await_terminated().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_deadline_expiry_returns_503_timeout_while_explicit_cancel_returns_499_across_dispatch_and_httpgrpc(
) {
    use mimir_proto::httpgrpcpb::{Header as HttpGrpcHeader, HttpRequest};
    use mimir_querier::remote_read::{Query as RrQuery, ReadRequest, RemoteLabelMatcher};
    use mimir_querier::worker::context::WorkerContext;
    use mimir_storage::lazyquery::{
        Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
    };
    use mimir_storage::series::{
        Annotations, ConcreteSeriesSet, Series, SeriesIterator, SeriesSet, ValueType,
    };
    use mimir_tsdb::labels::Labels;
    use mimir_tsdb::matcher::LabelMatcher;
    use prost::Message as _;

    struct StallingQueryable {
        stall_in_select: bool,
        stall_in_series_next: bool,
    }
    struct StallingQuerier {
        stall_in_select: bool,
        stall_in_series_next: bool,
    }
    struct StallingSeriesSet {
        emitted_first: bool,
    }
    struct OneIter(bool);
    impl SeriesIterator for OneIter {
        fn next(&mut self) -> ValueType {
            if self.0 {
                self.0 = false;
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn seek(&mut self, t: i64) -> ValueType {
            if self.0 && t <= 1000 {
                self.0 = false;
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn at(&self) -> (i64, f64) {
            (1000, 1.0)
        }
        fn at_histogram(&self) -> (i64, mimir_storage::series::Histogram) {
            unreachable!()
        }
        fn at_float_histogram(&self) -> (i64, mimir_storage::series::FloatHistogram) {
            unreachable!()
        }
        fn at_t(&self) -> i64 {
            1000
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }
    struct DummySeries;
    impl Series for DummySeries {
        fn labels(&self) -> Labels {
            Labels::from_pairs(vec![("__name__", "up")])
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(OneIter(true))
        }
    }
    impl SeriesSet for StallingSeriesSet {
        fn next(&mut self) -> bool {
            if !self.emitted_first {
                self.emitted_first = true;
                return true;
            }
            // Stall the body reader past the 80ms worker deadline/cancel so into_httpgrpc_response's
            // own worker_ctx.canceled() arm MUST fire while awaiting the next frame.
            std::thread::sleep(Duration::from_millis(400));
            false
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            self.emitted_first
                .then(|| Arc::new(DummySeries) as Arc<dyn Series>)
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    impl Queryable for StallingQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(StallingQuerier {
                stall_in_select: self.stall_in_select,
                stall_in_series_next: self.stall_in_series_next,
            }))
        }
    }
    impl Querier for StallingQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let cancel = mimir_querier::query_context::query_cancellation(&ctx.propagation);
            if self.stall_in_select {
                if let Some(cancel) = &cancel {
                    cancel.wait_timeout(Duration::from_secs(5));
                }
                return Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()));
            }
            if self.stall_in_series_next {
                return Box::new(StallingSeriesSet {
                    emitted_first: false,
                });
            }
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let make_module = |stall_in_select: bool, stall_in_series_next: bool| {
        let h = harness_from(
            MimirConfig::default(),
            LimitsConfig::default(),
            "mimir",
            Arc::new(StallingQueryable {
                stall_in_select,
                stall_in_series_next,
            }),
            Arc::new(Seen::default()),
            false,
            false,
        );
        let mut module = (*h.module).clone();
        module.query_timeout = Duration::from_secs(30);
        Arc::new(module)
    };

    let http_query_req = || HttpRequest {
        method: "GET".to_string(),
        url: "/prometheus/api/v1/query?query=up&time=1&timeout=20s".to_string(),
        headers: vec![HttpGrpcHeader {
            key: "X-Scope-OrgID".to_string(),
            values: vec!["tenant-a".to_string()],
        }],
        body: Bytes::new(),
    };

    // 1. Already-expired worker deadline -> 503 Timeout (both route_query_request_with_context and httpgrpc).
    let module_stall = make_module(true, false);
    let already_expired =
        WorkerContext::background().with_deadline(Instant::now() - Duration::from_secs(1));
    assert!(already_expired.is_deadline_exceeded());
    let axum_resp = capture(
        route_query_request_with_context(
            Arc::clone(&module_stall),
            request(
                "GET",
                "/prometheus/api/v1/query?query=up&time=1&timeout=20s",
                Some("tenant-a"),
                None,
            ),
            Some(already_expired.clone()),
        )
        .await,
    )
    .await;
    assert_eq!(axum_resp.status, 503, "{}", axum_resp.text());
    assert!(
        axum_resp.text().contains("\"errorType\":\"timeout\""),
        "{}",
        axum_resp.text()
    );
    assert!(
        axum_resp
            .text()
            .contains("query timed out in query execution"),
        "{}",
        axum_resp.text()
    );

    let grpc_expired = serve_query_http_with_context(
        Arc::clone(&module_stall),
        &http_query_req(),
        Some(already_expired),
    )
    .await;
    let grpc_expired_body = String::from_utf8_lossy(&grpc_expired.body);
    assert_eq!(grpc_expired.code, 503, "{grpc_expired_body}");
    assert!(
        grpc_expired_body.contains("\"errorType\":\"timeout\""),
        "{grpc_expired_body}"
    );
    assert!(
        grpc_expired_body.contains("query timed out in query execution"),
        "{grpc_expired_body}"
    );

    // 2. Worker deadline shorter than query timeout expiring while selector stalls -> 503 Timeout.
    let short_worker = WorkerContext::background().with_timeout(Duration::from_millis(60));
    let grpc_inflight = serve_query_http_with_context(
        Arc::clone(&module_stall),
        &http_query_req(),
        Some(short_worker),
    )
    .await;
    let grpc_inflight_body = String::from_utf8_lossy(&grpc_inflight.body);
    assert_eq!(grpc_inflight.code, 503, "{grpc_inflight_body}");
    assert!(
        grpc_inflight_body.contains("\"errorType\":\"timeout\""),
        "{grpc_inflight_body}"
    );

    // 3. Explicit worker cancellation -> 499 Canceled (both dispatch and httpgrpc).
    let explicit_cancel = WorkerContext::background();
    explicit_cancel.cancel("context canceled");
    let grpc_canceled = serve_query_http_with_context(
        Arc::clone(&module_stall),
        &http_query_req(),
        Some(explicit_cancel),
    )
    .await;
    let grpc_canceled_body = String::from_utf8_lossy(&grpc_canceled.body);
    assert_eq!(grpc_canceled.code, 499, "{grpc_canceled_body}");
    assert!(
        grpc_canceled_body.contains("\"errorType\":\"canceled\""),
        "{grpc_canceled_body}"
    );
    assert!(
        grpc_canceled_body.contains("query was canceled in query execution"),
        "{grpc_canceled_body}"
    );

    // 4. Stalled streamed body inside into_httpgrpc_response: expiry -> 503, explicit cancel -> 499.
    let rr_pb = ReadRequest {
        queries: vec![RrQuery {
            start_timestamp_ms: 0,
            end_timestamp_ms: 30_000,
            matchers: vec![RemoteLabelMatcher {
                r#type: 0,
                name: "__name__".to_string(),
                value: "up".to_string(),
            }],
            hints: None,
        }],
        accepted_response_types: vec![1],
    };
    let rr_body = Bytes::from(
        snap::raw::Encoder::new()
            .compress_vec(&rr_pb.encode_to_vec())
            .unwrap(),
    );
    let make_rr = || HttpRequest {
        method: "POST".to_string(),
        url: "/prometheus/api/v1/read".to_string(),
        headers: vec![
            HttpGrpcHeader {
                key: "X-Scope-OrgID".to_string(),
                values: vec!["tenant-a".to_string()],
            },
            HttpGrpcHeader {
                key: "Content-Type".to_string(),
                values: vec!["application/x-protobuf".to_string()],
            },
        ],
        body: rr_body.clone(),
    };
    let module_body_stall = make_module(false, true);
    let body_exp_worker = WorkerContext::background().with_timeout(Duration::from_millis(80));
    let body_exp_resp = serve_query_http_with_context(
        Arc::clone(&module_body_stall),
        &make_rr(),
        Some(body_exp_worker),
    )
    .await;
    let body_exp_text = String::from_utf8_lossy(&body_exp_resp.body);
    assert_eq!(body_exp_resp.code, 503, "{body_exp_text}");
    assert!(
        body_exp_text.contains("\"errorType\":\"timeout\""),
        "{body_exp_text}"
    );

    let body_cancel_worker = WorkerContext::background();
    let cancel_trigger = body_cancel_worker.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        cancel_trigger.cancel("client disconnected");
    });
    let body_cancel_resp = serve_query_http_with_context(
        Arc::clone(&module_body_stall),
        &make_rr(),
        Some(body_cancel_worker),
    )
    .await;
    let body_cancel_text = String::from_utf8_lossy(&body_cancel_resp.body);
    assert_eq!(body_cancel_resp.code, 499, "{body_cancel_text}");
    assert!(
        body_cancel_text.contains("\"errorType\":\"canceled\""),
        "{body_cancel_text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn classic_and_streaming_engines_classify_expired_stream_deadline_directly_and_clear_slot() {
    use mimir_querier::block_streaming::StreamContext;

    use mimir_storage::lazyquery::{
        Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
    };
    use mimir_storage::series::{Annotations, Series, SeriesSet};
    use mimir_tsdb::matcher::LabelMatcher;

    struct ExpireOnSelectQueryable;
    struct ExpireOnSelectQuerier;
    struct ErrSeriesSet(String);
    impl SeriesSet for ErrSeriesSet {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            None
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some(self.0.clone().into())
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    impl Queryable for ExpireOnSelectQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(ExpireOnSelectQuerier))
        }
    }
    impl Querier for ExpireOnSelectQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            // Simulate a backend error arriving right as the StreamContext deadline expires
            // (with a stale non-timeout classification recorded on this worker thread).
            if let Some(cancel) = mimir_querier::query_context::query_cancellation(&ctx.propagation)
            {
                cancel.set_deadline(std::time::Instant::now() - Duration::from_millis(5));
                assert!(cancel.is_cancelled());
            }

            Box::new(ErrSeriesSet(
                "backend read failed after deadline".to_string(),
            ))
        }
        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    for engine in ["prometheus", "mimir"] {
        let h = harness_from(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            Arc::new(ExpireOnSelectQueryable),
            Arc::new(Seen::default()),
            false,
            false,
        );
        let mut module = (*h.module).clone();
        // Zero configured timeout + no ?timeout= ensures the outer Tokio timer is NOT armed;
        // classification MUST come from evaluate_classic / evaluate_streaming_with_fallback!
        module.query_timeout = Duration::ZERO;
        let module = Arc::new(module);

        let stream_ctx = StreamContext::background();
        let propagation = mimir_querier::query_context::with_query_cancellation(
            &mimir_common::propagation::Context::background(),
            stream_ctx.clone(),
        );
        let api_req = Arc::new(ApiRequest {
            method: axum::http::Method::GET,
            headers: axum::http::HeaderMap::new(),
            form: super::form::Form::parse(
                &axum::http::Method::GET,
                &axum::http::HeaderMap::new(),
                Some("query=up&time=1"),
                &[],
            ),
            body: Bytes::new(),
            label_name: String::new(),
            propagation,
        });

        let resp = tokio::task::spawn_blocking(move || {
            super::query::handle_query_blocking_for_test(&module, "tenant-a", &api_req, false)
        })
        .await
        .unwrap();
        let captured = capture(resp).await;
        if engine == "prometheus" {
            assert_eq!(captured.status, 503, "{engine}: {}", captured.text());
            assert!(
                captured.text().contains("\"errorType\":\"timeout\""),
                "{engine}: {}",
                captured.text()
            );
            assert!(
                captured
                    .text()
                    .contains("query timed out in query execution"),
                "{engine}: {}",
                captured.text()
            );
        } else {
            assert_eq!(captured.status, 500, "{engine}: {}", captured.text());
            assert!(
                captured.text().contains("\"errorType\":\"internal\""),
                "{engine}: {}",
                captured.text()
            );
            assert!(
                captured.text().contains("context deadline exceeded"),
                "{engine}: {}",
                captured.text()
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn direct_querier_http_1ns_timeout_matches_go_per_engine() {
    for (engine, expected_status, expected_type, expected_msg) in [
        ("mimir", 500, "internal", "context deadline exceeded"),
        (
            "prometheus",
            503,
            "timeout",
            "query timed out in query execution",
        ),
    ] {
        let seen = Arc::new(Seen::default());
        let mut h = harness_from(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            Arc::new(FakeQueryable {
                seen: Arc::clone(&seen),
                series: Vec::new(),
                select_err: None,
            }),
            seen,
            false,
            false,
        );
        let mut module = (*h.module).clone();
        module.query_timeout = Duration::from_nanos(1);
        h.module = Arc::new(module);

        for uri in [
            "/prometheus/api/v1/query?query=up&time=1000",
            "/prometheus/api/v1/query_range?query=up&start=1000&end=2000&step=60",
        ] {
            let resp = capture(
                route_query_request(
                    Arc::clone(&h.module),
                    request("GET", uri, Some("tenant-a"), None),
                )
                .await,
            )
            .await;
            assert_eq!(
                resp.status,
                expected_status,
                "{engine} {uri}: {}",
                resp.text()
            );
            let body: serde_json::Value = serde_json::from_str(&resp.text()).unwrap();
            assert_eq!(body["status"], "error", "{engine} {uri}: {body}");
            assert_eq!(body["errorType"], expected_type, "{engine} {uri}: {body}");
            assert_eq!(body["error"], expected_msg, "{engine} {uri}: {body}");
        }
    }

    // Engine-specific timeout on fallback: when module.engine == "mimir" with fallback=true
    // falls back to classic (via unsupported expression OR X-Mimir-Force-Prometheus-Engine: true),
    // the actually executing engine is classic -> MUST return 503 timeout, NOT 500 internal!
    struct SlowQuerier;
    impl Querier for SlowQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while std::time::Instant::now() < deadline {
                if let Some(cancel) =
                    mimir_querier::query_context::query_cancellation(&ctx.propagation)
                {
                    if cancel.is_cancelled() {
                        return Box::new(ErrSet(mimir_storage::series::StorageError::new(
                            mimir_common::errors::ContextError::DeadlineExceeded,
                        )));
                    }
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }
        fn label_values(
            &self,
            _ctx: &LazyContext,
            _name: &str,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn label_names(
            &self,
            _ctx: &LazyContext,
            _hints: Option<&LabelHints>,
            _matchers: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }
    struct SlowQueryable;
    impl Queryable for SlowQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(SlowQuerier))
        }
    }

    let seen = Arc::new(Seen::default());
    let base = harness_from(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        Arc::new(SlowQueryable),
        seen,
        false,
        false,
    );
    let mut classic_opts = classic::engine::EngineOpts::default();
    classic_opts.lookback_delta = Duration::from_secs(300);
    classic_opts.enable_binop_fill_modifiers = true;
    let mut module = (*base.module).clone();
    module.classic_engine = Arc::new(classic::Engine::new(classic_opts));
    module.fallback = true;
    module.query_timeout = Duration::from_millis(80);
    let module = Arc::new(module);

    // 1. Automatic fallback (unsupported MQE expression with fill modifier) timing out -> 503 timeout!
    let auto_fb = capture(
        route_query_request(
            Arc::clone(&module),
            request(
                "GET",
                "/prometheus/api/v1/query?query=up+%2B+on(__name__)+fill(0)+up&time=1000",
                Some("tenant-fb"),
                None,
            ),
        )
        .await,
    )
    .await;
    assert_eq!(
        auto_fb.status,
        503,
        "automatic classic fallback timeout must be 503: {}",
        auto_fb.text()
    );
    let auto_body: serde_json::Value = serde_json::from_str(&auto_fb.text()).unwrap();
    assert_eq!(auto_body["errorType"], "timeout", "{auto_body}");

    // 2. Forced fallback header timing out -> 503 timeout!
    let mut forced_req = request(
        "GET",
        "/prometheus/api/v1/query?query=up&time=1000",
        Some("tenant-fb"),
        None,
    );
    forced_req.headers_mut().insert(
        "X-Mimir-Force-Prometheus-Engine",
        axum::http::HeaderValue::from_static("true"),
    );
    let forced_fb = capture(route_query_request(Arc::clone(&module), forced_req).await).await;
    assert_eq!(
        forced_fb.status,
        503,
        "forced classic fallback timeout must be 503: {}",
        forced_fb.text()
    );
    let forced_body: serde_json::Value = serde_json::from_str(&forced_fb.text()).unwrap();
    assert_eq!(forced_body["errorType"], "timeout", "{forced_body}");

    // 3. Ordinary EXECUTION error containing literal "context deadline exceeded" (not a parse/
    // constructor error): original errorType and message MUST survive untouched on both engines!
    let label_replace_uri = "/prometheus/api/v1/query?query=label_replace(vector(1)%2C%22dst%22%2C%22%241%22%2C%22src%22%2C%22context+deadline+exceeded%5B%22)&time=1000";
    let expected_exec_msg =
        "invalid regular expression in label_replace(): context deadline exceeded[";
    let storage_err_msg = "upstream backend failure: context deadline exceeded";
    for engine in ["mimir", "prometheus"] {
        let seen_exec = Arc::new(Seen::default());
        let h_exec = harness_from(
            MimirConfig::default(),
            LimitsConfig::default(),
            engine,
            Arc::new(FakeQueryable {
                seen: Arc::clone(&seen_exec),
                series: Vec::new(),
                select_err: Some(mimir_storage::series::StorageError::msg(storage_err_msg)),
            }),
            seen_exec,
            false,
            false,
        );
        let mut mod_exec = (*h_exec.module).clone();
        mod_exec.query_timeout = Duration::from_secs(5);
        let mod_exec = Arc::new(mod_exec);

        // 3a. Ordinary PromQL execution error (label_replace invalid regex at eval time) -> 422 execution.
        let resp = capture(
            route_query_request(
                Arc::clone(&mod_exec),
                request("GET", label_replace_uri, Some("tenant-exec-err"), None),
            )
            .await,
        )
        .await;
        assert_eq!(
            resp.status,
            422,
            "{engine}: ordinary execution error containing 'context deadline exceeded' must stay 422 execution: {}",
            resp.text()
        );
        let body: serde_json::Value = serde_json::from_str(&resp.text()).unwrap();
        assert_eq!(body["status"], "error", "{engine}: {body}");
        assert_eq!(body["errorType"], "execution", "{engine}: {body}");
        assert_eq!(
            body["error"], expected_exec_msg,
            "{engine}: original execution error message must survive untouched: {body}"
        );

        // 3b. Storage execution error containing 'context deadline exceeded' -> 500 internal with message untouched (NOT 503 timeout).
        let storage_resp = capture(
            route_query_request(
                Arc::clone(&mod_exec),
                request(
                    "GET",
                    "/prometheus/api/v1/query?query=up&time=1000",
                    Some("tenant-exec-err"),
                    None,
                ),
            )
            .await,
        )
        .await;
        assert_eq!(
            storage_resp.status,
            500,
            "{engine}: storage error containing 'context deadline exceeded' must stay 500 internal (not 503 timeout): {}",
            storage_resp.text()
        );
        let storage_body: serde_json::Value = serde_json::from_str(&storage_resp.text()).unwrap();
        assert_eq!(storage_body["status"], "error", "{engine}: {storage_body}");
        assert_eq!(
            storage_body["errorType"], "internal",
            "{engine}: {storage_body}"
        );
        assert!(
            storage_body["error"]
                .as_str()
                .is_some_and(|s| s.contains(storage_err_msg)),
            "{engine}: original storage error message must survive untouched: {storage_body}"
        );
    }
}
// --- W45 conformance regression tests ---
#[tokio::test(flavor = "multi_thread")]
async fn w45_metadata_error_content_type_matches_go() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/metadata?limit=abc",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert_eq!(resp.content_type(), "text/plain; charset=utf-8");
    assert_eq!(
        resp.text(),
        "{\"status\":\"error\",\"error\":\"limit must be a number\"}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn w45_query_time_error_matches_go() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query?query=up&time=not-a-time",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.text(),
        "{\"status\":\"error\",\"errorType\":\"bad_data\",\"error\":\"invalid parameter \\\"time\\\": invalid time value for 'time': cannot parse \\\"not-a-time\\\" to a valid timestamp\"}"
    );

    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/labels?start=not-a-time",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert!(
        resp.text().contains(
            "invalid parameter \\\"start\\\": invalid time value for 'start': cannot parse \\\"not-a-time\\\" to a valid timestamp"
        ),
        "{}",
        resp.text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn w45_query_range_fractional_step_timestamps_have_three_digits() {
    let h = harness();
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/query_range?query=audit_counter&start=0&end=2&step=0.5",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 200, "{}", resp.text());
    let body = resp.text();
    assert!(body.contains("[1.500,"), "{body}");
    assert!(!body.contains("[1.5,"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn w45_double_exponential_and_holt_winters_are_not_experimental_gated() {
    let h = harness();
    for function in ["double_exponential_smoothing", "holt_winters"] {
        let resp = worker(
            &h,
            "GET",
            &format!(
                "/prometheus/api/v1/query?query={function}(audit_counter[5m],0.5,0.5)&time=21"
            ),
            Some("t"),
        )
        .await;
        assert_eq!(resp.status, 200, "{function}: {}", resp.text());
        assert!(
            !resp.text().contains("experimental"),
            "{function}: {}",
            resp.text()
        );
    }
    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/format_query?query=holt_winters(up[5m],0.2,0.4)",
        Some("t"),
    )
    .await;
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.text(),
        "{\"status\":\"success\",\"data\":\"double_exponential_smoothing(up[5m], 0.2, 0.4)\"}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn w45_mqe_memory_limit_is_execution_with_prepare_prefix() {
    let base = harness_with(
        MimirConfig::default(),
        LimitsConfig::default(),
        "mimir",
        None,
        false,
    );
    let mut streaming_opts = mimir_streamingpromql::EngineOptions::default();
    streaming_opts.lookback_delta_ms = 300_000;
    let streaming = mimir_streamingpromql::Engine::new(
        streaming_opts,
        mimir_streamingpromql::QueryLimits {
            max_estimated_memory_consumption_per_query: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let mut module = (*base.module).clone();
    module.streaming_engine = Arc::new(streaming);
    let h = Harness {
        module: Arc::new(module),
        seen: base.seen,
        registry: base.registry,
    };
    for (query, prefix) in [
        ("sum(audit_counter)", true),
        ("rate(audit_counter[5m])", true),
        ("topk(1, audit_counter)", true),
        ("histogram_quantile(0.5, audit_counter)", true),
        ("quantile(0.5, audit_counter)", true),
    ] {
        let resp = worker(
            &h,
            "GET",
            &format!(
                "/prometheus/api/v1/query?query={}&time=21",
                query.replace(' ', "%20")
            ),
            Some("t"),
        )
        .await;
        let body = resp.text();
        assert_eq!(resp.status, 422, "{query}: {body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["errorType"], "execution", "{query}: {body}");
        let error = v["error"].as_str().unwrap();
        assert_eq!(
            error.starts_with("failed to prepare query: "),
            prefix,
            "{query}: {error}"
        );
        assert!(
            error.contains("err-mimir-max-estimated-memory-consumption-per-query"),
            "{query}: {error}"
        );
    }
}
