//! Targeted conformance regressions for querier_api CORS boundaries, cardinality httpgrpc
//! propagation, and remote-read handler metrics isolation.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/api/handlers.go (promRouter vs custom Mimir routes)
//! - github.com/grafana/mimir/pkg/distributor/distributor.go (LabelValuesCardinality httpgrpc 400)
//! - github.com/prometheus/prometheus/storage/remote/read_handler.go (remote_read_handler metrics)

use std::sync::Arc;

use axum::body::to_bytes;
use axum::http::header;
use mimir_config::{LimitsConfig, MimirConfig, Overrides};
use mimir_distributor::distributor::{Config as DistributorConfig, Distributor};
use mimir_distributor::query::QueryError;
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::ring::model::ring_desc_codec;
use mimir_ring::ring::replication_strategy::DefaultReplicationStrategy;
use mimir_ring::ring::{Ring, RingSettings};
use mimir_storage::lazyquery::{
    Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
};
use mimir_storage::series::{Annotations, Series, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

use super::cardinality::distributor_error;
use super::route_query_request;
use super::tests::{
    capture, harness, harness_with, harness_with_queryable, read_request, request, worker,
};

#[tokio::test(flavor = "multi_thread")]
async fn vary_origin_is_set_only_on_prometheus_router_routes_not_custom_or_auth_errors() {
    let mut limits = LimitsConfig::default();
    limits.cardinality_analysis_enabled = true;
    let h = harness_with(MimirConfig::default(), limits, "mimir", None, false);

    // Every Prometheus promRouter route (pkg/api/handlers.go:327-347) emits Vary: Origin and
    // dispatches to its real handler (not 404).
    for (method, path, expected_status) in [
        ("GET", "/prometheus/api/v1/query?query=1&time=1000", 200),
        ("GET", "/prometheus/api/v1/query?query=invalid(((", 400),
        (
            "GET",
            "/prometheus/api/v1/query_range?query=1&start=1000&end=1000&step=60",
            200,
        ),
        (
            "GET",
            "/prometheus/api/v1/query_exemplars?query=1&start=0&end=1000",
            204,
        ),
        ("GET", "/prometheus/api/v1/labels", 200),
        ("GET", "/prometheus/api/v1/label/job/values", 200),
        (
            "GET",
            "/prometheus/api/v1/series?match[]=audit_counter",
            200,
        ),
        ("GET", "/prometheus/api/v1/format_query?query=1%2B1", 200),
    ] {
        let resp = worker(&h, method, path, Some("tenant-a")).await;
        assert_eq!(
            resp.status,
            expected_status,
            "unexpected status for promRouter {method} {path}: {}",
            resp.text()
        );
        assert!(
            resp.headers
                .get_all(header::VARY)
                .iter()
                .any(|v| v.to_str().ok() == Some("Origin")),
            "expected Vary: Origin on promRouter route {method} {path}, headers: {:?}",
            resp.headers
        );
    }

    // Custom Mimir handlers (/metadata, /read, /cardinality/*, /search/*) dispatch to their
    // real handlers (never 404) and MUST NOT emit Vary: Origin.
    for (method, path, expected_status) in [
        ("GET", "/prometheus/api/v1/metadata", 200),
        ("POST", "/prometheus/api/v1/read", 400),
        ("GET", "/prometheus/api/v1/cardinality/label_names", 500),
        (
            "GET",
            "/prometheus/api/v1/cardinality/label_values?label_names[]=job",
            500,
        ),
        ("GET", "/prometheus/api/v1/cardinality/active_series", 400),
        (
            "GET",
            "/prometheus/api/v1/cardinality/active_native_histogram_metrics",
            400,
        ),
        ("GET", "/prometheus/api/v1/search/metric_names", 404),
    ] {
        let resp = worker(&h, method, path, Some("tenant-a")).await;
        assert_eq!(
            resp.status,
            expected_status,
            "unexpected status for custom route {method} {path}: {}",
            resp.text()
        );
        if path.contains("/search/") {
            assert!(
                resp.text().contains("feature_not_enabled"),
                "expected search handler dispatch, got {}",
                resp.text()
            );
        }
        assert!(
            resp.headers.get(header::VARY).is_none(),
            "custom Mimir route {method} {path} must not emit Vary: Origin, got {:?}",
            resp.headers
        );
    }

    // Auth rejection (missing X-Scope-OrgID) happens before dispatch and must NOT emit Vary: Origin.
    let unauth = worker(
        &harness(),
        "GET",
        "/prometheus/api/v1/query?query=1&time=1000",
        None,
    )
    .await;
    assert_eq!(unauth.status, 401);
    assert!(
        unauth.headers.get(header::VARY).is_none(),
        "auth rejection must not emit Vary: Origin, got {:?}",
        unauth.headers
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cardinality_distributor_error_uses_typed_httpgrpc_and_never_matches_plain_strings() {
    // 1. Typed httpgrpc error with non-limit body -> exact HTTP code and body bytes preserved.
    let status = mimir_proto::grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            headers: Vec::new(),
            body: b"custom httpgrpc body".to_vec().into(),
        },
        "custom httpgrpc body",
    );
    let resp = distributor_error(QueryError::from(status), "hint");
    assert_eq!(resp.status().as_u16(), 422);
    let body = to_bytes(resp.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(body.as_ref(), b"custom httpgrpc body");

    // 2. Untyped plain QueryError with identical limit-looking text MUST stay HTTP 500
    // (proving no brittle string-matching fallback exists).
    let plain = QueryError::message(
        "label values cardinality request label names limit (limit: 1 actual: 2) exceeded",
    );
    let plain_resp = distributor_error(plain, "hint");
    assert_eq!(plain_resp.status().as_u16(), 500);

    // 3. Real route with negative configured limit (-5 clamped to 0) returns typed HTTP 400
    // rather than wrapping to usize::MAX and failing inside the distributor with HTTP 500.
    struct NoopPushPool;
    impl mimir_distributor::distributor::IngesterPushPool for NoopPushPool {
        fn get_client_for_instance<'a>(
            &'a self,
            _: &'a mimir_proto::ringpb::InstanceDesc,
        ) -> futures::future::BoxFuture<
            'a,
            Result<
                Arc<dyn mimir_distributor::distributor::IngesterPushClient>,
                Arc<dyn std::error::Error + Send + Sync>,
            >,
        > {
            Box::pin(async {
                Err(Arc::new(std::io::Error::other("unused"))
                    as Arc<dyn std::error::Error + Send + Sync>)
            })
        }
    }
    let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let ring = Ring::with_store_and_strategy(
        RingSettings {
            heartbeat_timeout: std::time::Duration::from_secs(60),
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
    let mut dist_limits = LimitsConfig::default();
    dist_limits.cardinality_analysis_enabled = true;
    dist_limits.label_values_max_cardinality_label_names_per_request = -5;
    let push_ring: Arc<dyn mimir_distributor::distributor::PushRing> = ring;
    let distributor = Arc::new(
        Distributor::builder(
            DistributorConfig::default(),
            Arc::new(Overrides::new(dist_limits)),
            push_ring,
            Arc::new(NoopPushPool),
        )
        .try_build()
        .unwrap(),
    );
    // Give the HTTP module a looser limit (10) than the distributor (-5 -> 0) to prove the route
    // consults the distributor's own QueryLimits (not a stale duplicate module.overrides check).
    let mut module_limits = LimitsConfig::default();
    module_limits.cardinality_analysis_enabled = true;
    module_limits.label_values_max_cardinality_label_names_per_request = 10;
    let mut h = harness_with(MimirConfig::default(), module_limits, "mimir", None, false);
    let mut module = (*h.module).clone();
    module.distributor = Some(distributor);
    h.module = Arc::new(module);

    let resp = worker(
        &h,
        "GET",
        "/prometheus/api/v1/cardinality/label_values?label_names[]=job",
        Some("tenant-a"),
    )
    .await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.text(),
        "label values cardinality request label names limit (limit: 0 actual: 1) exceeded"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mimir_remote_read_route_does_not_observe_prometheus_vendor_gate_metrics() {
    struct EmptySet;
    impl SeriesSet for EmptySet {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&mut self) -> Option<Arc<dyn Series>> {
            None
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
        fn warnings(&self) -> Annotations {
            Annotations::new()
        }
    }
    struct BlockingQueryable {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    struct BlockingQuerier {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    impl Queryable for BlockingQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(BlockingQuerier {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            }))
        }
    }
    impl Querier for BlockingQuerier {
        fn select(
            &self,
            _: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            self.entered.notify_one();
            tokio::runtime::Handle::current().block_on(self.release.notified());
            Box::new(EmptySet)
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

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let h = harness_with_queryable(
        MimirConfig::default(),
        LimitsConfig::default(),
        Arc::new(BlockingQueryable {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        }),
    );
    // Register operational metrics into the EXACT SAME registry owned by the routed QuerierModule.
    let _ops =
        crate::targets_querier::register_querier_operational_metrics(&h.registry, None, true)
            .expect("register querier operational metrics");

    let req = request(
        "POST",
        "/prometheus/api/v1/read",
        Some("tenant-a"),
        Some(("application/x-protobuf", read_request(vec![0]))),
    );
    let module = Arc::clone(&h.module);
    let inflight =
        tokio::spawn(async move { capture(route_query_request(module, req).await).await });

    // Wait until Mimir's custom /read handler is actively executing inside BlockingQuerier::select.
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .expect("remote read must reach BlockingQuerier::select");

    let assert_native_gate_and_zero_inflight = |phase: &str| {
        let families = h.registry.gather();
        let queries = families
            .iter()
            .find(|mf| mf.get_name() == "prometheus_remote_read_handler_queries")
            .unwrap();
        assert_eq!(
            queries.get_metric()[0].get_gauge().get_value(),
            0.0,
            "{phase}: Mimir /read must not touch Prometheus vendor inflight gauge"
        );

        let gate = families
            .iter()
            .find(|mf| mf.get_name() == "prometheus_remote_read_handler_gate_wait_duration_seconds")
            .unwrap();
        let hist = gate.get_metric()[0].get_histogram();
        assert_eq!(hist.get_sample_count(), 0, "{phase}");
        assert!(
            hist.get_bucket().is_empty(),
            "{phase}: native-only histogram has no classic buckets"
        );

        // Verify upstream native histogram fields (read_handler.go:73-75: factor=1.1 -> schema=3,
        // zero_threshold=2^-128, zero_count=0) are encoded on the protobuf Histogram message.
        let uf = &hist.unknown_fields;
        let schema_zigzag = uf
            .get(5)
            .and_then(|v| v.varint.first().copied())
            .expect("missing native histogram schema field 5");
        assert_eq!(schema_zigzag, 6, "{phase}: zigzag32(schema=3) must be 6");
        let zt_bits = uf
            .get(6)
            .and_then(|v| v.fixed64.first().copied())
            .expect("missing native histogram zero_threshold field 6");
        assert_eq!(
            f64::from_bits(zt_bits),
            mimir_common::native_histogram::DEF_NATIVE_HISTOGRAM_ZERO_THRESHOLD,
            "{phase}: zero_threshold must match Go DefNativeHistogramZeroThreshold"
        );
        let zero_count = uf
            .get(7)
            .and_then(|v| v.varint.first().copied())
            .expect("missing native histogram zero_count field 7");
        assert_eq!(zero_count, 0, "{phase}: zero_count must be 0");
    };

    // Scrape WHILE the valid /read request is in progress.
    assert_native_gate_and_zero_inflight("in-flight");

    release.notify_one();
    let resp = tokio::time::timeout(std::time::Duration::from_secs(5), inflight)
        .await
        .expect("remote read must complete")
        .expect("join");
    assert_eq!(
        resp.status,
        200,
        "valid /read must succeed: {}",
        resp.text()
    );

    // Scrape again AFTER completion.
    assert_native_gate_and_zero_inflight("post-completion");
}

#[tokio::test(flavor = "multi_thread")]
async fn http_streaming_and_classic_and_label_search_paths_preserve_typed_errors() {
    use mimir_common::errors::{CancellationError, ContextError, PlainError};
    use mimir_config::limits::LimitError;
    use mimir_storage::lazyquery::{
        new_err_search_result_set, SearchHints, SearchParams, SearchQuerier, SearchResultSet,
    };
    use mimir_storage::series::StorageError;

    #[derive(Clone)]
    enum Mode {
        Querier(StorageError),
        Select(StorageError),
        Labels(StorageError),
        Search(StorageError),
    }

    struct ModeQueryable(Mode);
    struct ModeQuerier(Mode);

    impl Queryable for ModeQueryable {
        fn querier(&self, _: i64, _: i64) -> Result<Box<dyn Querier>, StorageError> {
            match &self.0 {
                Mode::Querier(err) => Err(err.clone()),
                other => Ok(Box::new(ModeQuerier(other.clone()))),
            }
        }
    }

    impl SearchQuerier for ModeQuerier {
        fn search_label_names(
            &self,
            _: &LazyContext,
            _: Option<&SearchParams>,
            _: Option<&SearchHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SearchResultSet> {
            match &self.0 {
                Mode::Search(err) => new_err_search_result_set(err.clone()),
                _ => mimir_storage::lazyquery::new_empty_search_result_set(),
            }
        }

        fn search_label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&SearchParams>,
            _: Option<&SearchHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SearchResultSet> {
            match &self.0 {
                Mode::Search(err) => new_err_search_result_set(err.clone()),
                _ => mimir_storage::lazyquery::new_empty_search_result_set(),
            }
        }
    }

    impl Querier for ModeQuerier {
        fn as_search_querier(&self) -> Option<&dyn SearchQuerier> {
            Some(self)
        }

        fn select(
            &self,
            _: &LazyContext,
            _: bool,
            _: Option<&SelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            struct ErrSet(StorageError);
            impl SeriesSet for ErrSet {
                fn next(&mut self) -> bool {
                    false
                }
                fn at(&mut self) -> Option<Arc<dyn Series>> {
                    None
                }
                fn err(&self) -> Option<StorageError> {
                    Some(self.0.clone())
                }
                fn warnings(&self) -> Annotations {
                    Annotations::new()
                }
            }
            match &self.0 {
                Mode::Select(err) => Box::new(ErrSet(err.clone())),
                _ => Box::new(
                    mimir_storage::series::ConcreteSeriesSet::from_sorted_series(Vec::new()),
                ),
            }
        }

        fn label_values(
            &self,
            _: &LazyContext,
            _: &str,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), StorageError> {
            match &self.0 {
                Mode::Labels(err) => Err(err.clone()),
                _ => Ok((Vec::new(), Annotations::new())),
            }
        }

        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), StorageError> {
            match &self.0 {
                Mode::Labels(err) => Err(err.clone()),
                _ => Ok((Vec::new(), Annotations::new())),
            }
        }

        fn close(&self) -> Result<(), StorageError> {
            Ok(())
        }
    }

    let http_503 = mimir_proto::grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 503,
            ..Default::default()
        },
        "overloaded",
    );
    let http_422 = mimir_proto::grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            ..Default::default()
        },
        "rejected",
    );

    // 1. StreamingStorage (/api/v1/query) and Classic (/api/v1/query) both classify typed
    //    errors without relying on magic message substrings.
    for engine in ["mimir", "prometheus"] {
        for (mode, expected_status, expected_type) in [
            (
                Mode::Select(StorageError::new(CancellationError::msg(
                    "aborted upstream",
                ))),
                499,
                "canceled",
            ),
            (
                Mode::Querier(StorageError::new(ContextError::Canceled)),
                499,
                "canceled",
            ),
            (
                Mode::Select(StorageError::new(http_503.clone())),
                503,
                "timeout",
            ),
            (
                Mode::Select(StorageError::new(LimitError("custom cap".into()))),
                422,
                "execution",
            ),
            (
                Mode::Select(StorageError::new(http_422.clone())),
                422,
                "execution",
            ),
            (
                Mode::Select(StorageError::new(mimir_common::errors::JoinedError(vec![
                    Arc::new(LimitError("max series".into())),
                    Arc::new(tonic::Status::invalid_argument("bad matcher")),
                ]))),
                422,
                "execution",
            ),
            (
                Mode::Select(StorageError::new(mimir_common::errors::JoinedError(vec![
                    Arc::new(LimitError("max series".into())),
                    Arc::new(ContextError::DeadlineExceeded),
                ]))),
                422,
                "execution",
            ),
            (
                Mode::Select(StorageError::new(PlainError::new("boom"))),
                500,
                "internal",
            ),
        ] {
            let mut h = harness_with_queryable(
                MimirConfig::default(),
                LimitsConfig::default(),
                Arc::new(ModeQueryable(mode)),
            );
            let mut module = (*h.module).clone();
            module.engine = engine.to_string();
            h.module = Arc::new(module);
            let resp = worker(
                &h,
                "GET",
                "/prometheus/api/v1/query?query=up&time=21",
                Some("t"),
            )
            .await;
            assert_eq!(resp.status, expected_status, "{engine}: {}", resp.text());
            assert!(
                resp.text()
                    .contains(&format!(r#""errorType":"{expected_type}""#)),
                "{engine}: {}",
                resp.text()
            );
        }
    }

    // 2. Multi-matcher /api/v1/labels and /api/v1/series classify typed errors identically to Go.
    for (err, expected_status, expected_type) in [
        (
            StorageError::new(CancellationError::msg("aborted upstream")),
            499,
            "canceled",
        ),
        (StorageError::new(http_503.clone()), 503, "timeout"),
        (
            StorageError::new(LimitError("custom cap".into())),
            422,
            "execution",
        ),
        (StorageError::new(PlainError::new("boom")), 500, "internal"),
    ] {
        let h_labels = harness_with_queryable(
            MimirConfig::default(),
            LimitsConfig::default(),
            Arc::new(ModeQueryable(Mode::Labels(err.clone()))),
        );
        let resp = worker(
            &h_labels,
            "GET",
            "/prometheus/api/v1/labels?match[]=a&match[]=b",
            Some("t"),
        )
        .await;
        assert_eq!(resp.status, expected_status, "{}", resp.text());
        assert!(
            resp.text()
                .contains(&format!(r#""errorType":"{expected_type}""#)),
            "{}",
            resp.text()
        );

        let h_series = harness_with_queryable(
            MimirConfig::default(),
            LimitsConfig::default(),
            Arc::new(ModeQueryable(Mode::Select(err))),
        );
        let resp = worker(
            &h_series,
            "GET",
            "/prometheus/api/v1/series?match[]=up",
            Some("t"),
        )
        .await;
        assert_eq!(resp.status, expected_status, "{}", resp.text());
        assert!(
            resp.text()
                .contains(&format!(r#""errorType":"{expected_type}""#)),
            "{}",
            resp.text()
        );
    }

    // 3. /api/v1/search/label_names classifies typed context errors without substring heuristics.
    let search_cfg: MimirConfig =
        serde_yaml::from_str("querier:\n  experimental_search_api_enabled: true\n").unwrap();
    for (err, expected_status, expected_type) in [
        (
            StorageError::new(CancellationError::msg("aborted upstream")),
            499,
            "canceled",
        ),
        (
            StorageError::new(ContextError::DeadlineExceeded),
            503,
            "timeout",
        ),
        (
            StorageError::new(PlainError::new("context canceled only in text? nope")),
            500,
            "internal",
        ),
    ] {
        let h = harness_with_queryable(
            search_cfg.clone(),
            LimitsConfig::default(),
            Arc::new(ModeQueryable(Mode::Search(err))),
        );
        let resp = worker(
            &h,
            "GET",
            "/prometheus/api/v1/search/label_names",
            Some("t"),
        )
        .await;
        assert_eq!(resp.status, expected_status, "{}", resp.text());
        assert!(
            resp.text()
                .contains(&format!(r#""errorType":"{expected_type}""#)),
            "{}",
            resp.text()
        );
    }
}
