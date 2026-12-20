use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_promql::engine as classic;
use mimir_storage::lazyquery::{
    Annotations, Context as LazyContext, LabelHints, Querier, Queryable, SelectHints,
};
use mimir_storage::series::{ConcreteSeriesSet, Labels, Series, SeriesIterator, SeriesSet};
use mimir_tsdb::matcher::LabelMatcher;

use super::*;

#[derive(Clone, Debug, PartialEq)]
struct Call {
    backend: &'static str,
    method: &'static str,
    tenant: Option<String>,
    querier_min_t: i64,
    querier_max_t: i64,
    hints: Option<SelectHints>,
    label_limit: Option<usize>,
}

#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<Call>>,
}

impl Recorder {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

struct FakeQueryable {
    backend: &'static str,
    recorder: Arc<Recorder>,
    series_to_add: u64,
}

struct FakeQuerier {
    backend: &'static str,
    recorder: Arc<Recorder>,
    series_to_add: u64,
    min_t: i64,
    max_t: i64,
}

impl Queryable for FakeQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(FakeQuerier {
            backend: self.backend,
            recorder: Arc::clone(&self.recorder),
            series_to_add: self.series_to_add,
            min_t: mint,
            max_t: maxt,
        }))
    }
}

impl FakeQuerier {
    fn record(
        &self,
        method: &'static str,
        ctx: &LazyContext,
        hints: Option<&SelectHints>,
        label_limit: Option<usize>,
    ) {
        self.recorder.calls.lock().unwrap().push(Call {
            backend: self.backend,
            method,
            tenant: ctx.tenant_id.clone(),
            querier_min_t: self.min_t,
            querier_max_t: self.max_t,
            hints: hints.cloned(),
            label_limit,
        });
    }
}

impl Querier for FakeQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort_series: bool,
        hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.record("select", ctx, hints, None);
        let limiter = mimir_proto::client::streaming::query_limiter_from_context_with_fallback();
        for fingerprint in 0..self.series_to_add {
            if let Err(err) = limiter.add_series_hash(fingerprint) {
                return Box::new(ErrSeriesSet(mimir_storage::series::StorageError::new(err)));
            }
        }
        Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
    }

    fn label_values(
        &self,
        ctx: &LazyContext,
        _name: &str,
        hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.record("label_values", ctx, None, hints.map(|h| h.limit));
        Ok((vec![self.backend.to_string()], Annotations::new()))
    }

    fn label_names(
        &self,
        ctx: &LazyContext,
        hints: Option<&LabelHints>,
        _matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        self.record("label_names", ctx, None, hints.map(|h| h.limit));
        Ok((vec![self.backend.to_string()], Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

struct Harness {
    recorder: Arc<Recorder>,
    queryable: Arc<dyn Queryable>,
}

fn harness(
    limits: LimitsConfig,
    query_store_after: Duration,
    federation: bool,
    series_to_add: u64,
) -> Harness {
    let recorder = Arc::new(Recorder::default());
    let queryable = MultiQueryable {
        distributor: Some(Arc::new(FakeQueryable {
            backend: "ingester",
            recorder: Arc::clone(&recorder),
            series_to_add,
        })),
        store: Arc::new(FakeQueryable {
            backend: "store-gateway",
            recorder: Arc::clone(&recorder),
            series_to_add: 0,
        }),
        query_metrics: Arc::new(mimir_proto::client::streaming::QueryMetrics::new(None)),
        overrides: Overrides::new(limits),
        query_store_after,
    };
    let queryable: Arc<dyn Queryable> = if federation {
        querier_queryable(Arc::new(queryable), true, false, None).unwrap()
    } else {
        Arc::new(queryable)
    };
    Harness {
        recorder,
        queryable,
    }
}

fn ctx(tenant: &str) -> LazyContext {
    LazyContext {
        tenant_id: Some(tenant.to_string()),
        ..LazyContext::default()
    }
}

fn select_err(h: &Harness, tenant: &str, start: i64, end: i64) -> Option<String> {
    let querier = h.queryable.querier(start, end).unwrap();
    let hints = SelectHints {
        start,
        end,
        ..SelectHints::default()
    };
    let mut set = querier.select(&ctx(tenant), true, Some(&hints), &[]);
    while set.next() {}
    let err = set.err().map(|e| e.to_string());
    querier.close().unwrap();
    err
}

const HOUR_MS: i64 = 3_600_000;

#[test]
fn multi_querier_rejects_invalid_and_multiple_tenant_ids() {
    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(
        select_err(&h, "..", now - HOUR_MS, now).as_deref(),
        Some("tenant ID is '.' or '..'")
    );
    assert_eq!(
        select_err(&h, "a/../b", now - HOUR_MS, now).as_deref(),
        Some("tenant ID 'a/../b' contains unsupported character '/'")
    );
    assert_eq!(
        select_err(&h, "a|b", now - HOUR_MS, now).as_deref(),
        Some("multiple org IDs present")
    );
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let err = querier
        .label_names(&LazyContext::default(), None, &[])
        .unwrap_err();
    assert_eq!(err.to_string(), "no org id");
    assert!(
        h.recorder.calls().is_empty(),
        "no backend may see an invalid tenant"
    );

    let federated = harness(LimitsConfig::default(), Duration::ZERO, true, 0);
    assert_eq!(select_err(&federated, "b|a", now - HOUR_MS, now), None);
    let mut tenants: Vec<_> = federated
        .recorder
        .calls()
        .into_iter()
        .map(|c| (c.backend, c.tenant.unwrap_or_default()))
        .collect();
    tenants.sort();
    assert_eq!(
        tenants,
        vec![
            ("ingester", "a".to_string()),
            ("ingester", "b".to_string()),
            ("store-gateway", "a".to_string()),
            ("store-gateway", "b".to_string()),
        ]
    );
}

#[test]
fn query_extractor_propagates_label_policies_only_when_enabled() {
    let mut headers = HeaderMap::new();
    headers.insert(
        mimir_querier::labelaccess::HTTP_HEADER_KEY,
        "t:%7Bjob%3D%22demo%22%7D".parse().unwrap(),
    );
    let enabled = query_propagation_with(&headers, true);
    let policies =
        mimir_querier::labelaccess::extract_label_matchers_propagation(&enabled).unwrap();
    assert_eq!(
        policies.get("t").unwrap()[0].selector[0].to_string(),
        "job=\"demo\""
    );
    let empty = query_propagation_with(&HeaderMap::new(), true);
    assert!(
        mimir_querier::labelaccess::extract_label_matchers_propagation(&empty)
            .unwrap()
            .is_empty()
    );
    let disabled = query_propagation_with(&headers, false);
    assert_eq!(
        mimir_querier::labelaccess::extract_label_matchers_propagation(&disabled),
        Err(mimir_querier::labelaccess::LabelAccessError::NoMatcherSource)
    );
}

#[test]
fn multi_querier_trims_tenant_metadata_before_reaching_backends() {
    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(select_err(&h, "team:meta=1|team", now - HOUR_MS, now), None);
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|c| c.tenant.as_deref() == Some("team")));
}

#[test]
fn multi_querier_installs_per_tenant_query_limiter() {
    let limits = LimitsConfig {
        max_fetched_series_per_query: 1,
        ..LimitsConfig::default()
    };
    let h = harness(limits, Duration::ZERO, false, 2);
    let now = now_ms();
    let err =
        select_err(&h, "user", now - HOUR_MS, now).expect("series limit must fail the select");
    assert!(
        err.contains("the query exceeded the maximum number of series (limit: 1 series)"),
        "{err}"
    );

    let unlimited = harness(LimitsConfig::default(), Duration::ZERO, false, 2);
    assert_eq!(select_err(&unlimited, "user", now - HOUR_MS, now), None);
}

#[test]
fn multi_querier_validates_query_time_range() {
    let limits = LimitsConfig {
        max_query_lookback: ModelDuration::from_hours(1),
        ..LimitsConfig::default()
    };
    let h = harness(limits, Duration::ZERO, false, 0);
    let now = now_ms();
    assert_eq!(select_err(&h, "user", now - 3 * HOUR_MS, now), None);
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 2);
    for call in &calls {
        let hints = call.hints.as_ref().unwrap();
        assert!(hints.start >= now - HOUR_MS, "start not clamped: {call:?}");
        assert!(
            call.querier_min_t >= now - HOUR_MS,
            "querier mint not clamped: {call:?}"
        );
        assert_eq!(hints.end, now);
    }

    let h = harness(
        LimitsConfig {
            max_query_lookback: ModelDuration::from_hours(1),
            ..LimitsConfig::default()
        },
        Duration::ZERO,
        false,
        0,
    );
    assert_eq!(
        select_err(&h, "user", now - 5 * HOUR_MS, now - 4 * HOUR_MS),
        None
    );
    assert!(
        h.recorder.calls().is_empty(),
        "empty range after lookback clamp queries nothing"
    );

    let h = harness(
        LimitsConfig {
            max_partial_query_length: ModelDuration::from_hours(1),
            ..LimitsConfig::default()
        },
        Duration::ZERO,
        false,
        0,
    );
    let err = select_err(&h, "user", now - 2 * HOUR_MS, now).unwrap();
    assert!(
        err.starts_with("the query time range exceeds the limit (query length: 2h0m0s, limit: 1h0m0s) (err-mimir-max-query-length)"),
        "{err}"
    );
    assert!(h.recorder.calls().is_empty());
}

#[test]
fn multi_querier_routes_selects_and_label_calls_by_configured_store_after_and_ingesters_within() {
    let now = now_ms();
    let h = harness(
        LimitsConfig::default(),
        Duration::from_secs(12 * 3600),
        false,
        0,
    );
    assert_eq!(select_err(&h, "user", now - HOUR_MS, now), None);
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (names, _) = querier.label_names(&ctx("user"), None, &[]).unwrap();
    assert_eq!(names, vec!["ingester".to_string()]);
    assert!(h.recorder.calls().iter().all(|c| c.backend == "ingester"));

    let h = harness(LimitsConfig::default(), Duration::ZERO, false, 0);
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (values, _) = querier
        .label_values(&ctx("user"), "job", None, &[])
        .unwrap();
    assert_eq!(
        values,
        vec!["ingester".to_string(), "store-gateway".to_string()]
    );

    let h = harness(
        LimitsConfig {
            query_ingesters_within: ModelDuration::from_hours(13),
            ..LimitsConfig::default()
        },
        Duration::from_secs(12 * 3600),
        false,
        0,
    );
    let querier = h
        .queryable
        .querier(now - 30 * HOUR_MS, now - 20 * HOUR_MS)
        .unwrap();
    let (names, _) = querier.label_names(&ctx("user"), None, &[]).unwrap();
    assert_eq!(names, vec!["store-gateway".to_string()]);
}

#[test]
fn multi_querier_clamps_label_limits_with_warning() {
    let h = harness(
        LimitsConfig {
            max_label_names_limit: 5,
            ..LimitsConfig::default()
        },
        Duration::ZERO,
        false,
        0,
    );
    let now = now_ms();
    let querier = h.queryable.querier(now - HOUR_MS, now).unwrap();
    let (_, warnings) = querier
        .label_names(
            &ctx("user"),
            Some(&LabelHints {
                limit: 10,
                ..LabelHints::default()
            }),
            &[],
        )
        .unwrap();
    assert_eq!(
        warnings.as_strings(),
        vec!["results may be truncated due to querier.max-label-names-limit (requested limit: 10, enforced: 5)".to_string()]
    );
    assert!(h.recorder.calls().iter().all(|c| c.label_limit == Some(5)));
}

struct ErrIteratorSeries;

impl Series for ErrIteratorSeries {
    fn labels(&self) -> Labels {
        Labels::from_strings(&["__name__", "up"])
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        mimir_storage::series::new_err_iterator("store-gateway stream broke")
    }
}

#[test]
fn classic_set_adapter_surfaces_iterator_errors() {
    let inner: Box<dyn SeriesSet> = Box::new(ConcreteSeriesSet::from_sorted_series(vec![
        Arc::new(ErrIteratorSeries) as Arc<dyn Series>,
    ]));
    let mut set = ClassicSetAdapter {
        inner: Mutex::new(inner),
        error: Mutex::new(None),
    };
    use classic::storage::SeriesSet as _;
    assert!(set.next_arc().is_none());
    assert_eq!(set.err().as_deref(), Some("store-gateway stream broke"));
    assert!(!set.next());
}

fn config(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(yaml.as_bytes(), false)
        .unwrap_or_else(|e| panic!("config: {e}"));
    cfg
}

#[test]
fn standalone_querier_starts_worker_when_scheduler_address_set() {
    let cfg = config("target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(worker.is_scheduler_configured());
    assert_eq!(worker.scheduler_address, "sched:9095");

    let cfg = config("target: querier\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(
        !worker.is_scheduler_configured(),
        "standalone querier must not auto-configure localhost"
    );
    assert_eq!(worker.scheduler_address, "");

    let cfg = config("target: all\n");
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert_eq!(worker.scheduler_address, "127.0.0.1:9095");
}

#[test]
fn standalone_querier_starts_worker_in_ring_discovery_mode_with_configured_kv() {
    let cfg = config(
        "target: querier\nquery_scheduler:\n  service_discovery_mode: ring\n  ring:\n    kvstore:\n      store: consul\n      prefix: sched/\n      consul:\n        host: consul:8500\n    heartbeat_timeout: 2m\n",
    );
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert!(worker.is_scheduler_configured());
    assert_eq!(worker.scheduler_address, "");
    let ring = &worker.query_scheduler_discovery.ring;
    assert_eq!(ring.kvstore.store, "consul");
    assert_eq!(ring.kvstore.prefix, "sched/");
    assert_eq!(ring.kvstore.consul.host, "consul:8500");
    assert_eq!(
        ring.heartbeat_timeout,
        mimir_config::GoDuration::from_secs(120)
    );

    let cfg = config(
        "target: querier\nquery_scheduler:\n  service_discovery_mode: ring\nfrontend_worker:\n  scheduler_address: sched:9095\n",
    );
    let err = effective_worker_config(&cfg, 9095).unwrap_err().to_string();
    assert!(
        err.contains("scheduler address cannot be specified when query-scheduler service discovery mode is set to 'ring'"),
        "{err}"
    );
}

#[test]
fn worker_config_reads_id_dns_period_and_grpc_clients() {
    let cfg = config(
        "target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n  id: querier-7\n  dns_lookup_duration: 3s\n  grpc_client_config:\n    max_send_msg_size: 1234\n    health_check_grace_period: 7s\n  query_scheduler_grpc_client_config:\n    tls_enabled: true\n    max_recv_msg_size: 4321\n    grpc_compression: snappy\n    cluster_validation:\n      label: prod\nquerier:\n  max_concurrent: 16\n",
    );
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert_eq!(worker.querier_id, "querier-7");
    assert_eq!(worker.dns_lookup_period, Duration::from_secs(3));
    assert_eq!(worker.max_concurrent_requests, 16);
    assert_eq!(
        worker
            .query_frontend_grpc_client_config
            .config
            .max_send_msg_size,
        1234
    );
    assert_eq!(
        worker
            .query_frontend_grpc_client_config
            .health_check_grace_period,
        Duration::from_secs(7)
    );
    let sched = &worker.query_scheduler_grpc_client_config;
    assert!(sched.tls_enabled);
    assert_eq!(sched.max_recv_msg_size, 4321);
    assert_eq!(sched.grpc_compression, "snappy");
    assert_eq!(sched.cluster_validation_label, "prod");

    let cfg = config(
        "target: querier\nfrontend_worker:\n  scheduler_address: sched:9095\n  query_scheduler_grpc_client_config:\n    tls_enabled: true\n    tls_ca_path: /etc/ca.pem\n",
    );
    let worker = effective_worker_config(&cfg, 9095).unwrap();
    assert_eq!(
        worker.query_scheduler_grpc_client_config.tls_ca_path,
        "/etc/ca.pem"
    );
}

#[test]
fn store_gateway_client_compression_is_not_validated_like_go() {
    for compression in ["s2", "zstd"] {
        let cfg = config(&format!(
            "target: querier\nquerier:\n  store_gateway_client:\n    grpc_compression: {compression}\n"
        ));
        let client = querier_config::store_gateway_client_config(&cfg).unwrap();
        assert_eq!(client.grpc.grpc_compression, compression);
    }
}

#[test]
fn store_gateway_client_and_dynamic_replication_come_from_config() {
    let cfg = config(
        "target: querier\nquerier:\n  store_gateway_client:\n    tls_enabled: true\n    grpc_compression: gzip\n    max_recv_msg_size: 99\n    cluster_validation:\n      label: prod\nstore_gateway:\n  dynamic_replication:\n    enabled: true\n    multiple: 3\n",
    );
    let client = querier_config::store_gateway_client_config(&cfg).unwrap();
    assert!(client.grpc.tls_enabled);
    assert_eq!(client.grpc.grpc_compression, "gzip");
    assert_eq!(client.grpc.max_recv_msg_size, 99);
    assert_eq!(client.grpc.cluster_validation_label, "prod");
    let dynamic = querier_config::dynamic_replication_config(&cfg);
    assert!(dynamic.enabled);
    assert_eq!(dynamic.multiple, 3);
    assert_eq!(dynamic.max_time_threshold, Duration::from_secs(25 * 3600));

    let cfg =
        config("target: querier\nquerier:\n  store_gateway_client:\n    tls_server_name: sg\n");
    let client = querier_config::store_gateway_client_config(&cfg).unwrap();
    assert_eq!(client.grpc.tls_server_name, "sg");
}

#[test]
fn consistency_extractor_propagates_read_consistency_to_distributor_ring_context() {
    let mut headers = HeaderMap::new();
    headers.insert("X-Read-Consistency", "strong".parse().unwrap());
    headers.insert("X-Read-Consistency-Offsets", "1:2".parse().unwrap());
    let propagation = query_propagation(&headers);
    let consistency = read_consistency(&propagation).expect("consistency extracted");
    assert_eq!(consistency.level.as_deref(), Some("strong"));
    assert_eq!(
        consistency.offsets.as_ref().map(|o| o.0.as_str()),
        Some("1:2")
    );

    let lazy = LazyContext {
        tenant_id: Some("user".to_string()),
        propagation,
    };
    let query_ctx = DistributorAdapter::ctx(&lazy);
    assert_eq!(query_ctx.user_id, "user");
    let ring_value = query_ctx
        .ring
        .value::<mimir_querier::api::ReadConsistencyContext, mimir_querier::api::ReadConsistencyContext>()
        .expect("ring context carries read consistency");
    assert_eq!(ring_value.level.as_deref(), Some("strong"));

    let mut headers = HeaderMap::new();
    headers.insert("X-Read-Consistency", "bogus".parse().unwrap());
    assert!(read_consistency(&query_propagation(&headers)).is_none());
}

mod multi_searcher {
    use std::collections::BTreeMap;

    use mimir_proto::cortexpb::metric_metadata::MetricType;
    use mimir_proto::cortexpb::MetricMetadata;
    use mimir_storage::lazyquery::{
        new_err_search_result_set, new_search_result_set_from_slice, SearchOrdering, SearchResult,
    };

    use super::*;

    #[derive(Clone, Default)]
    struct MockSearch {
        names: Vec<SearchResult>,
        names_err: Option<String>,
        values: Vec<SearchResult>,
        values_err: Option<String>,
        metadata: Option<BTreeMap<String, MetricMetadata>>,
    }

    struct MockSearchQueryable(MockSearch);

    impl Queryable for MockSearchQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(MockSearchQuerier(self.0.clone())))
        }
    }

    struct MockSearchQuerier(MockSearch);

    impl Querier for MockSearchQuerier {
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

    impl SearchQuerier for MockSearchQuerier {
        fn search_label_names(
            &self,
            _: &LazyContext,
            _: Option<&SearchParams>,
            _: Option<&SearchHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn SearchResultSet> {
            match &self.0.names_err {
                Some(err) => new_err_search_result_set(err.clone()),
                None => new_search_result_set_from_slice(self.0.names.clone(), Annotations::new()),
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
            match &self.0.values_err {
                Some(err) => new_err_search_result_set(err.clone()),
                None => new_search_result_set_from_slice(self.0.values.clone(), Annotations::new()),
            }
        }
    }

    impl MetricMetadataFetcher for MockSearchQuerier {
        fn fetch_metric_metadata(
            &self,
            _: &LazyContext,
            names: &[String],
            _: &[Vec<LabelMatcher>],
        ) -> Result<BTreeMap<String, MetricMetadata>, String> {
            let md = self.0.metadata.clone().unwrap_or_default();
            Ok(names
                .iter()
                .filter_map(|n| md.get(n).map(|m| (n.clone(), m.clone())))
                .collect())
        }
    }

    fn r(value: &str, score: f64) -> SearchResult {
        SearchResult {
            value: value.into(),
            score,
            metadata: None,
        }
    }

    fn build(
        dist: Option<MockSearch>,
        block: Option<MockSearch>,
        limits: LimitsConfig,
        min_t: i64,
        max_t: i64,
    ) -> Box<dyn Querier> {
        let limits = LimitsConfig {
            query_ingesters_within: ModelDuration::from_hours(0),
            ..limits
        };
        let store: Arc<dyn Queryable> = match block {
            Some(block) => Arc::new(MockSearchQueryable(block)),
            None => Arc::new(MockSearchQueryable(MockSearch::default())),
        };
        let queryable = MultiQueryable {
            distributor: dist.map(|d| Arc::new(MockSearchQueryable(d)) as Arc<dyn Queryable>),
            store,
            query_metrics: Arc::new(mimir_proto::client::streaming::QueryMetrics::new(None)),
            overrides: Overrides::new(limits),
            query_store_after: Duration::from_secs(12 * 3600),
        };
        queryable.querier(min_t, max_t).unwrap()
    }

    fn mq(dist: MockSearch, block: MockSearch) -> Box<dyn Querier> {
        build(Some(dist), Some(block), LimitsConfig::default(), 0, 1000)
    }

    fn names(values: &[(&str, f64)]) -> MockSearch {
        MockSearch {
            names: values.iter().map(|(v, s)| r(v, *s)).collect(),
            ..MockSearch::default()
        }
    }

    fn values(values: &[&str]) -> MockSearch {
        MockSearch {
            values: values.iter().map(|v| r(v, 1.0)).collect(),
            ..MockSearch::default()
        }
    }

    fn order(order_by: SearchOrdering, limit: usize) -> SearchHints {
        SearchHints {
            order_by,
            limit,
            ..SearchHints::default()
        }
    }

    struct Drained {
        values: Vec<String>,
        scores: Vec<f64>,
        warnings: Vec<String>,
        err: Option<String>,
    }

    fn drain(rs: Box<dyn SearchResultSet>) -> Drained {
        let mut d = Drained {
            values: Vec::new(),
            scores: Vec::new(),
            warnings: Vec::new(),
            err: None,
        };
        while rs.next() {
            let at = rs.at();
            d.values.push(at.value);
            d.scores.push(at.score);
        }
        d.err = rs.err().map(|e| e.to_string());
        d.warnings = rs.warnings().as_strings();
        let _ = rs.close();
        d
    }

    fn search_names(q: &dyn Querier, hints: SearchHints) -> Drained {
        drain(
            q.as_search_querier()
                .expect("multiQuerier implements search")
                .search_label_names(&ctx("user-1"), None, Some(&hints), &[]),
        )
    }

    fn search_values(q: &dyn Querier, hints: SearchHints) -> Drained {
        drain(q.as_search_querier().unwrap().search_label_values(
            &ctx("user-1"),
            "env",
            None,
            Some(&hints),
            &[],
        ))
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BothChildrenOK
    #[test]
    fn search_label_names_both_children_ok() {
        let q = mq(
            names(&[("a", 1.0), ("c", 1.0)]),
            names(&[("b", 1.0), ("d", 1.0)]),
        );
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["a", "b", "c", "d"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_DistributorErrorSurfacesViaMerge
    #[test]
    fn search_label_names_distributor_error_surfaces_via_merge() {
        let failing = MockSearch {
            names_err: Some("boom from distributor".into()),
            ..MockSearch::default()
        };
        let d = search_names(
            mq(failing, names(&[("b", 1.0)])).as_ref(),
            order(SearchOrdering::ValueAsc, 0),
        );
        assert_eq!(d.err.as_deref(), Some("boom from distributor"));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BlockStoreErrorSurfacesViaMerge
    #[test]
    fn search_label_names_block_store_error_surfaces_via_merge() {
        let failing = MockSearch {
            names_err: Some("boom from blockstore".into()),
            ..MockSearch::default()
        };
        let d = search_names(
            mq(names(&[("a", 1.0)]), failing).as_ref(),
            order(SearchOrdering::ValueAsc, 0),
        );
        assert_eq!(d.err.as_deref(), Some("boom from blockstore"));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_BothChildrenEmptyReturnsEmpty
    #[test]
    fn search_label_names_both_children_empty_returns_empty() {
        let d = search_names(
            mq(MockSearch::default(), MockSearch::default()).as_ref(),
            order(SearchOrdering::ValueAsc, 0),
        );
        assert!(d.err.is_none());
        assert!(d.values.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_TimeRangeShortCircuit
    #[test]
    fn search_label_names_time_range_short_circuit() {
        let q = build(
            Some(names(&[("a", 1.0)])),
            None,
            LimitsConfig::default(),
            1000,
            500,
        );
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert!(d.values.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_LimitClampTriggersWarning
    #[test]
    fn search_label_names_limit_clamp_triggers_warning() {
        let limits = LimitsConfig {
            max_label_names_limit: 100,
            ..LimitsConfig::default()
        };
        let q = build(
            Some(names(&[("a", 1.0), ("b", 1.0), ("c", 1.0)])),
            None,
            limits,
            0,
            1000,
        );
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 10_000));
        assert!(d.err.is_none());
        assert_eq!(d.warnings.len(), 1, "expected one clamp warning");
        assert!(d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_LimitClampNotTriggered
    #[test]
    fn search_label_names_limit_clamp_not_triggered() {
        let limits = LimitsConfig {
            max_label_names_limit: 100,
            ..LimitsConfig::default()
        };
        let q = build(Some(names(&[("a", 1.0)])), None, limits, 0, 1000);
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 50));
        assert!(d.err.is_none());
        assert!(d.warnings.is_empty());
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_DedupAcrossSourcesKeepsHighestScoreUnderValueOrder
    #[test]
    fn search_label_names_dedup_keeps_highest_score_under_value_order() {
        let q = mq(
            names(&[("bar", 1.0), ("foo", 0.7)]),
            names(&[("baz", 1.0), ("foo", 0.9)]),
        );
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["bar", "baz", "foo"]);
        assert_eq!(d.scores.len(), 3);
        assert!(
            (d.scores[2] - 0.9).abs() < 1e-9,
            "duplicate value collapses to higher score under value ordering"
        );
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_OrderByValueDesc
    #[test]
    fn search_label_names_order_by_value_desc() {
        let q = mq(
            names(&[("c", 1.0), ("a", 1.0)]),
            names(&[("d", 1.0), ("b", 1.0)]),
        );
        let d = search_names(q.as_ref(), order(SearchOrdering::ValueDesc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["d", "c", "b", "a"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelNames_OrderByScoreDesc
    #[test]
    fn search_label_names_order_by_score_desc() {
        let q = mq(
            names(&[("alpha", 0.95), ("delta", 0.5)]),
            names(&[("beta", 0.9), ("gamma", 0.6)]),
        );
        assert_eq!(
            search_names(q.as_ref(), order(SearchOrdering::ScoreDesc, 0)).values,
            vec!["alpha", "beta", "gamma", "delta"]
        );
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelValues_ForwardsLabelName
    #[test]
    fn search_label_values_forwards_label_name() {
        let q = mq(values(&["prod", "staging"]), values(&["dev", "prod"]));
        let d = search_values(q.as_ref(), order(SearchOrdering::ValueAsc, 0));
        assert!(d.err.is_none());
        assert_eq!(d.values, vec!["dev", "prod", "staging"]);
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_SearchLabelValues_LimitClampUsesValuesLimit
    #[test]
    fn search_label_values_limit_clamp_uses_values_limit() {
        let limits = LimitsConfig {
            max_label_values_limit: 100,
            max_label_names_limit: 50,
            ..LimitsConfig::default()
        };
        let q = build(Some(values(&["a", "b", "c"])), None, limits, 0, 1000);
        let d = search_values(q.as_ref(), order(SearchOrdering::ValueAsc, 10_000));
        assert!(d.err.is_none());
        assert_eq!(d.warnings.len(), 1);
        assert!(d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_VALUES_LIMIT_FLAG));
        assert!(!d.warnings[0].contains(mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG));
    }

    // Upstream: pkg/querier/multi_searcher_test.go::TestMultiQuerier_FetchMetricMetadata
    #[test]
    fn fetch_metric_metadata_delegates_to_the_distributor_child() {
        let md = MetricMetadata {
            r#type: MetricType::Counter as i32,
            help: "help a".into(),
            unit: "s".into(),
            ..MetricMetadata::default()
        };
        let dist = MockSearch {
            metadata: Some(BTreeMap::from([("a".to_string(), md.clone())])),
            ..MockSearch::default()
        };
        let q = mq(dist, MockSearch::default());
        let got = q
            .as_metadata_fetcher()
            .expect("multiQuerier fetches metadata")
            .fetch_metric_metadata(&ctx("user-1"), &["a".into(), "b".into()], &[])
            .unwrap();
        assert_eq!(got, BTreeMap::from([("a".to_string(), md)]));

        let q = build(
            None,
            Some(MockSearch::default()),
            LimitsConfig::default(),
            0,
            1000,
        );
        let got = q
            .as_metadata_fetcher()
            .unwrap()
            .fetch_metric_metadata(&ctx("user-1"), &["a".into()], &[])
            .unwrap();
        assert!(got.is_empty(), "no metadata-capable source is queried");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn store_queryable_service_runs_the_store_gateway_ring_client() {
    use mimir_common::services::{start_and_await_running, stop_and_await_terminated, State};
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&format!(
        "target: querier\nblocks_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\nstore_gateway:\n  sharding_ring:\n    kvstore:\n      store: inmemory\n",
        dir.path().display()
    ));
    let registry = Registry::new();
    let overrides = Overrides::new(LimitsConfig::default());
    let (_queryable, ring) =
        build_store_queryable(&cfg, &overrides, None, None, &registry).unwrap();
    assert_eq!(ring.state(), State::New);
    let svc = store_queryable_service(Arc::clone(&ring));
    start_and_await_running(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(
        ring.state(),
        State::Running,
        "store-gateway ring client must run with the store queryable"
    );
    stop_and_await_terminated(ServiceContext::background(), svc.as_ref())
        .await
        .unwrap();
    assert_eq!(ring.state(), State::Terminated);
}

#[tokio::test(flavor = "multi_thread")]
async fn build_store_queryable_wires_metadata_cache_when_configured() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(&format!(
        "target: querier\nblocks_storage:\n  backend: filesystem\n  filesystem:\n    dir: {}\n  bucket_store:\n    metadata_cache:\n      backend: memcached\n      memcached:\n        addresses: 127.0.0.1:11211\nstore_gateway:\n  sharding_ring:\n    kvstore:\n      store: inmemory\n",
        dir.path().display()
    ));
    let registry = Registry::new();
    let overrides = Overrides::new(LimitsConfig::default());
    let _built = build_store_queryable(&cfg, &overrides, None, None, &registry).unwrap();
    let families = registry.gather();
    let has_label = |prefix: &str, key: &str, value: &str| {
        families.iter().any(|mf| {
            mf.get_name().starts_with(prefix)
                && mf.get_metric().iter().any(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.get_name() == key && l.get_value() == value)
                })
        })
    };
    assert!(has_label("thanos_cache_", "component", "querier"));
    assert!(has_label("thanos_cache_", "name", "metadata-cache"));
    assert!(has_label(
        "thanos_store_bucket_cache_",
        "component",
        "querier"
    ));
}

fn httpgrpc_request(method: &str, url: &str, headers: &[(&str, &str)]) -> HttpRequest {
    HttpRequest {
        method: method.to_string(),
        url: url.to_string(),
        headers: headers
            .iter()
            .map(|(key, value)| mimir_proto::httpgrpcpb::Header {
                key: key.to_string(),
                values: vec![value.to_string()],
            })
            .collect(),
        body: Default::default(),
    }
}

fn header_values(request: &HttpRequest, name: &str) -> Vec<String> {
    request
        .headers
        .iter()
        .filter(|header| header.key.eq_ignore_ascii_case(name))
        .flat_map(|header| header.values.clone())
        .collect()
}

#[test]
fn worker_http_requests_get_the_no_auth_tenant_like_go_http_middleware() {
    let request = httpgrpc_request("GET", "/prometheus/api/v1/labels", &[]);
    let rewritten = worker_http_request(&request, Some("anonymous"));
    assert_eq!(
        vec!["anonymous"],
        header_values(&rewritten, "X-Scope-OrgID")
    );
    assert!(
        rewritten.headers.iter().any(|h| h.key == "X-Scope-Orgid"),
        "expected literal canonical key X-Scope-Orgid, got {:?}",
        rewritten.headers
    );

    let request = httpgrpc_request(
        "GET",
        "/prometheus/api/v1/labels",
        &[("x-scope-orgid", "client")],
    );
    let rewritten = worker_http_request(&request, Some("anonymous"));
    assert_eq!(
        vec!["anonymous"],
        header_values(&rewritten, "X-Scope-OrgID")
    );
    assert!(
        rewritten.headers.iter().any(|h| h.key == "X-Scope-Orgid"),
        "expected literal canonical key X-Scope-Orgid, got {:?}",
        rewritten.headers
    );

    let rewritten = worker_http_request(&request, None);
    assert_eq!(vec!["client"], header_values(&rewritten, "X-Scope-OrgID"));
}

#[test]
fn worker_http_get_urls_longer_than_a_uri_become_form_posts() {
    let query = format!(
        "match%5B%5D={}&start=0&end=10",
        "x".repeat(mimir_frontend::querymiddleware::codec::MAX_URI_LEN)
    );
    let request = httpgrpc_request(
        "GET",
        &format!("/prometheus/api/v1/series?{query}"),
        &[("X-Scope-OrgID", "tenant")],
    );
    let rewritten = worker_http_request(&request, None);
    assert_eq!("POST", rewritten.method);
    assert_eq!("/prometheus/api/v1/series", rewritten.url);
    assert_eq!(query.as_bytes(), rewritten.body.as_ref());
    assert_eq!(
        vec!["application/x-www-form-urlencoded"],
        header_values(&rewritten, "Content-Type")
    );

    let short = httpgrpc_request("GET", "/prometheus/api/v1/series?match%5B%5D=up", &[]);
    assert_eq!(short, worker_http_request(&short, None));
}

#[tokio::test(flavor = "multi_thread")]
async fn range_vector_splitting_config_builds_the_querier_intermediate_results_cache_client() {
    let cfg = config(
        "target: querier\nquerier:\n  mimir_query_engine:\n    range_vector_splitting:\n      enabled: true\n      split_interval: 30m\n      enable_subquery_splitting: true\n      intermediate_results_cache:\n        backend: memcached\n        memcached:\n          addresses: 127.0.0.1:11211\n",
    );
    assert_eq!(
        mimir_streamingpromql::expression::RangeVectorSplittingOptions {
            enabled: true,
            split_interval: Duration::from_secs(30 * 60),
            enable_subquery_splitting: true,
        },
        crate::targets::mimir_query_engine_config(&cfg).range_vector_splitting
    );
    let registry = Registry::new();
    assert!(querier_intermediate_cache_client(&cfg, &registry)
        .unwrap()
        .is_some());
    let info = registry
        .gather()
        .into_iter()
        .find(|family| family.get_name() == "thanos_cache_client_info")
        .expect("thanos_cache_client_info");
    let labels: std::collections::BTreeMap<String, String> = info.get_metric()[0]
        .get_label()
        .iter()
        .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
        .collect();
    assert_eq!(Some("querier"), labels.get("component").map(String::as_str));
    assert_eq!(
        Some("intermediate-result-cache"),
        labels.get("name").map(String::as_str)
    );
    assert_eq!(Some("memcached"), labels.get("backend").map(String::as_str));

    let disabled = config("target: querier\n");
    assert!(
        !crate::targets::mimir_query_engine_config(&disabled)
            .range_vector_splitting
            .enabled
    );
    assert!(
        querier_intermediate_cache_client(&disabled, &Registry::new())
            .unwrap()
            .is_none()
    );
}

fn querier_cfg(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.extra_sections
        .insert("querier".to_string(), serde_yaml::from_str(yaml).unwrap());
    cfg
}

fn querier_plan(cfg: &MimirConfig, expr: &str) -> String {
    querier_query_planner(cfg, &Registry::new())
        .unwrap()
        .new_query_plan(
            expr,
            mimir_streamingpromql::types::QueryTimeRange::new_instant(3_600_000),
            300_000,
            false,
            Vec::new(),
        )
        .unwrap()
        .to_string()
}

// Go initQuerierQueryPlanner / engine.NewPromQLEngineOptions: the querier's (and ruler's) MQE
// planner and engine take the -querier.mimir-query-engine.* options and the default evaluation
// interval from the querier engine config.
#[test]
fn querier_engine_reads_mimir_query_engine_options() {
    let defaults = streaming_engine_options(&MimirConfig::default()).unwrap();
    assert!(defaults.enable_common_subexpression_elimination);
    assert!(defaults.enable_multi_aggregation);
    assert!(!defaults.enable_narrow_binary_selectors);
    assert_eq!((defaults.no_step_subquery_interval_fn.0)(3_600_000), 60_000);

    let cfg = querier_cfg(
        "default_evaluation_interval: 30s\nmimir_query_engine:\n  enable_common_subexpression_elimination: false\n  enable_subset_selector_elimination: false\n  enable_range_query_range_vector_common_subexpression_elimination: false\n  enable_multi_aggregation: false\n  enable_narrow_binary_selectors: true\n  enable_reduce_matchers: false\n",
    );
    let opts = streaming_engine_options(&cfg).unwrap();
    assert!(!opts.enable_common_subexpression_elimination);
    assert!(!opts.enable_multi_aggregation);
    assert!(opts.enable_narrow_binary_selectors);
    assert!(!opts.enable_reduce_matchers);
    assert_eq!((opts.no_step_subquery_interval_fn.0)(3_600_000), 30_000);

    assert!(querier_plan(&MimirConfig::default(), "foo + foo").contains("Duplicate"));
    assert!(!querier_plan(&cfg, "foo + foo").contains("Duplicate"));
    assert!(querier_plan(&cfg, "max_over_time(foo[5m:])").contains("[5m0s:30s]"));

    let splitting = querier_cfg(
        "mimir_query_engine:\n  range_vector_splitting:\n    enabled: true\n    split_interval: 1h\n",
    );
    assert!(querier_plan(&splitting, "sum_over_time(foo[5h])").contains("SplitFunctionCall"));
    assert!(
        !querier_plan(&MimirConfig::default(), "sum_over_time(foo[5h])")
            .contains("SplitFunctionCall")
    );
}

// Go NewQueryPlanner rejects multi-aggregation without common subexpression elimination.
#[test]
fn querier_engine_rejects_invalid_mimir_query_engine_options() {
    let cfg =
        querier_cfg("mimir_query_engine:\n  enable_common_subexpression_elimination: false\n");
    let registry = Registry::new();
    let planner = querier_query_planner(&cfg, &registry).unwrap();
    let err = StreamingEngine::new_with_planner(
        streaming_engine_options(&cfg).unwrap(),
        QueryLimits::default(),
        planner,
    )
    .err()
    .unwrap();
    assert_eq!(
        err,
        "cannot enable subset selector elimination without common subexpression elimination"
    );

    let cfg = querier_cfg(
        "mimir_query_engine:\n  enable_common_subexpression_elimination: false\n  enable_subset_selector_elimination: false\n  enable_multi_aggregation: false\n  range_vector_splitting:\n    enabled: true\n    enable_subquery_splitting: true\n",
    );
    assert_eq!(
        querier_query_planner(&cfg, &registry).err().unwrap().to_string(),
        "cannot enable subquery splitting in range vector splitting without common subexpression elimination"
    );
}

// Regression test for Finding #10: querier_ring_config forwards consul, etcd, and multi kvstore sub-configs.
#[test]
fn querier_ring_config_forwards_consul_etcd_and_multi_subconfigs() {
    let mut yaml_cfg = MimirConfig::default();
    yaml_cfg
        .load_config_from_bytes(
            br#"
querier:
  ring:
    kvstore:
      store: multi
      prefix: custom/
      consul:
        host: consul.internal:8500
        acl_token: secret-token
        http_client_timeout: 35s
        consistent_reads: true
        watch_rate_limit: 2.5
        watch_burst_size: 4
        cas_retry_delay: 2s
      etcd:
        endpoints:
          - https://etcd-1:2379
          - https://etcd-2:2379
        dial_timeout: 15s
        max_retries: 7
        tls_enabled: true
        tls_cert_path: /certs/client.crt
        tls_key_path: /certs/client.key
        tls_ca_path: /certs/ca.crt
        tls_server_name: etcd.local
        tls_insecure_skip_verify: true
        username: alice
        password: pw
      multi:
        primary: consul
        secondary: etcd
        mirror_enabled: true
        mirror_timeout: 5s
"#,
            false,
        )
        .unwrap();
    let rc = querier_ring_config(&yaml_cfg, 9095).unwrap();
    assert_eq!(rc.kvstore.store, "multi");
    assert_eq!(rc.kvstore.prefix, "custom/");
    assert_eq!(rc.kvstore.consul.host, "consul.internal:8500");
    assert_eq!(rc.kvstore.consul.acl_token, "secret-token");
    assert_eq!(
        rc.kvstore.consul.http_client_timeout.as_nanos(),
        35_000_000_000
    );
    assert!(rc.kvstore.consul.consistent_reads);
    assert_eq!(rc.kvstore.consul.watch_rate_limit, 2.5);
    assert_eq!(rc.kvstore.consul.watch_burst_size, 4);
    assert_eq!(rc.kvstore.consul.cas_retry_delay.as_nanos(), 2_000_000_000);
    assert_eq!(
        rc.kvstore.etcd.endpoints,
        vec![
            "https://etcd-1:2379".to_string(),
            "https://etcd-2:2379".to_string()
        ]
    );
    assert_eq!(rc.kvstore.etcd.dial_timeout.as_nanos(), 15_000_000_000);
    assert_eq!(rc.kvstore.etcd.max_retries, 7);
    assert!(rc.kvstore.etcd.tls_enabled);
    assert_eq!(rc.kvstore.etcd.tls_cert_path, "/certs/client.crt");
    assert_eq!(rc.kvstore.etcd.tls_key_path, "/certs/client.key");
    assert_eq!(rc.kvstore.etcd.tls_ca_path, "/certs/ca.crt");
    assert_eq!(rc.kvstore.etcd.tls_server_name, "etcd.local");
    assert!(rc.kvstore.etcd.tls_insecure_skip_verify);
    assert_eq!(rc.kvstore.etcd.username, "alice");
    assert_eq!(rc.kvstore.etcd.password, "pw");
    assert_eq!(rc.kvstore.multi.primary, "consul");
    assert_eq!(rc.kvstore.multi.secondary, "etcd");
    assert!(rc.kvstore.multi.mirror_enabled);
    assert_eq!(rc.kvstore.multi.mirror_timeout.as_nanos(), 5_000_000_000);

    let cli_args: Vec<String> = [
        "-querier.ring.store=etcd",
        "-querier.ring.consul.hostname=consul-cli:8500",
        "-querier.ring.etcd.endpoints=http://e1:2379,http://e2:2379",
        "-querier.ring.etcd.username=cli-user",
        "-querier.ring.multi.primary=etcd",
        "-querier.ring.multi.secondary=consul",
        "-querier.ring.multi.mirror-enabled=true",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let cli_cfg = crate::cli::parse_cli_for_run("mimir", &cli_args)
        .config
        .unwrap();
    let cli_rc = querier_ring_config(&cli_cfg, 9095).unwrap();
    assert_eq!(cli_rc.kvstore.store, "etcd");
    assert_eq!(cli_rc.kvstore.consul.host, "consul-cli:8500");
    assert_eq!(
        cli_rc.kvstore.etcd.endpoints,
        vec!["http://e1:2379".to_string(), "http://e2:2379".to_string()]
    );
    assert_eq!(cli_rc.kvstore.etcd.username, "cli-user");
    assert_eq!(cli_rc.kvstore.multi.primary, "etcd");
    assert_eq!(cli_rc.kvstore.multi.secondary, "consul");
    assert!(cli_rc.kvstore.multi.mirror_enabled);
}

// Regression test for Finding #6: StreamingQuerier returns a lazy SeriesSet and streams samples via lazy_iterator.
#[test]
fn streaming_querier_select_is_lazy_and_streams_samples() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingIter {
        samples: Vec<(i64, f64)>,
        pos: isize,
        decoded: Arc<AtomicUsize>,
    }
    impl SeriesIterator for CountingIter {
        fn next(&mut self) -> ValueType {
            self.pos += 1;
            if (self.pos as usize) < self.samples.len() {
                self.decoded.fetch_add(1, Ordering::SeqCst);
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn seek(&mut self, ts: i64) -> ValueType {
            while self.pos < 0
                || ((self.pos as usize) < self.samples.len()
                    && self.samples[self.pos as usize].0 < ts)
            {
                if self.next() == ValueType::None {
                    return ValueType::None;
                }
            }
            if (self.pos as usize) < self.samples.len() {
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn at(&self) -> (i64, f64) {
            self.samples[self.pos as usize]
        }
        fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
            (0, Default::default())
        }
        fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
            (0, Default::default())
        }
        fn at_t(&self) -> i64 {
            self.samples[self.pos as usize].0
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }
    struct CountingSeries {
        labels: Labels,
        samples: Vec<(i64, f64)>,
        decoded: Arc<AtomicUsize>,
    }
    impl Series for CountingSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(CountingIter {
                samples: self.samples.clone(),
                pos: -1,
                decoded: Arc::clone(&self.decoded),
            })
        }
    }
    struct CountingSet {
        series: Vec<Arc<dyn Series>>,
        idx: usize,
        pulled_series: Arc<AtomicUsize>,
    }
    impl SeriesSet for CountingSet {
        fn next(&mut self) -> bool {
            if self.idx >= self.series.len() {
                return false;
            }
            self.idx += 1;
            self.pulled_series.fetch_add(1, Ordering::SeqCst);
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
    struct LazyQueryable {
        series: Vec<Arc<dyn Series>>,
        pulled_series: Arc<AtomicUsize>,
    }
    struct LazyQuerier {
        series: Vec<Arc<dyn Series>>,
        pulled_series: Arc<AtomicUsize>,
    }
    impl Queryable for LazyQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(LazyQuerier {
                series: self.series.clone(),
                pulled_series: Arc::clone(&self.pulled_series),
            }))
        }
    }
    impl Querier for LazyQuerier {
        fn select(
            &self,
            _ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            _matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            Box::new(CountingSet {
                series: self.series.clone(),
                idx: 0,
                pulled_series: Arc::clone(&self.pulled_series),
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

    let pulled_series = Arc::new(AtomicUsize::new(0));
    let decoded = Arc::new(AtomicUsize::new(0));
    let s1 = Arc::new(CountingSeries {
        labels: Labels::from_pairs([("__name__", "lazy_m")]),
        samples: vec![(1000, 1.0), (2000, 2.0), (3000, 3.0)],
        decoded: Arc::clone(&decoded),
    }) as Arc<dyn Series>;
    let storage = StreamingStorage {
        inner: Arc::new(LazyQueryable {
            series: vec![s1],
            pulled_series: Arc::clone(&pulled_series),
        }),
        tenant_id: "t1".to_string(),
        propagation: mimir_common::propagation::Context::background(),
    };
    let mut q = storage.querier(0, 5000).unwrap();
    let mut set = q.select(&StorageSelectHints::default(), &[]).unwrap();

    // Neither series nor samples should be materialized during select().
    assert_eq!(pulled_series.load(Ordering::SeqCst), 0);
    assert_eq!(decoded.load(Ordering::SeqCst), 0);

    assert!(set.next());
    assert_eq!(pulled_series.load(Ordering::SeqCst), 1);
    assert_eq!(decoded.load(Ordering::SeqCst), 0);

    let item = set.at().unwrap();
    assert!(
        item.samples().is_empty(),
        "samples() must not eagerly materialize a Vec"
    );
    let mut it = item.lazy_iterator().expect("must provide lazy_iterator");
    assert_eq!(decoded.load(Ordering::SeqCst), 0);

    assert_eq!(
        it.next(),
        mimir_streamingpromql::operators::selectors::iterator::ValueType::Float
    );
    assert_eq!(it.at(), (1000, 1.0));
    assert_eq!(decoded.load(Ordering::SeqCst), 1);
    assert_eq!(
        it.seek(3000),
        mimir_streamingpromql::operators::selectors::iterator::ValueType::Float
    );
    assert_eq!(it.at(), (3000, 3.0));
    assert_eq!(decoded.load(Ordering::SeqCst), 3);
}

// Regression test for Finding #4: RemoteStoreClient::series streams incrementally and stops early when limit is hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_store_client_series_streams_incrementally_and_stops_early_on_limit() {
    use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
    use mimir_proto::storepb::{
        LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
        SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
        SeriesResponse,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct SlowStoreGateway {
        total_series: usize,
        sent: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl StoreGateway for SlowStoreGateway {
        type SeriesStream =
            tokio_stream::wrappers::ReceiverStream<Result<SeriesResponse, tonic::Status>>;
        async fn series(
            &self,
            _request: tonic::Request<SeriesRequest>,
        ) -> Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let total = self.total_series;
            let sent = Arc::clone(&self.sent);
            tokio::spawn(async move {
                for i in 0..total {
                    // Large payload per message so HTTP/2 backpressure kicks in quickly if not read.
                    let resp = SeriesResponse {
                        result: Some(mimir_proto::storepb::series_response::Result::Warning(
                            format!("series-{i:04}-{}", "x".repeat(32 * 1024)),
                        )),
                    };
                    if tx.send(Ok(resp)).await.is_err() {
                        break;
                    }
                    sent.fetch_add(1, Ordering::SeqCst);
                }
            });
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
        async fn label_names(
            &self,
            _request: tonic::Request<LabelNamesRequest>,
        ) -> Result<tonic::Response<LabelNamesResponse>, tonic::Status> {
            Ok(tonic::Response::new(LabelNamesResponse::default()))
        }
        async fn label_values(
            &self,
            _request: tonic::Request<LabelValuesRequest>,
        ) -> Result<tonic::Response<LabelValuesResponse>, tonic::Status> {
            Ok(tonic::Response::new(LabelValuesResponse::default()))
        }
        type SearchLabelNamesStream =
            tokio_stream::wrappers::ReceiverStream<Result<SearchResultBatch, tonic::Status>>;
        async fn search_label_names(
            &self,
            _request: tonic::Request<SearchLabelNamesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
        type SearchLabelValuesStream =
            tokio_stream::wrappers::ReceiverStream<Result<SearchResultBatch, tonic::Status>>;
        async fn search_label_values(
            &self,
            _request: tonic::Request<SearchLabelValuesRequest>,
        ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
            let (_tx, rx) = tokio::sync::mpsc::channel(1);
            Ok(tonic::Response::new(
                tokio_stream::wrappers::ReceiverStream::new(rx),
            ))
        }
    }

    let sent = Arc::new(AtomicUsize::new(0));
    let sent_srv = Arc::clone(&sent);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(64 * 1024)
            .add_service(StoreGatewayServer::new(SlowStoreGateway {
                total_series: 200,
                sent: sent_srv,
            }))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });

    let factory = mimir_querier::store_gateway_client::new_store_gateway_client_factory(
        mimir_proto::grpcclient::Config::default(),
        None,
        None,
    );
    let inst = mimir_proto::ringpb::InstanceDesc {
        addr: addr.to_string(),
        zone: "zone-a".to_string(),
        ..Default::default()
    };
    let inner_client = factory.from_instance(&inst).unwrap();
    let client = RemoteStoreClient {
        inner: inner_client,
        remote_address: addr.to_string(),
        remote_zone: "zone-a".to_string(),
    };

    let sent_for_assert = Arc::clone(&sent);
    let mut stream = client
        .series(
            SeriesRequest::default(),
            mimir_querier::store_gateway_client::StoreGatewayRequestContext::default(),
        )
        .unwrap();

    // Pull only 2 series (simulating hitting max_fetched_series_per_query = 2) and drop stream immediately.
    let first = stream.recv().unwrap();
    assert!(first.is_some());
    let second = stream.recv().unwrap();
    assert!(second.is_some());
    drop(stream);

    // Give server a brief moment to notice RST_STREAM / channel close and confirm it stopped early.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let total_sent = sent_for_assert.load(Ordering::SeqCst);
    assert!(
        total_sent < 200,
        "expected store-gateway streaming to stop early on drop, but server sent all {total_sent}/200 series"
    );
    server.abort();
}

struct FixedTenantQueryable {
    tenant: &'static str,
    value: f64,
}

struct FixedTenantQuerier {
    tenant: &'static str,
    value: f64,
}

impl Queryable for FixedTenantQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(FixedTenantQuerier {
            tenant: self.tenant,
            value: self.value,
        }))
    }
}

impl Querier for FixedTenantQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort: bool,
        _hints: Option<&SelectHints>,
        matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        let labels = Labels::from_pairs([("__name__", "up")]);
        let matches = ctx.tenant_id.as_deref() == Some(self.tenant)
            && matchers.iter().all(|m| m.matches(labels.get(&m.name)));
        let out: Vec<Arc<dyn Series>> = if matches {
            vec![Arc::new(mimir_storage::series::new_concrete_series(
                labels,
                vec![mimir_storage::series::SamplePair {
                    timestamp: 100_000,
                    value: self.value,
                }],
                Vec::new(),
            ))]
        } else {
            Vec::new()
        };
        Box::new(ConcreteSeriesSet::from_sorted_series(out))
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

fn fixed_tenant_rule_queryable(
    engine: &str,
    fallback: bool,
    registry: &prometheus::Registry,
) -> Arc<dyn mimir_ruler::query::RuleQueryable> {
    let mut classic_opts = classic::engine::EngineOpts::default();
    classic_opts.enable_binop_fill_modifiers = true;
    let classic_engine = Arc::new(classic::Engine::new(classic_opts));
    let streaming_engine = Arc::new(
        StreamingEngine::new(EngineOptions::default(), QueryLimits::default())
            .unwrap()
            .with_fallback_metrics(registry)
            .unwrap(),
    );
    let queryable: Arc<dyn Queryable> = Arc::new(FixedTenantQueryable {
        tenant: "tenant-src",
        value: 2.0,
    });
    rule_queryable(
        engine,
        classic_engine,
        streaming_engine,
        queryable,
        fallback,
        0,
    )
}

struct SlowProbeQueryable {
    running: Arc<std::sync::atomic::AtomicUsize>,
    peak: Arc<std::sync::atomic::AtomicUsize>,
}

struct SlowProbeQuerier {
    running: Arc<std::sync::atomic::AtomicUsize>,
    peak: Arc<std::sync::atomic::AtomicUsize>,
}

impl Queryable for SlowProbeQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(SlowProbeQuerier {
            running: Arc::clone(&self.running),
            peak: Arc::clone(&self.peak),
        }))
    }
}

impl Querier for SlowProbeQuerier {
    fn select(
        &self,
        _ctx: &LazyContext,
        _sort: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        use std::sync::atomic::Ordering;
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(150));
        self.running.fetch_sub(1, Ordering::SeqCst);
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn federated_rule_queryable_honors_tenant_federation_max_concurrent() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let sources = vec![
        "tenant-a".to_string(),
        "tenant-b".to_string(),
        "tenant-c".to_string(),
    ];
    let mut peaks = Vec::new();
    for max_concurrent in [1usize, 0] {
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let queryable: Arc<dyn Queryable> = Arc::new(SlowProbeQueryable {
            running: Arc::clone(&running),
            peak: Arc::clone(&peak),
        });
        let classic_engine = Arc::new(classic::Engine::new(classic::engine::EngineOpts::default()));
        let streaming_engine = Arc::new(
            StreamingEngine::new(EngineOptions::default(), QueryLimits::default()).unwrap(),
        );
        let rq = rule_queryable(
            "prometheus",
            classic_engine,
            streaming_engine,
            queryable,
            true,
            max_concurrent,
        );
        rq.instant_query_for_tenant("owner", &sources, "up", 100_000)
            .await
            .unwrap();
        peaks.push(peak.load(Ordering::SeqCst));
    }
    assert_eq!(
        peaks[0], 1,
        "max_concurrent=1 must serialize federated rule tenants"
    );
    assert!(
        peaks[1] > 1,
        "max_concurrent=0 must run federated rule tenants concurrently"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn federated_rule_with_one_source_tenant_matches_and_adds_the_tenant_id_label() {
    for engine in ["mimir", "prometheus"] {
        let rq = fixed_tenant_rule_queryable(engine, true, &prometheus::Registry::new());
        let source = vec!["tenant-src".to_string()];

        let res = rq
            .instant_query_for_tenant(
                "owner",
                &source,
                r#"up{__tenant_id__="tenant-src"}"#,
                100_000,
            )
            .await
            .unwrap();
        assert_eq!(res.samples.len(), 1, "engine={engine}");
        assert_eq!(
            res.samples[0].labels.get("__tenant_id__"),
            "tenant-src",
            "engine={engine}"
        );
        assert_eq!(res.samples[0].value, 2.0);

        let other = rq
            .instant_query_for_tenant(
                "owner",
                &source,
                r#"up{__tenant_id__="someone-else"}"#,
                100_000,
            )
            .await
            .unwrap();
        assert!(other.samples.is_empty(), "engine={engine}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn embedded_ruler_falls_back_to_the_classic_engine_on_not_supported() {
    // 'fill' modifier with __name__ in on() is rejected by the streaming engine with NotSupportedError.
    let query = "up + on(__name__) fill(0) up";

    let registry = prometheus::Registry::new();
    let rq = fixed_tenant_rule_queryable("mimir", false, &registry);
    let err = rq
        .instant_query_for_tenant("tenant-src", &[], query, 100_000)
        .await
        .unwrap_err();
    assert!(
        err.starts_with("not supported by streaming engine"),
        "{err}"
    );

    let registry = prometheus::Registry::new();
    let rq = fixed_tenant_rule_queryable("mimir", true, &registry);
    let res = rq
        .instant_query_for_tenant("tenant-src", &[], query, 100_000)
        .await
        .unwrap();
    assert_eq!(res.samples.len(), 1);
    assert_eq!(res.samples[0].value, 4.0);

    let reasons: Vec<String> = registry
        .gather()
        .iter()
        .filter(|f| f.get_name() == "cortex_mimir_query_engine_unsupported_queries_total")
        .flat_map(|f| f.get_metric().iter())
        .flat_map(|m| m.get_label().iter().map(|l| l.get_value().to_string()))
        .collect();
    assert_eq!(
        reasons,
        vec!["'fill' modifier with __name__ in the 'on' clause".to_string()]
    );
}

// Regression test for Finding #2: local ruler supports federated source_tenants (writing to owner) AND restores ALERTS_FOR_STATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_ruler_federated_source_tenants_and_alerts_for_state_restore() {
    use mimir_storage::series::{new_concrete_series, SamplePair};

    struct TenantMapQueryable {
        data: std::collections::HashMap<String, Vec<(Labels, Vec<SamplePair>)>>,
    }
    struct TenantMapQuerier {
        data: std::collections::HashMap<String, Vec<(Labels, Vec<SamplePair>)>>,
    }
    impl Queryable for TenantMapQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
            Ok(Box::new(TenantMapQuerier {
                data: self.data.clone(),
            }))
        }
    }
    impl Querier for TenantMapQuerier {
        fn select(
            &self,
            ctx: &LazyContext,
            _sort: bool,
            _hints: Option<&SelectHints>,
            matchers: &[LabelMatcher],
        ) -> Box<dyn SeriesSet> {
            let tenant = ctx.tenant_id.as_deref().unwrap_or("");
            let mut out: Vec<Arc<dyn Series>> = self
                .data
                .get(tenant)
                .into_iter()
                .flatten()
                .filter(|(l, _)| matchers.iter().all(|m| m.matches(l.get(&m.name))))
                .map(|(l, s)| {
                    Arc::new(new_concrete_series(l.clone(), s.clone(), Vec::new()))
                        as Arc<dyn Series>
                })
                .collect();
            out.sort_by_key(|s| s.labels());
            Box::new(ConcreteSeriesSet::from_sorted_series(out))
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

    let mut data = std::collections::HashMap::new();
    data.insert(
        "tenant-a".to_string(),
        vec![(
            Labels::from_pairs([("__name__", "up")]),
            vec![
                SamplePair {
                    timestamp: 100_000,
                    value: 2.0,
                },
                SamplePair {
                    timestamp: 395_000,
                    value: 2.0,
                },
            ],
        )],
    );
    data.insert(
        "tenant-b".to_string(),
        vec![(
            Labels::from_pairs([("__name__", "up")]),
            vec![
                SamplePair {
                    timestamp: 100_000,
                    value: 3.0,
                },
                SamplePair {
                    timestamp: 395_000,
                    value: 3.0,
                },
            ],
        )],
    );
    // ALERTS_FOR_STATE is stored under the rule owner tenant ("owner").
    data.insert(
        "owner".to_string(),
        vec![(
            Labels::from_pairs([("__name__", "ALERTS_FOR_STATE"), ("alertname", "HighLoad")]),
            vec![SamplePair {
                timestamp: 95_000,
                value: 90.0,
            }],
        )],
    );

    let wrapped = wrap_ruler_queryable(Arc::new(TenantMapQueryable { data }));
    let classic_engine = Arc::new(classic::Engine::new(classic::engine::EngineOpts::default()));
    let streaming_engine =
        Arc::new(StreamingEngine::new(EngineOptions::default(), QueryLimits::default()).unwrap());

    for engine in ["mimir", "prometheus"] {
        let rq = rule_queryable(
            engine,
            Arc::clone(&classic_engine),
            Arc::clone(&streaming_engine),
            Arc::clone(&wrapped),
            true,
            0,
        );

        // 1. Federated evaluation queries normalized source_tenants ("tenant-a|tenant-b"), not owner.
        let res = rq
            .instant_query_for_tenant(
                "owner",
                &[
                    "tenant-b".to_string(),
                    "tenant-a".to_string(),
                    "tenant-a".to_string(),
                ],
                "up",
                100_000,
            )
            .await
            .unwrap();
        assert_eq!(res.samples.len(), 2, "engine={engine}");
        let mut tenant_vals: Vec<(String, f64)> = res
            .samples
            .iter()
            .map(|s| (s.labels.get("__tenant_id__").to_string(), s.value))
            .collect();
        tenant_vals.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            tenant_vals,
            vec![("tenant-a".to_string(), 2.0), ("tenant-b".to_string(), 3.0)]
        );

        // 2. RestoreForState via select_series_for_tenant restores ALERTS_FOR_STATE from owner tenant.
        let restored = rq
            .select_series_for_tenant(
                "owner",
                r#"ALERTS_FOR_STATE{alertname="HighLoad"}[5m]"#,
                100_000,
            )
            .await
            .unwrap();
        assert_eq!(restored.len(), 1, "engine={engine}");
        assert_eq!(restored[0].labels.get("alertname"), "HighLoad");
        assert_eq!(restored[0].labels.get("__tenant_id__"), "");
        assert_eq!(restored[0].samples, vec![(95_000, 90.0)]);

        // 3. End-to-end RuleGroup evaluation + restart: federated rule queries source_tenants,
        //    writes recorded series + ALERTS_FOR_STATE to owner, and restores pending for: state across restart.
        struct RecordingPusher {
            writes: Arc<Mutex<Vec<(String, mimir_ruler::query::RuleWrite)>>>,
        }
        #[async_trait::async_trait]
        impl mimir_ruler::query::RulePusher for RecordingPusher {
            async fn push(
                &self,
                write: mimir_ruler::query::RuleWrite,
            ) -> Result<mimir_ruler::query::RuleWriteResponse, String> {
                self.push_for_tenant("", write).await
            }
            async fn push_for_tenant(
                &self,
                tenant: &str,
                write: mimir_ruler::query::RuleWrite,
            ) -> Result<mimir_ruler::query::RuleWriteResponse, String> {
                self.writes
                    .lock()
                    .unwrap()
                    .push((tenant.to_string(), write));
                Ok(mimir_ruler::query::RuleWriteResponse::default())
            }
        }

        let writes = Arc::new(Mutex::new(Vec::new()));
        let pusher = mimir_ruler::query::TenantRulePusher {
            inner: Arc::new(RecordingPusher {
                writes: Arc::clone(&writes),
            }),
            tenant: "owner".to_string(),
            metrics: None,
        };
        let tenant_rq = mimir_ruler::query::TenantRuleQueryable {
            inner: Arc::clone(&rq),
            tenant: "owner".to_string(),
            source_tenants: vec![
                "tenant-b".to_string(),
                "tenant-a".to_string(),
                "tenant-a".to_string(),
            ],
            metrics: None,
        };
        let desc = mimir_proto::rulespb::RuleGroupDesc {
            name: "fed-group".to_string(),
            namespace: "ns".to_string(),
            user: "owner".to_string(),
            source_tenants: vec![
                "tenant-b".to_string(),
                "tenant-a".to_string(),
                "tenant-a".to_string(),
            ],
            interval: mimir_proto::well_known::GoDuration(60_000_000_000),
            rules: vec![
                mimir_proto::rulespb::RuleDesc {
                    record: "fed:up:sum".to_string(),
                    expr: "sum(up)".to_string(),
                    ..Default::default()
                },
                mimir_proto::rulespb::RuleDesc {
                    alert: "HighLoad".to_string(),
                    expr: "sum(up) > 0".to_string(),
                    r#for: mimir_proto::well_known::GoDuration(300_000_000_000),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut group = mimir_ruler::RuleGroup::from_desc(&desc, "ns".to_string(), true);
        group
            .eval(
                &tenant_rq,
                Some(&pusher),
                100_000,
                Duration::from_secs(60),
                Duration::from_secs(60),
                "http://ruler",
            )
            .await;

        {
            let recorded_writes = writes.lock().unwrap();
            assert!(!recorded_writes.is_empty(), "engine={engine}");
            assert!(
                recorded_writes.iter().all(|(t, _)| t == "owner"),
                "federated rule writes must always go to owner tenant, got: {:?}",
                recorded_writes
                    .iter()
                    .map(|(t, _)| t.as_str())
                    .collect::<Vec<_>>()
            );
            let saw_sum_5 = recorded_writes.iter().any(|(_, w)| {
                w.samples.iter().any(|s| {
                    s.labels.get("__name__") == "fed:up:sum" && (s.value - 5.0).abs() < 1e-9
                })
            });
            assert!(
                saw_sum_5,
                "expected recorded sum(up)=5.0 across tenant-a + tenant-b (engine={engine})"
            );
        }

        // Simulate ruler restart: fresh un-restored RuleGroup evaluates once to populate pending alerts,
        // then calls restore_for_state and recovers active_at=90_000 from owner's ALERTS_FOR_STATE.
        use mimir_ruler::Rule as _;
        let mut restarted = mimir_ruler::RuleGroup::from_desc(&desc, "ns".to_string(), false);
        restarted.outage_tolerance = Duration::from_secs(3600);
        restarted.for_grace_period = Duration::ZERO;
        restarted
            .eval(
                &tenant_rq,
                Some(&pusher),
                100_000,
                Duration::from_secs(60),
                Duration::from_secs(60),
                "http://ruler",
            )
            .await;
        restarted.restore_for_state(&tenant_rq, 100_000).await;
        // Down at 95_000 with active_at 90_000, restarted at 100_000 -> restored active_at is 95_000.
        // Evaluating at 395_000 (95_000 + 300_000ms for: duration) must transition to Firing immediately!
        restarted
            .eval(
                &tenant_rq,
                Some(&pusher),
                395_000,
                Duration::from_secs(60),
                Duration::from_secs(60),
                "http://ruler",
            )
            .await;
        let alerting = restarted.rules[1].as_alerting().unwrap();
        assert!(alerting.restored(), "engine={engine}");
        assert!(
            alerting
                .active_alerts()
                .iter()
                .any(|a| a.state == mimir_ruler::AlertState::Firing && a.active_at_ms == 95_000),
            "expected pending alert restored with active_at=95_000 to fire at 395_000 (engine={engine}), got: {:?}",
            alerting.active_alerts()
        );
    }
}

#[test]
fn querier_grpc_client_tls_flags_are_accepted_and_copied() {
    let g = mimir_config::ingester::GRPCClientConfig {
        tls_enabled: true,
        tls_cert_path: "/tls/cert".to_string(),
        tls_key_path: "/tls/key".to_string(),
        tls_ca_path: "/tls/ca".to_string(),
        tls_server_name: "q.example.com".to_string(),
        tls_insecure_skip_verify: true,
        tls_cipher_suites: "TLS_AES_128_GCM_SHA256".to_string(),
        tls_min_version: "VersionTLS12".to_string(),
        ..Default::default()
    };
    let p =
        crate::targets_querier::querier_config::proto_grpc_client(&g, "querier.frontend-client")
            .unwrap();
    assert!(p.tls_enabled);
    assert_eq!(p.tls_cert_path, "/tls/cert");
    assert_eq!(p.tls_key_path, "/tls/key");
    assert_eq!(p.tls_ca_path, "/tls/ca");
    assert_eq!(p.tls_server_name, "q.example.com");
    assert!(p.tls_insecure_skip_verify);
    assert_eq!(p.tls_cipher_suites, "TLS_AES_128_GCM_SHA256");
    assert_eq!(p.tls_min_version, "VersionTLS12");
}

#[test]
fn querier_ring_interface_names_ipv6_and_federation_concurrency_reach_config() {
    let cli = |a: &[&str]| {
        let args: Vec<String> = a.iter().map(|s| s.to_string()).collect();
        crate::cli::parse_cli_for_run("mimir", &args)
            .config
            .expect("config")
    };
    let cfg = cli(&[
        "-target=querier",
        "-querier.ring.instance-interface-names=ethA",
        "-querier.ring.instance-enable-ipv6=true",
        "-tenant-federation.max-concurrent=4",
    ]);
    let rc = querier_ring_config(&cfg, 9095).unwrap();
    assert!(rc.instance_interface_names.contains(&"ethA".to_string()));
    assert!(rc.instance_enable_ipv6);
    assert_eq!(
        crate::targets_querier::tenant_federation_max_concurrent(&cfg),
        4
    );
    assert_eq!(
        crate::targets_querier::tenant_federation_max_concurrent(&cli(&["-target=querier"])),
        16
    );
}

#[test]
fn status_query_error_keeps_http_in_grpc_code_and_never_retries_422() {
    for message in [
        "the query exceeded the maximum number of chunks (err-mimir-max-chunks-per-query)",
        "limit exceeded",
    ] {
        let status = mimir_proto::grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code: 422,
                ..Default::default()
            },
            message,
        );
        let err = status_query_error(None, &status);
        assert_eq!(
            err.message(),
            format!("rpc error: code = Code(422) desc = {message}")
        );
        assert!(!mimir_querier::blocks_store_queryable::should_retry(&err));
    }
    // Go: a raw gRPC Canceled status with a live local stream context is
    // not context.Canceled, so shouldRetry treats it as a retryable error.
    let canceled = status_query_error(None, &tonic::Status::new(tonic::Code::Cancelled, "stop"));
    assert!(!canceled.is_canceled());
    assert_eq!(canceled.message(), "rpc error: code = Canceled desc = stop");
    assert!(mimir_querier::blocks_store_queryable::should_retry(
        &canceled
    ));

    let unavailable =
        status_query_error(None, &tonic::Status::new(tonic::Code::Unavailable, "down"));
    assert!(mimir_querier::blocks_store_queryable::should_retry(
        &unavailable
    ));

    let ctx = mimir_querier::block_streaming::StreamContext::background();
    ctx.cancel_with("query cancelled");
    let wrapped = status_query_error(
        Some(&ctx),
        &tonic::Status::new(tonic::Code::Cancelled, "stop"),
    );
    assert!(wrapped.is_canceled());
    assert_eq!(wrapped.message(), "stop");
    assert!(!mimir_querier::blocks_store_queryable::should_retry(
        &wrapped
    ));
}

type SeenConsistency = Vec<(
    Option<String>,
    Option<mimir_querier::api::ReadConsistencyContext>,
)>;

struct ConsistencyProbe {
    seen: Arc<Mutex<SeenConsistency>>,
}

struct ConsistencyProbeQuerier {
    seen: Arc<Mutex<SeenConsistency>>,
}

impl Queryable for ConsistencyProbe {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(ConsistencyProbeQuerier {
            seen: Arc::clone(&self.seen),
        }))
    }
}

impl Querier for ConsistencyProbeQuerier {
    fn select(
        &self,
        ctx: &LazyContext,
        _sort: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        self.seen
            .lock()
            .unwrap()
            .push((ctx.tenant_id.clone(), read_consistency(&ctx.propagation)));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_rule_queryable_delivers_read_consistency_to_storage_for_both_engines() {
    use mimir_ruler::query_utils::{QueryContext, ReadConsistencyLevel};

    let strong = QueryContext::default().with_read_consistency(ReadConsistencyLevel::Strong);
    let delayed = QueryContext::default().with_read_consistency_max_delay(Duration::from_secs(9));
    let unset = QueryContext::default();

    for engine in ["prometheus", "mimir"] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut classic_opts = classic::engine::EngineOpts::default();
        classic_opts.enable_binop_fill_modifiers = true;
        let classic_engine = Arc::new(classic::Engine::new(classic_opts));
        let streaming_engine = Arc::new(
            StreamingEngine::new(EngineOptions::default(), QueryLimits::default())
                .unwrap()
                .with_fallback_metrics(&prometheus::Registry::new())
                .unwrap(),
        );
        let rq = rule_queryable(
            engine,
            classic_engine,
            streaming_engine,
            Arc::new(ConsistencyProbe {
                seen: Arc::clone(&seen),
            }),
            true,
            0,
        );

        rq.instant_query_for_tenant_with_context(&strong, "tenant-a", &[], "up", 100_000)
            .await
            .unwrap();
        rq.instant_query_for_tenant_with_context(&delayed, "tenant-a", &[], "up", 100_000)
            .await
            .unwrap();
        rq.instant_query_for_tenant_with_context(&unset, "tenant-a", &[], "up", 100_000)
            .await
            .unwrap();
        rq.select_series_for_tenant_with_context(
            &strong,
            "tenant-b",
            "ALERTS_FOR_STATE{alertname=\"a\"}[5m]",
            100_000,
        )
        .await
        .unwrap();
        rq.select_series_for_tenant_with_context(
            &unset,
            "tenant-b",
            "ALERTS_FOR_STATE{alertname=\"a\"}[5m]",
            100_000,
        )
        .await
        .unwrap();

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 5, "{engine}: one storage select per query");
        let strong_ctx = mimir_querier::api::ReadConsistencyContext {
            level: Some("strong".into()),
            offsets: None,
            max_delay: None,
        };
        let delayed_ctx = mimir_querier::api::ReadConsistencyContext {
            level: None,
            offsets: None,
            max_delay: Some(Duration::from_secs(9)),
        };
        assert_eq!(seen[0].0.as_deref(), Some("tenant-a"), "{engine}");
        assert!(
            seen[0].1.as_ref() == Some(&strong_ctx),
            "{engine}: strong instant"
        );
        assert!(
            seen[1].1.as_ref() == Some(&delayed_ctx),
            "{engine}: max delay instant"
        );
        assert!(seen[2].1.is_none(), "{engine}: unset instant");
        assert_eq!(seen[3].0.as_deref(), Some("tenant-b"), "{engine}");
        assert!(
            seen[3].1.as_ref() == Some(&strong_ctx),
            "{engine}: strong restore select"
        );
        assert!(seen[4].1.is_none(), "{engine}: unset restore select");
    }
}

#[tokio::test]
async fn wire_query_stream_client_recv_raw_forwards_without_reencode_and_observes_empty_eos() {
    use bytes::{BufMut, Bytes};
    use mimir_proto::client::streaming::QueryStreamClient;
    use mimir_proto::ingesterpb;
    use mimir_proto::prost::encoding::encode_key;
    use mimir_proto::prost::{encoding::WireType, Message as _};

    fn framed_body(frames: &[Bytes]) -> tonic::body::BoxBody {
        let mut body = Vec::new();
        for frame in frames {
            body.push(0);
            body.put_u32(frame.len() as u32);
            body.extend_from_slice(frame);
        }
        tonic::body::boxed(http_body_util::Full::new(Bytes::from(body)))
    }

    fn response_frame(response: ingesterpb::QueryStreamResponse) -> Bytes {
        let mut bytes = response.encode_to_vec();
        // Unknown fields must survive verbatim through the raw forwarding path.
        encode_key(100, WireType::LengthDelimited, &mut bytes);
        bytes.extend_from_slice(&[3, b'r', b'a', b'w']);
        Bytes::from(bytes)
    }

    fn raw_client(
        frames: Vec<Bytes>,
    ) -> (WireQueryStreamClient, Arc<std::sync::atomic::AtomicBool>) {
        let streaming = tonic::codec::Streaming::new_response(
            mimir_proto::query_stream_dec::RawQueryStreamDecoder,
            framed_body(&frames),
            http::StatusCode::OK,
            None,
            Some(usize::MAX),
        );
        let empty_eos_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
        (
            WireQueryStreamClient {
                inner: crate::ingester_query_client::TracedQueryStreamClient::new(
                    streaming,
                    mimir_ring::ring::replication_set_tracker::RingContext::background(),
                    None,
                ),
                saw_any_series: false,
                empty_eos_ok: Arc::clone(&empty_eos_ok),
            },
            empty_eos_ok,
        )
    }

    let data = response_frame(ingesterpb::QueryStreamResponse {
        streaming_series: vec![ingesterpb::QueryStreamSeries {
            labels: vec![mimir_proto::cortexpb::LabelPair::from_static(
                "__name__",
                "wire_metric",
            )],
            chunk_count: 1,
        }],
        streaming_series_chunks: vec![ingesterpb::QueryStreamSeriesChunks {
            series_index: 0,
            chunks: vec![ingesterpb::Chunk {
                data: Bytes::from_static(b"raw-payload"),
                ..Default::default()
            }],
        }],
        ..Default::default()
    });
    let eos = response_frame(ingesterpb::QueryStreamResponse {
        is_end_of_series_stream: true,
        ..Default::default()
    });

    let (mut client, empty_eos_ok) = raw_client(vec![data.clone(), eos.clone()]);
    let mut first = client.recv_raw().await.unwrap().unwrap();
    assert_eq!(first.frame(), &data);
    assert!(
        first.take_owned_chunks().is_none(),
        "recv_raw must not fall back to recv/from_decoded"
    );
    let mut second = client.recv_raw().await.unwrap().unwrap();
    assert_eq!(second.frame(), &eos);
    assert!(second.take_owned_chunks().is_none());
    assert!(!empty_eos_ok.load(std::sync::atomic::Ordering::Acquire));

    let (mut empty_client, empty_eos_ok) = raw_client(vec![eos]);
    let mut frame = empty_client.recv_raw().await.unwrap().unwrap();
    assert!(frame.parsed().is_end_of_series_stream);
    assert!(frame.take_owned_chunks().is_none());
    assert!(empty_eos_ok.load(std::sync::atomic::Ordering::Acquire));
}

#[tokio::test]
async fn remote_unimplemented_does_not_issue_compat_rpc() {
    use mimir_proto::storepb::{
        LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
        SearchLabelNamesRequest, SearchLabelValuesRequest, SearchResultBatch, SeriesRequest,
        SeriesResponse,
    };
    use mimir_querier::store_gateway_client::{
        BlocksStoreClient, StoreGatewayRequestContext, StreamMetricsGuard,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Default)]
    struct Calls {
        raw: AtomicUsize,
        compat: AtomicUsize,
    }

    struct EmptySeriesDecoder;

    impl tonic::codec::Decoder for EmptySeriesDecoder {
        type Item = SeriesResponse;
        type Error = tonic::Status;

        fn decode(
            &mut self,
            _src: &mut tonic::codec::DecodeBuf<'_>,
        ) -> Result<Option<Self::Item>, Self::Error> {
            Ok(None)
        }
    }

    struct UnimplementedRaw {
        calls: Arc<Calls>,
    }

    #[async_trait::async_trait]
    impl BlocksStoreClient for UnimplementedRaw {
        fn supports_raw_series(&self) -> bool {
            true
        }

        async fn series(
            &self,
            _: SeriesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<tonic::Response<tonic::codec::Streaming<SeriesResponse>>, tonic::Status>
        {
            Ok(tonic::Response::new(tonic::codec::Streaming::new_empty(
                EmptySeriesDecoder,
                tonic::body::boxed(http_body_util::Full::new(bytes::Bytes::new())),
            )))
        }

        async fn series_raw_with_metrics(
            &self,
            _: SeriesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<
            (
                tonic::Response<
                    tonic::codec::Streaming<mimir_proto::storepb_dec::RawSeriesResponse>,
                >,
                Option<StreamMetricsGuard>,
            ),
            tonic::Status,
        > {
            self.calls.raw.fetch_add(1, Ordering::SeqCst);
            Err(tonic::Status::unimplemented("remote does not support raw"))
        }

        async fn series_with_metrics(
            &self,
            _: SeriesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<
            (
                tonic::Response<tonic::codec::Streaming<SeriesResponse>>,
                Option<StreamMetricsGuard>,
            ),
            tonic::Status,
        > {
            self.calls.compat.fetch_add(1, Ordering::SeqCst);
            self.series(
                SeriesRequest::default(),
                StoreGatewayRequestContext::default(),
            )
            .await
            .map(|response| (response, None))
        }

        async fn label_names(
            &self,
            _: LabelNamesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<LabelNamesResponse, tonic::Status> {
            Ok(LabelNamesResponse::default())
        }

        async fn label_values(
            &self,
            _: LabelValuesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<LabelValuesResponse, tonic::Status> {
            Ok(LabelValuesResponse::default())
        }

        async fn search_label_names(
            &self,
            _: SearchLabelNamesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        async fn search_label_values(
            &self,
            _: SearchLabelValuesRequest,
            _: StoreGatewayRequestContext,
        ) -> Result<tonic::Response<tonic::codec::Streaming<SearchResultBatch>>, tonic::Status>
        {
            Err(tonic::Status::unimplemented("unused"))
        }

        fn remote_address(&self) -> String {
            "127.0.0.1:1".to_string()
        }

        fn remote_zone(&self) -> String {
            "zone-a".to_string()
        }
    }

    let calls = Arc::new(Calls::default());
    let client = RemoteStoreClient {
        inner: Arc::new(UnimplementedRaw {
            calls: Arc::clone(&calls),
        }),
        remote_address: "127.0.0.1:1".to_string(),
        remote_zone: "zone-a".to_string(),
    };
    let err = match client.series(
        SeriesRequest::default(),
        StoreGatewayRequestContext::default(),
    ) {
        Ok(_) => panic!("raw UNIMPLEMENTED must be returned to caller"),
        Err(err) => err,
    };
    assert_eq!(err.status().unwrap().code(), tonic::Code::Unimplemented);
    assert_eq!(calls.raw.load(Ordering::SeqCst), 1);
    assert_eq!(
        calls.compat.load(Ordering::SeqCst),
        0,
        "remote UNIMPLEMENTED must not trigger a second compat RPC"
    );
}
