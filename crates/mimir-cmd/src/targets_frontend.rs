//! query-frontend module (pkg/mimir/modules.go initQueryFrontend,
//! pkg/api/api.go RegisterQueryFrontend/RegisterQueryFrontend2 and
//! pkg/frontend/v2).

#![allow(clippy::field_reassign_with_default, clippy::result_large_err)]

use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::StreamExt;

use anyhow::{anyhow, Result};
use axum::body::Body;
use axum::extract::Request;
use axum::http::{header, StatusCode};
use axum::response::Response as AxumResponse;
use axum::routing::{any, on, MethodFilter, MethodRouter};
use axum::Router;
use mimir_common::logging::Logger;
use mimir_common::netutil;
use mimir_common::services::{
    basic_service, BoxFuture, Service, ServiceContext, ServiceError, State,
};
use mimir_common::tenant;
use mimir_config::{MimirConfig, ModelDuration, Overrides};
use mimir_frontend::labelaccess::tripperware::{extract_policy_to_extensions, LbacTripperware};
use mimir_frontend::mimir_cache::{Cache, CreateClientOptions};
use mimir_frontend::querymiddleware::read_consistency::{
    MultiClusterReadConsistencyOffsetsReader, ReadConsistencyOffsetsReader,
    SingleClusterReadConsistencyOffsetsReader,
};
use mimir_frontend::querymiddleware::request_blocker::{
    BlockedRequest as FrontendBlockedRequest, BlockedRequestQueryParam,
};
use mimir_frontend::querymiddleware::request_metrics::QueryMiddlewareMetrics;
use mimir_frontend::querymiddleware::roundtrip::Cancellation;
use mimir_frontend::querymiddleware::tripperware::{
    CacheKeyGenerator as TripperwareCacheKeyGenerator, TripperwareBuilder,
};
use mimir_frontend::querymiddleware::{
    self, Codec, MiddlewareError, RoundTripper as QueryRoundTripper,
};
use mimir_frontend::transport::{
    BoxError, Handler, HandlerResponse, RoundTripper as TransportRoundTripper,
};
use mimir_frontend::v2::frontend::{context_with_user, RequestContext};
use mimir_frontend::v2::{Frontend, FrontendConfig, Limits as FrontendLimits};
use mimir_proto::client::streaming::{
    InflightMemoryConsumptionTracker, QueryMetrics as EngineQueryMetrics,
    REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION,
};
use mimir_proto::frontendv2pb::frontend_for_querier_server::{
    FrontendForQuerier, FrontendForQuerierServer,
};
use mimir_proto::frontendv2pb::{
    query_result_stream_request::Data, QueryResultRequest, QueryResultResponse,
    QueryResultStreamRequest,
};
use mimir_proto::httpgrpcpb::{Header, HttpRequest};
use mimir_ring::kv::memberlist::MemberlistKv;
use mimir_ring::partition_ring::{PartitionRingWatcher, PartitionRingWatchers};
use mimir_ring::ring::Ring;
use mimir_storage::ingest::{
    GetPartitionIDsFn, MultiClusterOffsetsReader, PartitionOffsetClient,
    SingleClusterTopicOffsetsReader,
};
use prometheus::Registry;

use crate::modules::ModuleStates;
use crate::targets::{
    apply_mimir_query_engine_config, extra_bool, extra_duration, extra_i64, extra_str,
    mimir_query_engine_config, module_failure_listener, start_service, stop_service,
};
use crate::targets_frontend_rings::{self, QueryFrontendRings};

pub(crate) const MODULE_NAME: &str = "query-frontend";

#[derive(Clone)]
pub(crate) struct QueryFrontendModule {
    pub frontend: Arc<Frontend>,
    pub service: Arc<dyn Service>,
    pub handler: Arc<Handler>,
    pub rings: QueryFrontendRings,
    auth_required: bool,
    no_auth_tenant: String,
    prometheus_http_prefix: String,
    lbac_enabled: bool,
    max_body_size: usize,
    mimir_config: Arc<MimirConfig>,
}

struct FrontendLimitsWrapper {
    overrides: Overrides,
}

fn duration(value: ModelDuration) -> Duration {
    value.as_std().unwrap_or(Duration::ZERO)
}

fn non_negative_i64(value: i64) -> usize {
    value.max(0) as usize
}

impl FrontendLimits for FrontendLimitsWrapper {
    fn query_ingesters_within(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).query_ingesters_within)
    }
}

impl querymiddleware::Limits for FrontendLimitsWrapper {
    fn max_query_lookback(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).max_query_lookback)
    }
    fn max_total_query_length(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).max_total_query_length)
    }
    fn max_query_parallelism(&self, user: &str) -> usize {
        non_negative_i64(self.overrides.for_tenant(user).max_query_parallelism)
    }
    fn max_query_expression_size_bytes(&self, user: &str) -> usize {
        non_negative_i64(
            self.overrides
                .for_tenant(user)
                .max_query_expression_size_bytes,
        )
    }
    fn max_estimated_memory_consumption_per_query(&self, user: &str) -> u64 {
        self.overrides
            .for_tenant(user)
            .max_estimated_memory_consumption_per_query
    }
    fn max_cache_freshness(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).max_cache_freshness)
    }
    fn query_sharding_total_shards(&self, user: &str) -> usize {
        non_negative_i64(self.overrides.for_tenant(user).query_sharding_total_shards)
    }
    fn query_sharding_max_sharded_queries(&self, user: &str) -> usize {
        non_negative_i64(
            self.overrides
                .for_tenant(user)
                .query_sharding_max_sharded_queries,
        )
    }
    fn query_sharding_max_regexp_size_bytes(&self, user: &str) -> usize {
        non_negative_i64(
            self.overrides
                .for_tenant(user)
                .query_sharding_max_regexp_size_bytes,
        )
    }
    fn cardinality_sharding_max_sharded_queries(&self, user: &str) -> usize {
        non_negative_i64(
            self.overrides
                .for_tenant(user)
                .cardinality_sharding_max_sharded_queries,
        )
    }
    fn compactor_split_and_merge_shards(&self, user: &str) -> usize {
        non_negative_i64(
            self.overrides
                .for_tenant(user)
                .compactor_split_and_merge_shards,
        )
    }
    fn compactor_blocks_retention_period(&self, user: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(user)
                .compactor_blocks_retention_period,
        )
    }
    fn out_of_order_time_window(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).out_of_order_time_window)
    }
    fn native_histograms_ingestion_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .native_histograms_ingestion_enabled
    }
    fn results_cache_ttl(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).results_cache_ttl)
    }
    fn results_cache_ttl_for_out_of_order_time_window(&self, user: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(user)
                .results_cache_ttl_for_out_of_order_time_window,
        )
    }
    fn results_cache_ttl_for_cardinality_query(&self, user: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(user)
                .results_cache_ttl_for_cardinality_query,
        )
    }
    fn results_cache_ttl_for_labels_query(&self, user: &str) -> Duration {
        duration(
            self.overrides
                .for_tenant(user)
                .results_cache_ttl_for_labels_query,
        )
    }
    fn results_cache_ttl_for_errors(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).results_cache_ttl_for_errors)
    }
    fn results_cache_for_unaligned_query_enabled(&self, user: &str) -> bool {
        self.overrides.for_tenant(user).cache_unaligned_requests
    }
    fn enabled_promql_experimental_functions(&self, user: &str) -> Vec<String> {
        self.overrides
            .for_tenant(user)
            .enabled_promql_experimental_functions
            .0
            .clone()
    }
    fn enabled_promql_binop_fill_modifiers(&self, user: &str) -> Vec<String> {
        self.overrides
            .for_tenant(user)
            .enabled_promql_binop_fill_modifiers
            .0
            .clone()
    }
    fn prom2_range_compat(&self, user: &str) -> bool {
        self.overrides.for_tenant(user).prom2_range_compat
    }
    fn align_queries_with_step(&self, user: &str) -> bool {
        self.overrides.for_tenant(user).align_queries_with_step
    }
    fn query_ingesters_within(&self, user: &str) -> Duration {
        duration(self.overrides.for_tenant(user).query_ingesters_within)
    }
    fn ingest_storage_read_consistency(&self, user: &str) -> String {
        self.overrides
            .for_tenant(user)
            .ingest_storage_read_consistency
            .clone()
    }
    fn subquery_spin_off_enabled(&self, user: &str) -> bool {
        self.overrides.for_tenant(user).subquery_spin_off_enabled
    }
    fn labels_query_optimizer_enabled(&self, user: &str) -> bool {
        self.overrides
            .for_tenant(user)
            .labels_query_optimizer_enabled
    }
}

fn frontend_config(cfg: &MimirConfig) -> Result<FrontendConfig> {
    let mut c = FrontendConfig::default();
    c.memberlist_kv = None;
    c.scheduler_address = extra_str(
        cfg,
        &["frontend", "scheduler_address"],
        "query-frontend.scheduler-address",
        "",
    );
    c.dns_lookup_period = extra_duration(
        cfg,
        &["frontend", "scheduler_dns_lookup_period"],
        "query-frontend.scheduler-dns-lookup-period",
        Duration::from_secs(10),
    );
    c.worker_concurrency = extra_i64(
        cfg,
        &["frontend", "scheduler_worker_concurrency"],
        "query-frontend.scheduler-worker-concurrency",
        5,
    )
    .max(1) as usize;
    c.enable_ipv6 = extra_bool(
        cfg,
        &["frontend", "instance_enable_ipv6"],
        "query-frontend.instance-enable-ipv6",
        false,
    );
    c.addr = extra_str(
        cfg,
        &["frontend", "address"],
        "query-frontend.instance-addr",
        "",
    );
    c.port = extra_i64(
        cfg,
        &["frontend", "port"],
        "query-frontend.instance-port",
        0,
    );
    if c.port == 0 {
        c.port = cfg.server.grpc_listen_port;
    }
    c.inf_names = crate::targets_storegateway::effective_string_list(
        cfg,
        &["frontend", "instance_interface_names"],
    )
    .map_err(|e| anyhow!("query-frontend init: {e}"))?;
    if c.addr.is_empty() {
        c.addr = netutil::get_first_address_of(&c.inf_names, c.enable_ipv6)
            .map_err(|e| anyhow!("failed to get frontend address: {e}"))?;
    }
    c.query_scheduler_discovery.mode = extra_str(
        cfg,
        &["query_scheduler", "service_discovery_mode"],
        "query-scheduler.service-discovery-mode",
        "dns",
    );
    c.query_scheduler_discovery.max_used_instances = extra_i64(
        cfg,
        &["query_scheduler", "max_used_instances"],
        "query-scheduler.max-used-instances",
        0,
    );
    if c.query_scheduler_discovery.mode == mimir_frontend::v2::frontend::QUERY_SCHEDULER_MODE_RING {
        let mut ring = mimir_scheduler::schedulerdiscovery::RingConfig::default();
        ring.kvstore = crate::targets::kv_store_config(cfg, "query_scheduler", &["ring"])?;
        ring.heartbeat_period = mimir_config::GoDuration::from_nanos(
            extra_duration(
                cfg,
                &["query_scheduler", "ring", "heartbeat_period"],
                "query-scheduler.ring.heartbeat-period",
                Duration::from_secs(15),
            )
            .as_nanos() as i64,
        );
        ring.heartbeat_timeout = mimir_config::GoDuration::from_nanos(
            extra_duration(
                cfg,
                &["query_scheduler", "ring", "heartbeat_timeout"],
                "query-scheduler.ring.heartbeat-timeout",
                Duration::from_secs(60),
            )
            .as_nanos() as i64,
        );
        ring.auto_forget_unhealthy_periods = extra_i64(
            cfg,
            &["query_scheduler", "ring", "auto_forget_unhealthy_periods"],
            "query-scheduler.ring.auto-forget-unhealthy-periods",
            10,
        );
        ring.instance_id = extra_str(
            cfg,
            &["query_scheduler", "ring", "instance_id"],
            "query-scheduler.ring.instance-id",
            &mimir_config::ingester::default_hostname(),
        );
        ring.instance_port = extra_i64(
            cfg,
            &["query_scheduler", "ring", "instance_port"],
            "query-scheduler.ring.instance-port",
            0,
        );
        ring.instance_addr = extra_str(
            cfg,
            &["query_scheduler", "ring", "instance_addr"],
            "query-scheduler.ring.instance-addr",
            "",
        );
        ring.instance_enable_ipv6 = extra_bool(
            cfg,
            &["query_scheduler", "ring", "instance_enable_ipv6"],
            "query-scheduler.ring.instance-enable-ipv6",
            false,
        );
        ring.listen_port = cfg.server.grpc_listen_port;
        c.query_scheduler_discovery.ring = Some(ring);
    }
    if cfg.is_query_scheduler_enabled() && !c.is_scheduler_configured() {
        c.scheduler_address = format!("127.0.0.1:{}", cfg.server.grpc_listen_port);
    }
    c.query_store_after = cfg
        .querier_query_store_after()
        .as_std()
        .unwrap_or(Duration::from_secs(12 * 3600));
    c.look_back_delta = extra_duration(
        cfg,
        &["querier", "lookback_delta"],
        "querier.lookback-delta",
        Duration::from_secs(5 * 60),
    );
    c.max_inflight_metrics_enabled = extra_bool(
        cfg,
        &["frontend", "max_inflight_metrics_enabled"],
        "query-frontend.max-inflight-metrics-enabled",
        false,
    );
    c.grpc_client_config.cluster_validation_label = extra_str(
        cfg,
        &[
            "frontend",
            "grpc_client_config",
            "cluster_validation",
            "label",
        ],
        "query-frontend.grpc-client-config.cluster-validation.label",
        "",
    );
    c.grpc_client_config.max_recv_msg_size = extra_i64(
        cfg,
        &["frontend", "grpc_client_config", "max_recv_msg_size"],
        "query-frontend.grpc-client-config.grpc-max-recv-msg-size",
        100 << 20,
    )
    .max(0) as usize;
    c.grpc_client_config.max_send_msg_size = extra_i64(
        cfg,
        &["frontend", "grpc_client_config", "max_send_msg_size"],
        "query-frontend.grpc-client-config.grpc-max-send-msg-size",
        100 << 20,
    )
    .max(0) as usize;
    c.grpc_client_config.grpc_compression = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "grpc_compression"],
        "query-frontend.grpc-client-config.grpc-compression",
        "",
    );
    c.grpc_client_config.initial_stream_window_size = extra_i64(
        cfg,
        &[
            "frontend",
            "grpc_client_config",
            "initial_stream_window_size",
        ],
        "query-frontend.grpc-client-config.initial-stream-window-size",
        65535,
    )
    .max(0) as u32;
    c.grpc_client_config.initial_connection_window_size = extra_i64(
        cfg,
        &[
            "frontend",
            "grpc_client_config",
            "initial_connection_window_size",
        ],
        "query-frontend.grpc-client-config.initial-connection-window-size",
        65535,
    )
    .max(0) as u32;
    c.grpc_client_config.tls_enabled = extra_bool(
        cfg,
        &["frontend", "grpc_client_config", "tls_enabled"],
        "query-frontend.grpc-client-config.tls-enabled",
        false,
    );
    c.grpc_client_config.tls_cert_path = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_cert_path"],
        "query-frontend.grpc-client-config.tls-cert-path",
        "",
    );
    c.grpc_client_config.tls_key_path = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_key_path"],
        "query-frontend.grpc-client-config.tls-key-path",
        "",
    );
    c.grpc_client_config.tls_ca_path = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_ca_path"],
        "query-frontend.grpc-client-config.tls-ca-path",
        "",
    );
    c.grpc_client_config.tls_server_name = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_server_name"],
        "query-frontend.grpc-client-config.tls-server-name",
        "",
    );
    c.grpc_client_config.tls_insecure_skip_verify = extra_bool(
        cfg,
        &["frontend", "grpc_client_config", "tls_insecure_skip_verify"],
        "query-frontend.grpc-client-config.tls-insecure-skip-verify",
        false,
    );
    c.grpc_client_config.tls_cipher_suites = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_cipher_suites"],
        "query-frontend.grpc-client-config.tls-cipher-suites",
        "",
    );
    c.grpc_client_config.tls_min_version = extra_str(
        cfg,
        &["frontend", "grpc_client_config", "tls_min_version"],
        "query-frontend.grpc-client-config.tls-min-version",
        "",
    );
    c.grpc_client_config.connect_timeout = extra_duration(
        cfg,
        &["frontend", "grpc_client_config", "connect_timeout"],
        "query-frontend.grpc-client-config.connect-timeout",
        Duration::from_secs(5),
    );
    c.grpc_client_config.keepalive_time = extra_duration(
        cfg,
        &["frontend", "grpc_client_config", "keepalive_time"],
        "query-frontend.grpc-client-config.keepalive-time",
        Duration::from_secs(20),
    );
    c.grpc_client_config.keepalive_timeout = extra_duration(
        cfg,
        &["frontend", "grpc_client_config", "keepalive_timeout"],
        "query-frontend.grpc-client-config.keepalive-timeout",
        Duration::from_secs(10),
    );
    c.remote_execution_batch_size = extra_i64(
        cfg,
        &["frontend", "remote_execution_batch_size"],
        "query-frontend.remote-execution-batch-size",
        128,
    )
    .max(0) as u64;
    c.remote_execution_series_metadata_batch_size = extra_i64(
        cfg,
        &["frontend", "remote_execution_series_metadata_batch_size"],
        "query-frontend.remote-execution-series-metadata-batch-size",
        128,
    )
    .max(0) as u64;
    c.queue_reservation_enabled = extra_bool(
        cfg,
        &["frontend", "queue_reservation_enabled"],
        "query-frontend.queue-reservation-enabled",
        false,
    );
    Ok(c)
}

fn combined_config(cfg: &MimirConfig) -> Result<mimir_frontend::CombinedFrontendConfig> {
    let mut c = mimir_frontend::CombinedFrontendConfig::default();
    c.handler.max_body_size = extra_i64(
        cfg,
        &["frontend", "max_body_size"],
        "query-frontend.max-body-size",
        10 * 1024 * 1024,
    );
    c.handler.query_stats_enabled = extra_bool(
        cfg,
        &["frontend", "query_stats_enabled"],
        "query-frontend.query-stats-enabled",
        true,
    );
    c.handler.active_series_write_timeout = extra_duration(
        cfg,
        &["frontend", "active_series_write_timeout"],
        "query-frontend.active-series-write-timeout",
        Duration::from_secs(5 * 60),
    );
    c.handler.deprecated_log_queries_longer_than = extra_duration(
        cfg,
        &["frontend", "log_queries_longer_than"],
        "query-frontend.log-queries-longer-than",
        Duration::ZERO,
    );
    c.handler.max_inflight_metrics_enabled = extra_bool(
        cfg,
        &["frontend", "max_inflight_metrics_enabled"],
        "query-frontend.max-inflight-metrics-enabled",
        false,
    );
    c.handler.log_query_request_headers = split_csv(&extra_str(
        cfg,
        &["frontend", "log_query_request_headers"],
        "query-frontend.log-query-request-headers",
        "",
    ));
    c.query_middleware.extra_propagate_headers = split_csv(&extra_str(
        cfg,
        &["frontend", "extra_propagated_headers"],
        "query-frontend.extra-propagated-headers",
        "",
    ));
    let caches = frontend_cache_configs(cfg)?;
    c.query_middleware.results_cache = querymiddleware::ResultsCacheConfig {
        backend: caches.results.backend.clone(),
        memcached_addresses: split_csv(&caches.results.memcached.addresses),
        compression: caches.results_compression.clone(),
    };
    c.query_middleware.cardinality_estimation_cache =
        querymiddleware::roundtrip::CardinalityEstimationCacheConfig {
            backend: caches.cardinality.backend.clone(),
            memcached_addresses: split_csv(&caches.cardinality.memcached.addresses),
        };
    c.frontend_v2 = frontend_config(cfg)?;
    c.query_middleware.split_queries_by_interval = extra_duration(
        cfg,
        &["frontend", "split_queries_by_interval"],
        "query-frontend.split-queries-by-interval",
        Duration::from_secs(24 * 3600),
    );
    c.query_middleware.max_retries = extra_i64(
        cfg,
        &["frontend", "max_retries"],
        "query-frontend.max-retries-per-request",
        5,
    )
    .max(0) as usize;
    c.query_middleware.not_running_timeout = extra_duration(
        cfg,
        &["frontend", "not_running_timeout"],
        "query-frontend.not-running-timeout",
        Duration::from_secs(2),
    );
    c.query_middleware.sharded_queries = extra_bool(
        cfg,
        &["frontend", "parallelize_shardable_queries"],
        "query-frontend.parallelize-shardable-queries",
        true,
    );
    c.query_middleware.enable_remote_execution = extra_bool(
        cfg,
        &["frontend", "enable_remote_execution"],
        "query-frontend.enable-remote-execution",
        true,
    );
    c.query_middleware.use_mqe_for_sharding = extra_bool(
        cfg,
        &["frontend", "use_mimir_query_engine_for_sharding"],
        "query-frontend.use-mimir-query-engine-for-sharding",
        true,
    );
    c.query_middleware.use_mqe_for_splitting_and_caching_results = extra_bool(
        cfg,
        &[
            "frontend",
            "use_mimir_query_engine_for_splitting_and_caching_results",
        ],
        "query-frontend.use-mimir-query-engine-for-splitting-and-caching-results",
        true,
    );
    c.query_middleware.subquery_spin_off_simple_subqueries = extra_bool(
        cfg,
        &["frontend", "subquery_spin_off_simple_subqueries"],
        "query-frontend.subquery-spin-off-simple-subqueries",
        false,
    );
    c.query_middleware
        .subquery_spin_off_with_excess_downstream_queries = extra_bool(
        cfg,
        &[
            "frontend",
            "subquery_spin_off_with_excess_downstream_queries",
        ],
        "query-frontend.subquery-spin-off-with-excess-downstream-queries",
        false,
    );
    c.query_middleware.cache_results = extra_bool(
        cfg,
        &["frontend", "cache_results"],
        "query-frontend.cache-results",
        false,
    );
    c.query_middleware.cache_errors = extra_bool(
        cfg,
        &["frontend", "cache_errors"],
        "query-frontend.cache-errors",
        false,
    );
    c.query_middleware.rewrite_queries_histogram = extra_bool(
        cfg,
        &["frontend", "rewrite_histogram_queries"],
        "query-frontend.rewrite-histogram-queries",
        false,
    );
    c.query_middleware.target_series_per_shard = extra_i64(
        cfg,
        &["frontend", "query_sharding_target_series_per_shard"],
        "query-frontend.query-sharding-target-series-per-shard",
        0,
    )
    .max(0) as u64;
    c.query_middleware.active_series_max_shard_concurrency = extra_i64(
        cfg,
        &["frontend", "active_series_max_shard_concurrency"],
        "query-frontend.active-series-max-shard-concurrency",
        0,
    )
    .max(0) as usize;
    c.query_middleware.active_series_framed_responses = extra_bool(
        cfg,
        &["frontend", "active_series_framed_responses"],
        "query-frontend.active-series-framed-responses",
        false,
    );
    c.query_middleware.query_result_response_format = extra_str(
        cfg,
        &["frontend", "query_result_response_format"],
        "query-frontend.query-result-response-format",
        querymiddleware::FORMAT_PROTOBUF,
    );
    c.query_engine = extra_str(
        cfg,
        &["frontend", "query_engine"],
        "query-frontend.query-engine",
        mimir_frontend::MIMIR_ENGINE,
    );
    c.enable_query_engine_fallback = extra_bool(
        cfg,
        &["frontend", "enable_query_engine_fallback"],
        "query-frontend.enable-query-engine-fallback",
        true,
    );
    c.wait_for_querier_ring_on_startup = extra_bool(
        cfg,
        &["frontend", "wait_for_querier_ring_on_startup"],
        "query-frontend.wait-for-querier-ring-on-startup",
        true,
    );
    c.max_inflight_metrics_enabled = c.handler.max_inflight_metrics_enabled;
    c.querier_timeout = extra_duration(
        cfg,
        &["querier", "timeout"],
        "querier.timeout",
        Duration::from_secs(120),
    );
    c.mimir_query_engine = mimir_query_engine_config(cfg);
    c.query_middleware.engine = querymiddleware::roundtrip::EngineOptions {
        mimir_query_engine: c.query_engine == mimir_frontend::MIMIR_ENGINE,
        max_samples: extra_i64(
            cfg,
            &["querier", "max_samples"],
            "querier.max-samples",
            50_000_000,
        )
        .max(1) as usize,
        timeout: c.querier_timeout,
        default_evaluation_interval: c.mimir_query_engine.default_evaluation_interval,
        enable_delayed_name_removal: extra_bool(
            cfg,
            &["querier", "enable_delayed_name_removal_prometheus_engine"],
            "querier.enable-delayed-name-removal-prometheus-engine",
            false,
        ),
    };
    c.validate()
        .map_err(|e| anyhow!("query-frontend init: {e}"))?;
    Ok(c)
}
fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

/// `frontend.results_cache` and `frontend.cardinality_estimation_cache`
/// (pkg/frontend/querymiddleware/results_cache.go, cardinality_estimation_cache.go).
#[derive(Clone, Debug, Default)]
pub(crate) struct FrontendCacheConfigs {
    pub results: mimir_frontend::mimir_cache::BackendConfig,
    pub results_compression: String,
    pub cardinality: mimir_frontend::mimir_cache::BackendConfig,
}

pub(crate) fn cache_backend_config(
    section: &serde_yaml::Value,
    key: &str,
) -> Result<(mimir_frontend::mimir_cache::BackendConfig, String)> {
    let Some(value) = section.get(key) else {
        return Ok(Default::default());
    };
    let backend = value
        .get("backend")
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_default()
        .to_string();
    let memcached: mimir_config::MemcachedClientConfig = match value.get("memcached") {
        Some(m) => serde_yaml::from_value(m.clone())
            .map_err(|e| anyhow!("invalid frontend.{key}.memcached config: {e}"))?,
        None => Default::default(),
    };
    let compression = value
        .get("compression")
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_default()
        .to_string();
    Ok((
        mimir_frontend::mimir_cache::BackendConfig {
            backend,
            memcached: mimir_frontend::mimir_cache::MemcachedClientConfig::from_mimir_config(
                &memcached,
            ),
        },
        compression,
    ))
}

pub(crate) fn frontend_cache_configs(cfg: &MimirConfig) -> Result<FrontendCacheConfigs> {
    let section = cfg
        .effective_section_value_unmasked("frontend")
        .map_err(|e| anyhow!("query-frontend init: {e}"))?;
    let (results, results_compression) = cache_backend_config(&section, "results_cache")?;
    let (cardinality, _) = cache_backend_config(&section, "cardinality_estimation_cache")?;
    Ok(FrontendCacheConfigs {
        results,
        results_compression,
        cardinality,
    })
}

fn request_tenants(request: &http::Request<Vec<u8>>) -> Result<Vec<String>, MiddlewareError> {
    if let Some(tenants) = request
        .extensions()
        .get::<mimir_frontend::transport::TenantIds>()
    {
        if !tenants.0.is_empty() {
            return Ok(tenants.0.clone());
        }
    }
    tenant::extract_tenant_ids_from_http_headers(request.headers())
        .map_err(|err| MiddlewareError::bad_data(err.to_string()))
}

fn request_context(request: &http::Request<Vec<u8>>) -> Result<RequestContext, MiddlewareError> {
    let tenants = request_tenants(request)?;
    let mut ctx = context_with_user(&RequestContext::background(), &tenants.join("|"));
    if let Some(root) = request
        .extensions()
        .get::<mimir_frontend::transport::RootQueryId>()
    {
        ctx = ctx.with_root_query_id(root.0.clone());
    }
    if let Some(stats) = request
        .extensions()
        .get::<mimir_proto::statspb::SafeStats>()
    {
        ctx = ctx.with_stats(stats.clone());
    }
    if let Some(deadline) = request
        .extensions()
        .get::<mimir_frontend::transport::handler::ActiveSeriesWriteDeadline>()
    {
        ctx = ctx.with_deadline(deadline.deadline);
    }
    let explicit_propagators = request
        .extensions()
        .get::<mimir_common::tracing::PropagatorSet>()
        .cloned();
    let trace_ctx = request
        .extensions()
        .get::<mimir_common::tracing::TraceContext>()
        .filter(|trace| trace.has_propagation_data())
        .cloned()
        .or_else(|| {
            let extracted = match &explicit_propagators {
                Some(props) => mimir_common::tracing::extract_from_http_headers_with_propagators(
                    request.headers(),
                    props,
                ),
                None => mimir_common::tracing::extract_from_http_headers(request.headers()),
            };
            extracted.has_propagation_data().then_some(extracted)
        });
    if let Some(trace) = trace_ctx {
        let prop_ctx = match explicit_propagators {
            Some(props) => mimir_frontend::v2::propagation_context_with_propagators(trace, props),
            None => mimir_frontend::v2::propagation_context_from_trace_context(trace),
        };
        ctx = ctx.with_propagation_context(prop_ctx);
    }
    Ok(ctx)
}

/// Go `prometheus.WrapRegistererWithPrefix("thanos_", reg)` for the query-frontend cache clients:
/// they register into a private `thanos`-prefixed registry exposed through the main one.
struct PrefixedRegistryCollector {
    registry: Registry,
    descs: Vec<prometheus::core::Desc>,
}

impl prometheus::core::Collector for PrefixedRegistryCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.registry.gather()
    }
}

/// Go wraps the cache client registerers with a `component` label (`NewResultsCache`,
/// `NewCardinalityEstimationCache`: "query-frontend"; the intermediate results cache: "querier").
pub(crate) fn new_thanos_cache_registry(component: &str) -> Result<Registry> {
    Registry::new_custom(
        Some("thanos".to_string()),
        Some(std::collections::HashMap::from([(
            "component".to_string(),
            component.to_string(),
        )])),
    )
    .map_err(|err| anyhow!("{component} init: {err}"))
}

/// The `component` label is a constant of the descriptors, so registries of different
/// components register side by side, like Go's wrapped registerers.
pub(crate) fn register_thanos_cache_registry(registry: &Registry, thanos: Registry) -> Result<()> {
    let mut descs = Vec::new();
    for family in thanos.gather() {
        let mut variable_labels = Vec::new();
        let mut const_labels = std::collections::HashMap::new();
        if let Some(metric) = family.get_metric().first() {
            for label in metric.get_label() {
                if label.get_name() == "component" {
                    const_labels
                        .insert(label.get_name().to_string(), label.get_value().to_string());
                } else {
                    variable_labels.push(label.get_name().to_string());
                }
            }
        }
        descs.push(
            prometheus::core::Desc::new(
                family.get_name().to_string(),
                family.get_help().to_string(),
                variable_labels,
                const_labels,
            )
            .map_err(|err| anyhow!("cache client metrics: {err}"))?,
        );
    }
    if descs.is_empty() {
        return Ok(());
    }
    registry
        .register(Box::new(PrefixedRegistryCollector {
            registry: thanos,
            descs,
        }))
        .map_err(|err| anyhow!("cache client metrics: {err}"))
}

/// Go `initQueryFrontendCacheClient` (pkg/mimir/modules.go) + `NewResultsCache`
/// (pkg/frontend/querymiddleware/results_cache.go).
fn build_results_cache(
    middleware: &querymiddleware::roundtrip::Config,
    caches: &FrontendCacheConfigs,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<Option<Arc<dyn Cache>>> {
    let compression = mimir_frontend::mimir_cache::CompressionConfig {
        compression: caches.results_compression.clone(),
    };
    if middleware.cache_results || middleware.cache_errors || middleware.target_series_per_shard > 0
    {
        caches.results.validate().map_err(|err| match err {
            mimir_frontend::mimir_cache::CacheError::UnsupportedBackend(backend) => anyhow!(
                "invalid query-frontend results cache config: unsupported cache backend: {backend:?}, supported values: [memcached]"
            ),
            other => anyhow!(
                "invalid query-frontend results cache config: query-frontend results cache: {other}"
            ),
        })?;
        compression.validate().map_err(|err| {
            anyhow!(
                "invalid query-frontend results cache config: query-frontend results cache: {err}"
            )
        })?;
    }
    if !middleware.cache_results && middleware.target_series_per_shard == 0 {
        return Ok(None);
    }
    let client = mimir_frontend::mimir_cache::cache::create_client(
        "frontend-cache",
        &caches.results,
        CreateClientOptions {
            logger: Some(Arc::clone(&logger)),
            registry: Some(registry.clone()),
        },
    )
    .map_err(|err| anyhow!("query-frontend results cache: {err}"))?;
    let Some(client) = client else {
        return Err(anyhow!(
            "unsupported cache backend: {:?}, supported values: [memcached]",
            caches.results.backend
        ));
    };
    Ok(Some(
        mimir_frontend::mimir_cache::compression::new_compression(
            &compression,
            client,
            Some(logger),
        ),
    ))
}

/// Go `initQueryFrontendCacheClient` + `NewCardinalityEstimationCache`
/// (pkg/frontend/querymiddleware/cardinality_estimation_cache.go): only built when the
/// results cache client is, falling back to it when no dedicated backend is configured.
fn build_cardinality_cache(
    middleware: &querymiddleware::roundtrip::Config,
    caches: &FrontendCacheConfigs,
    results: Option<Arc<dyn Cache>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
) -> Result<Option<Arc<dyn Cache>>> {
    let Some(results) = results else {
        return Ok(None);
    };
    querymiddleware::cardinality_estimation_cache::new_cardinality_estimation_cache(
        &middleware.cardinality_estimation_cache,
        results,
        |name| {
            mimir_frontend::mimir_cache::cache::create_client(
                name,
                &caches.cardinality,
                CreateClientOptions {
                    logger: Some(logger),
                    registry: Some(registry.clone()),
                },
            )
            .map_err(|err| err.to_string())
        },
    )
    .map(Some)
    .map_err(|err| anyhow!("query-frontend cardinality estimation cache: {err}"))
}

/// The query-frontend's own Mimir query engine (Go `t.QueryFrontendStreamingEngine`, nil with the
/// Prometheus engine) and the memory consumption tracker factory it shares with the query time
/// split middleware.
pub(crate) struct QueryFrontendEngine {
    pub memory_tracker_factory: Arc<InflightMemoryConsumptionTracker>,
    pub engine: Option<mimir_streamingpromql::Engine>,
    #[allow(dead_code)]
    pub classic_engine: Option<Arc<mimir_promql::engine::Engine>>,
    /// Go `opts.RangeQuerySplittingAndCaching.{SplitEnabled,CacheEnabled}`.
    pub split_enabled: bool,
    pub cache_enabled: bool,
    /// Go `NewTimeRangeSplitMaterializer`'s split queries and split requests counters.
    pub split_counters: Option<(prometheus::Counter, prometheus::Counter)>,
}

/// Go `createQueryFrontendPromQLEngineOptions`, `createQueryFrontendQueryPlanner` and
/// `initQueryFrontendTripperware`: the query-frontend's own PromQL engines and planner, whose
/// metrics Go registers on the `engine="query-frontend"` registerer (`engine_registry`).
/// `querier_ring` backs the plan version provider when remote execution is enabled.
fn query_frontend_engine<L: querymiddleware::Limits + 'static>(
    combined: &mimir_frontend::CombinedFrontendConfig,
    registry: &Registry,
    engine_registry: &Registry,
    limits: Arc<L>,
    querier_ring: Option<Arc<Ring>>,
    cardinality_cache: Option<Arc<dyn Cache>>,
    lbac_enabled: bool,
) -> Result<QueryFrontendEngine> {
    use mimir_streamingpromql::planning::QueryPlanVersionProvider;
    let init_err = |err: String| anyhow!("query-frontend init: {err}");
    let middleware = &combined.query_middleware;
    let split_enabled = middleware.use_mqe_for_splitting_and_caching_results
        && middleware.split_queries_by_interval > Duration::ZERO;
    let cache_enabled =
        middleware.use_mqe_for_splitting_and_caching_results && middleware.cache_results;

    let cardinality_estimation_metrics =
        mimir_streamingpromql::optimize::ast::sharding::new_cardinality_estimation_metrics(
            engine_registry,
        )
        .map_err(|e| init_err(e.to_string()))?;
    let mqe = &combined.mimir_query_engine;
    let mut opts = mimir_streamingpromql::EngineOptions::default();
    apply_mimir_query_engine_config(&mut opts, mqe).map_err(|e| init_err(e.to_string()))?;
    opts.metrics_registry = Some(engine_registry.clone());
    // Go createQueryFrontendPromQLEngineOptions: CardinalityEstimation.ConfigureCache with the
    // query-frontend's cardinality cache client.
    let cardinality_based_sharding = middleware.target_series_per_shard > 0;
    let cardinality_estimation = match (cardinality_based_sharding, cardinality_cache) {
        (true, Some(cache)) => {
            let flags = &mqe.cardinality_estimation;
            let cfg = mimir_streamingpromql::optimize::ast::sharding::CardinalityEstimationConfig {
                metrics: cardinality_estimation_metrics,
                bucket_size: flags.bucket_size,
                ttl: flags.ttl,
                max_buckets_read_per_selector: flags.max_buckets_read_per_selector,
                estimate_update_threshold: flags.estimate_update_threshold,
                use_cryptographic_hash: flags.use_cryptographic_hash,
                ..Default::default()
            };
            cfg.validate().map_err(init_err)?;
            Some(Arc::new(querymiddleware::mqe_sharding::CardinalityEstimation::new(
                cfg,
                cache,
                lbac_enabled,
            )))
        }
        (true, None) => {
            return Err(init_err(
                "cardinality-based query sharding needs the query-frontend cardinality estimation cache".to_string(),
            ))
        }
        (false, _) => None,
    };
    // Go initQueryFrontendTripperware: store the per-selector cardinality of successful queries
    // when sharding, splitting and caching run inside MQE with cardinality-based sharding.
    if middleware.use_mqe_for_splitting_and_caching_results
        && middleware.sharded_queries
        && middleware.use_mqe_for_sharding
    {
        if let Some(estimation) = &cardinality_estimation {
            opts.query_post_processors.0.push(Arc::new(
                querymiddleware::mqe_sharding::CardinalityStoringPostProcessor::new(Arc::clone(
                    estimation,
                )),
            ));
        }
    }
    if !combined.frontend_v2.look_back_delta.is_zero() {
        opts.lookback_delta_ms = combined.frontend_v2.look_back_delta.as_millis() as i64;
    }
    // Go: always eagerly load selectors evaluated in the query-frontend itself.
    opts.eager_load_selectors = true;
    let mut planner =
        mimir_streamingpromql::engine::QueryPlanner::try_new(opts.clone()).map_err(init_err)?;
    let version_provider: Arc<dyn QueryPlanVersionProvider> =
        match (middleware.enable_remote_execution, querier_ring) {
            (true, Some(ring)) => Arc::new(targets_frontend_rings::RingQueryPlanVersionProvider::new(
                ring, registry,
            )),
            (true, None) => {
                return Err(init_err(
                    "remote execution needs the querier ring for the query plan version provider"
                        .to_string(),
                ))
            }
            // Plans only used in this process can use any supported version.
            (false, _) => Arc::new(
                mimir_streamingpromql::planning::passes::maximum_supported_version_query_plan_version_provider(),
            ) as Arc<dyn QueryPlanVersionProvider>,
        };
    planner.set_query_plan_version_provider(version_provider);
    // Go registers the splitting and caching pass among NewQueryPlanner's built-in passes, so it
    // runs before the remote execution pass.
    if split_enabled || cache_enabled {
        use mimir_streamingpromql::optimize::plan::splitandcache::planning as splitandcache;
        let attempted =
            splitandcache::new_query_result_cache_attempted_counter(Some(engine_registry))
                .map_err(|e| init_err(e.to_string()))?;
        let skipped = splitandcache::new_query_result_cache_skipped_counter(Some(engine_registry))
            .map_err(|e| init_err(e.to_string()))?;
        planner.register_query_plan_optimization_pass(Arc::new(
            splitandcache::OptimizationPass::new(
                split_enabled,
                middleware.split_queries_by_interval,
                cache_enabled,
                Arc::new(
                    querymiddleware::mqe_splitandcache::TenantResultsCacheLimits::new(
                        limits.clone() as Arc<dyn querymiddleware::Limits>,
                    ),
                ),
                Some(attempted),
                Some(skipped),
            ),
        ));
    }
    if middleware.enable_remote_execution {
        planner.register_query_plan_optimization_pass(Arc::new(
            mimir_streamingpromql::optimize::plan::remoteexec::OptimizationPass::new(),
        ));
    }
    // Subquery spin-off runs before sharding so each spun-off subquery is sharded on its own.
    if middleware.use_mqe_for_splitting_and_caching_results {
        let metrics = mimir_frontend::querymiddleware::subqueryspinoff::metrics::Metrics::new(
            Some(engine_registry),
        );
        planner.register_ast_optimization_pass(Arc::new(
            querymiddleware::mqe_subqueryspinoff::SubquerySpinOffOptimizationPass::new(
                limits.clone(),
                Arc::clone(&opts.no_step_subquery_interval_fn.0),
                querymiddleware::subqueryspinoff::Options {
                    spin_off_simple_subqueries: middleware.subquery_spin_off_simple_subqueries,
                    spin_off_with_excess_downstream_queries: middleware
                        .subquery_spin_off_with_excess_downstream_queries,
                },
                metrics,
            ),
        ));
    }
    if middleware.sharded_queries && middleware.use_mqe_for_sharding {
        let metrics = querymiddleware::querysharding::QueryShardingMetrics::new(engine_registry)
            .map_err(|e| init_err(e.to_string()))?;
        // When splitting and caching run inside MQE, the cardinality-estimation middleware is not
        // in the chain, so estimate cardinality from the per-selector cardinality cache.
        let estimator = match &cardinality_estimation {
            Some(estimation) if middleware.use_mqe_for_splitting_and_caching_results => {
                querymiddleware::mqe_sharding::CardinalityEstimator::Cache(Arc::clone(estimation))
            }
            Some(_) => querymiddleware::mqe_sharding::CardinalityEstimator::RequestHints,
            None => querymiddleware::mqe_sharding::CardinalityEstimator::None,
        };
        let sharder = querymiddleware::querysharding::QuerySharder::new(
            limits.clone(),
            middleware.target_series_per_shard,
            Arc::new(parking_lot::Mutex::new(Default::default())),
        )
        .with_metrics(Some(metrics));
        planner.register_ast_optimization_pass(Arc::new(
            querymiddleware::mqe_sharding::ShardingOptimizationPass::new(sharder, estimator),
        ));
    }

    let prometheus_engine = || {
        let mut classic_opts = mimir_promql::engine::EngineOpts {
            registry: Some(engine_registry.clone()),
            enable_experimental_functions: true,
            enable_binop_fill_modifiers: true,
            enable_delayed_name_removal: middleware.engine.enable_delayed_name_removal,
            max_samples: middleware.engine.max_samples,
            no_step_subquery_interval_fn: {
                let interval = middleware.engine.default_evaluation_interval.as_millis() as i64;
                Arc::new(move |_| interval)
            },
            ..mimir_promql::engine::EngineOpts::default()
        };
        if !combined.frontend_v2.look_back_delta.is_zero() {
            classic_opts.lookback_delta = combined.frontend_v2.look_back_delta;
        }
        if !combined.querier_timeout.is_zero() {
            classic_opts.timeout = combined.querier_timeout;
        }
        mimir_promql::engine::Engine::new(classic_opts)
    };
    match combined.query_engine.as_str() {
        mimir_frontend::PROMETHEUS_ENGINE => {
            let classic = Arc::new(prometheus_engine());
            Ok(QueryFrontendEngine {
                memory_tracker_factory: InflightMemoryConsumptionTracker::new_unlimited(Some(
                    engine_registry,
                )),
                engine: None,
                classic_engine: Some(classic),
                split_enabled,
                cache_enabled,
                split_counters: None,
            })
        }
        mimir_frontend::MIMIR_ENGINE => {
            let query_metrics = EngineQueryMetrics::new(Some(engine_registry));
            let factory = InflightMemoryConsumptionTracker::new(
                Some(engine_registry),
                Some(
                    query_metrics
                        .queries_rejected_total
                        .with_label_values(&[REJECT_REASON_MAX_ESTIMATED_QUERY_MEMORY_CONSUMPTION])
                        .clone(),
                ),
            );
            let mut engine = mimir_streamingpromql::Engine::new_with_planner(
                opts,
                mimir_streamingpromql::QueryLimits::default(),
                planner,
            )
            .map_err(|e| anyhow!("unable to create Mimir Query Engine: {e}"))?
            .with_memory_tracker_factory(Arc::clone(&factory))
            .with_query_metrics(Arc::new(query_metrics));
            if !combined.querier_timeout.is_zero() {
                engine.set_timeout(Some(combined.querier_timeout));
            }
            let split_counters = if split_enabled {
                use mimir_streamingpromql::optimize::plan::splitandcache::planning as splitandcache;
                Some((
                    splitandcache::new_split_queries_counter(Some(engine_registry))
                        .map_err(|e| init_err(e.to_string()))?,
                    splitandcache::new_split_requests_counter(Some(engine_registry))
                        .map_err(|e| init_err(e.to_string()))?,
                ))
            } else {
                None
            };
            let classic_engine = if combined.enable_query_engine_fallback {
                let classic = Arc::new(prometheus_engine());
                engine = engine
                    .with_fallback_metrics(engine_registry)
                    .map_err(init_err)?;
                Some(classic)
            } else {
                None
            };
            if mqe.range_vector_splitting.enabled {
                // Go passes no intermediate results cache client to the query-frontend's engine:
                // only operators evaluated in queriers read and write it.
                let factory =
                    mimir_streamingpromql::optimize::plan::rangevectorsplitting::planning::CacheFactory::new(
                        None,
                        Arc::new(querymiddleware::mqe_splitandcache::TenantResultsCacheLimits::new(
                            limits.clone() as Arc<dyn querymiddleware::Limits>,
                        )),
                        querymiddleware::mqe_splitandcache::cache_prefix_generator(lbac_enabled),
                        Some(engine_registry),
                        &std::collections::HashMap::new(),
                    )
                    .map_err(|e| anyhow!("failed to init range vector splitting cache, err: {e}"))?;
                engine
                    .set_range_vector_splitting_cache(factory, None)
                    .map_err(|e| {
                        anyhow!("failed to init range vector splitting cache, err: {e}")
                    })?;
            }
            Ok(QueryFrontendEngine {
                memory_tracker_factory: factory,
                engine: Some(engine),
                classic_engine,
                split_enabled,
                cache_enabled,
                split_counters,
            })
        }
        other => Err(anyhow!(
            "invalid config not caught by validation: unknown PromQL engine '{other}'"
        )),
    }
}

pub(crate) const TOPIC_OFFSETS_READER_MODULE: &str = "query-frontend-topic-offsets-reader";
const TOPIC_OFFSETS_READER_COMPONENT: &str = "query-frontend";

/// Go `newTopicOffsetsReaderKafkaClient` + `newPartitionOffsetClient`.
fn topic_offsets_reader_client(
    kafka: &mimir_config::KafkaConfig,
    registry: &Registry,
) -> Result<PartitionOffsetClient> {
    let metrics = mimir_storage::ingest::new_kafka_reader_client_metrics(
        mimir_storage::ingest::READER_METRICS_PREFIX,
        TOPIC_OFFSETS_READER_COMPONENT,
        Some(registry),
    );
    let client = mimir_storage::ingest::new_kafka_reader_client(kafka, Some(metrics))
        .map_err(|err| anyhow!("creating Kafka client: {err}"))?;
    let inner = Arc::clone(client.inner());
    drop(client);
    let client = Arc::try_unwrap(inner)
        .map(|client| Arc::new(client.into_inner()))
        .map_err(|_| {
            anyhow!("creating Kafka client: failed to take ownership of Kafka reader client")
        })?;
    Ok(PartitionOffsetClient::new(client, Some(registry)))
}

fn partition_ids_fn(watcher: Arc<PartitionRingWatcher>) -> GetPartitionIDsFn {
    Arc::new(move || {
        let ids = watcher.partition_ring().partition_ids();
        Box::pin(async move { Ok(ids) })
    })
}

struct QueryFrontendOffsetsReader {
    reader: Arc<dyn ReadConsistencyOffsetsReader>,
    service: Arc<dyn Service>,
}

/// Go `initQueryFrontendTopicOffsetsReaders` (pkg/mimir/modules.go).
fn build_topic_offsets_reader(
    cfg: &MimirConfig,
    registry: &Registry,
    partition_ring: Option<Arc<PartitionRingWatcher>>,
    partition_rings: Option<Arc<PartitionRingWatchers>>,
) -> Result<Option<QueryFrontendOffsetsReader>> {
    if !cfg.ingest_storage.enabled {
        return Ok(None);
    }
    let watcher = |read_compartment: usize| -> Result<Arc<PartitionRingWatcher>> {
        match (&partition_rings, &partition_ring) {
            (Some(watchers), _) => watchers.watcher(read_compartment).cloned(),
            (None, Some(watcher)) if read_compartment == 0 => Some(Arc::clone(watcher)),
            _ => None,
        }
        .ok_or_else(|| {
            anyhow!(
                "query-frontend topic offsets reader: no ingester partition ring watcher for read compartment {read_compartment}"
            )
        })
    };
    let kafka = &cfg.ingest_storage.kafka;
    let poll_interval =
        Duration::from_nanos(kafka.last_produced_offset_poll_interval.as_nanos().max(0) as u64);

    if cfg.compartments.enabled {
        let mut clients = Vec::new();
        for write_compartment in 0..cfg.compartments.write.num_compartments.max(0) as usize {
            let cluster_registry = Registry::new();
            let client = topic_offsets_reader_client(
                &kafka.write_compartment_config(write_compartment),
                &cluster_registry,
            )
            .map_err(|err| {
                anyhow!("creating Kafka client for write compartment {write_compartment}: {err:#}")
            })?;
            let id = write_compartment.to_string();
            mimir_storage::ingest::labeled_registry::register_labeled_child(
                registry,
                cluster_registry,
                &[("write_compartment", id.as_str())],
            )
            .map_err(|err| anyhow!("query-frontend topic offsets reader: {err}"))?;
            clients.push(client);
        }
        let mut topics = Vec::new();
        let mut partition_ids = Vec::new();
        for read_compartment in 0..cfg.compartments.read.num_compartments.max(0) as usize {
            topics.push(mimir_common::compartments::replace_read_compartment(
                &kafka.topic,
                read_compartment as i64,
            ));
            partition_ids.push(partition_ids_fn(watcher(read_compartment)?));
        }
        let reader = Arc::new(
            MultiClusterOffsetsReader::with_partition_ids(
                clients,
                topics.clone(),
                partition_ids,
                poll_interval,
                true,
            )
            .map_err(|err| anyhow!("query-frontend topic offsets reader: {err}"))?,
        );
        let fetch = Arc::clone(&reader);
        let service = offsets_reader_service(
            {
                let reader = Arc::clone(&reader);
                move || {
                    let reader = Arc::clone(&reader);
                    Box::pin(async move { reader.start().await })
                }
            },
            {
                let reader = Arc::clone(&reader);
                move || {
                    let reader = Arc::clone(&reader);
                    Box::pin(async move { reader.stop().await })
                }
            },
        );
        return Ok(Some(QueryFrontendOffsetsReader {
            reader: Arc::new(MultiClusterReadConsistencyOffsetsReader::new(
                topics,
                move || block_on(fetch.wait_next_fetch_last_produced_offset()),
            )),
            service,
        }));
    }

    let client = topic_offsets_reader_client(kafka, registry)?;
    let reader = Arc::new(SingleClusterTopicOffsetsReader::with_partition_ids(
        client.clone(),
        kafka.topic.clone(),
        partition_ids_fn(watcher(0)?),
        poll_interval,
    ));
    let fetch = Arc::clone(&reader);
    let service = offsets_reader_service(
        {
            let reader = Arc::clone(&reader);
            move || {
                let reader = Arc::clone(&reader);
                Box::pin(async move { reader.start().await })
            }
        },
        {
            let reader = Arc::clone(&reader);
            move || {
                let reader = Arc::clone(&reader);
                let client = client.clone();
                Box::pin(async move {
                    reader.stop().await;
                    client.close();
                })
            }
        },
    );
    Ok(Some(QueryFrontendOffsetsReader {
        reader: Arc::new(SingleClusterReadConsistencyOffsetsReader::new(
            kafka.topic.clone(),
            move || block_on(fetch.wait_next_fetch_last_produced_offset()),
        )),
        service,
    }))
}

fn offsets_reader_service(
    start: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
    stop: impl Fn() -> BoxFuture<'static, ()> + Send + Sync + 'static,
) -> Arc<dyn Service> {
    basic_service(
        Some(Box::new(move |_ctx| {
            let started = start();
            Box::pin(async move {
                started.await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |ctx| {
            Box::pin(async move {
                ctx.canceled().await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |_failure| {
            let stopped = stop();
            Box::pin(async move {
                stopped.await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
    )
}

fn timestamp_ms(value: Option<String>) -> i64 {
    value
        .and_then(|value| {
            chrono::DateTime::parse_from_rfc3339(&value)
                .ok()
                .map(|parsed| parsed.timestamp_millis())
        })
        .unwrap_or(0)
}

/// Cross-crate dependencies Go passes into `querymiddleware.NewTripperware`.
struct TripperwareHooks {
    request_metrics: Arc<QueryMiddlewareMetrics>,
    offsets_reader: Option<Arc<dyn ReadConsistencyOffsetsReader>>,
    engine_registry: Registry,
    frontend: Option<Arc<Frontend>>,
    querier_ring: Option<Arc<Ring>>,
}

/// Go `initQueryFrontendTripperware`: the internal functions the planner rewrites queries into
/// must not be accepted from users.
fn with_internal_function_names(
    mut cfg: querymiddleware::roundtrip::Config,
) -> querymiddleware::roundtrip::Config {
    for name in [
        mimir_streamingpromql::optimize::ast::sharding::CONCAT_FUNCTION_NAME,
        mimir_streamingpromql::optimize::ast::sharding::AVG_FUNCTION_NAME,
        mimir_streamingpromql::planning::core::VECTOR_EVALUATION_ROOT_FUNCTION_NAME,
        mimir_streamingpromql::planning::core::SCALAR_EVALUATION_ROOT_FUNCTION_NAME,
    ] {
        if !cfg.internal_function_names.iter().any(|n| n == name) {
            cfg.internal_function_names.push(name.to_string());
        }
    }
    cfg
}

#[allow(clippy::too_many_arguments)]
fn build_tripperware(
    mimir_cfg: &MimirConfig,
    combined: &mimir_frontend::CombinedFrontendConfig,
    limits: Arc<FrontendLimitsWrapper>,
    overrides: &Overrides,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    lbac_enabled: bool,
    hooks: TripperwareHooks,
) -> Result<Option<querymiddleware::tripperware::Tripperware>> {
    let codec = Codec::new(
        combined.frontend_v2.look_back_delta,
        combined
            .query_middleware
            .query_result_response_format
            .clone(),
        &combined.query_middleware.extra_propagate_headers,
    )
    .with_registry(registry);
    let caches = frontend_cache_configs(mimir_cfg)?;
    caches.cardinality.validate().map_err(|err| match err {
        mimir_frontend::mimir_cache::CacheError::UnsupportedBackend(backend) => anyhow!(
            "invalid query-frontend cardinality estimation cache config: unsupported cache backend: {backend:?}, supported values: [memcached]"
        ),
        other => anyhow!(
            "invalid query-frontend cardinality estimation cache config: query-frontend cardinality estimation cache: {other}"
        ),
    })?;
    let thanos_cache_registry = new_thanos_cache_registry("query-frontend")?;
    let cache = build_results_cache(
        &combined.query_middleware,
        &caches,
        Arc::clone(&logger),
        &thanos_cache_registry,
    )?;
    let cardinality_cache = build_cardinality_cache(
        &combined.query_middleware,
        &caches,
        cache.clone(),
        Arc::clone(&logger),
        &thanos_cache_registry,
    )?;
    register_thanos_cache_registry(registry, thanos_cache_registry)?;
    let frontend_engine = query_frontend_engine(
        combined,
        registry,
        &hooks.engine_registry,
        Arc::clone(&limits),
        hooks.querier_ring.clone(),
        cardinality_cache.clone(),
        lbac_enabled,
    )?;
    if let Some(engine) = &frontend_engine.engine {
        use mimir_streamingpromql::optimize::plan::splitandcache::planning as splitandcache;
        let metrics = if frontend_engine.cache_enabled {
            Some(Arc::new(
                splitandcache::ResultsCacheMetrics::new("query_range", Some(registry))
                    .map_err(|err| anyhow!("query-frontend init: {err}"))?,
            ))
        } else {
            None
        };
        let (split_queries, split_requests) = match frontend_engine.split_counters.clone() {
            Some((queries, requests)) => (Some(queries), Some(requests)),
            None => (None, None),
        };
        splitandcache::register_split_and_cache_materializers(
            engine,
            frontend_engine.split_enabled,
            split_queries,
            split_requests,
            splitandcache::CacheMaterializerOptions {
                enabled: frontend_engine.cache_enabled,
                backend: cache.clone().map(|cache| {
                    Arc::new(querymiddleware::mqe_splitandcache::ResultsCacheBackend::new(cache))
                        as Arc<dyn mimir_streamingpromql::optimize::plan::rangevectorsplitting::cache::CacheBackend>
                }),
                prefix_generator: querymiddleware::mqe_splitandcache::cache_prefix_generator(lbac_enabled),
                limits: Arc::new(querymiddleware::mqe_splitandcache::TenantResultsCacheLimits::new(
                    limits.clone() as Arc<dyn querymiddleware::Limits>,
                )),
                min_cache_extent: Duration::from_secs(5 * 60),
                metrics,
                cache_unconsumed_results: extra_bool(
                    mimir_cfg,
                    &[
                        "querier",
                        "mimir_query_engine",
                        "time_splitting_and_caching",
                        "cache_unconsumed_results",
                    ],
                    "querier.mimir-query-engine.time-splitting-and-caching.cache-unconsumed-results",
                    true,
                ),
                time_now: Arc::new(std::time::SystemTime::now),
            },
        )
        .map_err(|err| anyhow!("query-frontend init: {err}"))?;
    }
    let engine_handler = match (
        &frontend_engine.engine,
        combined.query_middleware.enable_remote_execution,
    ) {
        (Some(engine), true) => {
            let frontend = hooks.frontend.clone().ok_or_else(|| {
                anyhow!("query-frontend init: remote execution needs the query-frontend")
            })?;
            let runtime = tokio::runtime::Handle::try_current().map_err(|err| {
                anyhow!("query-frontend init: remote execution needs a Tokio runtime: {err}")
            })?;
            mimir_frontend::v2::remoteexec::register_remote_execution_materializers(
                engine,
                Arc::new(mimir_frontend::v2::remoteexec::FrontendProtobufClient(
                    frontend,
                )),
                combined.frontend_v2.clone(),
                runtime.clone(),
            )
            .map_err(|err| anyhow!("query-frontend init: {err}"))?;
            Some(Arc::new(
                querymiddleware::engine::EngineQueryRequestRoundTripperHandler::new(
                    engine.clone(),
                    codec.clone(),
                    combined.frontend_v2.queue_reservation_enabled,
                    runtime,
                ),
            ))
        }
        _ => None,
    };
    let mut builder = TripperwareBuilder::new(
        with_internal_function_names(combined.query_middleware.clone()),
        limits,
        codec,
    )
    .with_request_metrics(hooks.request_metrics)
    .with_split_memory_tracker_factory(frontend_engine.memory_tracker_factory)
    .with_rejection_metrics(registry)?
    .with_middleware_metrics_registry(registry)?
    .with_cache_metrics_registry(registry)
    .map_err(|err| anyhow!("query-frontend init: {err}"))?
    .with_cache(cache)
    .with_cardinality_cache(cardinality_cache)
    .with_logger(Arc::clone(&logger))
    .with_blocked_queries(Arc::new({
        let overrides = overrides.clone();
        move |tenant| {
            overrides
                .blocked_queries(tenant)
                .into_iter()
                .map(|query| querymiddleware::query_blocker::BlockedQuery {
                    pattern: query.pattern,
                    regex: query.regex,
                    reason: query.reason,
                    unaligned_range_queries: query.unaligned_range_queries,
                    time_range_longer_than: query
                        .time_range_longer_than
                        .as_std()
                        .unwrap_or(Duration::ZERO),
                    step_size_shorter_than: query
                        .step_size_shorter_than
                        .as_std()
                        .unwrap_or(Duration::ZERO),
                    id: query.id,
                    note: query.note,
                    created_by: query.created_by,
                    expires_at_ms: timestamp_ms(query.expires_at),
                })
                .collect()
        }
    }))
    .with_blocked_requests(Arc::new({
        let overrides = overrides.clone();
        move |tenant| {
            overrides
                .blocked_requests(tenant)
                .into_iter()
                .map(|request| FrontendBlockedRequest {
                    path: request.path,
                    method: request.method,
                    query_params: request
                        .query_params
                        .into_iter()
                        .map(|(key, value)| {
                            (
                                key,
                                BlockedRequestQueryParam {
                                    value: value.value,
                                    is_regexp: value.is_regexp,
                                },
                            )
                        })
                        .collect(),
                })
                .collect()
        }
    }))
    .with_limited_queries(Arc::new({
        let overrides = overrides.clone();
        move |tenant| {
            overrides
                .limited_queries(tenant)
                .into_iter()
                .map(|query| querymiddleware::query_limiter::LimitedQuery {
                    query: query.query,
                    allowed_frequency: query.allowed_frequency.as_std().unwrap_or(Duration::ZERO),
                    reason: query.reason,
                    id: query.id,
                })
                .collect()
        }
    }));
    if let Some(reader) = hooks.offsets_reader {
        builder = builder.with_read_consistency_offsets_reader(reader, Some(registry));
    }
    if let Some(handler) = engine_handler {
        builder = builder.with_engine_handler(handler);
    }
    if lbac_enabled {
        let delegate = Arc::new(
            querymiddleware::tripperware::DefaultTripperwareCacheKeyGenerator::new(
                Codec::new(
                    combined.frontend_v2.look_back_delta,
                    combined
                        .query_middleware
                        .query_result_response_format
                        .clone(),
                    &combined.query_middleware.extra_propagate_headers,
                ),
                combined.query_middleware.split_queries_by_interval,
            ),
        );
        let lbac: Arc<dyn TripperwareCacheKeyGenerator> = Arc::new(
            mimir_frontend::labelaccess::tripperware::LbacCacheKeyGenerator::new(delegate),
        );
        builder = builder.with_cache_key_generator(lbac);
    }
    Ok(Some(builder.build()))
}

fn to_grpc_request(request: &http::Request<Vec<u8>>) -> HttpRequest {
    let mut headers: Vec<Header> = Vec::new();
    for (name, value) in request.headers() {
        let Ok(value) = std::str::from_utf8(value.as_bytes()) else {
            continue;
        };
        let key = mimir_proto::httpgrpcpb::canonical_header_key(name.as_str());
        match headers.iter_mut().find(|h| h.key == key) {
            Some(existing) => existing.values.push(value.to_string()),
            None => headers.push(Header {
                key,
                values: vec![value.to_string()],
            }),
        }
    }
    HttpRequest {
        method: request.method().as_str().to_string(),
        url: request.uri().to_string(),
        headers,
        body: request.body().clone().into(),
    }
}

fn from_grpc_response(
    response: mimir_proto::httpgrpcpb::HttpResponse,
    mut body: Option<Box<dyn Read + Send>>,
) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
    let mut body_bytes = Vec::new();
    if let Some(stream) = body.as_mut() {
        stream
            .read_to_end(&mut body_bytes)
            .map_err(|err| MiddlewareError::from(err.to_string()))?;
    }
    let mut out = http::Response::new(body_bytes);
    *out.status_mut() = StatusCode::from_u16(response.code.max(0) as u16)
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    for header_value in &response.headers {
        let Ok(name) = header::HeaderName::from_bytes(header_value.key.as_bytes()) else {
            continue;
        };
        out.headers_mut().remove(&name);
        for value in &header_value.values {
            if let Ok(value) = header::HeaderValue::from_str(value) {
                out.headers_mut().append(name.clone(), value);
            }
        }
    }
    Ok(out)
}

const CLUSTER_VALIDATION_LABEL_HEADER: &str = "X-Cluster";

/// Go `context.Canceled` message, the cause when the HTTP client goes away.
const CONTEXT_CANCELED: &str = "context canceled";

/// dskit `middleware.ClusterValidationRoundTripper` with Mimir's
/// `util.NewInvalidClusterValidationReporter` (pkg/frontend/config.go grpcToHTTPRoundTripper).
struct ClusterValidation {
    label: String,
    invalid: prometheus::IntCounterVec,
    logger: Arc<dyn Logger>,
}

impl ClusterValidation {
    fn new(label: String, registry: &Registry, logger: Arc<dyn Logger>) -> Result<Self> {
        let invalid = prometheus::IntCounterVec::new(
            prometheus::Opts::new(
                "cortex_client_invalid_cluster_validation_label_requests_total",
                "Number of requests with invalid cluster validation label.",
            )
            .const_label("client", "querier")
            .const_label("protocol", "http"),
            &["method"],
        )?;
        let invalid = match registry.register(Box::new(invalid.clone())) {
            Ok(()) => invalid,
            Err(prometheus::Error::AlreadyReg) => invalid,
            Err(err) => return Err(err.into()),
        };
        Ok(Self {
            label,
            invalid,
            logger,
        })
    }

    fn put_into_request(&self, request: &mut HttpRequest) {
        request
            .headers
            .retain(|h| !h.key.eq_ignore_ascii_case(CLUSTER_VALIDATION_LABEL_HEADER));
        request.headers.push(Header {
            key: mimir_proto::httpgrpcpb::canonical_header_key(CLUSTER_VALIDATION_LABEL_HEADER),
            values: vec![self.label.clone()],
        });
    }

    fn check_response(
        &self,
        response: &http::Response<Vec<u8>>,
    ) -> std::result::Result<(), MiddlewareError> {
        if response.status() != StatusCode::NETWORK_AUTHENTICATION_REQUIRED {
            return Ok(());
        }
        let is_json = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            == Some("application/json");
        if !is_json {
            return Ok(());
        }
        #[derive(serde::Deserialize)]
        struct ClusterValidationError {
            #[serde(default)]
            cluster_validation_error_message: String,
            #[serde(default)]
            route: String,
        }
        let Ok(parsed) = serde_json::from_slice::<ClusterValidationError>(response.body()) else {
            return Ok(());
        };
        let msg = format!(
            "request rejected by the server: {}",
            parsed.cluster_validation_error_message
        );
        self.logger.log(
            mimir_common::logging::LogLevel::Warn,
            &[
                ("msg", &msg),
                ("method", &parsed.route),
                ("cluster_validation_label", &self.label),
            ],
        );
        self.invalid.with_label_values(&[&parsed.route]).inc();
        Err(MiddlewareError::from(msg))
    }
}

struct FrontendRoundTripper {
    frontend: Arc<Frontend>,
    cluster_validation: Option<ClusterValidation>,
}

impl QueryRoundTripper for FrontendRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError> {
        let ctx = request_context(request)?;
        let mut grpc_request = to_grpc_request(request);
        if let Some(cv) = &self.cluster_validation {
            cv.put_into_request(&mut grpc_request);
        }
        let cancellation = request.extensions().get::<Cancellation>().cloned();
        let (response, body) = block_on(async {
            let round_trip = self
                .frontend
                .round_trip_grpc(&ctx, grpc_request, SystemTime::now());
            let Some(cancellation) = cancellation else {
                return round_trip.await;
            };
            tokio::pin!(round_trip);
            tokio::select! {
                result = &mut round_trip => return result,
                () = cancellation.cancelled() => {}
            }
            ctx.cancel(mimir_frontend::v2::FrontendError::Canceled(
                CONTEXT_CANCELED.to_string(),
            ));
            round_trip.await
        })
        .map_err(frontend_error)?;
        let response = from_grpc_response(response, body)?;
        if let Some(cv) = &self.cluster_validation {
            cv.check_response(&response)?;
        }
        Ok(response)
    }
}

fn frontend_error(err: mimir_frontend::v2::FrontendError) -> MiddlewareError {
    use mimir_frontend::v2::{ApiErrorKind, FrontendError};
    let api = match err {
        FrontendError::Api(api) => {
            let error_type = match api.error_type {
                ApiErrorKind::Timeout => querymiddleware::APIErrorType::Timeout,
                ApiErrorKind::Canceled => querymiddleware::APIErrorType::Canceled,
                ApiErrorKind::Exec => querymiddleware::APIErrorType::Exec,
                ApiErrorKind::BadData => querymiddleware::APIErrorType::BadData,
                ApiErrorKind::Unavailable => querymiddleware::APIErrorType::Unavailable,
                ApiErrorKind::NotFound => querymiddleware::APIErrorType::NotFound,
                ApiErrorKind::TooManyRequests => querymiddleware::APIErrorType::TooManyRequests,
                ApiErrorKind::TooLargeEntry => querymiddleware::APIErrorType::TooLargeEntry,
                ApiErrorKind::NotAcceptable => querymiddleware::APIErrorType::NotAcceptable,
                ApiErrorKind::CostLimit => querymiddleware::APIErrorType::CostLimit,
                _ => querymiddleware::APIErrorType::Internal,
            };
            querymiddleware::APIError::new(error_type, api.message)
        }
        FrontendError::HttpGrpc { code, message } => {
            let error_type = match code {
                400 => querymiddleware::APIErrorType::BadData,
                404 => querymiddleware::APIErrorType::NotFound,
                413 => querymiddleware::APIErrorType::TooLargeEntry,
                429 => querymiddleware::APIErrorType::TooManyRequests,
                499 => querymiddleware::APIErrorType::Canceled,
                503 => querymiddleware::APIErrorType::Unavailable,
                _ => querymiddleware::APIErrorType::Internal,
            };
            querymiddleware::APIError::new(error_type, message)
        }
        other => querymiddleware::APIError::new(
            querymiddleware::APIErrorType::Internal,
            other.to_string(),
        ),
    };
    MiddlewareError::from_api(api)
}

fn block_on<F>(future: F) -> F::Output
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future))
        }
        Ok(_) => std::thread::scope(|scope| {
            let task = scope.spawn(move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| runtime.block_on(future))
            });
            match task.join() {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => panic!("query-frontend runtime failed: {err}"),
                Err(_) => panic!("query-frontend runtime thread panicked"),
            }
        }),
        Err(_) => match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime.block_on(future),
            Err(err) => panic!("failed to build query-frontend runtime: {err}"),
        },
    }
}

struct TransportAdapter {
    inner: Arc<dyn QueryRoundTripper>,
}

impl TransportRoundTripper for TransportAdapter {
    fn round_trip(&self, request: http::Request<Vec<u8>>) -> Result<HandlerResponse, BoxError> {
        let response = self
            .inner
            .round_trip(&request)
            .map_err(|err| Box::new(err) as BoxError)?;
        Ok(mimir_frontend::transport::handler_response_from_http(
            response,
        ))
    }
}

struct GatedRoundTripper {
    inner: Arc<dyn QueryRoundTripper>,
    service: Arc<std::sync::OnceLock<Arc<dyn Service>>>,
    frontend_stopped: Arc<std::sync::atomic::AtomicBool>,
    timeout: Duration,
    metrics: Arc<QueryMiddlewareMetrics>,
}

impl GatedRoundTripper {
    /// Go gates on the inner frontend service, which keeps running while the query-frontend
    /// module is Stopping and in-flight requests drain; it only stops after the handler is done.
    fn frontend_state(&self, service: &Arc<dyn Service>) -> State {
        match service.state() {
            State::Stopping
                if !self
                    .frontend_stopped
                    .load(std::sync::atomic::Ordering::Acquire) =>
            {
                State::Running
            }
            State::Stopping => State::Terminated,
            state => state,
        }
    }
}

impl QueryRoundTripper for GatedRoundTripper {
    fn round_trip(
        &self,
        request: &http::Request<Vec<u8>>,
    ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError> {
        let unavailable = |message: String| {
            MiddlewareError::from_api(querymiddleware::APIError::new(
                querymiddleware::APIErrorType::Unavailable,
                message,
            ))
        };
        let service = self
            .service
            .get()
            .cloned()
            .ok_or_else(|| unavailable("frontend not running: New".to_string()))?;
        let state = self.frontend_state(&service);
        if state != State::Running {
            if self.timeout.is_zero() || matches!(state, State::Terminated | State::Failed) {
                return Err(unavailable(format!("frontend not running: {state}")));
            }
            let wait = service.await_running();
            match block_on(async { tokio::time::timeout(self.timeout, wait).await }) {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    return Err(unavailable(format!("frontend not running: {err}")));
                }
                Err(_) => {
                    return Err(unavailable(format!(
                        "frontend not running (is {}), timed out waiting for it to be running after {}",
                        service.state(),
                        querymiddleware::running::format_go_duration(self.timeout)
                    )));
                }
            }
        }
        let tenant = request_tenants(request)
            .map(|tenants| tenants.join("|"))
            .unwrap_or_default();
        self.metrics.track_request(request.uri().path(), &tenant);
        self.inner.round_trip(request)
    }
}

fn build_service(
    frontend: Arc<Frontend>,
    handler: Arc<Handler>,
    graceful_shutdown_timeout: Duration,
    frontend_stopped: Arc<std::sync::atomic::AtomicBool>,
) -> Arc<dyn Service> {
    let starting_frontend = Arc::clone(&frontend);
    let running_frontend = Arc::clone(&frontend);
    let stopping_frontend = Arc::clone(&frontend);
    let stopping_handler = Arc::downgrade(&handler);
    basic_service(
        Some(Box::new(move |_ctx| {
            let frontend = Arc::clone(&starting_frontend);
            Box::pin(async move {
                if frontend.cfg().is_scheduler_configured() {
                    frontend
                        .start_and_await_running()
                        .await
                        .map_err(|err| ServiceError::failure(err.to_string()))?;
                }
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |ctx| {
            let _ = &running_frontend;
            Box::pin(async move {
                ctx.canceled().await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
        Some(Box::new(move |_failure| {
            let frontend = Arc::clone(&stopping_frontend);
            let handler = stopping_handler.clone();
            let frontend_stopped = Arc::clone(&frontend_stopped);
            Box::pin(async move {
                if let Some(handler) = handler.upgrade() {
                    handler
                        .stop_async_with_timeout(graceful_shutdown_timeout)
                        .await;
                }
                frontend_stopped.store(true, std::sync::atomic::Ordering::Release);
                frontend.stop_and_await_terminated().await;
                Ok(())
            }) as BoxFuture<'static, Result<(), ServiceError>>
        })),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn init(
    cfg: &MimirConfig,
    overrides: Overrides,
    memberlist: Option<Arc<MemberlistKv>>,
    runtime_config: Option<Arc<mimir_config::RuntimeConfigManager>>,
    logger: Arc<dyn Logger>,
    registry: &Registry,
    ingester_ring: Option<Arc<Ring>>,
    ingester_partition_ring: Option<Arc<PartitionRingWatcher>>,
    ingester_partition_rings: Option<Arc<PartitionRingWatchers>>,
    engine_registry: &Registry,
) -> Result<QueryFrontendModule> {
    let combined = combined_config(cfg)?;
    let mut rings = targets_frontend_rings::build_rings(
        cfg,
        memberlist.clone(),
        runtime_config,
        registry,
        Arc::clone(&logger),
        combined.query_middleware.enable_remote_execution
            && combined.wait_for_querier_ring_on_startup,
        ingester_ring,
    )?;
    let limits = Arc::new(FrontendLimitsWrapper {
        overrides: overrides.clone(),
    });
    let mut frontend_cfg = combined.frontend_v2.clone();
    frontend_cfg.memberlist_kv = memberlist.clone();
    let frontend = Frontend::new(frontend_cfg, limits.clone(), Some(registry))
        .map_err(|err| anyhow!("query-frontend init: {err}"))?;
    let service_slot: Arc<std::sync::OnceLock<Arc<dyn Service>>> =
        Arc::new(std::sync::OnceLock::new());
    let frontend_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let middleware_metrics = Arc::new(QueryMiddlewareMetrics::new(registry));
    let offsets_reader = build_topic_offsets_reader(
        cfg,
        registry,
        ingester_partition_ring,
        ingester_partition_rings,
    )?
    .map(|reader| {
        rings
            .services
            .push((TOPIC_OFFSETS_READER_MODULE.to_string(), reader.service));
        reader.reader
    });
    let cluster_label = extra_str(
        cfg,
        &["frontend", "client_cluster_validation", "label"],
        "query-frontend.client-cluster-validation.label",
        "",
    );
    let cluster_validation = if cluster_label.is_empty() {
        None
    } else {
        Some(ClusterValidation::new(
            cluster_label,
            registry,
            Arc::clone(&logger),
        )?)
    };
    let downstream: Arc<dyn QueryRoundTripper> = Arc::new(FrontendRoundTripper {
        frontend: Arc::clone(&frontend),
        cluster_validation,
    });
    let downstream = match build_tripperware(
        cfg,
        &combined,
        limits.clone(),
        &overrides,
        Arc::clone(&logger),
        registry,
        cfg.label_access_control_enabled,
        TripperwareHooks {
            request_metrics: Arc::clone(&middleware_metrics),
            offsets_reader,
            engine_registry: engine_registry.clone(),
            frontend: Some(Arc::clone(&frontend)),
            querier_ring: Some(Arc::clone(&rings.querier_ring)),
        },
    )? {
        Some(tripperware) => {
            let wrapped = tripperware(downstream);
            if cfg.label_access_control_enabled {
                LbacTripperware::wrap(wrapped)
            } else {
                wrapped
            }
        }
        None => downstream,
    };
    let handler = Arc::new(Handler::new(
        combined.handler.clone(),
        Arc::new(TransportAdapter {
            inner: Arc::new(GatedRoundTripper {
                inner: downstream,
                service: Arc::clone(&service_slot),
                frontend_stopped: Arc::clone(&frontend_stopped),
                timeout: combined.query_middleware.not_running_timeout,
                metrics: middleware_metrics,
            }),
        }),
        Arc::clone(&logger),
        Some(registry),
    ));
    let service = build_service(
        Arc::clone(&frontend),
        Arc::clone(&handler),
        cfg.server
            .graceful_shutdown_timeout
            .as_std()
            .unwrap_or_default(),
        frontend_stopped,
    );
    service_slot
        .set(Arc::clone(&service))
        .map_err(|_| anyhow!("query-frontend service initialized twice"))?;
    Ok(QueryFrontendModule {
        frontend,
        service,
        handler,
        rings,
        auth_required: cfg.multitenancy_enabled,
        no_auth_tenant: cfg.no_auth_tenant.clone(),
        prometheus_http_prefix: extra_str(
            cfg,
            &["api", "prometheus_http_prefix"],
            "http.prometheus-http-prefix",
            "/prometheus",
        ),
        lbac_enabled: cfg.label_access_control_enabled,
        max_body_size: combined.handler.max_body_size.max(0) as usize,
        mimir_config: Arc::new(cfg.clone()),
    })
}

pub(crate) async fn start(
    module: &QueryFrontendModule,
    logger: &dyn Logger,
    modules: &Arc<ModuleStates>,
    module_failed_tx: tokio::sync::mpsc::UnboundedSender<(String, String)>,
) -> Result<()> {
    for (name, service) in &module.rings.services {
        modules.add(name, {
            let service = Arc::clone(service);
            Arc::new(move || service.state())
        });
        start_service(logger, name, service).await?;
        module_failure_listener(service, name.clone(), module_failed_tx.clone());
    }
    modules.add(MODULE_NAME, {
        let service = Arc::clone(&module.service);
        Arc::new(move || service.state())
    });
    start_service(logger, MODULE_NAME, &module.service).await?;
    module_failure_listener(&module.service, MODULE_NAME.to_string(), module_failed_tx);
    Ok(())
}

pub(crate) async fn stop(module: &QueryFrontendModule, logger: &dyn Logger) {
    stop_service(logger, MODULE_NAME, &module.service).await;
    for (name, service) in module.rings.services.iter().rev() {
        stop_service(logger, name, service).await;
    }
}

pub(crate) fn router(module: &QueryFrontendModule, ingester_http_serves_ring: bool) -> Router {
    let router = targets_frontend_rings::router(&module.rings, ingester_http_serves_ring);
    router.merge(frontend_router(
        module.handler.clone(),
        module.auth_required,
        module.no_auth_tenant.clone(),
        module.lbac_enabled,
        module.max_body_size,
        &module.prometheus_http_prefix,
        module.mimir_config.clone(),
    ))
}

#[derive(Clone)]
pub(crate) struct FrontendHttpState {
    handler: Arc<Handler>,
    auth_required: bool,
    no_auth_tenant: String,
    lbac_enabled: bool,
    max_body_size: usize,
    tenant_federation_enabled: bool,
    tenant_federation_max_tenants: i64,
}

pub(crate) fn frontend_router(
    handler: Arc<Handler>,
    auth_required: bool,
    no_auth_tenant: String,
    lbac_enabled: bool,
    max_body_size: usize,
    prometheus_http_prefix: &str,
    mimir_config: Arc<MimirConfig>,
) -> Router {
    let (tenant_federation_enabled, tenant_federation_max_tenants) =
        mimir_config.tenant_federation_config();
    let gzip_level = mimir_config.api_response_compression_level().unwrap_or(-1);
    let state = FrontendHttpState {
        handler,
        auth_required,
        no_auth_tenant,
        lbac_enabled,
        max_body_size,
        tenant_federation_enabled,
        tenant_federation_max_tenants,
    };
    let prefix = if prometheus_http_prefix.starts_with('/') {
        prometheus_http_prefix.trim_end_matches('/').to_string()
    } else {
        format!("/{}", prometheus_http_prefix.trim_end_matches('/'))
    };
    let mut router = Router::new();
    for (path, methods) in query_paths(&prefix) {
        let state = state.clone();
        let route_name = crate::server::metrics::normalize_route_template(&path);
        let handler = any(move |mut request: Request| {
            let state = state.clone();
            let route_name = route_name.clone();
            async move {
                if request
                    .extensions()
                    .get::<mimir_frontend::transport::RouteName>()
                    .is_none()
                {
                    request
                        .extensions_mut()
                        .insert(mimir_frontend::transport::RouteName(route_name));
                }
                serve_http(state, request).await
            }
        });
        let method_router: MethodRouter = match methods {
            QueryMethods::Get => on(MethodFilter::GET, handler),
            QueryMethods::GetPost => on(MethodFilter::GET.or(MethodFilter::POST), handler),
            QueryMethods::GetPostDelete => on(
                MethodFilter::GET
                    .or(MethodFilter::POST)
                    .or(MethodFilter::DELETE),
                handler,
            ),
            QueryMethods::Post => on(MethodFilter::POST, handler),
        };
        router = router.route(&path, method_router);
    }
    let gzip = crate::server::gzip::GzipConfig {
        level: gzip_level,
        cost_attribution_path: None,
    };
    router
        .route(
            &format!("{prefix}/api/v1/status/buildinfo"),
            axum::routing::get(move || {
                let mimir_config = mimir_config.clone();
                async move { crate::http::buildinfo_response(&mimir_config) }
            }),
        )
        .route_layer(axum::middleware::from_fn_with_state(
            gzip,
            crate::server::gzip::gzip_handler,
        ))
}

#[derive(Clone, Copy)]
enum QueryMethods {
    Get,
    GetPost,
    GetPostDelete,
    Post,
}

fn query_paths(prefix: &str) -> Vec<(String, QueryMethods)> {
    let mut out = vec![
        (format!("{prefix}/api/v1/read"), QueryMethods::Post),
        (format!("{prefix}/api/v1/query"), QueryMethods::GetPost),
        (
            format!("{prefix}/api/v1/query_range"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/query_exemplars"),
            QueryMethods::GetPost,
        ),
        (format!("{prefix}/api/v1/labels"), QueryMethods::GetPost),
        (
            format!("{prefix}/api/v1/label/:name/values"),
            QueryMethods::Get,
        ),
        (
            format!("{prefix}/api/v1/series"),
            QueryMethods::GetPostDelete,
        ),
        (format!("{prefix}/api/v1/metadata"), QueryMethods::Get),
        (
            format!("{prefix}/api/v1/cardinality/label_names"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/cardinality/label_values"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/cardinality/active_series"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/cardinality/active_native_histogram_metrics"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/format_query"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/search/metric_names"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/search/label_names"),
            QueryMethods::GetPost,
        ),
        (
            format!("{prefix}/api/v1/search/label_values"),
            QueryMethods::GetPost,
        ),
    ];
    out.shrink_to_fit();
    out
}

async fn serve_http(state: FrontendHttpState, request: Request) -> AxumResponse {
    let effective_tenants = match authorize(&state, request.headers()) {
        Ok(tenants) => tenants,
        Err(response) => return response,
    };
    let handler = Arc::clone(&state.handler);
    let (parts, body) = request.into_parts();
    let body = match axum::body::to_bytes(body, state.max_body_size).await {
        Ok(body) => body.to_vec(),
        Err(err) => {
            let status = if err.to_string().contains("length limit") {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return AxumResponse::builder()
                .status(status)
                .header(
                    axum::http::header::CONTENT_TYPE,
                    "text/plain; charset=utf-8",
                )
                .body(Body::from(if status == StatusCode::PAYLOAD_TOO_LARGE {
                    "http: request body too large".to_string()
                } else {
                    err.to_string()
                }))
                .unwrap_or_else(|_| AxumResponse::new(Body::from("bad request")));
        }
    };
    let mut request = http::Request::builder()
        .method(parts.method)
        .uri(parts.uri)
        .body(body)
        .unwrap_or_else(|_| http::Request::new(Vec::new()));
    *request.headers_mut() = parts.headers;
    *request.extensions_mut() = parts.extensions;
    if !state.auth_required {
        let normalized_org = tenant::join_tenant_ids(&effective_tenants);
        if let Ok(value) = axum::http::HeaderValue::from_str(&normalized_org) {
            request
                .headers_mut()
                .insert(tenant::ORG_ID_HEADER_NAME, value);
        }
        request
            .extensions_mut()
            .insert(mimir_frontend::transport::TenantIds(effective_tenants));
    }
    if state.lbac_enabled {
        let mut extensions = std::mem::take(request.extensions_mut());
        if let Err(err) =
            extract_policy_to_extensions(request.headers(), request.uri().path(), &mut extensions)
        {
            *request.extensions_mut() = extensions;
            request
                .extensions_mut()
                .insert(mimir_frontend::transport::LbacError(err));
        } else {
            *request.extensions_mut() = extensions;
        }
    }
    let response = match serve_cancellable(handler, request).await {
        Ok(response) => response,
        Err(err) => {
            let mut response = http::Response::new(format!("{err}\n").into_bytes());
            *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            response
        }
    };
    let (parts, body) = response.into_parts();
    let mut out = AxumResponse::new(Body::from(body));
    *out.status_mut() = parts.status;
    *out.headers_mut() = parts.headers;
    let has_vary_accept_encoding = out.headers().get_all(header::VARY).iter().any(|v| {
        v.to_str()
            .is_ok_and(|s| s.eq_ignore_ascii_case("Accept-Encoding"))
    });
    if !has_vary_accept_encoding {
        out.headers_mut().append(
            header::VARY,
            header::HeaderValue::from_static("Accept-Encoding"),
        );
    }
    out
}

/// Cancels the request's token when dropped before [`CancelOnDrop::disarm`], i.e. when the
/// HTTP request future is dropped because the client went away (Go request context).
struct CancelOnDrop(Option<Cancellation>);

impl CancelOnDrop {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancellation) = self.0.take() {
            cancellation.cancel(CONTEXT_CANCELED);
        }
    }
}

/// Runs the synchronous handler off the async workers, bound to a cancellation token that
/// fires when this future is dropped.
async fn serve_cancellable(
    handler: Arc<Handler>,
    mut request: http::Request<Vec<u8>>,
) -> std::result::Result<http::Response<Vec<u8>>, tokio::task::JoinError> {
    let cancellation = Cancellation::new();
    request.extensions_mut().insert(cancellation.clone());
    let guard = CancelOnDrop(Some(cancellation));
    let response = tokio::task::spawn_blocking(move || handler.serve_http(request)).await;
    guard.disarm();
    response
}

fn plain_text_error(status: StatusCode, message: &str) -> AxumResponse {
    let mut response = AxumResponse::new(Body::from(format!("{message}\n")));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    response
}

fn authorize(
    state: &FrontendHttpState,
    headers: &axum::http::HeaderMap,
) -> Result<Vec<String>, AxumResponse> {
    let ids = if state.auth_required {
        match tenant::extract_tenant_ids_from_http_headers(headers) {
            Ok(ids) => ids,
            Err(err) => return Err(plain_text_error(StatusCode::UNAUTHORIZED, &err.to_string())),
        }
    } else {
        match tenant::parse_tenant_ids(&state.no_auth_tenant) {
            Ok(ids) => ids,
            Err(err) => return Err(plain_text_error(StatusCode::UNAUTHORIZED, &err.to_string())),
        }
    };
    let num_ids = ids.len();
    if !state.tenant_federation_enabled && num_ids > 1 {
        return Err(plain_text_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!("too many tenant IDs present in the request. max: 1 actual: {num_ids}"),
        ));
    }
    if state.tenant_federation_enabled
        && state.tenant_federation_max_tenants > 0
        && num_ids as i64 > state.tenant_federation_max_tenants
    {
        return Err(plain_text_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            &format!(
                "too many tenant IDs present in the request. max: {} actual: {num_ids}",
                state.tenant_federation_max_tenants
            ),
        ));
    }
    Ok(ids)
}

pub(crate) fn add_grpc_services(
    module: &QueryFrontendModule,
    routes: tonic::service::Routes,
) -> tonic::service::Routes {
    // The server-wide gRPC layer enforces -server.grpc-max-{recv,send}-msg-size-bytes with
    // grpc-go's errors, so tonic must not apply its own 4 MiB default on top (QueryResult and
    // QueryResultStream both carry whole querier results).
    routes.add_service(
        FrontendForQuerierServer::from_arc(Arc::new(FrontendForQuerierAdapter {
            frontend: Arc::clone(&module.frontend),
        }))
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX),
    )
}

struct FrontendForQuerierAdapter {
    frontend: Arc<Frontend>,
}

fn grpc_context(metadata: &tonic::metadata::MetadataMap) -> Result<RequestContext, tonic::Status> {
    let tenants = tenant::extract_tenant_ids_from_grpc_metadata(metadata)
        .map_err(|err| tonic::Status::unauthenticated(err.to_string()))?;
    Ok(context_with_user(
        &RequestContext::background(),
        &tenants.join("|"),
    ))
}

fn frontend_status(err: mimir_frontend::v2::FrontendError) -> tonic::Status {
    match err {
        mimir_frontend::v2::FrontendError::Message(message)
            if message.contains("not found, cancelled or response already received") =>
        {
            tonic::Status::failed_precondition(message)
        }
        mimir_frontend::v2::FrontendError::Api(api) => {
            let message = api.message;
            match api.error_type {
                mimir_frontend::v2::ApiErrorKind::BadData => {
                    tonic::Status::invalid_argument(message)
                }
                mimir_frontend::v2::ApiErrorKind::NotFound => tonic::Status::not_found(message),
                mimir_frontend::v2::ApiErrorKind::Unavailable => {
                    tonic::Status::unavailable(message)
                }
                _ => tonic::Status::internal(message),
            }
        }
        other => tonic::Status::internal(other.to_string()),
    }
}

#[async_trait::async_trait]
impl FrontendForQuerier for FrontendForQuerierAdapter {
    async fn query_result(
        &self,
        request: tonic::Request<QueryResultRequest>,
    ) -> std::result::Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let ctx = grpc_context(request.metadata())?;
        self.frontend
            .query_result(&ctx, request.into_inner())
            .map(|_| tonic::Response::new(QueryResultResponse {}))
            .map_err(frontend_status)
    }

    async fn query_result_stream(
        &self,
        request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> std::result::Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let ctx = grpc_context(request.metadata())?;
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|err| {
                tonic::Status::internal(format!(
                    "failed to receive query result stream message: {err}"
                ))
            })?
            .ok_or_else(|| tonic::Status::internal("received EOF at start of stream"))?;
        let req = self
            .frontend
            .receive_first_stream_message(&ctx, Some(first.clone()))
            .await
            .map_err(frontend_status)?;
        let is_http = matches!(first.data, Some(Data::Metadata(_)));
        let mapped = stream.map(|message| {
            message.map_err(|status| {
                mimir_frontend::v2::FrontendError::message(format!(
                    "failed to receive query result stream message: {status}"
                ))
            })
        });
        let messages = Box::pin(mapped);
        if is_http {
            self.frontend
                .receive_result_for_http_request_async(&req, first, messages)
                .await
                .map_err(frontend_status)?;
        } else {
            self.frontend
                .receive_result_for_protobuf_request_async(&req, first, messages)
                .await
                .map_err(frontend_status)?;
        }
        Ok(tonic::Response::new(QueryResultResponse {}))
    }
}

#[allow(dead_code)]
fn _types(_: State, _: ServiceContext) {}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body as AxumBody;
    use tower::ServiceExt;

    fn cfg_from_args(args: &[&str]) -> MimirConfig {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let outcome = crate::cli::parse_cli_for_run("mimir", &args);
        outcome
            .config
            .unwrap_or_else(|| panic!("{}", outcome.stderr))
    }

    #[test]
    fn subquery_spin_off_flags_reach_middleware_config() {
        let c = combined_config(&cfg_from_args(&["-target=query-frontend"])).unwrap();
        assert!(!c.query_middleware.subquery_spin_off_simple_subqueries);
        assert!(
            !c.query_middleware
                .subquery_spin_off_with_excess_downstream_queries
        );
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.subquery-spin-off-simple-subqueries=true",
            "-query-frontend.subquery-spin-off-with-excess-downstream-queries=true",
        ]);
        let c = combined_config(&cfg).unwrap();
        assert!(c.query_middleware.subquery_spin_off_simple_subqueries);
        assert!(
            c.query_middleware
                .subquery_spin_off_with_excess_downstream_queries
        );
    }

    #[test]
    fn frontend_ring_discovery_does_not_synthesize_scheduler_address() {
        let cfg = cfg_from_args(&[
            "-target=all",
            "-query-scheduler.service-discovery-mode=ring",
            "-query-frontend.instance-addr=10.0.0.1",
        ]);
        let c = frontend_config(&cfg).unwrap();
        assert!(c.scheduler_address.is_empty());
        assert!(c.is_scheduler_configured());
        c.validate().unwrap();

        let cfg = cfg_from_args(&[
            "-target=all",
            "-server.grpc-listen-port=9123",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.instance-port=7777",
        ]);
        let c = frontend_config(&cfg).unwrap();
        assert_eq!(c.scheduler_address, "127.0.0.1:9123");
    }

    #[test]
    fn frontend_instance_interface_names_are_used_for_address() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.instance-interface-names=lo",
        ]);
        let c = frontend_config(&cfg).unwrap();
        assert!(c.inf_names.ends_with(&["lo".to_string()]));
        assert_eq!(c.addr, "10.0.0.1");

        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(b"frontend:\n  instance_interface_names: [lo]\n", false)
            .unwrap();
        let err = frontend_config(&cfg).unwrap_err().to_string();
        assert!(err.ends_with("interfaces [lo]"), "{err}");

        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(
            b"frontend:\n  instance_interface_names: [does-not-exist0]\n",
            false,
        )
        .unwrap();
        let err = frontend_config(&cfg).unwrap_err().to_string();
        assert!(err.contains("failed to get frontend address"), "{err}");
    }

    #[test]
    fn frontend_headers_and_results_cache_config_are_loaded() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.extra-propagated-headers=X-Demo-Trace,X-Other",
            "-query-frontend.log-query-request-headers=X-Request-Tag",
            "-query-frontend.cache-results=true",
            "-query-frontend.results-cache.backend=memcached",
            "-query-frontend.results-cache.memcached.addresses=dns+memcached:11211,m2:11211",
            "-query-frontend.results-cache.memcached.timeout=450ms",
            "-query-frontend.results-cache.compression=snappy",
            "-query-frontend.cardinality-estimation-cache.backend=memcached",
            "-query-frontend.cardinality-estimation-cache.memcached.addresses=card:11211",
        ]);
        let combined = combined_config(&cfg).unwrap();
        assert_eq!(
            combined.query_middleware.extra_propagate_headers,
            vec!["X-Demo-Trace", "X-Other"]
        );
        assert_eq!(
            combined.handler.log_query_request_headers,
            vec!["X-Request-Tag"]
        );
        assert_eq!(combined.query_middleware.results_cache.backend, "memcached");
        assert_eq!(
            combined.query_middleware.results_cache.memcached_addresses,
            vec!["dns+memcached:11211", "m2:11211"]
        );
        assert_eq!(
            combined.query_middleware.results_cache.compression,
            "snappy"
        );
        assert_eq!(
            combined
                .query_middleware
                .cardinality_estimation_cache
                .memcached_addresses,
            vec!["card:11211"]
        );
        let caches = frontend_cache_configs(&cfg).unwrap();
        assert_eq!(caches.results.memcached.timeout, Duration::from_millis(450));
        assert_eq!(caches.cardinality.backend, "memcached");
    }

    #[test]
    fn frontend_results_cache_requires_a_client_when_caching_is_enabled() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.cache-results=true",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let caches = frontend_cache_configs(&cfg).unwrap();
        let err = build_results_cache(
            &combined.query_middleware,
            &caches,
            Arc::new(TestLogger),
            &Registry::new(),
        )
        .err()
        .unwrap()
        .to_string();
        assert_eq!(
            err,
            "unsupported cache backend: \"\", supported values: [memcached]"
        );

        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let caches = frontend_cache_configs(&cfg).unwrap();
        assert!(build_results_cache(
            &combined.query_middleware,
            &caches,
            Arc::new(TestLogger),
            &Registry::new(),
        )
        .unwrap()
        .is_none());
    }

    #[tokio::test]
    async fn frontend_results_cache_opens_configured_memcached_client() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.cache-results=true",
            "-query-frontend.results-cache.backend=memcached",
            "-query-frontend.results-cache.memcached.addresses=127.0.0.1:11211",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let caches = frontend_cache_configs(&cfg).unwrap();
        match build_results_cache(
            &combined.query_middleware,
            &caches,
            Arc::new(TestLogger),
            &Registry::new(),
        ) {
            Ok(Some(_)) => {}
            Ok(None) => panic!("configured results cache was not opened"),
            Err(err) => assert!(
                err.to_string()
                    .starts_with("query-frontend results cache: "),
                "{err}"
            ),
        }
    }

    #[tokio::test]
    async fn frontend_cache_client_metrics_are_prefixed_with_thanos() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.cache-results=true",
            "-query-frontend.results-cache.backend=memcached",
            "-query-frontend.results-cache.memcached.addresses=127.0.0.1:11211",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let caches = frontend_cache_configs(&cfg).unwrap();
        let registry = Registry::new();
        let thanos = new_thanos_cache_registry("query-frontend").unwrap();
        let cache = build_results_cache(
            &combined.query_middleware,
            &caches,
            Arc::new(TestLogger),
            &thanos,
        )
        .unwrap();
        assert!(cache.is_some());
        register_thanos_cache_registry(&registry, thanos).unwrap();
        let names: Vec<String> = registry
            .gather()
            .iter()
            .map(|family| family.get_name().to_string())
            .collect();
        assert!(
            names
                .iter()
                .any(|name| name == "thanos_cache_requests_total"),
            "{names:?}"
        );
        assert!(
            names.iter().all(|name| name.starts_with("thanos_")),
            "{names:?}"
        );
        let requests = registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "thanos_cache_requests_total")
            .unwrap();
        assert!(requests.get_metric().iter().any(|metric| {
            let has = |name: &str, value: &str| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == name && label.get_value() == value)
            };
            has("name", "frontend-cache") && has("component", "query-frontend")
        }));
    }

    #[test]
    fn frontend_request_context_bridges_root_query_id_stats_and_deadline() {
        let mut request = http::Request::new(Vec::new());
        request
            .headers_mut()
            .insert("X-Scope-OrgID", "tenant-1".parse().unwrap());
        request
            .extensions_mut()
            .insert(mimir_frontend::transport::RootQueryId(
                "root-123".to_string(),
            ));
        request
            .extensions_mut()
            .insert(mimir_proto::statspb::SafeStats::default());
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        request.extensions_mut().insert(
            mimir_frontend::transport::handler::ActiveSeriesWriteDeadline {
                deadline,
                timeout: Duration::from_secs(30),
            },
        );
        let ctx = request_context(&request).unwrap();
        assert_eq!(ctx.root_query_id(), "root-123");
        assert!(ctx.stats().is_some());
        assert_eq!(
            mimir_frontend::v2::frontend::extract_tenant_ids(&ctx).unwrap(),
            vec!["tenant-1"]
        );
    }

    #[test]
    fn frontend_cluster_validation_round_tripper() {
        let registry = Registry::new();
        let cv =
            ClusterValidation::new("blue".to_string(), &registry, Arc::new(TestLogger)).unwrap();
        let mut req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/query".to_string(),
            headers: vec![Header {
                key: "X-Cluster".to_string(),
                values: vec!["red".to_string()],
            }],
            body: Default::default(),
        };
        cv.put_into_request(&mut req);
        let cluster: Vec<_> = req
            .headers
            .iter()
            .filter(|h| h.key == "X-Cluster")
            .collect();
        assert_eq!(cluster.len(), 1);
        assert_eq!(cluster[0].values, vec!["blue"]);

        let ok = http::Response::new(b"{}".to_vec());
        assert!(cv.check_response(&ok).is_ok());

        let mut rejected = http::Response::new(
            br#"{"cluster_validation_error_message":"rejected request with wrong cluster validation label blue","route":"api_v1_query"}"#.to_vec(),
        );
        *rejected.status_mut() = StatusCode::NETWORK_AUTHENTICATION_REQUIRED;
        rejected
            .headers_mut()
            .insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
        let err = cv.check_response(&rejected).unwrap_err().to_string();
        assert!(err.contains("request rejected by the server: rejected request with wrong cluster validation label"), "{err}");
        let families = registry.gather();
        let fam = families
            .iter()
            .find(|f| {
                f.get_name() == "cortex_client_invalid_cluster_validation_label_requests_total"
            })
            .unwrap();
        assert_eq!(fam.get_metric()[0].get_counter().get_value(), 1.0);
    }

    struct TestLogger;

    impl Logger for TestLogger {
        fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
    }

    fn test_handler() -> Arc<Handler> {
        let round_tripper: Arc<dyn TransportRoundTripper> =
            Arc::new(|_request: http::Request<Vec<u8>>| {
                Ok(HandlerResponse::new(StatusCode::OK, b"{}".to_vec()))
            });
        Arc::new(Handler::new(
            mimir_frontend::transport::HandlerConfig::default(),
            round_tripper,
            Arc::new(TestLogger),
            None,
        ))
    }

    fn test_router(lbac_enabled: bool) -> Router {
        frontend_router(
            test_handler(),
            false,
            "anonymous".to_string(),
            lbac_enabled,
            32,
            "/prometheus",
            Arc::new(MimirConfig::default()),
        )
    }

    fn test_frontend_state() -> FrontendHttpState {
        FrontendHttpState {
            handler: test_handler(),
            auth_required: false,
            no_auth_tenant: "no-auth".to_string(),
            lbac_enabled: false,
            max_body_size: 1024,
            tenant_federation_enabled: false,
            tenant_federation_max_tenants: 0,
        }
    }

    #[tokio::test]
    async fn frontend_router_matches_upstream_paths_and_methods() {
        let router = test_router(false);
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/label/__name__/values")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(response.status(), StatusCode::NOT_FOUND);

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/prometheus/api/v1/label/__name__/values")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/query")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/status/buildinfo")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(String::from_utf8_lossy(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
        )
        .contains("Grafana Mimir"));

        let response = router
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/prometheus/api/v1/query")
                    .header("content-type", "application/x-www-form-urlencoded")
                    .body(AxumBody::from(
                        "query=up&start=0&end=1&step=1&padding=xxxxxxxx",
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    fn gather_family(registry: &Registry, name: &str) -> Option<prometheus::proto::MetricFamily> {
        registry.gather().into_iter().find(|f| f.get_name() == name)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn frontend_request_metrics_are_shared_and_tracked_once() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.enable-remote-execution=false",
            "-query-frontend.use-mimir-query-engine-for-sharding=false",
            "-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=false",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let registry = Registry::new();
        let metrics = Arc::new(QueryMiddlewareMetrics::new(&registry));
        let overrides = Overrides::new(cfg.limits.clone());
        let tripperware = build_tripperware(
            &cfg,
            &combined,
            Arc::new(FrontendLimitsWrapper {
                overrides: overrides.clone(),
            }),
            &overrides,
            Arc::new(TestLogger),
            &registry,
            false,
            TripperwareHooks {
                request_metrics: Arc::clone(&metrics),
                offsets_reader: None,
                engine_registry: Registry::new(),
                frontend: None,
                querier_ring: None,
            },
        )
        .unwrap()
        .unwrap();
        let downstream: Arc<dyn QueryRoundTripper> = Arc::new(|_: &http::Request<Vec<u8>>| {
            Ok(http::Response::builder()
                .header(header::CONTENT_TYPE, "application/json")
                .body(
                    br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#.to_vec(),
                )
                .unwrap())
        });
        let service = mimir_common::services::idle_service(None, None);
        service
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        service.await_running().await.unwrap();
        let slot: Arc<std::sync::OnceLock<Arc<dyn Service>>> = Arc::new(std::sync::OnceLock::new());
        let _ = slot.set(service);
        let gated = GatedRoundTripper {
            inner: tripperware(downstream),
            service: slot,
            frontend_stopped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            timeout: Duration::ZERO,
            metrics: Arc::clone(&metrics),
        };
        let response = tokio::task::spawn_blocking(move || {
            let request = http::Request::builder()
                .uri("/prometheus/api/v1/query?query=foo%7Bbar%3D~%22a.%2A%22%7D&time=10")
                .header("X-Scope-OrgID", "tenant-1")
                .body(Vec::new())
                .unwrap();
            gated.round_trip(&request)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let expression_bytes =
            gather_family(&registry, "cortex_query_frontend_queries_expression_bytes").unwrap();
        assert_eq!(
            expression_bytes.get_metric()[0]
                .get_histogram()
                .get_sample_count(),
            1
        );
        let regexp =
            gather_family(&registry, "cortex_query_frontend_regexp_matchers_total").unwrap();
        assert_eq!(regexp.get_metric()[0].get_counter().get_value(), 1.0);
        let queries = gather_family(&registry, "cortex_query_frontend_queries_total").unwrap();
        assert_eq!(queries.get_metric()[0].get_counter().get_value(), 1.0);
        assert!(gather_family(&registry, "cortex_frontend_query_range_duration_seconds").is_some());
    }

    #[test]
    fn frontend_tripperware_registers_rejection_metrics() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.instance-addr=10.0.0.1",
            "-query-frontend.enable-remote-execution=false",
            "-query-frontend.use-mimir-query-engine-for-sharding=false",
            "-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=false",
        ]);
        let combined = combined_config(&cfg).unwrap();
        let registry = Registry::new();
        let overrides = Overrides::new(cfg.limits.clone());
        build_tripperware(
            &cfg,
            &combined,
            Arc::new(FrontendLimitsWrapper {
                overrides: overrides.clone(),
            }),
            &overrides,
            Arc::new(TestLogger),
            &registry,
            false,
            TripperwareHooks {
                request_metrics: Arc::new(QueryMiddlewareMetrics::new(&registry)),
                offsets_reader: None,
                engine_registry: Registry::new(),
                frontend: None,
                querier_ring: None,
            },
        )
        .unwrap();
        for (name, labels) in [
            (
                "cortex_query_frontend_rejected_requests_total",
                vec!["user"],
            ),
            (
                "cortex_query_frontend_rejected_queries_total",
                vec!["user", "reason"],
            ),
        ] {
            let help = if name.ends_with("requests_total") {
                "Number of HTTP requests that were rejected by the cluster administrator."
            } else {
                "Number of queries that were rejected by the cluster administrator."
            };
            let counter =
                prometheus::IntCounterVec::new(prometheus::Opts::new(name, help), &labels).unwrap();
            assert!(
                matches!(
                    registry.register(Box::new(counter)),
                    Err(prometheus::Error::AlreadyReg)
                ),
                "{name} not registered"
            );
        }
    }

    #[test]
    fn frontend_engine_registers_go_families_and_follows_query_engine() {
        let cfg = MimirConfig::default();
        let mut combined = combined_config(&cfg).unwrap();
        combined.query_middleware.enable_remote_execution = false;
        let limits = Arc::new(FrontendLimitsWrapper {
            overrides: Overrides::new(cfg.limits.clone()),
        });
        let registry = Registry::new();
        let mimir = query_frontend_engine(
            &combined,
            &registry,
            &registry,
            Arc::clone(&limits),
            None,
            None,
            false,
        )
        .unwrap()
        .memory_tracker_factory;
        let tracker = mimir.new_memory_consumption_tracker(1024, "up", None);
        assert_eq!(tracker.max_estimated_memory_consumption_bytes(), 1024);
        drop(tracker);
        let names: std::collections::BTreeSet<String> = registry
            .gather()
            .iter()
            .map(|mf| mf.get_name().to_string())
            .collect();
        for name in [
            "cortex_querier_inflight_query_max_estimated_memory_consumption_limit_bytes",
            "cortex_querier_queries_rejected_total",
            "cortex_distributor_query_ingester_chunks_total",
            "prometheus_engine_queries",
            "cortex_mimir_query_engine_supported_queries_total",
            "cortex_mimir_query_engine_estimated_query_peak_memory_consumption",
            "cortex_mimir_query_engine_reduce_matchers_attempted_total",
            "cortex_mimir_query_engine_cardinality_estimation_lookups_total",
            "cortex_frontend_query_sharding_rewrites_attempted_total",
            "cortex_frontend_subquery_spinoff_attempts_total",
            "cortex_frontend_query_result_cache_attempted_total",
            "cortex_frontend_split_queries_total",
        ] {
            assert!(names.contains(name), "missing {name}: {names:?}");
        }
        assert!(!names.contains("cortex_querier_labels_deduplicator_processed_total"));

        combined.query_engine = mimir_frontend::PROMETHEUS_ENGINE.to_string();
        let registry = Registry::new();
        let prometheus = query_frontend_engine(
            &combined,
            &registry,
            &registry,
            Arc::clone(&limits),
            None,
            None,
            false,
        )
        .unwrap()
        .memory_tracker_factory;
        assert_eq!(
            prometheus
                .new_memory_consumption_tracker(1024, "up", None)
                .max_estimated_memory_consumption_bytes(),
            0
        );
        let names: std::collections::BTreeSet<String> = registry
            .gather()
            .iter()
            .map(|mf| mf.get_name().to_string())
            .collect();
        assert!(names.contains("prometheus_engine_queries"));
        assert!(
            !names.contains("cortex_mimir_query_engine_estimated_query_peak_memory_consumption")
        );
        assert!(!names.contains("cortex_querier_queries_rejected_total"));

        combined.query_engine = "bogus".to_string();
        let registry = Registry::new();
        assert!(
            query_frontend_engine(&combined, &registry, &registry, limits, None, None, false)
                .is_err()
        );
    }

    #[test]
    fn frontend_engine_reads_mimir_query_engine_options() {
        let mut cfg = MimirConfig::default();
        assert_eq!(
            mimir_query_engine_config(&cfg),
            mimir_frontend::MimirQueryEngineConfig::default()
        );
        cfg.extra_sections.insert(
            "querier".to_string(),
            serde_yaml::from_str(
                "mimir_query_engine:\n  enable_multi_aggregation: false\n  enable_subset_selector_elimination: false\n  cardinality_estimation:\n    bucket_size: 1h\n    ttl: 24h\n    max_buckets_read_per_selector: 12\n    estimate_update_threshold: 0.5\n    use_cryptographic_hash: true\n",
            )
            .unwrap(),
        );
        let parsed = mimir_query_engine_config(&cfg);
        assert!(!parsed.enable_multi_aggregation);
        assert!(!parsed.enable_subset_selector_elimination);
        assert!(parsed.enable_common_subexpression_elimination);
        assert_eq!(
            parsed.cardinality_estimation,
            mimir_frontend::CardinalityEstimationFlags {
                bucket_size: Duration::from_secs(3600),
                ttl: Duration::from_secs(24 * 3600),
                max_buckets_read_per_selector: 12,
                estimate_update_threshold: 0.5,
                use_cryptographic_hash: true,
            }
        );
    }

    // Go createQueryFrontendQueryPlanner / initQueryFrontendTripperware: cardinality-based sharding
    // inside MQE uses the cardinality cache estimator and the cardinality-storing post-processor.
    #[test]
    fn frontend_engine_supports_cardinality_based_sharding_inside_mqe() {
        let cfg = MimirConfig::default();
        let mut combined = combined_config(&cfg).unwrap();
        combined.query_middleware.enable_remote_execution = false;
        combined.query_middleware.target_series_per_shard = 1000;
        combined
            .query_middleware
            .use_mqe_for_splitting_and_caching_results = true;
        let limits = Arc::new(FrontendLimitsWrapper {
            overrides: Overrides::new(cfg.limits.clone()),
        });
        let cache: Arc<dyn Cache> = Arc::new(mimir_frontend::mimir_cache::mock::MockCache::new());
        let registry = Registry::new();
        let engine = query_frontend_engine(
            &combined,
            &registry,
            &registry,
            Arc::clone(&limits),
            None,
            Some(cache),
            false,
        )
        .unwrap()
        .engine
        .unwrap();
        assert_eq!(engine.options().query_post_processors.0.len(), 1);

        let registry = Registry::new();
        let err = query_frontend_engine(&combined, &registry, &registry, limits, None, None, false)
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("cardinality estimation cache"),
            "{err}"
        );
    }

    #[test]
    fn frontend_query_details_expose_shared_querier_stats() {
        let mut request = http::Request::new(Vec::new());
        request
            .headers_mut()
            .insert("X-Scope-OrgID", "tenant-1".parse().unwrap());
        let details =
            mimir_frontend::querymiddleware::querydetails::context_with_empty_details(&mut request);
        let ctx = request_context(&request).unwrap();
        ctx.stats().unwrap().add_fetched_series(7);
        assert_eq!(
            details.read().unwrap().querier_stats.load_fetched_series(),
            7
        );
    }

    #[test]
    fn cancel_on_drop_cancels_unless_disarmed() {
        let cancellation = Cancellation::new();
        CancelOnDrop(Some(cancellation.clone())).disarm();
        assert!(!cancellation.is_cancelled());
        drop(CancelOnDrop(Some(cancellation.clone())));
        assert_eq!(cancellation.cause().as_deref(), Some(CONTEXT_CANCELED));
    }

    #[tokio::test]
    async fn cancellation_token_wakes_waiters() {
        let cancellation = Cancellation::new();
        let waiter = tokio::spawn({
            let cancellation = cancellation.clone();
            async move { cancellation.cancelled().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        cancellation.cancel(CONTEXT_CANCELED);
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap();
    }

    fn blocking_handler(
        started: std::sync::mpsc::Sender<Cancellation>,
        done: std::sync::mpsc::Sender<Option<String>>,
    ) -> Arc<Handler> {
        let started = std::sync::Mutex::new(started);
        let done = std::sync::Mutex::new(done);
        let round_tripper: Arc<dyn TransportRoundTripper> =
            Arc::new(move |request: http::Request<Vec<u8>>| {
                let cancellation = request
                    .extensions()
                    .get::<Cancellation>()
                    .cloned()
                    .expect("cancellation token on the round-trip request");
                let _ = started.lock().unwrap().send(cancellation.clone());
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                if request.uri().path().ends_with("/query") {
                    while !cancellation.is_cancelled() && std::time::Instant::now() < deadline {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                let _ = done.lock().unwrap().send(cancellation.cause());
                Ok(HandlerResponse::new(StatusCode::OK, b"{}".to_vec()))
            });
        Arc::new(Handler::new(
            mimir_frontend::transport::HandlerConfig::default(),
            round_tripper,
            Arc::new(TestLogger),
            None,
        ))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn frontend_http_request_drop_cancels_in_flight_round_trip() {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let state = FrontendHttpState {
            handler: blocking_handler(started_tx, done_tx),
            ..test_frontend_state()
        };

        let task = tokio::spawn(serve_http(
            state.clone(),
            Request::builder()
                .uri("/prometheus/api/v1/query?query=up")
                .body(AxumBody::empty())
                .unwrap(),
        ));
        let started_rx = tokio::task::spawn_blocking(move || {
            let token = started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            (started_rx, token)
        })
        .await
        .unwrap();
        assert!(!started_rx.1.is_cancelled());
        task.abort();
        let (done_rx, cause) = tokio::task::spawn_blocking(move || {
            let cause = done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            (done_rx, cause)
        })
        .await
        .unwrap();
        assert_eq!(cause.as_deref(), Some(CONTEXT_CANCELED));

        let response = serve_http(
            state,
            Request::builder()
                .uri("/prometheus/api/v1/labels")
                .body(AxumBody::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let token = started_rx.0.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(1)).unwrap(), None);
        assert!(!token.is_cancelled());
    }

    #[test]
    fn no_auth_mode_injects_no_auth_tenant_and_never_401s() {
        let state = test_frontend_state();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "x-scope-orgid",
            axum::http::HeaderValue::from_static("spoofed"),
        );
        assert!(authorize(&state, &headers).is_ok());

        let mut request = http::Request::new(Vec::new());
        *request.headers_mut() = headers;
        request.headers_mut().insert(
            tenant::ORG_ID_HEADER_NAME,
            axum::http::HeaderValue::from_static("no-auth"),
        );
        request
            .extensions_mut()
            .insert(mimir_frontend::transport::TenantIds(vec![state
                .no_auth_tenant
                .clone()]));
        assert_eq!(
            request_tenants(&request).expect("tenants"),
            vec!["no-auth".to_string()]
        );
    }

    #[test]
    fn frontend_scheduler_ring_forwards_consul_etcd_and_multi_subconfigs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mimir.yaml");
        std::fs::write(
            &path,
            "query_scheduler:
  service_discovery_mode: ring
  ring:
    kvstore:
      store: consul
      prefix: sched/
      consul:
        host: consul.internal:8500
        acl_token: tok-1
      etcd:
        endpoints: [etcd-a:2379]
      multi:
        primary: consul
        secondary: etcd
",
        )
        .unwrap();
        let outcome = crate::cli::parse_cli_for_run(
            "mimir",
            &[
                format!("-config.file={}", path.display()),
                "-target=query-frontend".to_string(),
                "-query-frontend.instance-addr=127.0.0.1".to_string(),
            ],
        );
        let cfg = outcome.config.expect("parse config");
        let fc = frontend_config(&cfg).expect("frontend config");
        let kv = &fc.query_scheduler_discovery.ring.expect("ring").kvstore;
        assert_eq!(kv.store, "consul");
        assert_eq!(kv.prefix, "sched/");
        assert_eq!(kv.consul.host, "consul.internal:8500");
        assert_eq!(kv.consul.acl_token, "tok-1");
        assert_eq!(kv.etcd.endpoints, vec!["etcd-a:2379".to_string()]);
        assert_eq!(kv.multi.primary, "consul");
        assert_eq!(kv.multi.secondary, "etcd");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn gated_round_trip_drains_while_module_stopping_and_fails_fast_once_frontend_stopped() {
        let registry = Registry::new();
        let release = Arc::new(tokio::sync::Notify::new());
        let stop_release = Arc::clone(&release);
        let down: mimir_common::services::StoppingFn = Box::new(move |_| {
            let release = Arc::clone(&stop_release);
            Box::pin(async move {
                release.notified().await;
                Ok(())
            })
        });
        let service = mimir_common::services::idle_service(None, Some(down));
        service
            .start_async(ServiceContext::background())
            .await
            .unwrap();
        service.await_running().await.unwrap();
        service.stop_async();
        while service.state() != State::Stopping {
            tokio::task::yield_now().await;
        }
        let slot: Arc<std::sync::OnceLock<Arc<dyn Service>>> = Arc::new(std::sync::OnceLock::new());
        let service_dyn: Arc<dyn Service> = service.clone();
        let _ = slot.set(service_dyn);
        let frontend_stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let downstream: Arc<dyn QueryRoundTripper> = Arc::new(|_: &http::Request<Vec<u8>>| {
            Ok(http::Response::builder().body(Vec::new()).unwrap())
        });
        let gated = Arc::new(GatedRoundTripper {
            inner: downstream,
            service: slot,
            frontend_stopped: Arc::clone(&frontend_stopped),
            timeout: Duration::from_secs(30),
            metrics: Arc::new(QueryMiddlewareMetrics::new(&registry)),
        });
        let call = |gated: Arc<GatedRoundTripper>| {
            tokio::task::spawn_blocking(move || {
                let request = http::Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .header("X-Scope-OrgID", "tenant-1")
                    .body(Vec::new())
                    .unwrap();
                gated.round_trip(&request)
            })
        };

        assert!(call(Arc::clone(&gated)).await.unwrap().is_ok());

        frontend_stopped.store(true, std::sync::atomic::Ordering::Release);
        let started = std::time::Instant::now();
        let result = call(Arc::clone(&gated)).await.unwrap();
        assert!(result.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        release.notify_waiters();
    }

    #[test]
    fn to_grpc_request_canonicalizes_all_http_headers_uniformly_like_go() {
        let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let req = http::Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/metadata")
            .header("content-type", "application/json")
            .header("accept-encoding", "gzip")
            .header("accept-encoding", "snappy")
            .header("cache-control", "no-store")
            .header("x-scope-orgid", "tenant-1")
            .header("x-read-consistency-offsets", "0:42")
            .header("traceparent", traceparent)
            .header("tracestate", "congo=t61rcWkgMzE")
            .header("baggage", "region=west")
            .header(
                "uber-trace-id",
                "4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7:0:1",
            )
            .body(Vec::new())
            .unwrap();
        let grpc = to_grpc_request(&req);
        let keys: Vec<&str> = grpc.headers.iter().map(|h| h.key.as_str()).collect();
        for expected in [
            "Content-Type",
            "Accept-Encoding",
            "Cache-Control",
            "X-Scope-Orgid",
            "X-Read-Consistency-Offsets",
            "Traceparent",
            "Tracestate",
            "Baggage",
            "Uber-Trace-Id",
        ] {
            assert!(
                keys.contains(&expected),
                "expected canonical HTTP header key {expected}, got {keys:?}"
            );
        }
        assert!(!keys.contains(&"traceparent"));
        assert!(!keys.contains(&"tracestate"));
        assert!(!keys.contains(&"baggage"));
        assert!(!keys.contains(&"uber-trace-id"));

        // Repeated values group under a single canonical key in order.
        let accept_entries: Vec<&Header> = grpc
            .headers
            .iter()
            .filter(|h| h.key == "Accept-Encoding")
            .collect();
        assert_eq!(accept_entries.len(), 1);
        assert_eq!(accept_entries[0].values, vec!["gzip", "snappy"]);
    }

    #[test]
    fn request_context_extracts_trace_and_baggage_from_headers_without_extension() {
        let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let mut req = http::Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/metadata")
            .header("X-Scope-OrgID", "tenant-1")
            .header("traceparent", traceparent)
            .header("tracestate", "congo=t61rcWkgMzE")
            .header("baggage", "region=west")
            .body(Vec::new())
            .unwrap();
        // Isolated enabled propagator set, NO TraceContext extension attached.
        req.extensions_mut()
            .insert(mimir_common::tracing::PropagatorSet::default());

        let ctx = request_context(&req).expect("request_context");
        let prop = ctx
            .propagation_context()
            .expect("header-only fallback must populate propagation context");
        let extracted = mimir_frontend::v2::trace_context_from_propagation(&prop)
            .expect("extracted TraceContext must be present");
        assert_eq!(extracted.to_traceparent(), traceparent);
        assert_eq!(extracted.tracestate.as_deref(), Some("congo=t61rcWkgMzE"));
        assert_eq!(extracted.baggage.as_deref(), Some("region=west"));
    }

    #[test]
    fn request_context_propagates_trace_and_baggage_across_propagator_modes() {
        let active_trace = mimir_common::tracing::TraceContext {
            trace_id: [0xaa; 16],
            span_id: [0xbb; 8],
            sampled: true,
            tracestate: Some("k=v".to_string()),
            baggage: Some("region=west".to_string()),
            jaeger_debug_id: None,
            ..Default::default()
        };
        let go_carrier_get = |headers: &[Header], key: &str| -> Option<String> {
            headers
                .iter()
                .find(|h| h.key == key)
                .and_then(|h| h.values.first())
                .cloned()
        };

        // 1. Default propagators: canonical incoming headers kept + lowercase traceparent/tracestate/baggage/uber-trace-id appended.
        {
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/metadata")
                .header("X-Scope-OrgID", "tenant-1")
                .header(
                    "traceparent",
                    "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01",
                )
                .header(
                    "uber-trace-id",
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1111111111111111:0:1",
                )
                .header("baggage", "region=west")
                .body(Vec::new())
                .unwrap();
            req.extensions_mut().insert(active_trace.clone());
            req.extensions_mut()
                .insert(mimir_common::tracing::PropagatorSet::default());

            let ctx = request_context(&req).expect("request_context");
            let grpc_req = to_grpc_request(&req);
            let mut fe_req = mimir_frontend::v2::FrontendRequest::new(
                1,
                String::new(),
                "tenant-1".to_string(),
                false,
                ctx,
            );
            fe_req.payload = mimir_frontend::v2::FrontendRequestPayload::Http(Arc::new(grpc_req));
            let msg = mimir_frontend::v2::FrontendToSchedulerAdapter
                .frontend_to_scheduler_enqueue_request(&fe_req, "127.0.0.1:9095")
                .unwrap();
            let Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(out)) =
                msg.payload
            else {
                panic!("expected HttpRequest payload");
            };
            assert_eq!(
                go_carrier_get(&out.headers, "Traceparent").as_deref(),
                Some("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01")
            );
            assert_eq!(
                go_carrier_get(&out.headers, "traceparent").as_deref(),
                Some(active_trace.to_traceparent().as_str())
            );
            assert_eq!(
                go_carrier_get(&out.headers, "tracestate").as_deref(),
                Some("k=v")
            );
            assert_eq!(
                go_carrier_get(&out.headers, "baggage").as_deref(),
                Some("region=west")
            );
            assert_eq!(
                go_carrier_get(&out.headers, "uber-trace-id").as_deref(),
                Some(active_trace.to_uber_trace_id().as_str())
            );
        }

        // 2. Jaeger-only mode with ordinary non-debug span and incoming caller Jaeger header.
        {
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/metadata")
                .header("X-Scope-OrgID", "tenant-1")
                .header(
                    "uber-trace-id",
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:1111111111111111:0:1",
                )
                .body(Vec::new())
                .unwrap();
            req.extensions_mut().insert(active_trace.clone());
            req.extensions_mut()
                .insert(mimir_common::tracing::PropagatorSet::from_spec("jaeger"));

            let ctx = request_context(&req).expect("request_context");
            let grpc_req = to_grpc_request(&req);
            let mut fe_req = mimir_frontend::v2::FrontendRequest::new(
                2,
                String::new(),
                "tenant-1".to_string(),
                false,
                ctx,
            );
            fe_req.payload = mimir_frontend::v2::FrontendRequestPayload::Http(Arc::new(grpc_req));
            let msg = mimir_frontend::v2::FrontendToSchedulerAdapter
                .frontend_to_scheduler_enqueue_request(&fe_req, "127.0.0.1:9095")
                .unwrap();
            let Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(out)) =
                msg.payload
            else {
                panic!("expected HttpRequest payload");
            };
            assert_eq!(
                go_carrier_get(&out.headers, "uber-trace-id").as_deref(),
                Some(active_trace.to_uber_trace_id().as_str())
            );
            assert_eq!(go_carrier_get(&out.headers, "traceparent"), None);
            assert_eq!(go_carrier_get(&out.headers, "baggage"), None);
        }

        // 3. None mode: emits NO lowercase carrier headers even with active span.
        {
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/metadata")
                .header("X-Scope-OrgID", "tenant-1")
                .header(
                    "traceparent",
                    "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01",
                )
                .body(Vec::new())
                .unwrap();
            req.extensions_mut().insert(active_trace);
            req.extensions_mut()
                .insert(mimir_common::tracing::PropagatorSet::none());

            let ctx = request_context(&req).expect("request_context");
            let grpc_req = to_grpc_request(&req);
            let mut fe_req = mimir_frontend::v2::FrontendRequest::new(
                3,
                String::new(),
                "tenant-1".to_string(),
                false,
                ctx,
            );
            fe_req.payload = mimir_frontend::v2::FrontendRequestPayload::Http(Arc::new(grpc_req));
            let msg = mimir_frontend::v2::FrontendToSchedulerAdapter
                .frontend_to_scheduler_enqueue_request(&fe_req, "127.0.0.1:9095")
                .unwrap();
            let Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(out)) =
                msg.payload
            else {
                panic!("expected HttpRequest payload");
            };
            assert_eq!(go_carrier_get(&out.headers, "traceparent"), None);
            assert_eq!(go_carrier_get(&out.headers, "tracestate"), None);
            assert_eq!(go_carrier_get(&out.headers, "baggage"), None);
            assert_eq!(go_carrier_get(&out.headers, "uber-trace-id"), None);
            assert_eq!(
                go_carrier_get(&out.headers, "Traceparent").as_deref(),
                Some("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01")
            );
        }
    }

    #[test]
    fn legacy_http_tripperware_preserves_active_span_and_baggage_through_scheduler_enqueue() {
        use mimir_frontend::querymiddleware::limits::MockLimits;
        use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
        use mimir_frontend::querymiddleware::{Codec, Config as QmConfig, RoundTripper};

        let captured: Arc<std::sync::Mutex<Vec<mimir_proto::httpgrpcpb::HttpRequest>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        struct EnqueueCaptureRoundTripper(
            Arc<std::sync::Mutex<Vec<mimir_proto::httpgrpcpb::HttpRequest>>>,
        );
        impl RoundTripper for EnqueueCaptureRoundTripper {
            fn round_trip(
                &self,
                request: &http::Request<Vec<u8>>,
            ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
                let ctx = request_context(request)?;
                let grpc_req = to_grpc_request(request);
                let mut fe_req = mimir_frontend::v2::FrontendRequest::new(
                    42,
                    String::new(),
                    "tenant-1".to_string(),
                    false,
                    ctx,
                );
                fe_req.payload =
                    mimir_frontend::v2::FrontendRequestPayload::Http(Arc::new(grpc_req));
                let msg = mimir_frontend::v2::FrontendToSchedulerAdapter
                    .frontend_to_scheduler_enqueue_request(&fe_req, "127.0.0.1:9095")
                    .map_err(|e| MiddlewareError::internal(e.to_string()))?;
                if let Some(
                    mimir_proto::schedulerpb::frontend_to_scheduler::Payload::HttpRequest(out),
                ) = msg.payload
                {
                    self.0.lock().unwrap().push(out);
                }
                let is_instant = request.uri().path().ends_with("/query");
                let body: &[u8] = if is_instant {
                    br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[100,"1"]}]}}"#
                } else {
                    br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up"},"values":[[100,"1"],[160,"2"]]}]}}"#
                };
                Ok(http::Response::builder()
                    .status(http::StatusCode::OK)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(body.to_vec())
                    .unwrap())
            }
        }

        let tripperware = TripperwareBuilder::new(
            QmConfig::default(),
            Arc::new(MockLimits::default()),
            Codec::default(),
        )
        .build();
        let rt = tripperware(Arc::new(EnqueueCaptureRoundTripper(Arc::clone(&captured))));

        let active_span = mimir_common::tracing::TraceContext {
            trace_id: [0x55; 16],
            span_id: [0x66; 8],
            sampled: true,
            trace_flags: 0x01,
            tracestate: Some("fe=1".to_string()),
            baggage: Some("region=west".to_string()),
            ..Default::default()
        };

        for uri in [
            "/prometheus/api/v1/query?query=up&time=100",
            "/prometheus/api/v1/query_range?query=up&start=100&end=160&step=60",
        ] {
            captured.lock().unwrap().clear();
            let mut req = http::Request::builder()
                .method("GET")
                .uri(uri)
                .header("X-Scope-OrgID", "tenant-1")
                .header(
                    "traceparent",
                    "00-55555555555555555555555555555555-1111111111111111-01",
                )
                .header("baggage", "region=west")
                .body(Vec::new())
                .unwrap();
            req.extensions_mut().insert(active_span.clone());
            req.extensions_mut()
                .insert(mimir_common::tracing::PropagatorSet::default());

            let resp = rt.round_trip(&req).expect("round_trip must succeed");
            assert_eq!(resp.status(), http::StatusCode::OK);

            let enqueued = captured.lock().unwrap();
            assert_eq!(enqueued.len(), 1, "expected 1 ENQUEUE for {uri}");
            let hdrs = &enqueued[0].headers;
            assert_eq!(
                hdrs.iter()
                    .find(|h| h.key == "traceparent")
                    .and_then(|h| h.values.first())
                    .map(String::as_str),
                Some(active_span.to_traceparent().as_str()),
                "legacy HTTP ENQUEUE must carry active frontend span ID for {uri}"
            );
            assert_eq!(
                hdrs.iter()
                    .find(|h| h.key == "tracestate")
                    .and_then(|h| h.values.first())
                    .map(String::as_str),
                Some("fe=1")
            );
            assert_eq!(
                hdrs.iter()
                    .find(|h| h.key == "baggage")
                    .and_then(|h| h.values.first())
                    .map(String::as_str),
                Some("region=west")
            );
            assert_eq!(
                hdrs.iter()
                    .find(|h| h.key == "uber-trace-id")
                    .and_then(|h| h.values.first())
                    .map(String::as_str),
                Some(active_span.to_uber_trace_id().as_str())
            );
        }
    }

    #[test]
    fn production_transport_adapter_omits_encode_time_from_server_timing_for_streamed_metrics() {
        use mimir_common::logging::{LogLevel, Logger};
        use mimir_frontend::querymiddleware::limits::MockLimits;
        use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
        use mimir_frontend::querymiddleware::{Codec, Config as QmConfig, RoundTripper};
        use mimir_frontend::transport::{
            Handler as TransportHandler, HandlerConfig, TenantIds,
            RESPONSE_QUERY_STATS_HEADER_NAME, SERVICE_TIMING_HEADER_NAME,
        };
        use std::collections::BTreeMap;

        struct StaticJsonRoundTripper;
        impl RoundTripper for StaticJsonRoundTripper {
            fn round_trip(
                &self,
                _request: &http::Request<Vec<u8>>,
            ) -> Result<http::Response<Vec<u8>>, MiddlewareError> {
                let body = br#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up"},"values":[[100,"1"],[160,"2"]]}]}}"#;
                Ok(http::Response::builder()
                    .status(http::StatusCode::OK)
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(body.to_vec())
                    .unwrap())
            }
        }

        struct CaptureLogger(Arc<std::sync::Mutex<Vec<BTreeMap<String, String>>>>);
        impl Logger for CaptureLogger {
            fn log(&self, _level: LogLevel, fields: &[(&str, &str)]) {
                let mut map = BTreeMap::new();
                for (k, v) in fields {
                    map.insert((*k).to_string(), (*v).to_string());
                }
                self.0.lock().unwrap().push(map);
            }
        }

        let tripperware = TripperwareBuilder::new(
            QmConfig::default(),
            Arc::new(MockLimits::default()),
            Codec::default(),
        )
        .with_encode_timer(Arc::new(|_| Duration::from_millis(15)))
        .build();
        let rt = tripperware(Arc::new(StaticJsonRoundTripper));
        let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let handler = TransportHandler::new(
            HandlerConfig {
                query_stats_enabled: true,
                ..HandlerConfig::default()
            },
            Arc::new(TransportAdapter { inner: rt }),
            Arc::new(CaptureLogger(Arc::clone(&logs))),
            None,
        );

        let mut req = http::Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/query_range?query=up&start=100&end=160&step=60")
            .header("X-Scope-OrgID", "tenant-1")
            .header(RESPONSE_QUERY_STATS_HEADER_NAME, "true")
            .body(Vec::new())
            .unwrap();
        req.extensions_mut()
            .insert(TenantIds(vec!["tenant-1".to_string()]));

        let resp = handler.serve_http(req);
        assert_eq!(resp.status(), http::StatusCode::OK);
        let server_timing = resp
            .headers()
            .get(SERVICE_TIMING_HEADER_NAME)
            .and_then(|v| v.to_str().ok())
            .expect("Server-Timing header must be present");
        assert!(
            server_timing.contains("response_size_bytes;val=-1"),
            "production TransportAdapter must emit response_size_bytes;val=-1, got: {server_timing}"
        );
        assert!(
            !server_timing.contains("encode_time_seconds"),
            "production TransportAdapter must omit encode_time_seconds, got: {server_timing}"
        );

        let logged = logs.lock().unwrap();
        let stats_log = logged
            .iter()
            .find(|m| m.get("msg").map(String::as_str) == Some("query stats"))
            .expect("expected query stats log line");
        let logged_encode: f64 = stats_log
            .get("encode_time_seconds")
            .expect("query stats log must record encode_time_seconds")
            .parse()
            .expect("float");
        assert!(
            (logged_encode - 0.015).abs() < 1e-9,
            "expected exact 15ms encode_time_seconds, got {logged_encode}"
        );
        let logged_size: usize = stats_log
            .get("response_size_bytes")
            .expect("query stats log must record response_size_bytes")
            .parse()
            .expect("usize");
        assert_eq!(logged_size, resp.body().len());
    }

    #[tokio::test]
    async fn frontend_router_injects_go_compatible_route_names() {
        use tower::ServiceExt;

        let seen_routes: Arc<std::sync::Mutex<Vec<String>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_clone = Arc::clone(&seen_routes);
        let round_tripper: Arc<dyn TransportRoundTripper> =
            Arc::new(move |req: http::Request<Vec<u8>>| {
                let route = req
                    .extensions()
                    .get::<mimir_frontend::transport::RouteName>()
                    .map(|r| r.0.clone())
                    .unwrap_or_default();
                seen_clone.lock().unwrap().push(route);
                Ok(HandlerResponse::new(
                    StatusCode::OK,
                    br#"{"status":"success"}"#.to_vec(),
                ))
            });
        let handler = Arc::new(Handler::new(
            mimir_frontend::transport::HandlerConfig::default(),
            round_tripper,
            Arc::new(TestLogger),
            None,
        ));
        let router = frontend_router(
            handler,
            false,
            "anonymous".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(MimirConfig::default()),
        );

        for (uri, expected) in [
            (
                "/prometheus/api/v1/query?query=up",
                "prometheus_api_v1_query",
            ),
            (
                "/prometheus/api/v1/query_range?query=up&start=0&end=60&step=60",
                "prometheus_api_v1_query_range",
            ),
            (
                "/prometheus/api/v1/label/__name__/values",
                "prometheus_api_v1_label_name_values",
            ),
            ("/prometheus/api/v1/series", "prometheus_api_v1_series"),
            ("/prometheus/api/v1/labels", "prometheus_api_v1_labels"),
        ] {
            let resp = router
                .clone()
                .oneshot(Request::builder().uri(uri).body(AxumBody::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{uri}");
            assert_eq!(seen_routes.lock().unwrap().last().unwrap(), expected);
        }

        // Pre-seeded RouteName from dskit HTTP middleware must be preserved, not overwritten.
        let mut seeded_req = Request::builder()
            .uri("/prometheus/api/v1/query?query=up")
            .body(AxumBody::empty())
            .unwrap();
        seeded_req
            .extensions_mut()
            .insert(mimir_frontend::transport::RouteName(
                "preseeded_middleware_route".to_string(),
            ));
        let resp = router.clone().oneshot(seeded_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            seen_routes.lock().unwrap().last().unwrap(),
            "preseeded_middleware_route"
        );

        // Custom prefix containing a literal colon must turn ':' into '_' (matching dskit MakeLabelValue).
        let custom_router = frontend_router(
            Arc::new(Handler::new(
                mimir_frontend::transport::HandlerConfig::default(),
                {
                    let seen_clone = Arc::clone(&seen_routes);
                    Arc::new(move |req: http::Request<Vec<u8>>| {
                        let route = req
                            .extensions()
                            .get::<mimir_frontend::transport::RouteName>()
                            .map(|r| r.0.clone())
                            .unwrap_or_default();
                        seen_clone.lock().unwrap().push(route);
                        Ok(HandlerResponse::new(
                            StatusCode::OK,
                            br#"{"status":"success"}"#.to_vec(),
                        ))
                    })
                },
                Arc::new(TestLogger),
                None,
            )),
            false,
            "anonymous".to_string(),
            false,
            1024 * 1024,
            "/api:v2",
            Arc::new(MimirConfig::default()),
        );
        for (uri, expected) in [
            ("/api:v2/api/v1/query?query=up", "api_v2_api_v1_query"),
            (
                "/api:v2/api/v1/label/__name__/values",
                "api_v2_api_v1_label_name_values",
            ),
        ] {
            let resp = custom_router
                .clone()
                .oneshot(Request::builder().uri(uri).body(AxumBody::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{uri}");
            assert_eq!(seen_routes.lock().unwrap().last().unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn frontend_router_enforces_tenant_validation_max_tenants_and_vary_header() {
        use axum::body::to_bytes;
        use mimir_frontend::transport::HandlerResponse;

        let make_handler = || {
            let rt: Arc<dyn mimir_frontend::transport::RoundTripper> =
                Arc::new(|_req: http::Request<Vec<u8>>| {
                    let mut resp = HandlerResponse::new(
                        StatusCode::OK,
                        br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#
                            .to_vec(),
                    );
                    resp.headers
                        .append(header::VARY, header::HeaderValue::from_static("Origin"));
                    Ok(resp)
                });
            Arc::new(Handler::new(
                mimir_frontend::transport::HandlerConfig::default(),
                rt,
                Arc::new(TestLogger),
                None,
            ))
        };

        // Federation enabled with max_tenants = 3.
        let cfg_fed = cfg_from_args(&[
            "-target=query-frontend",
            "-tenant-federation.enabled=true",
            "-tenant-federation.max-tenants=3",
        ]);
        let router = frontend_router(
            make_handler(),
            true,
            "anonymous".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_fed.clone()),
        );

        // 4 tenants > max_tenants(3) -> 422 plain text + nosniff + Vary: Accept-Encoding.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .header("X-Scope-OrgID", "tenant-a|tenant-b|tenant-c|tenant-d")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            resp.headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .and_then(|v| v.to_str().ok()),
            Some("nosniff")
        );
        assert!(
            resp.headers()
                .get_all(header::VARY)
                .iter()
                .any(|v| v.to_str().ok() == Some("Accept-Encoding")),
            "expected Vary: Accept-Encoding on 422 response: {:?}",
            resp.headers()
        );
        let body = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            "too many tenant IDs present in the request. max: 3 actual: 4\n"
        );

        // Invalid tenant IDs -> 401 plain text with Go's exact reason.
        for (org_id, expected_body) in [
            (
                "tenant-a|bad tenant",
                "tenant ID 'bad tenant' contains unsupported character ' '\n",
            ),
            ("tenant-a|..", "tenant ID is '.' or '..'\n"),
            (
                "tenant-a|bad/slash",
                "tenant ID 'bad/slash' contains unsupported character '/'\n",
            ),
        ] {
            let resp = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/prometheus/api/v1/query?query=up")
                        .header("X-Scope-OrgID", org_id)
                        .body(AxumBody::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{org_id}");
            assert_eq!(
                resp.headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("text/plain; charset=utf-8")
            );
            assert_eq!(
                resp.headers()
                    .get(header::X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            let body = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
            assert_eq!(String::from_utf8(body.to_vec()).unwrap(), expected_body);
        }

        // Non-UTF-8 byte in second federated tenant must report the invalid byte in that tenant,
        // NOT the '|' federation separator.
        let mut bad_utf8_req = Request::builder()
            .uri("/prometheus/api/v1/query?query=up")
            .body(AxumBody::empty())
            .unwrap();
        bad_utf8_req.headers_mut().insert(
            "X-Scope-OrgID",
            header::HeaderValue::from_bytes(b"tenant-a|\xff").unwrap(),
        );
        let resp = router.clone().oneshot(bad_utf8_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let body = String::from_utf8(
            to_bytes(resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            body, "tenant ID '\u{fffd}' contains unsupported character '\u{ff}'\n",
            "must split on '|' before validating bytes and identify the invalid 0xff byte"
        );

        // Valid 3 tenants (including duplicate raw IDs that normalize to 3) -> 200 OK
        // with BOTH Vary: Origin and Vary: Accept-Encoding (each present once).
        for org_id in [
            "tenant-a|tenant-b|tenant-c",
            "tenant-a|tenant-b|tenant-a|tenant-c",
        ] {
            let ok_resp = router
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/prometheus/api/v1/query?query=up")
                        .header("X-Scope-OrgID", org_id)
                        .body(AxumBody::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(ok_resp.status(), StatusCode::OK, "{org_id}");
            let mut vary_tokens: Vec<String> = ok_resp
                .headers()
                .get_all(header::VARY)
                .iter()
                .filter_map(|v| v.to_str().ok())
                .flat_map(|s| s.split(',').map(|t| t.trim().to_string()))
                .collect();
            vary_tokens.sort();
            assert_eq!(
                vary_tokens,
                vec!["Accept-Encoding".to_string(), "Origin".to_string()],
                "expected exact Vary set [Accept-Encoding, Origin], got {vary_tokens:?}"
            );
        }

        // Federation enabled with max_tenants = 0 (unlimited) allows >3 tenants.
        let cfg_unlimited = cfg_from_args(&[
            "-target=query-frontend",
            "-tenant-federation.enabled=true",
            "-tenant-federation.max-tenants=0",
        ]);
        let router_unlimited = frontend_router(
            make_handler(),
            true,
            "anonymous".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_unlimited),
        );
        let ok_unlimited = router_unlimited
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .header("X-Scope-OrgID", "t1|t2|t3|t4|t5")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_unlimited.status(), StatusCode::OK);

        // Federation disabled -> 2 tenants rejected with 422 max: 1 actual: 2.
        let cfg_nofed = cfg_from_args(&["-target=query-frontend"]);
        let router_nofed = frontend_router(
            make_handler(),
            true,
            "anonymous".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_nofed.clone()),
        );
        let resp = router_nofed
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .header("X-Scope-OrgID", "tenant-a|tenant-b")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            "too many tenant IDs present in the request. max: 1 actual: 2\n"
        );

        // No-auth mode must STILL validate the configured no_auth_tenant (422 for multi-ID when
        // federation disabled, 401 for invalid configured tenant ID).
        let router_noauth_multi = frontend_router(
            make_handler(),
            false,
            "tenant-a|tenant-b".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_nofed.clone()),
        );
        let resp = router_noauth_multi
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let router_noauth_invalid = frontend_router(
            make_handler(),
            false,
            "bad tenant".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_nofed),
        );
        let resp = router_noauth_invalid
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // Successful no-auth federated request with spoofed X-Scope-OrgID and unsorted duplicate
        // configured tenants MUST forward normalized X-Scope-OrgID and TenantIds extension.
        type CapturedNoAuth = Arc<std::sync::Mutex<Option<(Option<String>, Option<Vec<String>>)>>>;
        struct CaptureNoAuthRt {
            captured: CapturedNoAuth,
        }
        impl mimir_frontend::transport::RoundTripper for CaptureNoAuthRt {
            fn round_trip(
                &self,
                request: http::Request<Vec<u8>>,
            ) -> std::result::Result<
                mimir_frontend::transport::HandlerResponse,
                mimir_frontend::transport::BoxError,
            > {
                let hdr = request
                    .headers()
                    .get(tenant::ORG_ID_HEADER_NAME)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let ext = request
                    .extensions()
                    .get::<mimir_frontend::transport::TenantIds>()
                    .map(|t| t.0.clone());
                *self.captured.lock().unwrap() = Some((hdr, ext));
                Ok(mimir_frontend::transport::HandlerResponse::new(
                    StatusCode::OK,
                    b"{}".to_vec(),
                ))
            }
        }
        let captured_noauth = Arc::new(std::sync::Mutex::new(None));
        let capture_handler = Arc::new(Handler::new(
            mimir_frontend::transport::HandlerConfig::default(),
            Arc::new(CaptureNoAuthRt {
                captured: Arc::clone(&captured_noauth),
            }),
            Arc::new(TestLogger),
            None,
        ));
        let router_noauth_fed = frontend_router(
            capture_handler,
            false,
            "tenant-b|tenant-a|tenant-b".to_string(),
            false,
            1024 * 1024,
            "/prometheus",
            Arc::new(cfg_fed),
        );
        let resp = router_noauth_fed
            .oneshot(
                Request::builder()
                    .uri("/prometheus/api/v1/query?query=up")
                    .header("X-Scope-OrgID", "spoofed-tenant")
                    .body(AxumBody::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let (got_hdr, got_ext) = captured_noauth
            .lock()
            .unwrap()
            .take()
            .expect("downstream round tripper must run");
        assert_eq!(got_hdr.as_deref(), Some("tenant-a|tenant-b"));
        assert_eq!(
            got_ext,
            Some(vec!["tenant-a".to_string(), "tenant-b".to_string()])
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_result_stream_rpc_clean_completion_and_cancel_rejection() {
        use mimir_frontend::v2::frontend::{
            context_with_user, Config as FrontendV2Config, Frontend, FrontendError,
            ProtobufResponseStream,
        };
        use mimir_frontend::v2::remoteexec::{
            ProtobufFrontend, RemoteExecutionGroupEvaluator, RemoteExecutionQueryContext,
            ResponseStream,
        };
        use mimir_proto::client::streaming::MemoryConsumptionTracker;
        use mimir_proto::frontendv2pb::frontend_for_querier_client::FrontendForQuerierClient;
        use mimir_proto::frontendv2pb::QueryResultStreamRequest;
        use mimir_proto::querierpb::evaluate_query_response::Message as EvalRespMessage;
        use mimir_proto::querierpb::{
            EvaluateQueryRequest, EvaluateQueryResponse, EvaluateQueryResponseEvaluationCompleted,
            EvaluateQueryResponseScalarValue,
        };
        use mimir_streamingpromql::optimize::plan::remoteexec::GroupEvaluator;
        use mimir_streamingpromql::planning::QueryParameters;
        use mimir_streamingpromql::types::QueryTimeRange;
        use tokio::net::TcpListener;
        use tokio_stream::wrappers::TcpListenerStream;

        let frontend = Frontend::new(
            FrontendV2Config::default(),
            Arc::new(|_: &str| Duration::ZERO),
            None,
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpListenerStream::new(listener);
        let adapter = FrontendForQuerierAdapter {
            frontend: Arc::clone(&frontend),
        };
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(FrontendForQuerierServer::new(adapter))
                .serve_with_incoming_shutdown(incoming, async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        let endpoint = format!("http://{addr}");
        let client = FrontendForQuerierClient::connect(endpoint).await.unwrap();
        let ctx = context_with_user(&RequestContext::background(), "tenant-a");
        let rt_handle = tokio::runtime::Handle::current();

        let register_stream = |frontend: &Arc<Frontend>, ctx: &RequestContext| {
            let (req, stream_ctx, _) = frontend.create_new_request(ctx).unwrap();
            let mut shell = req.clone_request_shell();
            let pb_stream = Arc::new(ProtobufResponseStream::new(
                ctx.clone(),
                stream_ctx,
                shell.query_id,
                "tenant-a".to_string(),
                Arc::clone(frontend),
            ));
            shell.protobuf_response_stream = Some(Arc::clone(&pb_stream));
            let query_id = shell.query_id;
            frontend
                .requests_in_progress()
                .put(Arc::new(shell.clone_request_shell()));
            (query_id, pb_stream, Arc::new(shell))
        };

        let assert_stream_closed_status =
            |res: std::result::Result<tonic::Response<_>, tonic::Status>, label: &str| {
                let err = res.expect_err(&format!("{label}: must fail, not return gRPC OK"));
                assert_eq!(
                    err.code(),
                    tonic::Code::Internal,
                    "{label}: expected Internal mapped from StreamClosed, got {err:?}"
                );
                assert!(
                    err.message().contains("stream closed"),
                    "{label}: expected 'stream closed' status message, got {err:?}"
                );
            };

        struct SingleStreamFrontend(Arc<ProtobufResponseStream>);
        #[async_trait::async_trait]
        impl ProtobufFrontend for SingleStreamFrontend {
            async fn do_protobuf_request(
                &self,
                _ctx: &RequestContext,
                _request: EvaluateQueryRequest,
                _min_t: std::time::SystemTime,
                _max_t: std::time::SystemTime,
            ) -> std::result::Result<Arc<dyn ResponseStream>, FrontendError> {
                Ok(Arc::clone(&self.0) as Arc<dyn ResponseStream>)
            }
        }

        let make_scalar_node = || -> Box<dyn mimir_streamingpromql::planning::Node> {
            Box::new(mimir_streamingpromql::planning::core::NumberLiteral::default())
        };

        // Case 1 (F3): Drive a real ScalarValue + EvaluationCompleted sequence through the REAL
        // RemoteExecutionGroupEvaluator (with eager_load=true) over real tonic QueryResultStream
        // while keeping the client sender open (NO manual close_completed() in the test!).
        let (qid1, pb_stream1, _) = register_stream(&frontend, &ctx);
        let (tx1, rx1) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(4);
        tx1.send(QueryResultStreamRequest {
            query_id: qid1,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(EvalRespMessage::ScalarValue(
                    EvaluateQueryResponseScalarValue {
                        node_index: 0,
                        ..Default::default()
                    },
                )),
            })),
        })
        .await
        .unwrap();
        tx1.send(QueryResultStreamRequest {
            query_id: qid1,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(EvalRespMessage::EvaluationCompleted(
                    EvaluateQueryResponseEvaluationCompleted::default(),
                )),
            })),
        })
        .await
        .unwrap();
        let mut grpc_req1 = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx1));
        grpc_req1
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let mut client1 = client.clone();
        let rpc1 = tokio::spawn(async move { client1.query_result_stream(grpc_req1).await });

        let eval1 = RemoteExecutionGroupEvaluator::new(
            Arc::new(SingleStreamFrontend(Arc::clone(&pb_stream1))),
            mimir_frontend::v2::Config::default(),
            true,
            QueryParameters::default(),
            Arc::new(MemoryConsumptionTracker::unlimited()),
            Some(Arc::new(RemoteExecutionQueryContext::new(
                ctx.clone(),
                Default::default(),
                Default::default(),
                None,
            ))
                as mimir_streamingpromql::planning::QueryContext),
            rt_handle.clone(),
        );
        let mut scalar1 = eval1
            .create_scalar_execution(make_scalar_node(), QueryTimeRange::new_instant(1000))
            .unwrap();
        let consumer1 = tokio::task::spawn_blocking(move || {
            scalar1.start().unwrap();
            let _ = scalar1.get_values().unwrap();
            let _ = scalar1.finished_reading().unwrap();
            scalar1.close();
        });
        tokio::time::timeout(Duration::from_secs(5), consumer1)
            .await
            .expect("timed out driving real remoteexec consumer")
            .expect("consumer1 join");
        let rpc1_res = tokio::time::timeout(Duration::from_secs(5), rpc1)
            .await
            .expect("timed out waiting for QueryResultStream completion")
            .expect("rpc1 join");
        drop(tx1);
        assert!(
            rpc1_res.is_ok(),
            "real remoteexec EvaluationCompleted must return gRPC OK with sender open, got {:?}",
            rpc1_res.err()
        );

        // Case 1b (F14): Real remoteexec consumer abandons partial result (calls close() after
        // consuming one non-terminal ScalarValue without reading EvaluationCompleted) while
        // client sender stays open -> MUST fail with StreamClosed, NOT return OK.
        let (qid1b, pb_stream1b, _) = register_stream(&frontend, &ctx);
        let (tx1b, rx1b) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(4);
        tx1b.send(QueryResultStreamRequest {
            query_id: qid1b,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(EvalRespMessage::ScalarValue(
                    EvaluateQueryResponseScalarValue {
                        node_index: 0,
                        ..Default::default()
                    },
                )),
            })),
        })
        .await
        .unwrap();
        let mut grpc_req1b = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx1b));
        grpc_req1b
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let mut client1b = client.clone();
        let rpc1b = tokio::spawn(async move { client1b.query_result_stream(grpc_req1b).await });

        let eval1b = RemoteExecutionGroupEvaluator::new(
            Arc::new(SingleStreamFrontend(Arc::clone(&pb_stream1b))),
            mimir_frontend::v2::Config::default(),
            true,
            QueryParameters::default(),
            Arc::new(MemoryConsumptionTracker::unlimited()),
            Some(Arc::new(RemoteExecutionQueryContext::new(
                ctx.clone(),
                Default::default(),
                Default::default(),
                None,
            ))
                as mimir_streamingpromql::planning::QueryContext),
            rt_handle.clone(),
        );
        let mut scalar1b = eval1b
            .create_scalar_execution(make_scalar_node(), QueryTimeRange::new_instant(1000))
            .unwrap();
        let consumer1b = tokio::task::spawn_blocking(move || {
            scalar1b.start().unwrap();
            let _ = scalar1b.get_values().unwrap();
            // Abandon without calling finished_reading() / reading EvaluationCompleted.
            scalar1b.close();
        });
        tokio::time::timeout(Duration::from_secs(5), consumer1b)
            .await
            .expect("timed out driving abandoned consumer")
            .expect("consumer1b join");
        let rpc1b_res = tokio::time::timeout(Duration::from_secs(5), rpc1b)
            .await
            .expect("timed out waiting for abandoned QueryResultStream")
            .expect("rpc1b join");
        drop(tx1b);
        assert_stream_closed_status(rpc1b_res, "abandoned partial remoteexec");

        // Case 2 (F4): Ordinary post-delivery close() while sender stays open -> StreamClosed.
        let (qid2, pb_stream2, _) = register_stream(&frontend, &ctx);
        let (tx2, rx2) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(2);
        tx2.send(QueryResultStreamRequest {
            query_id: qid2,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        })
        .await
        .unwrap();
        let mut grpc_req2 = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx2));
        grpc_req2
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let mut client2 = client.clone();
        let rpc2 = tokio::spawn(async move { client2.query_result_stream(grpc_req2).await });
        let _ = tokio::time::timeout(Duration::from_secs(5), pb_stream2.next_async(&ctx))
            .await
            .expect("timed out delivering frame 2")
            .unwrap();
        pb_stream2.close();
        // Calling close_completed() AFTER plain close() must NOT reclassify the immutable close reason.
        pb_stream2.close_completed();
        let rpc2_res = tokio::time::timeout(Duration::from_secs(5), rpc2)
            .await
            .expect("timed out waiting for post-delivery cancel")
            .expect("rpc2 join");
        drop(tx2);
        assert_stream_closed_status(rpc2_res, "ordinary post-delivery close");

        // Case 3 (F4): close_completed() BEFORE frame 1 is delivered (sender open) -> StreamClosed.
        let (qid3, pb_stream3, _) = register_stream(&frontend, &ctx);
        let (tx3, rx3) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(2);
        tx3.send(QueryResultStreamRequest {
            query_id: qid3,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        })
        .await
        .unwrap();
        let mut grpc_req3 = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx3));
        grpc_req3
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let started3 = pb_stream3.response_started_notify();
        let mut started3_wait = std::pin::pin!(started3.notified());
        started3_wait.as_mut().enable();
        let mut client3 = client.clone();
        let rpc3 = tokio::spawn(async move { client3.query_result_stream(grpc_req3).await });
        tokio::time::timeout(Duration::from_secs(5), started3_wait)
            .await
            .expect("timed out waiting for response_started on case 3");
        let deadline3 = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pb_stream3.has_buffered_message() {
            assert!(
                tokio::time::Instant::now() < deadline3,
                "timed out waiting for frame 3 to buffer"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        pb_stream3.close_completed();
        let rpc3_res = tokio::time::timeout(Duration::from_secs(5), rpc3)
            .await
            .expect("timed out waiting for undelivered close_completed")
            .expect("rpc3 join");
        drop(tx3);
        assert_stream_closed_status(rpc3_res, "close_completed before delivery");

        // Case 4 (F4): Frame 1 delivered, frame 2 buffered in slot, close_completed() called while
        // sender stays open -> StreamClosed (pending unread frame).
        let (qid4, pb_stream4, _) = register_stream(&frontend, &ctx);
        let (tx4, rx4) = tokio::sync::mpsc::channel::<QueryResultStreamRequest>(2);
        tx4.send(QueryResultStreamRequest {
            query_id: qid4,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        })
        .await
        .unwrap();
        tx4.send(QueryResultStreamRequest {
            query_id: qid4,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        })
        .await
        .unwrap();
        let mut grpc_req4 = tonic::Request::new(tokio_stream::wrappers::ReceiverStream::new(rx4));
        grpc_req4
            .metadata_mut()
            .insert("x-scope-orgid", "tenant-a".parse().unwrap());
        let mut client4 = client.clone();
        let rpc4 = tokio::spawn(async move { client4.query_result_stream(grpc_req4).await });
        let _ = tokio::time::timeout(Duration::from_secs(5), pb_stream4.next_async(&ctx))
            .await
            .expect("timed out delivering frame 4.1")
            .unwrap();
        // Wait until frame 2 is actually written into the 1-slot buffer.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pb_stream4.has_buffered_message() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for frame 4.2 to buffer"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        pb_stream4.close_completed();
        let rpc4_res = tokio::time::timeout(Duration::from_secs(5), rpc4)
            .await
            .expect("timed out waiting for pending-frame close_completed")
            .expect("rpc4 join");
        drop(tx4);
        assert_stream_closed_status(rpc4_res, "close_completed with pending next frame");

        // Case 5 (F13): Frame 1 buffered in slot BEFORE delivery, consumer closes AND peer sends
        // EOF simultaneously -> MUST return StreamClosed (must NOT acknowledge unread frame).
        let (qid5, pb_stream5, req5_arc) = register_stream(&frontend, &ctx);
        let first5 = QueryResultStreamRequest {
            query_id: qid5,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        };
        let (tx5, rx5) = tokio::sync::mpsc::channel(1);
        let started5 = pb_stream5.response_started_notify();
        let mut started5_wait = std::pin::pin!(started5.notified());
        started5_wait.as_mut().enable();
        let recv5 = {
            let frontend = Arc::clone(&frontend);
            let req5_arc = Arc::clone(&req5_arc);
            tokio::spawn(async move {
                frontend
                    .receive_result_for_protobuf_request_async(
                        &req5_arc,
                        first5,
                        tokio_stream::wrappers::ReceiverStream::new(rx5),
                    )
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), started5_wait)
            .await
            .expect("timed out waiting for response_started on case 5");
        let deadline5 = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pb_stream5.has_buffered_message() {
            assert!(
                tokio::time::Instant::now() < deadline5,
                "timed out waiting for frame 5 to buffer"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // Close reader without ever taking frame 1, and half-close sender simultaneously.
        pb_stream5.close();
        drop(tx5);
        let res5 = tokio::time::timeout(Duration::from_secs(5), recv5)
            .await
            .expect("timed out waiting for case 5 receiver")
            .unwrap();
        assert_eq!(
            res5,
            Err(FrontendError::StreamClosed),
            "ready EOF with closed undelivered slot must return StreamClosed"
        );

        // Case 6: Frame 1 delivered + peer EOF simultaneously with close -> Ok(()).
        let (qid6, pb_stream6, req6_arc) = register_stream(&frontend, &ctx);
        let first6 = QueryResultStreamRequest {
            query_id: qid6,
            data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse::default())),
        };
        let (tx6, rx6) = tokio::sync::mpsc::channel(1);
        let recv6 = {
            let frontend = Arc::clone(&frontend);
            let req6_arc = Arc::clone(&req6_arc);
            tokio::spawn(async move {
                frontend
                    .receive_result_for_protobuf_request_async(
                        &req6_arc,
                        first6,
                        tokio_stream::wrappers::ReceiverStream::new(rx6),
                    )
                    .await
            })
        };
        let _ = tokio::time::timeout(Duration::from_secs(5), pb_stream6.next_async(&ctx))
            .await
            .expect("timed out delivering frame 6")
            .unwrap();
        drop(tx6);
        pb_stream6.close();
        let res6 = tokio::time::timeout(Duration::from_secs(5), recv6)
            .await
            .expect("timed out waiting for case 6 receiver")
            .unwrap();
        assert!(
            res6.is_ok(),
            "delivered frame + ready EOF must return Ok, got {res6:?}"
        );

        let _ = shutdown_tx.send(());
        let _ = server_task.await;
    }

    #[test]
    fn to_grpc_request_preserves_utf8_microsecond_max_delay_header() {
        use mimir_frontend::querymiddleware::codec::{
            Codec, READ_CONSISTENCY_HEADER, READ_CONSISTENCY_MAX_DELAY_HEADER,
        };
        use mimir_frontend::querymiddleware::roundtrip::Config as QmConfig;

        for raw in [b"10us".as_slice(), "10µs".as_bytes()] {
            struct BridgeRt(std::sync::Mutex<Vec<HttpRequest>>);
            impl QueryRoundTripper for BridgeRt {
                fn round_trip(
                    &self,
                    request: &http::Request<Vec<u8>>,
                ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError> {
                    self.0.lock().unwrap().push(to_grpc_request(request));
                    Ok(http::Response::builder()
                        .status(200)
                        .header("Content-Type", "application/json")
                        .body(
                            br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#
                                .to_vec(),
                        )
                        .unwrap())
                }
            }
            let captured = Arc::new(BridgeRt(std::sync::Mutex::new(Vec::new())));
            let codec = Codec::new(Duration::from_secs(300), "json".to_string(), &[]);
            let tripperware = TripperwareBuilder::new(
                QmConfig::default(),
                Arc::new(FrontendLimitsWrapper {
                    overrides: Overrides::new(mimir_config::LimitsConfig::default()),
                }),
                codec,
            )
            .build();
            let rt = tripperware(captured.clone());
            let mut req = http::Request::builder()
                .method("GET")
                .uri("/prometheus/api/v1/query?query=up&time=1000")
                .header(tenant::ORG_ID_HEADER_NAME, "tenant-a")
                .header(READ_CONSISTENCY_HEADER, "eventual")
                .body(Vec::new())
                .unwrap();
            req.headers_mut().insert(
                READ_CONSISTENCY_MAX_DELAY_HEADER,
                header::HeaderValue::from_bytes(raw).unwrap(),
            );
            let resp = rt.round_trip(&req).unwrap();
            assert_eq!(resp.status(), StatusCode::OK);

            let grpc_reqs = captured.0.lock().unwrap();
            assert_eq!(grpc_reqs.len(), 1);
            let max_delay = grpc_reqs[0]
                .headers
                .iter()
                .find(|h| {
                    h.key
                        .eq_ignore_ascii_case(READ_CONSISTENCY_MAX_DELAY_HEADER)
                })
                .and_then(|h| h.values.first())
                .map(String::as_str);
            assert_eq!(
                max_delay,
                Some("10µs"),
                "HTTP-to-gRPC dropped microsecond max-delay for input {:?}",
                String::from_utf8_lossy(raw)
            );
        }
    }

    #[test]
    fn frontend_prometheus_engine_accepts_experimental_functions_and_fill_modifiers() {
        let cfg = cfg_from_args(&[
            "-target=query-frontend",
            "-query-frontend.query-engine=prometheus",
            "-query-frontend.enable-remote-execution=false",
            "-query-frontend.use-mimir-query-engine-for-sharding=false",
            "-query-frontend.use-mimir-query-engine-for-splitting-and-caching-results=false",
            "-query-frontend.enabled-promql-experimental-functions=all",
            "-query-frontend.enabled-promql-binop-fill-modifiers=all",
        ]);
        let overrides = Overrides::new(cfg.limits.clone());
        let registry = Registry::new();
        let combined = combined_config(&cfg).expect("combined_config");
        let engine = query_frontend_engine(
            &combined,
            &registry,
            &registry,
            Arc::new(FrontendLimitsWrapper {
                overrides: overrides.clone(),
            }),
            None,
            None,
            false,
        )
        .expect("build prometheus query_frontend_engine");
        assert!(engine.engine.is_none());
        let classic = engine
            .classic_engine
            .expect("query_frontend_engine must retain the constructed classic PromQL engine");

        struct EmptyPromqlQueryable;
        impl mimir_promql::engine::storage::Queryable for EmptyPromqlQueryable {
            fn querier(
                &self,
                _: i64,
                _: i64,
            ) -> std::result::Result<Box<dyn mimir_promql::engine::storage::Querier>, String>
            {
                Err("unused".to_string())
            }
        }
        let empty_q: Arc<dyn mimir_promql::engine::storage::Queryable> =
            Arc::new(EmptyPromqlQueryable);

        // Parse both expressions through the ACTUAL classic engine produced by query_frontend_engine.
        let exp_expr = "limitk(2, wt_gauge)";
        let fill_expr = "wt_gauge + on(job) group_left() fill(0) wt_gauge_right";
        assert!(
            classic
                .new_instant_query(Arc::clone(&empty_q), None, exp_expr, 1_000_000)
                .is_ok(),
            "classic frontend engine must parse experimental function limitk"
        );
        assert!(
            classic
                .new_instant_query(Arc::clone(&empty_q), None, fill_expr, 1_000_000)
                .is_ok(),
            "classic frontend engine must parse binop fill modifier"
        );

        // Negative controls: disabling either EngineOpts flag rejects its respective expression.
        let no_exp = mimir_promql::engine::Engine::new(mimir_promql::engine::EngineOpts {
            enable_experimental_functions: false,
            enable_binop_fill_modifiers: true,
            ..mimir_promql::engine::EngineOpts::default()
        });
        assert!(
            no_exp
                .new_instant_query(Arc::clone(&empty_q), None, exp_expr, 1_000_000)
                .is_err(),
            "disabling enable_experimental_functions must reject limitk"
        );
        let no_fill = mimir_promql::engine::Engine::new(mimir_promql::engine::EngineOpts {
            enable_experimental_functions: true,
            enable_binop_fill_modifiers: false,
            ..mimir_promql::engine::EngineOpts::default()
        });
        assert!(
            no_fill
                .new_instant_query(Arc::clone(&empty_q), None, fill_expr, 1_000_000)
                .is_err(),
            "disabling enable_binop_fill_modifiers must reject fill(0)"
        );

        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        struct CaptureQueryRt(Arc<std::sync::Mutex<Vec<String>>>);
        impl QueryRoundTripper for CaptureQueryRt {
            fn round_trip(
                &self,
                req: &http::Request<Vec<u8>>,
            ) -> std::result::Result<http::Response<Vec<u8>>, MiddlewareError> {
                self.0
                    .lock()
                    .unwrap()
                    .push(req.uri().query().unwrap_or_default().to_string());
                Ok(http::Response::builder()
                    .status(StatusCode::OK)
                    .header("Content-Type", "application/json")
                    .body(
                        br#"{"status":"success","data":{"resultType":"vector","result":[]}}"#
                            .to_vec(),
                    )
                    .unwrap())
            }
        }

        let codec = Codec::new(Duration::from_secs(300), "json".to_string(), &[]);
        let limits: Arc<dyn querymiddleware::Limits> =
            Arc::new(FrontendLimitsWrapper { overrides });
        let tripperware = TripperwareBuilder::new(
            with_internal_function_names(combined.query_middleware.clone()),
            limits,
            codec,
        )
        .build();
        let rt = tripperware(Arc::new(CaptureQueryRt(Arc::clone(&seen))));

        for (label, encoded_q) in [
            ("experimental function", "limitk(2%2C%20wt_gauge)"),
            (
                "fill modifier",
                "wt_gauge%20%2B%20on(job)%20group_left()%20fill(0)%20wt_gauge_right",
            ),
        ] {
            let req = http::Request::builder()
                .method("GET")
                .uri(format!(
                    "/prometheus/api/v1/query?query={encoded_q}&time=1000"
                ))
                .header(tenant::ORG_ID_HEADER_NAME, "tenant-a")
                .body(Vec::new())
                .unwrap();
            let resp = rt
                .round_trip(&req)
                .unwrap_or_else(|err| panic!("frontend rejected {label}: {err}"));
            assert_eq!(resp.status(), StatusCode::OK, "{label}");
        }
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn global_querier_timeout_1ns_expires_on_frontend_with_503_and_zero_downstream_retries() {
        use querymiddleware::MetricsQueryHandler as _;

        let cfg = cfg_from_args(&["-target=query-frontend", "-querier.timeout=1ns"]);
        let mut combined = combined_config(&cfg).expect("combined_config");
        assert_eq!(combined.querier_timeout, Duration::from_nanos(1));
        combined.query_middleware.enable_remote_execution = false;

        let overrides = Overrides::new(cfg.limits.clone());
        let limits = Arc::new(FrontendLimitsWrapper { overrides });
        let reg = Registry::new();
        let fe_engine = query_frontend_engine(
            &combined,
            &reg,
            &reg,
            Arc::clone(&limits),
            None,
            None,
            false,
        )
        .expect("query_frontend_engine");
        let engine = fe_engine.engine.expect("mimir engine");

        let codec = Codec::new(Duration::from_secs(300), "json".to_string(), &[]);
        let handler = querymiddleware::engine::EngineQueryRequestRoundTripperHandler::new(
            engine,
            codec.clone(),
            false,
            tokio::runtime::Handle::current(),
        );
        let http_req = http::Request::builder()
            .method("GET")
            .uri("/prometheus/api/v1/query?query=up&time=1700000000")
            .header(tenant::ORG_ID_HEADER_NAME, "tenant-a")
            .body(Vec::new())
            .unwrap();
        let metrics_req = codec
            .decode_metrics_query_request(&http_req)
            .expect("decode_metrics_query_request");
        let ctx = querymiddleware::Context::background().with_tenant("tenant-a");
        let err = handler
            .do_req(&ctx, &metrics_req)
            .expect_err("1ns querier.timeout must expire on frontend");
        let api = err.api_error.expect("must be APIError");
        assert_eq!(api.status_code(), 503);
        assert_eq!(api.error_type, querymiddleware::APIErrorType::Timeout);
        assert_eq!(api.message, "context deadline exceeded: query timed out");
        assert!(
            !querymiddleware::retry::is_retryable_api_error(api.error_type),
            "Timeout APIError must be non-retryable (0 retries)"
        );
    }
}
