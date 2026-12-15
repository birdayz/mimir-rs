//! Combined query-frontend configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/config.go.

use crate::querymiddleware::{QueryMiddlewareConfig, QUERY_FRONTEND_ENABLE_REMOTE_EXECUTION_FLAG};
use crate::transport::HandlerConfig;
use crate::v2::FrontendConfig;

pub const QUERY_ENGINE_FLAG: &str = "query-frontend.query-engine";
pub const MIMIR_ENGINE: &str = "mimir";
pub const PROMETHEUS_ENGINE: &str = "prometheus";
pub const USE_MQE_FOR_SHARDING_FLAG: &str = "query-frontend.use-mimir-query-engine-for-sharding";
pub const SHARDED_QUERIES_FLAG: &str = "query-frontend.parallelize-shardable-queries";
pub const USE_MQE_FOR_SPLITTING_AND_CACHING_RESULTS_FLAG: &str =
    "query-frontend.use-mimir-query-engine-for-splitting-and-caching-results";

#[derive(Clone, Debug)]
pub struct CombinedFrontendConfig {
    pub handler: HandlerConfig,
    pub frontend_v2: FrontendConfig,
    pub query_middleware: QueryMiddlewareConfig,
    pub query_engine: String,
    pub enable_query_engine_fallback: bool,
    pub wait_for_querier_ring_on_startup: bool,
    pub max_inflight_metrics_enabled: bool,
    pub querier_timeout: std::time::Duration,
    pub mimir_query_engine: MimirQueryEngineConfig,
}

/// The -querier.mimir-query-engine.* options (Go `t.Cfg.Querier.EngineConfig.MimirQueryEngine`,
/// pkg/streamingpromql/config.go) the query-frontend's own engine and planner are created with.
#[derive(Clone, Debug, PartialEq)]
pub struct MimirQueryEngineConfig {
    pub enable_common_subexpression_elimination: bool,
    pub enable_subset_selector_elimination: bool,
    pub enable_range_query_range_vector_common_subexpression_elimination: bool,
    pub enable_narrow_binary_selectors: bool,
    pub enable_eliminate_deduplicate_and_merge: bool,
    pub enable_propagate_matchers: bool,
    pub enable_reduce_matchers: bool,
    pub enable_multi_aggregation: bool,
    pub enable_remove_statically_empty_expressions: bool,
    pub range_vector_splitting: mimir_streamingpromql::expression::RangeVectorSplittingOptions,
    /// `-querier.default-evaluation-interval`: the step of subqueries without one.
    pub default_evaluation_interval: std::time::Duration,
    pub cardinality_estimation: CardinalityEstimationFlags,
}

/// Go `streamingpromql.CardinalityEstimationConfig` flags.
#[derive(Clone, Debug, PartialEq)]
pub struct CardinalityEstimationFlags {
    pub bucket_size: std::time::Duration,
    pub ttl: std::time::Duration,
    pub max_buckets_read_per_selector: i64,
    pub estimate_update_threshold: f64,
    pub use_cryptographic_hash: bool,
}

impl Default for MimirQueryEngineConfig {
    fn default() -> Self {
        Self {
            enable_common_subexpression_elimination: true,
            enable_subset_selector_elimination: true,
            enable_range_query_range_vector_common_subexpression_elimination: true,
            enable_narrow_binary_selectors: false,
            enable_eliminate_deduplicate_and_merge: true,
            enable_propagate_matchers: false,
            enable_reduce_matchers: true,
            enable_multi_aggregation: true,
            enable_remove_statically_empty_expressions: true,
            range_vector_splitting: Default::default(),
            default_evaluation_interval: std::time::Duration::from_secs(60),
            cardinality_estimation: CardinalityEstimationFlags::default(),
        }
    }
}

impl Default for CardinalityEstimationFlags {
    fn default() -> Self {
        Self {
            bucket_size: std::time::Duration::from_secs(4 * 60 * 60),
            ttl: std::time::Duration::from_secs(7 * 24 * 60 * 60),
            max_buckets_read_per_selector: 168,
            estimate_update_threshold: 0.1,
            use_cryptographic_hash: false,
        }
    }
}

impl Default for CombinedFrontendConfig {
    fn default() -> Self {
        Self {
            handler: HandlerConfig::default(),
            frontend_v2: FrontendConfig::default(),
            query_middleware: QueryMiddlewareConfig::default(),
            query_engine: MIMIR_ENGINE.to_string(),
            enable_query_engine_fallback: true,
            wait_for_querier_ring_on_startup: true,
            max_inflight_metrics_enabled: false,
            querier_timeout: std::time::Duration::from_secs(120),
            mimir_query_engine: MimirQueryEngineConfig::default(),
        }
    }
}

impl CombinedFrontendConfig {
    pub fn default_values() -> Self {
        Self::default()
    }

    pub fn validate(&self) -> Result<(), String> {
        self.handler.validate()?;
        self.frontend_v2.validate()?;
        self.query_middleware.validate()?;

        if self.query_middleware.enable_remote_execution && self.query_engine != MIMIR_ENGINE {
            return Err(format!(
                "remote execution is only supported when the Mimir query engine is in use (-{QUERY_ENGINE_FLAG}={MIMIR_ENGINE})"
            ));
        }

        if self.query_middleware.sharded_queries
            && self.query_middleware.use_mqe_for_sharding
            && !self.query_middleware.enable_remote_execution
        {
            return Err(format!(
                "using MQE for sharding is only supported when the Mimir query engine is in use (-{QUERY_ENGINE_FLAG}={MIMIR_ENGINE}) and remote execution is enabled (-{QUERY_FRONTEND_ENABLE_REMOTE_EXECUTION_FLAG}=true)"
            ));
        }

        if self
            .query_middleware
            .use_mqe_for_splitting_and_caching_results
        {
            if !self.query_middleware.enable_remote_execution {
                return Err(format!(
                    "using MQE for splitting and caching results is only supported when remote execution is enabled (-{QUERY_FRONTEND_ENABLE_REMOTE_EXECUTION_FLAG}=true)"
                ));
            }
            if self.query_middleware.sharded_queries && !self.query_middleware.use_mqe_for_sharding
            {
                return Err(format!(
                    "using MQE for splitting and caching results with sharding enabled (-{SHARDED_QUERIES_FLAG}=true) is only supported if running sharding inside MQE is enabled (-{USE_MQE_FOR_SHARDING_FLAG}=true)"
                ));
            }
        }

        if self.frontend_v2.queue_reservation_enabled {
            if !self.query_middleware.enable_remote_execution {
                return Err(format!(
                    "queue reservation is only supported when remote execution is enabled (-{QUERY_FRONTEND_ENABLE_REMOTE_EXECUTION_FLAG}=true)"
                ));
            }
            if !self
                .query_middleware
                .use_mqe_for_splitting_and_caching_results
            {
                return Err(format!(
                    "queue reservation is only supported when splitting and caching results inside MQE is enabled (-{USE_MQE_FOR_SPLITTING_AND_CACHING_RESULTS_FLAG}=true)"
                ));
            }
        }
        Ok(())
    }
}
