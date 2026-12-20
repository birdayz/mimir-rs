//! Ported from github.com/grafana/mimir/pkg/querier/querier.go

use std::collections::HashMap;
use std::time::Duration;

pub const QUERY_INGESTERS_WITHIN_FLAG: &str = "querier.query-ingesters-within";
pub const QUERY_STORE_AFTER_FLAG: &str = "querier.query-store-after";
pub const STREAMING_CHUNKS_PER_INGESTER_BUFFER_SIZE_FLAG: &str =
    "querier.streaming-chunks-per-ingester-buffer-size";
pub const STREAMING_CHUNKS_PER_STORE_GATEWAY_BUFFER_SIZE_FLAG: &str =
    "querier.streaming-chunks-per-store-gateway-buffer-size";
pub const MAX_PARTIAL_QUERY_LENGTH_FLAG: &str = "querier.max-partial-query-length";
pub const MAX_SERIES_QUERY_LIMIT_FLAG: &str = "querier.max-series-query-limit";
pub const MAX_LABEL_NAMES_LIMIT_FLAG: &str = "querier.max-label-names-limit";
pub const MAX_LABEL_VALUES_LIMIT_FLAG: &str = "querier.max-label-values-limit";
pub const PROMETHEUS_ENGINE: &str = "prometheus";
pub const MIMIR_ENGINE: &str = "mimir";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub query_store_after: Duration,
    pub shuffle_sharding_ingesters_enabled: bool,
    pub prefer_availability_zones: Vec<String>,
    pub streaming_chunks_per_ingester_series_buffer_size: u64,
    pub streaming_chunks_per_store_gateway_series_buffer_size: u64,
    pub minimize_ingester_requests: bool,
    pub minimize_ingester_requests_hedging_delay: Duration,
    pub query_engine: String,
    pub enable_query_engine_fallback: bool,
    pub experimental_search_api_enabled: bool,
    pub max_concurrent_remote_read_queries: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            query_store_after: Duration::from_secs(12 * 60 * 60),
            shuffle_sharding_ingesters_enabled: true,
            prefer_availability_zones: Vec::new(),
            streaming_chunks_per_ingester_series_buffer_size: 256,
            streaming_chunks_per_store_gateway_series_buffer_size: 256,
            minimize_ingester_requests: true,
            minimize_ingester_requests_hedging_delay: Duration::ZERO,
            query_engine: MIMIR_ENGINE.to_string(),
            enable_query_engine_fallback: true,
            experimental_search_api_enabled: false,
            max_concurrent_remote_read_queries: 2,
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.query_engine != PROMETHEUS_ENGINE && self.query_engine != MIMIR_ENGINE {
            return Err(format!("unknown PromQL engine '{}'", self.query_engine));
        }
        if self.streaming_chunks_per_ingester_series_buffer_size == 0 {
            return Err(format!("the -{STREAMING_CHUNKS_PER_INGESTER_BUFFER_SIZE_FLAG} setting must be greater than 0"));
        }
        if self.streaming_chunks_per_store_gateway_series_buffer_size == 0 {
            return Err(format!("the -{STREAMING_CHUNKS_PER_STORE_GATEWAY_BUFFER_SIZE_FLAG} setting must be greater than 0"));
        }
        Ok(())
    }

    pub fn validate_limits(&self, limits: &Limits) -> Result<(), String> {
        if !limits.query_ingesters_within.is_zero()
            && !self.query_store_after.is_zero()
            && self.query_store_after >= limits.query_ingesters_within
        {
            return Err(format!("the -{QUERY_INGESTERS_WITHIN_FLAG} setting must be greater than -{QUERY_STORE_AFTER_FLAG} otherwise queries might return partial results"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Limits {
    pub max_query_lookback: Duration,
    pub max_partial_query_length: Duration,
    pub max_labels_query_length: Duration,
    pub max_series_query_limit: i64,
    pub max_label_names_limit: i64,
    pub max_label_values_limit: i64,
    pub max_estimated_memory_consumption_per_query: u64,
    pub query_ingesters_within: Duration,
    pub enable_delayed_name_removal: bool,
}

pub fn should_query_ingesters(
    query_ingesters_within: Duration,
    now_ms: i64,
    query_max_t: i64,
) -> bool {
    if !query_ingesters_within.is_zero() {
        let min_t = now_ms - query_ingesters_within.as_millis() as i64;
        if min_t >= query_max_t {
            return false;
        }
    }
    true
}

pub fn should_query_block_store(
    query_store_after: Duration,
    now_ms: i64,
    query_min_t: i64,
) -> bool {
    if !query_store_after.is_zero() {
        let max_t = now_ms - query_store_after.as_millis() as i64;
        if query_min_t >= max_t {
            return false;
        }
    }
    true
}

pub fn clamp_max_time(max_t: i64, reference_t: i64, limit_delta: Duration) -> i64 {
    clamp_max_time_signed(max_t, reference_t, duration_to_millis(limit_delta))
}

pub fn clamp_min_time(min_t: i64, reference_t: i64, limit_delta: Duration) -> i64 {
    clamp_min_time_signed(min_t, reference_t, duration_to_millis(limit_delta))
}

pub fn clamp_max_time_signed(max_t: i64, reference_t: i64, limit_delta_ms: i64) -> i64 {
    if limit_delta_ms == 0 {
        return max_t;
    }
    max_t.min(reference_t.saturating_add(limit_delta_ms))
}

pub fn clamp_min_time_signed(min_t: i64, reference_t: i64, limit_delta_ms: i64) -> i64 {
    if limit_delta_ms == 0 {
        return min_t;
    }
    min_t.max(reference_t.saturating_add(limit_delta_ms))
}

fn duration_to_millis(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

/// dskit `tenant.TenantID` over the lazyquery context.
pub fn tenant_id(
    ctx: &mimir_storage::lazyquery::Context,
) -> Result<String, mimir_storage::series::StorageError> {
    let Some(org_id) = ctx.tenant_id.as_deref() else {
        return Err(mimir_storage::series::StorageError::new(
            mimir_common::tenant::TenantError::NoOrgID,
        ));
    };
    mimir_common::tenant::parse_single_tenant_id(org_id)
        .map_err(mimir_storage::series::StorageError::new)
}

pub fn clamp_to_max_limit(limit: i64, max_limit: i64) -> i64 {
    if max_limit == 0 {
        return limit;
    }
    let limit = if limit == 0 { max_limit } else { limit };
    limit.min(max_limit)
}

pub fn clamp_to_max_label_query_length(
    start_ms: i64,
    end_ms: i64,
    now_ms: i64,
    max_length_ms: i64,
) -> i64 {
    if max_length_ms == 0 {
        return start_ms;
    }
    // Prometheus uses sentinels for unset label-query boundaries, not the
    // full i64 range.
    const MIN_TIME: i64 = mimir_frontend::querymiddleware::model_extra::MIN_TIME_MS;
    const MAX_TIME: i64 = mimir_frontend::querymiddleware::model_extra::MAX_TIME_MS;
    match (start_ms == MIN_TIME, end_ms == MAX_TIME) {
        (true, true) => now_ms.saturating_sub(max_length_ms),
        (true, false) => end_ms.saturating_sub(max_length_ms),
        (false, true) => start_ms.max(now_ms.saturating_sub(max_length_ms)),
        (false, false) => start_ms.max(end_ms.saturating_sub(max_length_ms)),
    }
}

pub fn validate_query_time_range(
    start_ms: i64,
    end_ms: i64,
    now_ms: i64,
    max_query_lookback_ms: i64,
) -> Result<(i64, i64), String> {
    let start_ms = if max_query_lookback_ms == 0 {
        start_ms
    } else {
        start_ms.max(now_ms.saturating_add(-max_query_lookback_ms))
    };
    if end_ms < start_ms {
        return Err("empty time range".into());
    }
    Ok((start_ms, end_ms))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaxLimitError {
    pub flag: String,
    pub limit: i64,
    pub enforced: i64,
}

impl std::fmt::Display for MaxLimitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "results may be truncated due to {} (requested limit: {}, enforced: {})",
            self.flag, self.limit, self.enforced
        )
    }
}

impl std::error::Error for MaxLimitError {}

pub fn new_max_limit_error(limit: i64, max_limit: i64, flag: &str) -> MaxLimitError {
    MaxLimitError {
        flag: flag.to_string(),
        limit,
        enforced: max_limit,
    }
}

pub fn new_max_query_length_error(
    actual_ms: i64,
    limit_ms: i64,
) -> mimir_config::limits::LimitError {
    mimir_config::limits::LimitError(format!("the query time range exceeds the limit (query length: {}, limit: {}) (err-mimir-max-query-length). To adjust the related per-tenant limit, configure -querier.max-partial-query-length, or contact your service administrator.", format_duration_ms(actual_ms), format_duration_ms(limit_ms)))
}

fn format_duration_ms(ms: i64) -> String {
    let negative = ms < 0;
    let mut secs = ms.unsigned_abs() / 1000;
    let millis = ms.unsigned_abs() % 1000;
    let hours = secs / 3600;
    secs %= 3600;
    let minutes = secs / 60;
    let seconds = secs % 60;
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if minutes > 0 || hours > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    if millis > 0 {
        out.push_str(&format!("{seconds}.{millis:03}s"));
    } else {
        out.push_str(&format!("{seconds}s"));
    }
    out
}

pub trait TenantLimitsProvider {
    fn limits_for(&self, tenant_id: &str) -> Limits;
}

#[derive(Clone, Debug)]
pub struct TenantQueryLimitsProvider<P> {
    provider: P,
}

impl<P: TenantLimitsProvider> TenantQueryLimitsProvider<P> {
    pub fn new(_defaults: Limits, provider: P) -> Self {
        Self { provider }
    }

    pub fn max_estimated_memory_consumption_per_query(
        &self,
        tenant_ids: &[String],
    ) -> Result<u64, String> {
        if tenant_ids.is_empty() {
            return Err("no org id".into());
        }
        let mut total = 0_u64;
        for tenant_id in tenant_ids {
            let limit = self
                .provider
                .limits_for(tenant_id)
                .max_estimated_memory_consumption_per_query;
            if limit == 0 {
                return Ok(0);
            }
            total = total.saturating_add(limit);
        }
        Ok(total)
    }

    pub fn enable_delayed_name_removal(&self, tenant_ids: &[String]) -> Result<bool, String> {
        if tenant_ids.is_empty() {
            return Err("no org id".into());
        }
        let mut values = tenant_ids
            .iter()
            .map(|tenant| self.provider.limits_for(tenant).enable_delayed_name_removal);
        let first = values.next().unwrap_or(false);
        if values.any(|value| value != first) {
            return Err("conflicting settings for EnableDelayedNameRemoval".into());
        }
        Ok(first)
    }
}

pub fn parse_tenant_ids(input: &str) -> Vec<String> {
    input
        .split('|')
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .collect()
}

pub type TenantLimitsMap = HashMap<String, Limits>;
