#![allow(warnings)]

//! Tests for pkg/querier/querier.go.

use std::collections::HashMap;
use std::time::Duration;

use mimir_querier::querier::*;

#[derive(Clone, Default)]
struct StaticLimits(HashMap<String, Limits>);

impl TenantLimitsProvider for StaticLimits {
    fn limits_for(&self, tenant_id: &str) -> Limits {
        self.0.get(tenant_id).cloned().unwrap_or_default()
    }
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_QueryIngestersWithinConfig
#[test]
fn test_querier_query_ingesters_within_config() {
    let now = 1_000_000_000_000;
    let hour = Duration::from_secs(3600).as_millis() as i64;
    assert!(should_query_ingesters(
        Duration::from_secs(3600),
        now,
        now + hour
    ));
    assert!(should_query_ingesters(
        Duration::from_secs(3600),
        now,
        now - 59 * 60 * 1000
    ));
    assert!(should_query_ingesters(
        Duration::ZERO,
        now,
        now - 50 * 60 * 1000
    ));
    assert!(!should_query_ingesters(
        Duration::from_secs(3600),
        now,
        now - 100 * 60 * 1000
    ));
    assert!(!should_query_ingesters(
        Duration::from_secs(3600),
        now,
        now - 61 * 60 * 1000
    ));
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQueryTimeRange
#[test]
fn test_querier_validate_query_time_range() {
    let now = 1_700_000_000_000;
    let five_hours = 5 * 3600 * 1000;
    let engine_lookback = 5 * 60 * 1000;
    let (start, end) =
        validate_query_time_range(now - five_hours, now + 3600 * 1000, now, 0).unwrap();
    assert_eq!(start - engine_lookback, now - five_hours - engine_lookback);
    assert_eq!(end, now + 3600 * 1000);
    let (start, end) =
        validate_query_time_range(now + 50 * 60 * 1000, now + 60 * 60 * 1000, now, 0).unwrap();
    assert_eq!(
        start - engine_lookback,
        now + 50 * 60 * 1000 - engine_lookback
    );
    assert_eq!(end, now + 60 * 60 * 1000);
    assert!(validate_query_time_range(now, now - 1, now, 0).is_err());
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQueryTimeRange_MaxQueryLength
#[test]
fn test_querier_validate_query_time_range_max_query_length() {
    let max = 30 * 24 * 3600 * 1000;
    let start = 1_000_000_000_000;
    let end = start + max + 60 * 1000;
    let err = new_max_query_length_error(end - start, max).to_string();
    assert!(err.contains("the query time range exceeds the limit"));
    assert!(err.contains("err-mimir-max-query-length"));
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQueryTimeRange_MaxQueryLookback
#[test]
fn test_querier_validate_query_time_range_max_query_lookback() {
    let now = 2_000_000_000_000;
    let lookback = 24 * 3600 * 1000;
    let (start, _) = validate_query_time_range(now - 48 * 3600 * 1000, now, now, lookback).unwrap();
    assert_eq!(start, now - lookback);
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQueryTimeRange_MaxLabelsQueryRange
#[test]
fn test_querier_validate_query_time_range_max_labels_query_range() {
    let now = 2_000_000_000_000;
    let max = 6 * 3600 * 1000;
    assert_eq!(
        clamp_to_max_label_query_length(now - 12 * 3600 * 1000, now, now, max),
        now - 6 * 3600 * 1000
    );
    assert_eq!(
        clamp_to_max_label_query_length(now - 12 * 3600 * 1000, now - 3 * 3600 * 1000, now, max),
        now - 9 * 3600 * 1000
    );
    assert_eq!(
        clamp_to_max_label_query_length(now - 12 * 3600 * 1000, now, now, 0),
        now - 12 * 3600 * 1000
    );
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQuery_MaxSeriesQueryLimit
#[test]
fn test_querier_validate_query_max_series_query_limit() {
    for (max, requested, expected) in [
        (0, 1000, 1000),
        (0, 0, 0),
        (1000, 1_000_000, 1000),
        (1000, 0, 1000),
        (1000, 100, 100),
        (100, 100, 100),
    ] {
        assert_eq!(clamp_to_max_limit(requested, max), expected);
    }
    let warning = new_max_limit_error(1_000_000, 1000, MAX_SERIES_QUERY_LIMIT_FLAG);
    assert!(warning
        .to_string()
        .contains("querier.max-series-query-limit"));
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQuery_MaxLabelNamesLimit
#[test]
fn test_querier_validate_query_max_label_names_limit() {
    for (max, requested, expected) in [
        (0, 1000, 1000),
        (1000, 10_000, 1000),
        (1000, 0, 1000),
        (1000, 100, 100),
        (1000, 1000, 1000),
    ] {
        assert_eq!(clamp_to_max_limit(requested, max), expected);
    }
    assert!(
        new_max_limit_error(10_000, 1000, MAX_LABEL_NAMES_LIMIT_FLAG)
            .to_string()
            .contains("querier.max-label-names-limit")
    );
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_ValidateQuery_MaxLabelValuesLimit
#[test]
fn test_querier_validate_query_max_label_values_limit() {
    for (max, requested, expected) in [
        (0, 1000, 1000),
        (1000, 10_000, 1000),
        (1000, 0, 1000),
        (1000, 100, 100),
        (1000, 1000, 1000),
    ] {
        assert_eq!(clamp_to_max_limit(requested, max), expected);
    }
    assert!(
        new_max_limit_error(10_000, 1000, MAX_LABEL_VALUES_LIMIT_FLAG)
            .to_string()
            .contains("querier.max-label-values-limit")
    );
}

// Upstream: pkg/querier/querier_test.go::TestQuerier_QueryStoreAfterConfig
#[test]
fn test_querier_query_store_after_config() {
    let now = 3_000_000_000_000;
    let twelve_hours = 12 * 3600 * 1000;
    assert!(should_query_block_store(Duration::ZERO, now, now));
    assert!(should_query_block_store(
        Duration::from_secs(12 * 3600),
        now,
        now - twelve_hours - 1
    ));
    assert!(!should_query_block_store(
        Duration::from_secs(12 * 3600),
        now,
        now - twelve_hours + 1
    ));
}

// Upstream: pkg/querier/querier_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    assert!(Config::default().validate().is_ok());
    let mut cfg = Config::default();
    cfg.streaming_chunks_per_ingester_series_buffer_size = 0;
    assert!(cfg
        .validate()
        .unwrap_err()
        .contains(STREAMING_CHUNKS_PER_INGESTER_BUFFER_SIZE_FLAG));
    let mut cfg = Config::default();
    cfg.streaming_chunks_per_store_gateway_series_buffer_size = 0;
    assert!(cfg
        .validate()
        .unwrap_err()
        .contains(STREAMING_CHUNKS_PER_STORE_GATEWAY_BUFFER_SIZE_FLAG));
    let mut cfg = Config::default();
    cfg.query_engine = "unknown".into();
    assert!(cfg.validate().is_err());
}

// Upstream: pkg/querier/querier_test.go::TestConfig_ValidateLimits
#[test]
fn test_config_validate_limits() {
    let mut cfg = Config::default();
    let mut limits = Limits::default();
    assert!(cfg.validate_limits(&limits).is_ok());
    cfg.query_store_after = Duration::from_secs(3600);
    assert!(cfg.validate_limits(&limits).is_ok());
    limits.query_ingesters_within = Duration::from_secs(7200);
    assert!(cfg.validate_limits(&limits).is_ok());
    cfg.query_store_after = Duration::from_secs(3 * 3600);
    let err = cfg.validate_limits(&limits).unwrap_err();
    assert!(err.contains(QUERY_INGESTERS_WITHIN_FLAG));
    assert!(err.contains(QUERY_STORE_AFTER_FLAG));
}

// Upstream: pkg/querier/querier_test.go::TestClampMaxTime
#[test]
fn test_clamp_max_time() {
    let now = 4_000_000_000_000;
    let hour = 3600 * 1000;
    assert_eq!(
        clamp_max_time(now - 2 * hour, now, Duration::ZERO),
        now - 2 * hour
    );
    assert_eq!(
        clamp_max_time(now + 2 * hour, now, Duration::ZERO),
        now + 2 * hour
    );
    assert_eq!(
        clamp_max_time(now + 2 * hour, now, Duration::from_secs(3600)),
        now + hour
    );
    assert_eq!(
        clamp_max_time(now - 3 * hour, now, Duration::from_secs(4 * 3600)),
        now - 3 * hour
    );
}

// Upstream: pkg/querier/querier_test.go::TestClampMinTime
#[test]
fn test_clamp_min_time() {
    let now = 4_000_000_000_000;
    let hour = 3600 * 1000;
    assert_eq!(
        clamp_min_time(now - 2 * hour, now, Duration::ZERO),
        now - 2 * hour
    );
    assert_eq!(
        clamp_min_time_signed(now - 48 * hour, now, -24 * hour),
        now - 24 * hour
    );
    assert_eq!(
        clamp_min_time_signed(now - 12 * hour, now - 3 * hour, -6 * hour),
        now - 9 * hour
    );
    assert_eq!(
        clamp_min_time_signed(now - 9 * hour, now, -6 * hour),
        now - 6 * hour
    );
}

// Upstream: pkg/querier/querier_test.go::TestTenantQueryLimitsProvider_MaxEstimatedMemoryConsumptionPerQuery
#[test]
fn test_tenant_query_limits_provider_max_estimated_memory_consumption_per_query() {
    let mut map = HashMap::new();
    for (tenant, limit) in [
        ("user-1", 1000),
        ("user-2", 10),
        ("user-3", 3000),
        ("unlimited-user", 0),
    ] {
        map.insert(
            tenant.to_string(),
            Limits {
                max_estimated_memory_consumption_per_query: limit,
                ..Default::default()
            },
        );
    }
    let provider = TenantQueryLimitsProvider::new(Limits::default(), StaticLimits(map));
    let ids = |values: &[&str]| {
        values
            .iter()
            .map(|value| (*value).to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        provider
            .max_estimated_memory_consumption_per_query(&ids(&["user-1"]))
            .unwrap(),
        1000
    );
    assert_eq!(
        provider
            .max_estimated_memory_consumption_per_query(&ids(&["unlimited-user"]))
            .unwrap(),
        0
    );
    assert_eq!(
        provider
            .max_estimated_memory_consumption_per_query(&ids(&["user-1", "user-2", "user-3"]))
            .unwrap(),
        4010
    );
    assert_eq!(
        provider
            .max_estimated_memory_consumption_per_query(&ids(&[
                "user-1",
                "unlimited-user",
                "user-3"
            ]))
            .unwrap(),
        0
    );
    assert!(provider
        .max_estimated_memory_consumption_per_query(&[])
        .is_err());
}

// Upstream: pkg/querier/querier_test.go::TestTenantQueryLimitsProvider_EnableDelayedNameRemoval
#[test]
fn test_tenant_query_limits_provider_enable_delayed_name_removal() {
    let mut map = HashMap::new();
    for (tenant, enabled) in [
        ("user-1", false),
        ("user-2", true),
        ("user-3", true),
        ("user-4", false),
    ] {
        map.insert(
            tenant.to_string(),
            Limits {
                enable_delayed_name_removal: enabled,
                ..Default::default()
            },
        );
    }
    let provider = TenantQueryLimitsProvider::new(Limits::default(), StaticLimits(map));
    let ids = |values: &[&str]| {
        values
            .iter()
            .map(|value| (*value).to_string())
            .collect::<Vec<_>>()
    };
    assert!(!provider
        .enable_delayed_name_removal(&ids(&["user-1"]))
        .unwrap());
    assert!(provider
        .enable_delayed_name_removal(&ids(&["user-2"]))
        .unwrap());
    assert!(!provider
        .enable_delayed_name_removal(&ids(&["user-4"]))
        .unwrap());
    assert!(provider
        .enable_delayed_name_removal(&ids(&["user-2", "user-3"]))
        .unwrap());
    assert!(provider
        .enable_delayed_name_removal(&ids(&["user-1", "user-2", "user-3"]))
        .is_err());
    assert!(provider
        .enable_delayed_name_removal(&ids(&["user-2", "user-3", "user-4"]))
        .is_err());
    assert!(!provider
        .enable_delayed_name_removal(&ids(&["user-1", "user-4"]))
        .unwrap());
}
