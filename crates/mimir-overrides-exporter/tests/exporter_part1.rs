//! Upstream tests for pkg/util/validation/exporter (part 1).
//!
//! Ported from github.com/grafana/mimir/pkg/util/validation/exporter/exporter_test.go

use std::sync::Arc;

use mimir_config::limits::{BlockedQuery, LimitedQuery, LimitsConfig};
use mimir_config::types::StringSliceCSV;
use mimir_overrides_exporter::{
    default_enabled_metric_names, float_chunk_encoding_metric_value,
    histogram_chunk_encoding_metric_value, Config, ExportedMetric, OverridesExporter,
    FLOAT_CHUNK_ENCODING, HISTOGRAM_CHUNK_ENCODING, INGESTION_ARTIFICIAL_DELAY,
    MAX_GLOBAL_METADATA_PER_METRIC, MAX_GLOBAL_METRICS_WITH_METADATA_PER_USER,
    NOTIFICATION_RATE_LIMIT, REQUEST_BURST_SIZE, REQUEST_RATE,
};

mod common;
use common::*;

fn new_exporter(
    config: Config,
    defaults: LimitsConfig,
    limits: Option<Arc<dyn mimir_overrides_exporter::TenantLimits>>,
) -> OverridesExporter {
    OverridesExporter::new(config, Arc::new(defaults), limits, nop_logger(), None)
        .expect("create exporter")
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_noConfig
#[test]
fn test_overrides_exporter_no_config() {
    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        LimitsConfig::default(),
        None,
    );

    // With no updated override configurations, there should be no override metrics
    assert_eq!(collect_and_count(&exporter, "cortex_limits_overrides"), 0);

    // The defaults should exist though
    assert_eq!(collect_and_count(&exporter, "cortex_limits_defaults"), 10);
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_emptyConfig
#[test]
fn test_overrides_exporter_empty_config() {
    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        LimitsConfig::default(),
        Some(make_tenant_limits(vec![])),
    );

    // With no updated override configurations, there should be no override metrics
    assert_eq!(collect_and_count(&exporter, "cortex_limits_overrides"), 0);

    // The defaults should exist though
    assert_eq!(collect_and_count(&exporter, "cortex_limits_defaults"), 10);
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_withConfig
#[test]
fn test_overrides_exporter_with_config() {
    let tenant_limits = vec![(
        "tenant-a",
        LimitsConfig {
            ingestion_rate: 10.0,
            ingestion_burst_size: 11,
            ingestion_artificial_delay: mimir_config::ModelDuration::from_millis(100),
            max_global_series_per_user: 12,
            max_global_series_per_metric: 13,
            max_global_exemplars_per_user: 14,
            max_fetched_chunks_per_query: 15,
            max_fetched_series_per_query: 16,
            max_fetched_chunk_bytes_per_query: 17,
            ruler_max_rules_per_rule_group: 19,
            ruler_max_rule_groups_per_tenant: 20,
            ..LimitsConfig::zeroed()
        },
    )];

    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        LimitsConfig {
            ingestion_rate: 22.0,
            ingestion_burst_size: 23,
            ingestion_artificial_delay: mimir_config::ModelDuration::from_millis(200),
            max_global_series_per_user: 24,
            max_global_series_per_metric: 25,
            max_global_exemplars_per_user: 26,
            max_fetched_chunks_per_query: 27,
            max_fetched_series_per_query: 28,
            max_fetched_chunk_bytes_per_query: 29,
            ruler_max_rules_per_rule_group: 31,
            ruler_max_rule_groups_per_tenant: 32,
            ..LimitsConfig::zeroed()
        },
        Some(make_tenant_limits(tenant_limits)),
    );
    let limits_metrics = r#"
# HELP cortex_limits_overrides Resource limit overrides applied to tenants
# TYPE cortex_limits_overrides gauge
cortex_limits_overrides{limit_name="ingestion_rate",user="tenant-a"} 10
cortex_limits_overrides{limit_name="ingestion_burst_size",user="tenant-a"} 11
cortex_limits_overrides{limit_name="max_global_series_per_user",user="tenant-a"} 12
cortex_limits_overrides{limit_name="max_global_series_per_metric",user="tenant-a"} 13
cortex_limits_overrides{limit_name="max_global_exemplars_per_user",user="tenant-a"} 14
cortex_limits_overrides{limit_name="max_fetched_chunks_per_query",user="tenant-a"} 15
cortex_limits_overrides{limit_name="max_fetched_series_per_query",user="tenant-a"} 16
cortex_limits_overrides{limit_name="max_fetched_chunk_bytes_per_query",user="tenant-a"} 17
cortex_limits_overrides{limit_name="ruler_max_rules_per_rule_group",user="tenant-a"} 19
cortex_limits_overrides{limit_name="ruler_max_rule_groups_per_tenant",user="tenant-a"} 20
"#;

    // Make sure each override matches the values from the supplied Limit
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_overrides"]).unwrap();

    let limits_metrics = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="ingestion_rate"} 22
cortex_limits_defaults{limit_name="ingestion_burst_size"} 23
cortex_limits_defaults{limit_name="max_global_series_per_user"} 24
cortex_limits_defaults{limit_name="max_global_series_per_metric"} 25
cortex_limits_defaults{limit_name="max_global_exemplars_per_user"} 26
cortex_limits_defaults{limit_name="max_fetched_chunks_per_query"} 27
cortex_limits_defaults{limit_name="max_fetched_series_per_query"} 28
cortex_limits_defaults{limit_name="max_fetched_chunk_bytes_per_query"} 29
cortex_limits_defaults{limit_name="ruler_max_rules_per_rule_group"} 31
cortex_limits_defaults{limit_name="ruler_max_rule_groups_per_tenant"} 32
"#;
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_withConfigButOnlyNonExportedValues
#[test]
fn test_overrides_exporter_with_config_but_only_non_exported_values() {
    let default_limits = LimitsConfig {
        ingestion_rate: 22.0,
        ingestion_burst_size: 23,
        ingestion_artificial_delay: mimir_config::ModelDuration::from_millis(200),
        max_global_series_per_user: 24,
        max_global_series_per_metric: 25,
        max_global_exemplars_per_user: 26,
        max_fetched_chunks_per_query: 27,
        max_fetched_series_per_query: 28,
        max_fetched_chunk_bytes_per_query: 29,
        ruler_max_rules_per_rule_group: 31,
        ruler_max_rule_groups_per_tenant: 32,
        ..LimitsConfig::zeroed()
    };

    let mut tenant = default_limits.clone();
    tenant.ruler_alerting_rules_evaluation_enabled = true;
    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        default_limits,
        Some(make_tenant_limits(vec![("tenant-a", tenant)])),
    );

    // With no updated override configurations, there should be no override metrics
    assert_eq!(collect_and_count(&exporter, "cortex_limits_overrides"), 0);

    let limits_metrics = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="ingestion_rate"} 22
cortex_limits_defaults{limit_name="ingestion_burst_size"} 23
cortex_limits_defaults{limit_name="max_global_series_per_user"} 24
cortex_limits_defaults{limit_name="max_global_series_per_metric"} 25
cortex_limits_defaults{limit_name="max_global_exemplars_per_user"} 26
cortex_limits_defaults{limit_name="max_fetched_chunks_per_query"} 27
cortex_limits_defaults{limit_name="max_fetched_series_per_query"} 28
cortex_limits_defaults{limit_name="max_fetched_chunk_bytes_per_query"} 29
cortex_limits_defaults{limit_name="ruler_max_rules_per_rule_group"} 31
cortex_limits_defaults{limit_name="ruler_max_rule_groups_per_tenant"} 32
"#;
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_withEnabledMetricsConfig
#[test]
fn test_overrides_exporter_with_enabled_metrics_config() {
    let tenant_limits = vec![(
        "tenant-a",
        LimitsConfig {
            ingestion_artificial_delay: mimir_config::ModelDuration::from_millis(100),
            request_rate: 10.0,
            request_burst_size: 11,
            max_global_metadata_per_user: 12,
            max_global_metadata_per_metric: 13,
            alertmanager_notification_rate_limit: 40.0,
            alertmanager_max_dispatcher_aggregation_groups: 41,
            alertmanager_max_alerts_count: 42,
            alertmanager_max_alerts_size_bytes: 43,
            ..LimitsConfig::zeroed()
        },
    )];

    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(vec![
                INGESTION_ARTIFICIAL_DELAY.to_string(),
                MAX_GLOBAL_METRICS_WITH_METADATA_PER_USER.to_string(),
                MAX_GLOBAL_METADATA_PER_METRIC.to_string(),
                REQUEST_RATE.to_string(),
                REQUEST_BURST_SIZE.to_string(),
                NOTIFICATION_RATE_LIMIT.to_string(),
                "alertmanager_max_dispatcher_aggregation_groups".to_string(),
                "alertmanager_max_alerts_count".to_string(),
                "alertmanager_max_alerts_size_bytes".to_string(),
            ]),
            ..Config::default()
        },
        LimitsConfig {
            ingestion_artificial_delay: mimir_config::ModelDuration::from_millis(200),
            request_rate: 22.0,
            request_burst_size: 23,
            max_global_metadata_per_user: 24,
            max_global_metadata_per_metric: 25,
            alertmanager_notification_rate_limit: 50.0,
            alertmanager_max_dispatcher_aggregation_groups: 51,
            alertmanager_max_alerts_count: 52,
            alertmanager_max_alerts_size_bytes: 53,
            ..LimitsConfig::zeroed()
        },
        Some(make_tenant_limits(tenant_limits)),
    );
    let limits_metrics = r#"
# HELP cortex_limits_overrides Resource limit overrides applied to tenants
# TYPE cortex_limits_overrides gauge
cortex_limits_overrides{limit_name="ingestion_artificial_delay",user="tenant-a"} 0.1
cortex_limits_overrides{limit_name="request_rate",user="tenant-a"} 10
cortex_limits_overrides{limit_name="request_burst_size",user="tenant-a"} 11
cortex_limits_overrides{limit_name="max_global_metadata_per_user",user="tenant-a"} 12
cortex_limits_overrides{limit_name="max_global_metadata_per_metric",user="tenant-a"} 13
cortex_limits_overrides{limit_name="alertmanager_notification_rate_limit",user="tenant-a"} 40
cortex_limits_overrides{limit_name="alertmanager_max_dispatcher_aggregation_groups",user="tenant-a"} 41
cortex_limits_overrides{limit_name="alertmanager_max_alerts_count",user="tenant-a"} 42
cortex_limits_overrides{limit_name="alertmanager_max_alerts_size_bytes",user="tenant-a"} 43
"#;

    // Make sure each override matches the values from the supplied Limit
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_overrides"]).unwrap();

    let limits_metrics = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="ingestion_artificial_delay"} 0.2
cortex_limits_defaults{limit_name="request_rate"} 22
cortex_limits_defaults{limit_name="request_burst_size"} 23
cortex_limits_defaults{limit_name="max_global_metadata_per_user"} 24
cortex_limits_defaults{limit_name="max_global_metadata_per_metric"} 25
cortex_limits_defaults{limit_name="alertmanager_notification_rate_limit"} 50
cortex_limits_defaults{limit_name="alertmanager_max_dispatcher_aggregation_groups"} 51
cortex_limits_defaults{limit_name="alertmanager_max_alerts_count"} 52
cortex_limits_defaults{limit_name="alertmanager_max_alerts_size_bytes"} 53
"#;
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_withExtraMetrics
#[test]
fn test_overrides_exporter_with_extra_metrics() {
    let tenant_limits = vec![(
        "tenant-a",
        LimitsConfig {
            ingestion_rate: 10.0,
            ingestion_burst_size: 11,
            max_global_series_per_user: 12,
            max_global_series_per_metric: 13,
            max_global_exemplars_per_user: 14,
            max_fetched_chunks_per_query: 15,
            max_fetched_series_per_query: 16,
            max_fetched_chunk_bytes_per_query: 17,
            ruler_max_rules_per_rule_group: 19,
            ruler_max_rule_groups_per_tenant: 20,
            ..LimitsConfig::zeroed()
        },
    )];

    let config = Config {
        enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
        extra_metrics: vec![
            ExportedMetric::new("custom_extra_limit", |l: &LimitsConfig| {
                if l.ruler_alerting_rules_evaluation_enabled {
                    1.0
                } else {
                    0.0
                }
            }),
            ExportedMetric::new("custom_extra_constant_limit", |_l: &LimitsConfig| {
                // Constant value won't be exported in per-tenant overrides.
                1234.0
            }),
        ],
        ..Config::default()
    };

    let exporter = new_exporter(
        config,
        LimitsConfig {
            ingestion_rate: 22.0,
            ingestion_burst_size: 23,
            max_global_series_per_user: 24,
            max_global_series_per_metric: 25,
            max_global_exemplars_per_user: 26,
            max_fetched_chunks_per_query: 27,
            max_fetched_series_per_query: 28,
            max_fetched_chunk_bytes_per_query: 29,
            ruler_max_rules_per_rule_group: 31,
            ruler_max_rule_groups_per_tenant: 32,
            ruler_alerting_rules_evaluation_enabled: true,
            ..LimitsConfig::zeroed()
        },
        Some(make_tenant_limits(tenant_limits)),
    );
    let limits_metrics = r#"
# HELP cortex_limits_overrides Resource limit overrides applied to tenants
# TYPE cortex_limits_overrides gauge
cortex_limits_overrides{limit_name="custom_extra_limit",user="tenant-a"} 0
cortex_limits_overrides{limit_name="ingestion_rate",user="tenant-a"} 10
cortex_limits_overrides{limit_name="ingestion_burst_size",user="tenant-a"} 11
cortex_limits_overrides{limit_name="max_global_series_per_user",user="tenant-a"} 12
cortex_limits_overrides{limit_name="max_global_series_per_metric",user="tenant-a"} 13
cortex_limits_overrides{limit_name="max_global_exemplars_per_user",user="tenant-a"} 14
cortex_limits_overrides{limit_name="max_fetched_chunks_per_query",user="tenant-a"} 15
cortex_limits_overrides{limit_name="max_fetched_series_per_query",user="tenant-a"} 16
cortex_limits_overrides{limit_name="max_fetched_chunk_bytes_per_query",user="tenant-a"} 17
cortex_limits_overrides{limit_name="ruler_max_rules_per_rule_group",user="tenant-a"} 19
cortex_limits_overrides{limit_name="ruler_max_rule_groups_per_tenant",user="tenant-a"} 20
"#;

    // Make sure each override matches the values from the supplied Limit
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_overrides"]).unwrap();

    let limits_metrics = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="custom_extra_limit"} 1
cortex_limits_defaults{limit_name="custom_extra_constant_limit"} 1234
cortex_limits_defaults{limit_name="ingestion_rate"} 22
cortex_limits_defaults{limit_name="ingestion_burst_size"} 23
cortex_limits_defaults{limit_name="max_global_series_per_user"} 24
cortex_limits_defaults{limit_name="max_global_series_per_metric"} 25
cortex_limits_defaults{limit_name="max_global_exemplars_per_user"} 26
cortex_limits_defaults{limit_name="max_fetched_chunks_per_query"} 27
cortex_limits_defaults{limit_name="max_fetched_series_per_query"} 28
cortex_limits_defaults{limit_name="max_fetched_chunk_bytes_per_query"} 29
cortex_limits_defaults{limit_name="ruler_max_rules_per_rule_group"} 31
cortex_limits_defaults{limit_name="ruler_max_rule_groups_per_tenant"} 32
"#;
    collect_and_compare(&exporter, limits_metrics, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_withRing
#[tokio::test]
async fn test_overrides_exporter_with_ring() {
    use std::time::Duration;

    use mimir_common::services::{
        start_and_await_running, stop_and_await_terminated, ServiceContext,
    };
    use mimir_overrides_exporter::ring::{ring_op, LEADER_TOKEN, RING_KEY};
    use mimir_overrides_exporter::{KvMock, RingConfig};
    use mimir_proto::ringpb::Desc;
    use mimir_ring::kv::inmemory::InMemoryKv;
    use mimir_ring::kv::{cas_typed, KvClient};
    use mimir_ring::ring::model::ring_desc_codec;

    let tenant_limits = vec![(
        "tenant-a",
        LimitsConfig {
            ingestion_rate: 10.0,
            ..LimitsConfig::zeroed()
        },
    )];

    let ring_store = Arc::new(InMemoryKv::new(ring_desc_codec()));
    let kv: Arc<dyn KvClient> = ring_store.clone();

    let mut cfg1 = Config {
        ring: RingConfig {
            enabled: true,
            ..RingConfig::default()
        },
        enabled_metrics: StringSliceCSV(Vec::new()),
        ..Config::default()
    };
    cfg1.ring.common.kv_mock = Some(KvMock(ring_store));
    cfg1.ring.common.instance_port = 1234;
    cfg1.ring.common.heartbeat_period = mimir_config::GoDuration::from_secs(15);
    cfg1.ring.common.heartbeat_timeout = mimir_config::GoDuration::from_secs(60);

    // Create an empty ring.
    let ctx = ServiceContext::background();
    cas_typed(kv.as_ref(), RING_KEY, |_| Ok(Some((Desc::default(), true))))
        .await
        .expect("create empty ring");

    // Create an overrides-exporter.
    cfg1.ring.common.instance_id = "overrides-exporter-1".to_string();
    cfg1.ring.common.instance_addr = "1.2.3.1".to_string();
    let e1 = new_exporter(
        cfg1.clone(),
        LimitsConfig::zeroed(),
        Some(make_tenant_limits(tenant_limits.clone())),
    );
    let l1 = e1.ring().expect("ring enabled").lifecycler().clone();
    start_and_await_running(ctx.clone(), &e1)
        .await
        .expect("start e1");
    // Wait until it has received the ring update.
    poll_until(Duration::from_secs(5), || {
        e1.ring()
            .and_then(|r| r.client().get_all_healthy(ring_op()).ok())
            .map(|rs| rs.includes(l1.instance_addr()))
            .unwrap_or(false)
    })
    .await;

    // Set leader token.
    let l1_id = l1.instance_id().to_string();
    cas_typed::<Desc, _>(kv.as_ref(), RING_KEY, move |current| {
        let mut desc = current.cloned().unwrap_or_default();
        if let Some(instance) = desc.ingesters.get_mut(&l1_id) {
            instance.tokens = vec![LEADER_TOKEN + 1];
        }
        Ok(Some((desc, true)))
    })
    .await
    .expect("set leader token");

    // Wait for update of token.
    poll_until(Duration::from_secs(5), || {
        e1.ring()
            .and_then(|r| r.client().get_all_healthy(ring_op()).ok())
            .and_then(|rs| rs.instances.first().map(|i| i.tokens.clone()))
            .map(|tokens| tokens == vec![LEADER_TOKEN + 1])
            .unwrap_or(false)
    })
    .await;

    // This instance is now the only ring member and should export metrics.
    assert!(has_override_metrics(&e1));

    // Register a second instance.
    let mut cfg2 = cfg1.clone();
    cfg2.ring.common.instance_id = "overrides-exporter-2".to_string();
    cfg2.ring.common.instance_addr = "1.2.3.2".to_string();
    let e2 = new_exporter(
        cfg2,
        LimitsConfig::zeroed(),
        Some(make_tenant_limits(tenant_limits)),
    );
    start_and_await_running(ctx.clone(), &e2)
        .await
        .expect("start e2");
    // Wait until it has registered itself to the ring and both overrides-exporter
    // instances got the updated ring.
    poll_until(Duration::from_secs(5), || {
        let e1_ring = e1.ring().expect("e1 ring");
        let e2_ring = e2.ring().expect("e2 ring");
        let rs1 = e1_ring.client().get_all_healthy(ring_op());
        let rs2 = e2_ring.client().get_all_healthy(ring_op());
        match (rs1, rs2) {
            (Ok(rs1), Ok(rs2)) => {
                rs1.includes(e2_ring.lifecycler().instance_addr())
                    && rs2.includes(e1_ring.lifecycler().instance_addr())
            }
            _ => false,
        }
    })
    .await;

    // Only the leader instance (owner of the special token) should export metrics.
    assert!(has_override_metrics(&e1));
    assert!(!has_override_metrics(&e2));

    stop_and_await_terminated(ctx.clone(), &e1)
        .await
        .expect("stop e1");
    stop_and_await_terminated(ctx, &e2).await.expect("stop e2");
}

fn has_override_metrics(exporter: &OverridesExporter) -> bool {
    collect_and_count(exporter, "cortex_limits_overrides") > 0
}

async fn poll_until(timeout: std::time::Duration, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if condition() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("condition not met within {timeout:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_floatChunkEncoding
#[test]
fn test_overrides_exporter_float_chunk_encoding() {
    let tenant_limits = vec![
        (
            "tenant-xor2",
            LimitsConfig {
                float_chunk_encoding: "xor2".to_string(),
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-xor",
            LimitsConfig {
                float_chunk_encoding: "xor".to_string(),
                ..LimitsConfig::zeroed()
            },
        ),
    ];

    // float_chunk_encoding is opt-in: it must be explicitly enabled.
    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(vec![FLOAT_CHUNK_ENCODING.to_string()]),
            ..Config::default()
        },
        LimitsConfig::default(), // Default FloatChunkEncoding "" maps to xor (4).
        Some(make_tenant_limits(tenant_limits)),
    );

    let expected_overrides = r#"
# HELP cortex_limits_overrides Resource limit overrides applied to tenants
# TYPE cortex_limits_overrides gauge
cortex_limits_overrides{limit_name="float_chunk_encoding",user="tenant-xor2"} 7
"#;
    collect_and_compare(&exporter, expected_overrides, &["cortex_limits_overrides"]).unwrap();

    let expected_defaults = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="float_chunk_encoding"} 4
"#;
    collect_and_compare(&exporter, expected_defaults, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestFloatChunkEncodingMetricValue
#[test]
fn test_float_chunk_encoding_metric_value() {
    assert_eq!(
        float_chunk_encoding_metric_value(&LimitsConfig {
            float_chunk_encoding: "xor".to_string(),
            ..LimitsConfig::zeroed()
        }),
        4.0
    );
    assert_eq!(
        float_chunk_encoding_metric_value(&LimitsConfig {
            float_chunk_encoding: "xor2".to_string(),
            ..LimitsConfig::zeroed()
        }),
        7.0
    );
    assert_eq!(
        mimir_config::FLOAT_CHUNK_ENCODING_VALUES.len(),
        2,
        "an encoding was added to the limit, give it a metric value"
    );
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestConfig_Validate_floatChunkEncoding
#[test]
fn test_config_validate_float_chunk_encoding() {
    // float_chunk_encoding is a string limit, but it is exportable through a dedicated getter.
    let cfg = Config {
        enabled_metrics: StringSliceCSV(vec![FLOAT_CHUNK_ENCODING.to_string()]),
        ring: mimir_overrides_exporter::RingConfig {
            enabled: false,
            ..Default::default()
        },
        ..Config::default()
    };
    assert!(cfg.validate().is_ok());
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_histogramChunkEncoding
#[test]
fn test_overrides_exporter_histogram_chunk_encoding() {
    let tenant_limits = vec![
        (
            "tenant-histogram-st",
            LimitsConfig {
                histogram_chunk_encoding: "histogram_st".to_string(),
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-histogram",
            LimitsConfig {
                histogram_chunk_encoding: "histogram".to_string(),
                ..LimitsConfig::zeroed()
            },
        ),
    ];

    // histogram_chunk_encoding is opt-in: it must be explicitly enabled.
    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(vec![HISTOGRAM_CHUNK_ENCODING.to_string()]),
            ..Config::default()
        },
        LimitsConfig::default(), // Default HistogramChunkEncoding "" maps to histogram (5).
        Some(make_tenant_limits(tenant_limits)),
    );

    let expected_overrides = r#"
# HELP cortex_limits_overrides Resource limit overrides applied to tenants
# TYPE cortex_limits_overrides gauge
cortex_limits_overrides{limit_name="histogram_chunk_encoding",user="tenant-histogram-st"} 8
"#;
    collect_and_compare(&exporter, expected_overrides, &["cortex_limits_overrides"]).unwrap();

    let expected_defaults = r#"
# HELP cortex_limits_defaults Resource limit defaults for tenants without overrides
# TYPE cortex_limits_defaults gauge
cortex_limits_defaults{limit_name="histogram_chunk_encoding"} 5
"#;
    collect_and_compare(&exporter, expected_defaults, &["cortex_limits_defaults"]).unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestHistogramChunkEncodingMetricValue
#[test]
fn test_histogram_chunk_encoding_metric_value() {
    assert_eq!(
        histogram_chunk_encoding_metric_value(&LimitsConfig {
            histogram_chunk_encoding: "histogram".to_string(),
            ..LimitsConfig::zeroed()
        }),
        5.0
    );
    assert_eq!(
        histogram_chunk_encoding_metric_value(&LimitsConfig {
            histogram_chunk_encoding: "histogram_st".to_string(),
            ..LimitsConfig::zeroed()
        }),
        8.0
    );
    assert_eq!(
        mimir_config::HISTOGRAM_CHUNK_ENCODING_VALUES.len(),
        2,
        "an encoding was added to the limit, give it a metric value"
    );
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestConfig_Validate_histogramChunkEncoding
#[test]
fn test_config_validate_histogram_chunk_encoding() {
    // histogram_chunk_encoding is a string limit, but it is exportable through a dedicated getter.
    let cfg = Config {
        enabled_metrics: StringSliceCSV(vec![HISTOGRAM_CHUNK_ENCODING.to_string()]),
        ring: mimir_overrides_exporter::RingConfig {
            enabled: false,
            ..Default::default()
        },
        ..Config::default()
    };
    assert!(cfg.validate().is_ok());
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_blockedAndLimitedQueryRuleExpiry
#[test]
fn test_overrides_exporter_blocked_and_limited_query_rule_expiry() {
    let earlier = "2026-06-30T00:00:00Z";
    let later = "2026-12-31T00:00:00Z";
    let earlier_unix = 1782777600;
    let later_unix = 1798675200;

    let blocked = |pattern: &str, id: &str, expires_at: Option<&str>| BlockedQuery {
        pattern: pattern.to_string(),
        id: id.to_string(),
        expires_at: expires_at.map(str::to_string),
        ..BlockedQuery::default()
    };
    let limited = |query: &str, id: &str, expires_at: Option<&str>| LimitedQuery {
        query: query.to_string(),
        id: id.to_string(),
        expires_at: expires_at.map(str::to_string),
        ..LimitedQuery::default()
    };

    let tenant_limits = vec![
        (
            "tenant-with-id-and-expiry",
            LimitsConfig {
                blocked_queries: vec![blocked("rate(metric_counter[5m])", "block-1", Some(later))],
                limited_queries: vec![limited("rate(metric_counter[5m])", "limit-1", Some(later))],
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-with-duplicate-id",
            LimitsConfig {
                // Two rules sharing the same id: the exported series must be the earlier of
                // the two, and there must be exactly one series.
                blocked_queries: vec![
                    blocked("rate(metric_counter[5m])", "block-dup", Some(later)),
                    blocked("sum(metric_counter)", "block-dup", Some(earlier)),
                ],
                limited_queries: vec![
                    limited("rate(metric_counter[5m])", "limit-dup", Some(later)),
                    limited("sum(metric_counter)", "limit-dup", Some(earlier)),
                ],
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-with-expiry-no-id",
            LimitsConfig {
                // Rules without an id are grouped under an empty id, keyed on the earliest
                // expiry among them.
                blocked_queries: vec![
                    blocked("rate(metric_counter[5m])", "", Some(later)),
                    blocked("sum(metric_counter)", "", Some(earlier)),
                ],
                limited_queries: vec![
                    limited("rate(metric_counter[5m])", "", Some(later)),
                    limited("sum(metric_counter)", "", Some(earlier)),
                ],
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-with-neither",
            LimitsConfig {
                blocked_queries: vec![blocked("rate(metric_counter[5m])", "", None)],
                limited_queries: vec![limited("rate(metric_counter[5m])", "", None)],
                ..LimitsConfig::zeroed()
            },
        ),
    ];

    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        LimitsConfig::zeroed(),
        Some(make_tenant_limits(tenant_limits)),
    );

    let expected_blocked_expiry = format!(
        r#"
# HELP cortex_blocked_query_rule_expires_at Unix timestamp of the earliest expires_at among a tenant's blocked-query rules sharing the same id (rules without an id are grouped under an empty id). Informational only — does not affect enforcement.
# TYPE cortex_blocked_query_rule_expires_at gauge
cortex_blocked_query_rule_expires_at{{id="",user="tenant-with-expiry-no-id"}} {earlier_unix}
cortex_blocked_query_rule_expires_at{{id="block-1",user="tenant-with-id-and-expiry"}} {later_unix}
cortex_blocked_query_rule_expires_at{{id="block-dup",user="tenant-with-duplicate-id"}} {earlier_unix}
"#
    );
    collect_and_compare(
        &exporter,
        &expected_blocked_expiry,
        &["cortex_blocked_query_rule_expires_at"],
    )
    .unwrap();

    let expected_limited_expiry = format!(
        r#"
# HELP cortex_limited_query_rule_expires_at Unix timestamp of the earliest expires_at among a tenant's limited-query (rate-limit) rules sharing the same id (rules without an id are grouped under an empty id). Informational only — does not affect enforcement.
# TYPE cortex_limited_query_rule_expires_at gauge
cortex_limited_query_rule_expires_at{{id="",user="tenant-with-expiry-no-id"}} {earlier_unix}
cortex_limited_query_rule_expires_at{{id="limit-1",user="tenant-with-id-and-expiry"}} {later_unix}
cortex_limited_query_rule_expires_at{{id="limit-dup",user="tenant-with-duplicate-id"}} {earlier_unix}
"#
    );
    collect_and_compare(
        &exporter,
        &expected_limited_expiry,
        &["cortex_limited_query_rule_expires_at"],
    )
    .unwrap();
}

// Upstream: pkg/util/validation/exporter/exporter_test.go::TestOverridesExporter_blockedLabelNamesForLabelValueBytes
#[test]
fn test_overrides_exporter_blocked_label_names_for_label_value_bytes() {
    let tenant_limits = vec![
        (
            "tenant-with-blocks",
            LimitsConfig {
                blocked_label_names_for_label_value_bytes: StringSliceCSV(vec![
                    "logs".to_string(),
                    "message".to_string(),
                ]),
                ..LimitsConfig::zeroed()
            },
        ),
        (
            "tenant-with-one-block",
            LimitsConfig {
                blocked_label_names_for_label_value_bytes: StringSliceCSV(vec!["logs".to_string()]),
                ..LimitsConfig::zeroed()
            },
        ),
        ("tenant-without-blocks", LimitsConfig::zeroed()),
    ];

    let exporter = new_exporter(
        Config {
            enabled_metrics: StringSliceCSV(default_enabled_metric_names()),
            ..Config::default()
        },
        LimitsConfig::zeroed(),
        Some(make_tenant_limits(tenant_limits)),
    );

    let expected = r#"
# HELP cortex_limits_blocked_label_names_for_label_value_bytes Set to 1 for each label name blocked for a tenant by blocked_label_names_for_label_value_bytes.
# TYPE cortex_limits_blocked_label_names_for_label_value_bytes gauge
cortex_limits_blocked_label_names_for_label_value_bytes{label_name="logs",user="tenant-with-blocks"} 1
cortex_limits_blocked_label_names_for_label_value_bytes{label_name="logs",user="tenant-with-one-block"} 1
cortex_limits_blocked_label_names_for_label_value_bytes{label_name="message",user="tenant-with-blocks"} 1
"#;
    collect_and_compare(
        &exporter,
        expected,
        &["cortex_limits_blocked_label_names_for_label_value_bytes"],
    )
    .unwrap();
}
