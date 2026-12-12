//! Config serde/defaults parity checks against the Go oracle.
//!
//! Ported from github.com/grafana/mimir/pkg/util/validation/exporter/exporter.go
//! (Config/RingConfig defaults and validate behavior).

use mimir_config::types::StringSliceCSV;
use mimir_overrides_exporter::{
    default_enabled_metric_names, limits_field_registry, Config, RingConfig,
};

#[test]
fn config_yaml_defaults_match_go_flags() {
    let cfg: Config = serde_yaml::from_str("{}").expect("empty config uses defaults");
    assert_eq!(
        cfg.enabled_metrics,
        StringSliceCSV(default_enabled_metric_names())
    );
    assert!(!cfg.ring.enabled);
    assert_eq!(cfg.ring.wait_stability_min_duration.as_nanos(), 0);
    assert_eq!(
        cfg.ring.wait_stability_max_duration.as_nanos(),
        5 * 60 * 1_000_000_000
    );
    assert_eq!(cfg.ring.auto_forget_unhealthy_periods, 4);
    assert_eq!(
        cfg.ring.common.heartbeat_period.as_nanos(),
        15 * 1_000_000_000
    );
    assert_eq!(
        cfg.ring.common.heartbeat_timeout.as_nanos(),
        60 * 1_000_000_000
    );
    assert_eq!(cfg.ring.common.kvstore.store, "memberlist");
    assert_eq!(cfg.ring.common.kvstore.prefix, "collectors/");
}

#[test]
fn config_yaml_enabled_metrics_string_form() {
    let cfg: Config = serde_yaml::from_str("enabled_metrics: ingestion_rate,ingestion_burst_size")
        .expect("csv string");
    assert_eq!(
        cfg.enabled_metrics.0,
        vec![
            "ingestion_rate".to_string(),
            "ingestion_burst_size".to_string()
        ]
    );
}

#[test]
fn config_yaml_ring_inline_common_fields() {
    let cfg: Config = serde_yaml::from_str(
        r#"
ring:
  enabled: true
  heartbeat_period: 3s
  heartbeat_timeout: 10s
  instance_id: instance-1
  instance_addr: 127.0.0.1
  instance_port: 1234
  wait_stability_min_duration: 1s
  wait_stability_max_duration: 2s
  auto_forget_unhealthy_periods: 7
"#,
    )
    .expect("ring config");
    assert!(cfg.ring.enabled);
    assert_eq!(cfg.ring.common.heartbeat_period.as_nanos(), 3_000_000_000);
    assert_eq!(cfg.ring.common.heartbeat_timeout.as_nanos(), 10_000_000_000);
    assert_eq!(cfg.ring.common.instance_id, "instance-1");
    assert_eq!(cfg.ring.common.instance_addr, "127.0.0.1");
    assert_eq!(cfg.ring.common.instance_port, 1234);
    assert_eq!(
        cfg.ring.wait_stability_min_duration.as_nanos(),
        1_000_000_000
    );
    assert_eq!(
        cfg.ring.wait_stability_max_duration.as_nanos(),
        2_000_000_000
    );
    assert_eq!(cfg.ring.auto_forget_unhealthy_periods, 7);
}

#[test]
fn ring_validate_matches_go_error_text() {
    let cfg = RingConfig {
        wait_stability_min_duration: mimir_config::GoDuration::from_secs(10),
        wait_stability_max_duration: mimir_config::GoDuration::from_secs(5),
        ..RingConfig::default()
    };
    assert_eq!(
        cfg.validate().unwrap_err(),
        "-overrides-exporter.ring.wait-stability-max-duration must be greater or equal to -overrides-exporter.ring.wait-stability-min-duration"
    );
}

#[test]
fn config_validate_wraps_ring_error() {
    let cfg = Config {
        ring: RingConfig {
            wait_stability_min_duration: mimir_config::GoDuration::from_secs(10),
            wait_stability_max_duration: mimir_config::GoDuration::from_secs(5),
            ..RingConfig::default()
        },
        ..Config::default()
    };
    assert_eq!(
        cfg.validate().unwrap_err(),
        "invalid overrides-exporter.ring config: -overrides-exporter.ring.wait-stability-max-duration must be greater or equal to -overrides-exporter.ring.wait-stability-min-duration"
    );
}

#[test]
fn limits_registry_matches_go_oracle() {
    // Generated from the Go reflection oracle: 160 yaml-tagged Limits fields.
    let registry = limits_field_registry();
    let names = registry.allowed_metric_names();
    assert_eq!(names.len(), 160);
    assert_eq!(names.first().copied(), Some("max_active_series_per_user"));
    assert_eq!(names.last().copied(), Some("name_validation_scheme"));

    // The 130 exportable fields (128 reflection-exportable plus the two
    // string-backed encoding metrics) are accepted; every other yaml tag is
    // rejected with the Go error.
    let mut accepted = 0;
    for name in &names {
        if registry.validate_metric_name(name).is_ok() {
            accepted += 1;
        }
    }
    assert_eq!(accepted, 130);

    assert_eq!(
        registry.validate_metric_name("not_a_limit").unwrap_err(),
        "enabled-metrics: unknown metric name 'not_a_limit' - must match a yaml tag in the Limits struct"
    );
    assert_eq!(
        registry
            .validate_metric_name("ha_cluster_label")
            .unwrap_err(),
        "enabled-metrics: metric 'ha_cluster_label' has unsupported type string - cannot convert type string to float64"
    );
    assert!(registry
        .validate_metric_name("float_chunk_encoding")
        .is_ok());
    assert!(registry
        .validate_metric_name("histogram_chunk_encoding")
        .is_ok());
}

#[test]
fn config_deserializes_from_mimir_config_overrides_exporter_section() {
    let mut cfg = mimir_config::MimirConfig::default();
    let yaml = br#"
overrides_exporter:
  enabled_metrics: "ingestion_rate,ingestion_burst_size"
  ring:
    enabled: true
    instance_id: instance-1
    wait_stability_min_duration: 1s
    wait_stability_max_duration: 2s
    auto_forget_unhealthy_periods: 7
    kvstore:
      store: inmemory
"#;
    cfg.load_config_from_bytes(yaml, false)
        .expect("load mimir yaml");
    let section = cfg
        .extra_sections
        .get("overrides_exporter")
        .expect("overrides_exporter section");
    let exporter: Config = serde_yaml::from_value(section.clone()).expect("exporter config");
    assert_eq!(
        exporter.enabled_metrics.0,
        vec![
            "ingestion_rate".to_string(),
            "ingestion_burst_size".to_string()
        ]
    );
    assert!(exporter.ring.enabled);
    assert_eq!(exporter.ring.common.instance_id, "instance-1");
    assert_eq!(exporter.ring.common.kvstore.store, "inmemory");
    assert_eq!(
        exporter.ring.wait_stability_min_duration.as_nanos(),
        1_000_000_000
    );
    assert_eq!(
        exporter.ring.wait_stability_max_duration.as_nanos(),
        2_000_000_000
    );
    assert_eq!(exporter.ring.auto_forget_unhealthy_periods, 7);
    assert!(exporter.validate().is_ok());
}

#[test]
fn default_enabled_metrics_are_sorted() {
    let mut expected = vec![
        "ingestion_rate",
        "ingestion_burst_size",
        "max_global_series_per_user",
        "max_global_series_per_metric",
        "max_global_exemplars_per_user",
        "max_fetched_chunks_per_query",
        "max_fetched_series_per_query",
        "max_fetched_chunk_bytes_per_query",
        "ruler_max_rules_per_rule_group",
        "ruler_max_rule_groups_per_tenant",
    ];
    expected.sort();
    assert_eq!(default_enabled_metric_names(), expected);
}
