#![allow(clippy::field_reassign_with_default)]

//! Ported from github.com/grafana/mimir/pkg/blockbuilder/config_test.go

use mimir_blockbuilder::config::{BlockBuilderConfig, BlockBuilderSchedulerConfig};

// Upstream: pkg/blockbuilder/config_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    let mut cfg = BlockBuilderConfig {
        instance_id: "instance".into(),
        data_dir: "/tmp/data".into(),
        ..Default::default()
    };
    cfg.kafka.address = mimir_config::StringSliceCSV(vec!["kafka:9092".into()]);
    cfg.kafka.topic = "test".into();
    assert!(cfg.validate().is_ok());

    cfg.instance_id = String::new();
    assert!(cfg
        .validate()
        .unwrap_err()
        .contains("instance id is required"));
    cfg.instance_id = "instance".into();

    cfg.data_dir = String::new();
    assert!(cfg.validate().unwrap_err().contains("data-dir is required"));
    cfg.data_dir = "/tmp/data".into();

    // Kafka validation errors are prefixed with "kafka: ".
    let mut kafka = cfg.kafka.clone();
    kafka.address = mimir_config::StringSliceCSV::default();
    cfg.kafka = kafka;
    let err = cfg.validate().unwrap_err();
    assert!(err.starts_with("kafka: "), "unexpected error: {err}");
}

// Upstream: pkg/blockbuilder/config_test.go::TestConfig_kafkaClientConfigs
#[test]
fn test_config_kafka_client_configs() {
    let mut cfg = BlockBuilderConfig::default();
    cfg.kafka.topic = "ingest".into();
    cfg.kafka.address = mimir_config::StringSliceCSV(vec!["addr-0".into()]);

    // Non-compartment mode: single base config.
    let configs = cfg.kafka_client_configs();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].address.0, vec!["addr-0".to_string()]);

    cfg.compartments.enabled = true;
    cfg.compartments.write.num_compartments = 3;
    cfg.kafka.address =
        mimir_config::StringSliceCSV(vec!["kafka-<write-compartment-id>:9092".into()]);
    let configs = cfg.kafka_client_configs();
    assert_eq!(configs.len(), 3);
    for (i, config) in configs.iter().enumerate() {
        assert_eq!(config.address.0, vec![format!("kafka-{i}:9092")]);
    }
}

#[test]
fn test_scheduler_config_defaults_and_validate() {
    let cfg = BlockBuilderSchedulerConfig::default();
    assert_eq!(cfg.consumer_group, "block-builder");
    assert_eq!(cfg.scheduling_interval.as_nanos(), 60_000_000_000);
    assert_eq!(cfg.job_size.as_nanos(), 3_600_000_000_000);
    assert_eq!(cfg.startup_observe_time.as_nanos(), 60_000_000_000);
    assert_eq!(cfg.job_lease_expiry.as_nanos(), 120_000_000_000);
    assert_eq!(
        cfg.lookback_on_no_commit.as_nanos(),
        6 * 3600 * 1_000_000_000
    );
    assert_eq!(cfg.max_scan_age.as_nanos(), 12 * 3600 * 1_000_000_000);
    assert_eq!(cfg.max_jobs_per_partition, 1);
    assert_eq!(cfg.enqueue_interval.as_nanos(), 2_000_000_000);
    assert_eq!(cfg.job_failures_allowed, 2);
    assert_eq!(cfg.num_clusters(), 1);

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.consumer_group = String::new();
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.scheduling_interval = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.job_size = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.startup_observe_time = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.job_lease_expiry = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.lookback_on_no_commit = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.max_scan_age = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.max_jobs_per_partition = -1;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.enqueue_interval = mimir_config::GoDuration::ZERO;
    assert!(cfg.validate().is_err());

    let mut cfg = BlockBuilderSchedulerConfig::default();
    cfg.job_failures_allowed = -1;
    assert!(cfg.validate().is_err());
}

#[test]
fn test_scheduler_config_yaml_defaults() {
    let yaml = "consumer_group: test-group\njob_size: 2h\n";
    let cfg: BlockBuilderSchedulerConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(cfg.consumer_group, "test-group");
    assert_eq!(cfg.job_size.as_nanos(), 2 * 3600 * 1_000_000_000);
    // Defaults are preserved for unspecified fields.
    assert_eq!(cfg.scheduling_interval.as_nanos(), 60_000_000_000);
}
