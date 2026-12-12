use std::time::Duration;

use mimir_config::MimirConfig;
use mimir_continuoustest::config::{Config, WriteReadOOOTestConfig};
use mimir_continuoustest::util::WriteProtocol;

#[test]
fn defaults_match_upstream_flag_defaults() {
    let cfg = Config::default();
    assert_eq!("anonymous", cfg.client.tenant_id);
    assert_eq!(1000, cfg.client.write_batch_size);
    assert_eq!(Duration::from_secs(5), cfg.client.write_timeout);
    assert_eq!(WriteProtocol::Prometheus, cfg.client.write_protocol);
    assert_eq!(Duration::from_secs(60), cfg.client.read_timeout);
    assert_eq!("mimir-continuous-test", cfg.client.user_agent);
    assert!(!cfg.client.request_debug);

    assert!(!cfg.manager.smoke_test);
    assert_eq!(Duration::from_secs(300), cfg.manager.run_interval);

    assert_eq!(1000, cfg.write_read_series_test.num_series);
    assert_eq!(
        Duration::from_secs(48 * 3600),
        cfg.write_read_series_test.max_query_age
    );
    assert!(cfg.write_read_series_test.with_floats);
    assert!(!cfg.write_read_series_test.with_histograms);
    assert!(!cfg.write_read_series_test.fan_out_query);

    assert!(!cfg.ingest_storage_record_test.enabled);
    assert_eq!(
        "ingest-storage-record",
        cfg.ingest_storage_record_test.consumer_group
    );
    assert_eq!(
        500_000_000,
        cfg.ingest_storage_record_test.max_jump_limit_per_partition
    );
    assert_eq!(200_000, cfg.ingest_storage_record_test.max_records_per_run);
    assert_eq!(5, cfg.ingest_storage_record_test.records_processed_percent);

    assert!(!cfg.write_read_ooo_test.enabled);
    assert_eq!(5000, cfg.write_read_ooo_test.num_series);
    assert_eq!(
        Duration::from_secs(3600),
        cfg.write_read_ooo_test.max_ooo_lag
    );
    assert_eq!(
        Duration::from_secs(7 * 24 * 3600),
        cfg.write_read_ooo_test.max_query_age
    );
}

#[test]
fn config_from_mimir_defaults() {
    let mimir = MimirConfig::default();
    let cfg = Config::from_mimir_config(&mimir).unwrap();
    assert_eq!("anonymous", cfg.client.tenant_id);
    assert_eq!(1000, cfg.client.write_batch_size);
    assert_eq!(Duration::from_secs(5), cfg.client.write_timeout);
    assert_eq!(WriteProtocol::Prometheus, cfg.client.write_protocol);
    assert_eq!(Duration::from_secs(300), cfg.manager.run_interval);
    assert_eq!(1000, cfg.write_read_series_test.num_series);
    assert_eq!(5000, cfg.write_read_ooo_test.num_series);
}

#[test]
fn ooo_validation_errors_match_upstream_messages() {
    let mut cfg = WriteReadOOOTestConfig {
        num_series: 0,
        ..Default::default()
    };
    assert_eq!(
        "the number of series must be greater than 0",
        cfg.validate().unwrap_err()
    );

    cfg = WriteReadOOOTestConfig {
        max_ooo_lag: Duration::from_secs(3 * 3600),
        ..Default::default()
    };
    let err = cfg.validate().unwrap_err();
    assert!(
        err.contains("the max OOO lag (3h0m0s) must be less than the max write age and OOO window for the cell (1h50m0s)"),
        "{err}"
    );
}

#[test]
fn write_protocol_flag_parsing() {
    assert_eq!(
        WriteProtocol::Prometheus,
        WriteProtocol::parse("prometheus").unwrap()
    );
    assert_eq!(
        WriteProtocol::Prometheus2,
        WriteProtocol::parse("prometheus2").unwrap()
    );
    assert_eq!(
        WriteProtocol::OtlpHttp,
        WriteProtocol::parse("otlp-http").unwrap()
    );
    assert!(WriteProtocol::parse("bogus").is_err());
}
