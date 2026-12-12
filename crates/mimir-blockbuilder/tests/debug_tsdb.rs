#![allow(clippy::field_reassign_with_default)]

use mimir_blockbuilder::blockbuilder::{new_tsdb_builder, TsdbBuilderMetrics};
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use std::sync::Arc;

#[test]
fn debug_tsdb_build() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = BlockBuilderConfig::default();
    cfg.data_dir = dir.path().to_string_lossy().into_owned();
    cfg.blocks_storage.tsdb.block_ranges_period = vec![mimir_config::GoDuration::from_hours(2)];
    cfg.blocks_storage.tsdb.out_of_order_capacity_max = 32;
    cfg.blocks_storage
        .tsdb
        .early_head_compaction_min_in_memory_series = 0;
    cfg.blocks_storage.tsdb.ship_concurrency = 1;
    cfg.apply_max_global_series_per_user_below = 0;
    let limits = LimitsConfig::default();
    let overrides = Arc::new(Overrides::new(limits));
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_static("__name__", "foo")],
            samples: vec![Sample {
                value: 1.0,
                timestamp_ms: 3_600_000,
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    builder
        .push_to_storage_and_release_request("user1", &req)
        .unwrap();
    let metas = builder
        .compact_and_upload(|_tenant, _dir, _metas| Ok(()))
        .unwrap();
    eprintln!("metas={}", metas.len());
    assert_eq!(metas.len(), 1);
}
