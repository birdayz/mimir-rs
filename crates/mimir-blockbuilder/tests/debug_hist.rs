#![allow(clippy::field_reassign_with_default)]

use mimir_blockbuilder::blockbuilder::*;
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_config::{LimitsConfig, Overrides};
use mimir_proto::cortexpb::*;
use std::collections::HashMap;

fn histogram_req(name: &str, ts: i64, count: u64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", name)],
            histograms: vec![mimir_proto::cortexpb::Histogram {
                count: Some(histogram::Count::CountInt(count)),
                zero_count: Some(histogram::ZeroCount::ZeroCountInt(0)),
                schema: 0,
                timestamp: ts,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[test]
fn debug_hist() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = BlockBuilderConfig::default();
    cfg.data_dir = dir.path().to_string_lossy().into_owned();
    cfg.blocks_storage.tsdb.block_ranges_period = vec![mimir_config::GoDuration::from_hours(2)];
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        ..Default::default()
    };
    let mut map = HashMap::new();
    map.insert(
        "user1".to_string(),
        LimitsConfig {
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        },
    );
    let overrides = std::sync::Arc::new(Overrides::with_static_map(limits, map));
    let builder = new_tsdb_builder(
        0,
        std::sync::Arc::new(cfg),
        overrides,
        TsdbBuilderMetrics::default(),
    );
    for i in 0..5 {
        let r = histogram_req(&format!("foo{i}"), 3_600_000, 1);
        let res = builder.push_to_storage_and_release_request("user1", &r);
        eprintln!("push {i}: {res:?}");
    }
    let db = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    eprintln!("series={}", db.db.head().num_series());
    let q = db.db.querier(i64::MIN, i64::MAX);
    let s = q.select(false, &[]).unwrap();
    eprintln!("selected {} series", s.len());
    for series in &s {
        eprintln!(
            "{} {:?}",
            series.labels.string_no_space(),
            series.samples.len()
        );
    }
}
