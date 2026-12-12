#![allow(clippy::field_reassign_with_default)]

use mimir_blockbuilder::blockbuilder::*;
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_proto::cortexpb::*;

fn float_req(name: &str, ts: i64, value: f64, created: i64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", name)],
            samples: vec![Sample {
                value,
                timestamp_ms: ts,
            }],
            created_timestamp: created,
            ..Default::default()
        }],
        ..Default::default()
    }
}
fn hist_req(name: &str, ts: i64, count: u64) -> WriteRequest {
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
fn debug2() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = BlockBuilderConfig::default();
    cfg.data_dir = dir.path().to_string_lossy().into_owned();
    cfg.blocks_storage.tsdb.block_ranges_period = vec![mimir_config::GoDuration::from_hours(2)];
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        ..Default::default()
    };
    let overrides = std::sync::Arc::new(Overrides::new(limits));
    let builder = new_tsdb_builder(
        0,
        std::sync::Arc::new(cfg),
        overrides,
        TsdbBuilderMetrics::default(),
    );
    for i in 0..5 {
        let sample_ts = 3_600_000 + i * 1000;
        builder
            .push_to_storage_and_release_request(
                "user1",
                &float_req("float", sample_ts, i as f64, 0),
            )
            .unwrap();
        builder
            .push_to_storage_and_release_request(
                "user1",
                &hist_req("histogram_int", sample_ts, i as u64),
            )
            .unwrap();
    }
    eprintln!("tsdbs before compact={}", builder.tsdbs.lock().len());
    let metas = builder.compact_and_upload(|_, _, _| Ok(())).unwrap();
    eprintln!("metas={}", metas.len());
}

#[test]
fn debug_nhcb() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = BlockBuilderConfig::default();
    cfg.data_dir = dir.path().to_string_lossy().into_owned();
    cfg.blocks_storage.tsdb.block_ranges_period = vec![mimir_config::GoDuration::from_hours(2)];
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        out_of_order_time_window: ModelDuration::from_hours(1),
        ..Default::default()
    };
    let overrides = std::sync::Arc::new(Overrides::new(limits));
    let builder = new_tsdb_builder(
        0,
        std::sync::Arc::new(cfg),
        overrides,
        TsdbBuilderMetrics::default(),
    );
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", "nhcb")],
            histograms: vec![mimir_proto::cortexpb::Histogram {
                count: Some(histogram::Count::CountInt(3)),
                zero_count: Some(histogram::ZeroCount::ZeroCountInt(0)),
                sum: 6.0,
                schema: -53,
                timestamp: 200000,
                custom_values: vec![1.0, 2.0, 5.0],
                positive_spans: vec![mimir_proto::cortexpb::BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 0, 0],
                ..Default::default()
            }],
            created_timestamp: 199900,
            ..Default::default()
        }],
        ..Default::default()
    };
    let res = builder.push_to_storage_and_release_request("user1", &req);
    eprintln!("push={res:?}");
    let db = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    eprintln!(
        "series={} min={} max={}",
        db.db.head().num_series(),
        db.db.head().min_time(),
        db.db.head().max_time()
    );
    let metas = builder.compact_and_upload(|_, _, _| Ok(())).unwrap();
    eprintln!("metas={}", metas.len());
}
