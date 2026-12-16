#![allow(clippy::field_reassign_with_default)]

//! The uploaded `meta.json` is the compacted block's meta, copied verbatim (Go
//! `pkg/blockbuilder/blockbuilder.go` uploadBlocks): parents are never invented or dropped and
//! `thanos.version` is omitted.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use mimir_blockbuilder::blockbuilder::tsdb::block_meta_for_upload;
use mimir_blockbuilder::blockbuilder::{new_tsdb_builder, TsdbBuilderMetrics};
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_config::{GoDuration, LimitsConfig, ModelDuration, Overrides};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use mimir_tsdb::block::{BlockDesc, BlockMeta};

fn req(ts: i64, value: f64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", "ooo_metric")],
            samples: vec![Sample {
                value,
                timestamp_ms: ts,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn config(dir: &Path) -> BlockBuilderConfig {
    let mut cfg = BlockBuilderConfig::default();
    cfg.data_dir = dir.to_string_lossy().into_owned();
    cfg.blocks_storage.tsdb.block_ranges_period = vec![GoDuration::from_hours(2)];
    cfg.blocks_storage.tsdb.out_of_order_capacity_max = 32;
    cfg.blocks_storage
        .tsdb
        .early_head_compaction_min_in_memory_series = 0;
    cfg.blocks_storage.tsdb.ship_concurrency = 1;
    cfg.apply_max_global_series_per_user_below = 0;
    cfg
}

fn json(meta: &BlockMeta, dir: &Path) -> serde_json::Value {
    serde_json::to_value(block_meta_for_upload(meta, dir, true)).unwrap()
}

#[test]
fn uploaded_meta_keeps_the_parents_real_ooo_compaction_produced() {
    let dir = tempfile::tempdir().unwrap();
    let limits = LimitsConfig {
        out_of_order_time_window: ModelDuration::from_mins(30),
        ..Default::default()
    };
    let builder = new_tsdb_builder(
        0,
        Arc::new(config(dir.path())),
        Arc::new(Overrides::with_static_map(limits, HashMap::new())),
        TsdbBuilderMetrics::default(),
    );
    builder
        .push_to_storage_and_release_request("tenant", &req(1_700_000_000_000, 1.0))
        .unwrap();
    builder
        .push_to_storage_and_release_request("tenant", &req(1_700_000_000_000 - 600_000, 2.0))
        .unwrap();
    let metas = builder.compact_and_upload(|_, _, _| Ok(())).unwrap();
    let ooo: Vec<&BlockMeta> = metas
        .iter()
        .filter(|m| m.compaction.from_out_of_order())
        .collect();
    assert_eq!(ooo.len(), 1, "{metas:?}");
    let nil = BlockDesc {
        ulid: ulid::Ulid::nil(),
        min_time: 0,
        max_time: 0,
    };
    assert_eq!(ooo[0].compaction.parents, vec![nil]);

    let uploaded = json(ooo[0], dir.path());
    let parents = uploaded["compaction"]["parents"].as_array().unwrap();
    assert_eq!(parents.len(), 1, "{uploaded}");
    assert_eq!(parents[0]["ulid"], ulid::Ulid::nil().to_string());
    assert!(uploaded["thanos"].get("version").is_none(), "{uploaded}");
    assert_eq!(uploaded["thanos"]["source"], "block-builder");
}

#[test]
fn uploaded_meta_neither_invents_nor_replaces_parents() {
    let dir = tempfile::tempdir().unwrap();

    let mut meta = BlockMeta {
        ulid: ulid::Ulid::from_parts(1_700_000_000_000, 1),
        min_time: 0,
        max_time: 1_000,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: None,
    };
    meta.compaction.set_out_of_order();
    let uploaded = json(&meta, dir.path());
    assert!(
        uploaded["compaction"]
            .get("parents")
            .is_none_or(|p| p.is_null() || p.as_array().unwrap().is_empty()),
        "{uploaded}"
    );

    let parent = BlockDesc {
        ulid: ulid::Ulid::from_parts(1_700_000_000_000, 42),
        min_time: 1_000,
        max_time: 2_000,
    };
    meta.compaction.parents = vec![parent.clone()];
    let uploaded = json(&meta, dir.path());
    let parents = uploaded["compaction"]["parents"].as_array().unwrap();
    assert_eq!(parents.len(), 1, "{uploaded}");
    assert_eq!(parents[0]["ulid"], parent.ulid.to_string());
    assert_eq!(parents[0]["minTime"], 1_000);
    assert_eq!(parents[0]["maxTime"], 2_000);
}
