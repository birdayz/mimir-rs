#![allow(clippy::field_reassign_with_default)]

//! Ported from github.com/grafana/mimir/pkg/blockbuilder/tsdb_test.go

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use mimir_blockbuilder::blockbuilder::{
    new_tsdb_builder, TsdbBuilder, TsdbBuilderMetrics, TsdbTenant,
};
use mimir_blockbuilder::config::BlockBuilderConfig;
use mimir_config::{GoDuration, LimitsConfig, ModelDuration, Overrides};
use mimir_proto::cortexpb::{histogram, LabelPair, Sample, TimeSeries, WriteRequest};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram, HistogramSpan};
use mimir_tsdb::db::{Tsdb, TsdbOptions};
use tempfile::TempDir;

fn builder_config(dir: &Path) -> BlockBuilderConfig {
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

fn make_builder(
    dir: &Path,
    limits: LimitsConfig,
    overrides_map: HashMap<String, LimitsConfig>,
) -> TsdbBuilder {
    let cfg = Arc::new(builder_config(dir));
    let overrides = Arc::new(Overrides::with_static_map(limits, overrides_map));
    new_tsdb_builder(0, cfg, overrides, TsdbBuilderMetrics::default())
}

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

fn histogram_req(name: &str, ts: i64, count: u64, created: i64) -> WriteRequest {
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", name)],
            histograms: vec![mimir_proto::cortexpb::Histogram {
                count: Some(histogram::Count::CountInt(count)),
                zero_count: Some(histogram::ZeroCount::ZeroCountInt(count)),
                zero_threshold: 0.001,
                schema: 0,
                timestamp: ts,
                ..Default::default()
            }],
            created_timestamp: created,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn open_blocks(dir: &Path) -> Tsdb {
    Tsdb::open(dir, TsdbOptions::default()).unwrap()
}

fn compact_upload(builder: &TsdbBuilder) -> Vec<mimir_tsdb::block::BlockMeta> {
    builder
        .compact_and_upload(|_tenant, _dir, _metas| Ok(()))
        .unwrap()
}

/// Compacts and copies each block into a fresh directory, which the caller can
/// open with a separate TSDB to inspect the uploaded blocks (upstream's
/// mockUploaderFunc).
fn compact_upload_to_dir(builder: &TsdbBuilder, dest: &Path) -> Vec<mimir_tsdb::block::BlockMeta> {
    builder
        .compact_and_upload(|_tenant, dir, metas| {
            for meta in metas {
                let source = Path::new(dir).join(meta.ulid.to_string());
                let target = dest.join(meta.ulid.to_string());
                copy_dir_recursive(&source, &target)?;
            }
            Ok(())
        })
        .unwrap()
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), String> {
    std::fs::create_dir_all(dst).map_err(|e| e.to_string())?;
    for entry in std::fs::read_dir(src).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let target = dst.join(entry.file_name());
        if entry.file_type().map_err(|e| e.to_string())?.is_dir() {
            copy_dir_recursive(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), &target).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder
#[test]
fn test_tsdb_builder() {
    let processing_range = 3_600_000i64;
    #[allow(dead_code)]
    struct Case {
        name: &'static str,
        limits: LimitsConfig,
        samples: Vec<(i64, f64)>,
        verify: fn(&[mimir_tsdb::block::BlockMeta]),
    }
    let cases = vec![
        Case {
            name: "current start is at even hour",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (2 * processing_range + 100, 1.0),
                (3 * processing_range + 1, 1.0),
                (3 * processing_range + 2, 1.0),
            ],
            verify: |blocks| {
                assert_eq!(blocks.len(), 1);
                let last_end = 2 * 3_600_000;
                assert_eq!(blocks[0].min_time, last_end);
                assert_eq!(blocks[0].max_time, last_end + 2 * 3_600_000);
            },
        },
        Case {
            name: "current start is at odd hour",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (3 * processing_range + 100, 1.0),
                (4 * processing_range + 1, 1.0),
                (4 * processing_range + 2, 1.0),
            ],
            verify: |blocks| {
                assert_eq!(blocks.len(), 2);
                let curr_end = 4 * 3_600_000;
                assert_eq!(blocks[0].min_time, curr_end - 2 * 3_600_000);
                assert_eq!(blocks[0].max_time, curr_end);
                assert_eq!(blocks[1].min_time, curr_end);
                assert_eq!(blocks[1].max_time, curr_end + 2 * 3_600_000);
            },
        },
        Case {
            name: "out-of-order samples within OOO window",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (2 * processing_range + 1000, 1.0),
                (2 * processing_range + 200, 2.0),
            ],
            verify: |blocks| assert!(!blocks.is_empty()),
        },
        Case {
            name: "out-of-order samples beyond OOO window",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (2 * processing_range + 1000, 1.0),
                (2 * processing_range + 1000 - 1_900_000, 2.0),
            ],
            verify: |blocks| assert!(!blocks.is_empty()),
        },
        Case {
            name: "out-of-order samples for tenant without OOO window",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::ZERO,
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (2 * processing_range + 1000, 1.0),
                (2 * processing_range + 500, 2.0),
            ],
            verify: |blocks| assert!(!blocks.is_empty()),
        },
        Case {
            name: "duplicate samples with different values",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![
                (2 * processing_range + 1000, 1.0),
                (2 * processing_range + 1000, 2.0),
            ],
            verify: |blocks| assert!(!blocks.is_empty()),
        },
        Case {
            name: "samples too old beyond retention",
            limits: LimitsConfig {
                out_of_order_time_window: ModelDuration::from_mins(30),
                native_histograms_ingestion_enabled: true,
                ..Default::default()
            },
            samples: vec![(2 * processing_range + 1000, 1.0), (0, 2.0)],
            verify: |blocks| assert!(!blocks.is_empty()),
        },
    ];

    for case in cases {
        let dir = TempDir::new().unwrap();
        let builder = make_builder(dir.path(), case.limits, HashMap::new());
        for (ts, value) in &case.samples {
            builder
                .push_to_storage_and_release_request("user1", &float_req("foo", *ts, *value, 0))
                .unwrap();
        }
        let tenant = TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        };
        let db = builder.get_or_create_tsdb(tenant.clone()).unwrap();
        assert!(db.db.head().num_series() >= 1);
        let metas = compact_upload(&builder);
        assert!(builder.tsdbs.lock().is_empty());
        (case.verify)(&metas);

        let mut sorted = metas.clone();
        sorted.sort_by_key(|m| m.min_time);
        (case.verify)(&sorted);
        drop(open_blocks(dir.path()));
    }
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_BiggerOOOBlocksForOldSamples
#[test]
fn test_tsdb_builder_bigger_ooo_blocks_for_old_samples() {
    let day = 24 * 3_600_000i64;
    let block_range = 2 * 3_600_000i64;
    for (name, enable, expected) in [
        ("disabled produces 2h blocks", false, vec![block_range; 4]),
        (
            "enabled produces 24h blocks for previous days",
            true,
            vec![day, day, block_range, block_range],
        ),
    ] {
        let dir = TempDir::new().unwrap();
        let mut cfg = builder_config(dir.path());
        cfg.blocks_storage
            .tsdb
            .bigger_out_of_order_blocks_for_old_samples = enable;
        let limits = LimitsConfig {
            out_of_order_time_window: ModelDuration::from_hours(24 * 365),
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        };
        let overrides = Arc::new(Overrides::new(limits));
        let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
        let now = 10 * day + 3 * 3_600_000;
        for ts in [
            now,
            7 * day + 5 * 3_600_000,
            8 * day + 11 * 3_600_000,
            10 * day + 3_600_000,
        ] {
            builder
                .push_to_storage_and_release_request("user1", &float_req("foo", ts, ts as f64, 0))
                .unwrap();
        }
        let mut metas = compact_upload(&builder);
        metas.sort_by_key(|m| m.min_time);
        let ranges: Vec<i64> = metas.iter().map(|m| m.max_time - m.min_time).collect();
        assert_eq!(ranges, expected, "{name}");
    }
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_CompactToReduceInMemorySeries
#[test]
fn test_tsdb_builder_compact_to_reduce_in_memory_series() {
    let dir = TempDir::new().unwrap();
    let mut cfg = builder_config(dir.path());
    cfg.blocks_storage
        .tsdb
        .early_head_compaction_min_in_memory_series = 8;
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
    let ts = 2 * 3_600_000 + 1_800_000;
    for series_id in 0..5 {
        for user in ["user1", "user2", "user3"] {
            builder
                .push_to_storage_and_release_request(
                    user,
                    &float_req(&format!("foo{series_id}"), ts, series_id as f64, 0),
                )
                .unwrap();
        }
    }
    for user in ["user1", "user2", "user3"] {
        let db = builder
            .get_or_create_tsdb(TsdbTenant {
                partition_id: 0,
                tenant_id: user.into(),
            })
            .unwrap();
        assert_eq!(db.db.head().num_series(), 5);
        assert!(db.db.blocks().is_empty());
    }

    builder.compact_to_reduce_in_memory_series().unwrap();

    let mut compacted = 0;
    for user in ["user1", "user2", "user3"] {
        let db = builder
            .get_or_create_tsdb(TsdbTenant {
                partition_id: 0,
                tenant_id: user.into(),
            })
            .unwrap();
        if db.db.head().num_series() == 0 {
            assert!(!db.db.blocks().is_empty());
            compacted += 1;
        }
    }
    assert_eq!(compacted, 2);
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_CompactAndUpload_fail
#[test]
fn test_tsdb_builder_compact_and_upload_fail() {
    let dir = TempDir::new().unwrap();
    let builder = make_builder(dir.path(), LimitsConfig::default(), HashMap::new());
    builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    let err = builder
        .compact_and_upload(|_t, _d, _m| Err("upload failed".into()))
        .unwrap_err();
    assert!(err.contains("upload failed"));
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_CompactAndUpload_verificationFail
#[test]
fn test_tsdb_builder_compact_and_upload_verification_fail() {
    let dir = TempDir::new().unwrap();
    let mut cfg = builder_config(dir.path());
    cfg.verify_blocks_before_upload = true;
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let metrics = TsdbBuilderMetrics::default();
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, metrics.clone());
    builder
        .push_to_storage_and_release_request("user1", &float_req("foo", 1000, 1.0, 0))
        .unwrap();
    *builder.verify_block_fn.lock() =
        Arc::new(|_dir, _mint, _maxt, _check| Err("verification failed".into()));
    let mut uploader_called = false;
    let err = builder
        .compact_and_upload(|_t, _d, _m| {
            uploader_called = true;
            Ok(())
        })
        .unwrap_err();
    assert!(!err.is_empty());
    assert!(!uploader_called);
    assert_eq!(
        metrics
            .block_verification_failed
            .with_label_values(&["0"])
            .get(),
        1.0
    );
    assert!(
        metrics
            .block_verification_duration
            .with_label_values(&["0"])
            .get_sample_count()
            >= 1
    );
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_CompactAndUpload_verificationCanceled
#[test]
fn test_tsdb_builder_compact_and_upload_verification_canceled() {
    let dir = TempDir::new().unwrap();
    let mut cfg = builder_config(dir.path());
    cfg.verify_blocks_before_upload = true;
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let metrics = TsdbBuilderMetrics::default();
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, metrics.clone());
    builder
        .push_to_storage_and_release_request("user1", &float_req("foo", 1000, 1.0, 0))
        .unwrap();
    *builder.verify_block_fn.lock() = Arc::new(|_dir, _mint, _maxt, _check| {
        Err("get postings offset entry: context canceled".into())
    });
    let mut uploader_called = false;
    let err = builder
        .compact_and_upload(|_t, _d, _m| {
            uploader_called = true;
            Ok(())
        })
        .unwrap_err();
    assert!(err.contains("context canceled"));
    assert!(!uploader_called);
    assert_eq!(
        metrics
            .block_verification_failed
            .with_label_values(&["0"])
            .get(),
        0.0
    );
    assert_eq!(
        metrics
            .block_verification_duration
            .with_label_values(&["0"])
            .get_sample_count(),
        0
    );
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilder_CompactAndUpload_verificationDisabled
#[test]
fn test_tsdb_builder_compact_and_upload_verification_disabled() {
    let dir = TempDir::new().unwrap();
    let mut cfg = builder_config(dir.path());
    cfg.verify_blocks_before_upload = false;
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let metrics = TsdbBuilderMetrics::default();
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, metrics.clone());
    builder
        .push_to_storage_and_release_request("user1", &float_req("foo", 1000, 1.0, 0))
        .unwrap();
    let shipper_dir = TempDir::new().unwrap();
    let mut called = false;
    builder
        .compact_and_upload(|_t, dir, metas| {
            called = true;
            for meta in metas {
                let source = Path::new(dir).join(meta.ulid.to_string());
                let target = shipper_dir.path().join(meta.ulid.to_string());
                std::fs::rename(&source, &target).unwrap();
            }
            Ok(())
        })
        .unwrap();
    assert!(called);
    assert_eq!(
        metrics
            .block_verification_failed
            .with_label_values(&["0"])
            .get(),
        0.0
    );
    assert_eq!(
        metrics
            .block_verification_duration
            .with_label_values(&["0"])
            .get_sample_count(),
        0
    );
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestProcessingEmptyRequest
#[test]
fn test_processing_empty_request() {
    let dir = TempDir::new().unwrap();
    let builder = make_builder(dir.path(), LimitsConfig::default(), HashMap::new());
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_static("foo", "bar")],
            samples: vec![],
            ..Default::default()
        }],
        ..Default::default()
    };
    builder
        .push_to_storage_and_release_request("1", &req)
        .unwrap();
    let req = WriteRequest::default();
    builder
        .push_to_storage_and_release_request("1", &req)
        .unwrap();
    let db = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "1".into(),
        })
        .unwrap();
    assert_eq!(db.db.head().num_series(), 0);
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilderLimits
#[test]
fn test_tsdb_builder_limits() {
    let dir = TempDir::new().unwrap();
    let limits = LimitsConfig {
        max_global_series_per_user: 30,
        native_histograms_ingestion_enabled: true,
        ..Default::default()
    };
    let mut map = HashMap::new();
    map.insert(
        "user1".to_string(),
        LimitsConfig {
            max_global_series_per_user: 30,
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        },
    );
    map.insert(
        "user2".to_string(),
        LimitsConfig {
            max_global_series_per_user: 150,
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        },
    );
    let mut cfg = builder_config(dir.path());
    cfg.apply_max_global_series_per_user_below = 50;
    let overrides = Arc::new(Overrides::with_static_map(limits, map));
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
    let ts = 2 * 3_600_000 + 1_800_000;
    for series_id in 1..=100 {
        for user in ["user1", "user2"] {
            let req = if series_id % 2 == 0 {
                float_req(&format!("foo{series_id}"), ts, series_id as f64, 0)
            } else {
                histogram_req(&format!("foo{series_id}"), ts, 1, 0)
            };
            builder
                .push_to_storage_and_release_request(user, &req)
                .unwrap();
        }
    }
    let user1 = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    assert_eq!(user1.db.head().num_series(), 30);
    let user2 = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user2".into(),
        })
        .unwrap();
    assert_eq!(user2.db.head().num_series(), 100);
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilderNativeHistogramEnabledError
#[test]
fn test_tsdb_builder_native_histogram_enabled_error() {
    let dir = TempDir::new().unwrap();
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        ..Default::default()
    };
    let mut map = HashMap::new();
    map.insert(
        "user1".into(),
        LimitsConfig {
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        },
    );
    map.insert(
        "user2".into(),
        LimitsConfig {
            native_histograms_ingestion_enabled: false,
            ..Default::default()
        },
    );
    let mut cfg = builder_config(dir.path());
    cfg.apply_max_global_series_per_user_below = 0;
    let overrides = Arc::new(Overrides::with_static_map(limits, map));
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
    let ts = 2 * 3_600_000 + 1_800_000;
    for series_id in 1..=100 {
        for user in ["user1", "user2"] {
            builder
                .push_to_storage_and_release_request(
                    user,
                    &histogram_req(&format!("foo{series_id}"), ts, 1, 0),
                )
                .unwrap();
        }
    }
    let user1 = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    assert_eq!(user1.db.head().num_series(), 100);
    let user2 = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user2".into(),
        })
        .unwrap();
    assert_eq!(user2.db.head().num_series(), 0);
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestBuilderCreatedTimestamp
#[test]
fn test_builder_created_timestamp() {
    let processing_range = 100_000i64;
    let last_end = 2 * processing_range;
    let curr_end = 3 * processing_range;
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        ..Default::default()
    };
    let dir = TempDir::new().unwrap();
    let builder = make_builder(dir.path(), limits, HashMap::new());

    // All cases share one metric name/series, matching the upstream test, so duplicate
    // created-timestamp zero samples are discarded by TSDB.
    let inputs: Vec<(Vec<(i64, f64)>, i64)> = vec![
        (
            vec![(last_end - 50000 + 100, 1.0), (last_end - 50000 + 300, 2.0)],
            last_end - 50000 + 200,
        ),
        (vec![(last_end + 100, 3.0)], last_end - 50000 + 200),
        (
            vec![(last_end + 300, 4.0), (last_end + 400, 5.0)],
            last_end + 200,
        ),
        (vec![(last_end + 500, 6.0)], last_end + 200),
        (
            vec![(last_end + 600, 7.0), (last_end + 800, 8.0)],
            last_end + 700,
        ),
        (vec![], last_end + 1000),
        (
            vec![(curr_end - 200, 9.0), (curr_end + 200, 10.0)],
            curr_end - 100,
        ),
    ];
    for (samples, created) in inputs {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![LabelPair::from_strs("__name__", "metric")],
                samples: samples
                    .iter()
                    .map(|(ts, v)| Sample {
                        value: *v,
                        timestamp_ms: *ts,
                    })
                    .collect(),
                created_timestamp: created,
                ..Default::default()
            }],
            ..Default::default()
        };
        builder
            .push_to_storage_and_release_request("user1", &req)
            .unwrap();
    }
    let db = builder
        .get_or_create_tsdb(TsdbTenant {
            partition_id: 0,
            tenant_id: "user1".into(),
        })
        .unwrap();
    let q = db.db.querier(i64::MIN, i64::MAX);
    let matcher = mimir_tsdb::matcher::LabelMatcher::new(
        mimir_tsdb::matcher::MatchType::RegexMatch,
        "__name__",
        ".+",
    )
    .unwrap();
    let series = q.select(false, &[matcher]).unwrap();
    let mut got: Vec<(i64, f64)> = Vec::new();
    for s in series {
        for sample in s.samples {
            if let mimir_tsdb::compact::SampleValue::Float(v) = sample.value {
                got.push((sample.t, v));
            }
        }
    }
    got.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mut expected = vec![
        (last_end - 50000 + 100, 1.0),
        (last_end - 50000 + 200, 0.0),
        (last_end - 50000 + 300, 2.0),
        (last_end + 100, 3.0),
        (last_end + 200, 0.0),
        (last_end + 300, 4.0),
        (last_end + 400, 5.0),
        (last_end + 500, 6.0),
        (last_end + 600, 7.0),
        (last_end + 700, 0.0),
        (last_end + 800, 8.0),
        (curr_end - 200, 9.0),
        (curr_end - 100, 0.0),
        (curr_end + 200, 10.0),
    ];
    expected.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(got, expected);
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestTSDBBuilderChunkEncoding
#[test]
fn test_tsdb_builder_chunk_encoding() {
    for (name, float_enc, hist_enc, created) in [
        ("defaults", "", "", false),
        ("xor", "xor", "", false),
        ("xor2", "xor2", "", false),
        ("histogram", "", "histogram", false),
        ("histogram_st", "", "histogram_st", false),
        ("xor2 and histogram_st", "xor2", "histogram_st", false),
        ("xor with created timestamp", "xor", "", true),
        ("xor2 with created timestamp", "xor2", "", true),
        (
            "xor2 and histogram_st with created timestamp",
            "xor2",
            "histogram_st",
            true,
        ),
    ] {
        let dir = TempDir::new().unwrap();
        let limits = LimitsConfig {
            float_chunk_encoding: float_enc.into(),
            histogram_chunk_encoding: hist_enc.into(),
            native_histograms_ingestion_enabled: true,
            ..Default::default()
        };
        let builder = make_builder(dir.path(), limits, HashMap::new());
        let ts = 2 * 3_600_000 + 1_800_000;
        for i in 0..5 {
            let sample_ts = ts + i * 1000;
            let mut req = float_req("float", sample_ts, i as f64, 0);
            if created {
                req.timeseries[0].created_timestamp = ts - 500;
            }
            builder
                .push_to_storage_and_release_request("user1", &req)
                .unwrap();
            let mut req = histogram_req("histogram_int", sample_ts, i as u64, 0);
            if created {
                req.timeseries[0].created_timestamp = ts - 500;
            }
            builder
                .push_to_storage_and_release_request("user1", &req)
                .unwrap();
        }
        let shipper_dir = TempDir::new().unwrap();
        let metas = compact_upload_to_dir(&builder, shipper_dir.path());
        assert!(!metas.is_empty(), "{name}");
        let db = open_blocks(shipper_dir.path());
        let blocks = db.blocks();
        assert!(!blocks.is_empty(), "{name}");
        let expected_float = if float_enc == "xor2" { 4 } else { 1 };
        let expected_hist = if hist_enc == "histogram_st" { 5 } else { 2 };
        let mut saw_float = false;
        let mut saw_hist = false;
        for block in &blocks {
            let chunks = block.chunks();
            let index = block.index();
            let refs = index
                .postings("__name__", &["float", "histogram_int"])
                .unwrap();
            for ref_id in refs {
                let (labels, chunk_metas) = index.series(ref_id).unwrap();
                let series_name = labels.get("__name__").to_string();
                for cm in chunk_metas {
                    let chunk = chunks.chunk(cm.ref_id).unwrap();
                    let enc = chunk.encoding() as u8;
                    if series_name == "float" {
                        saw_float = true;
                        assert_eq!(enc, expected_float, "{name} float encoding");
                    } else {
                        saw_hist = true;
                        assert_eq!(enc, expected_hist, "{name} histogram encoding");
                    }
                }
            }
        }
        assert!(saw_float, "{name}: no float chunk found");
        assert!(saw_hist, "{name}: no histogram chunk found");
    }
}

// Upstream: pkg/blockbuilder/tsdb_test.go::TestBuilderCreatedTimestampCustomBucketsHistogram
#[test]
fn test_builder_created_timestamp_custom_buckets_histogram() {
    let dir = TempDir::new().unwrap();
    let limits = LimitsConfig {
        native_histograms_ingestion_enabled: true,
        out_of_order_time_window: ModelDuration::from_hours(1),
        ..Default::default()
    };
    let builder = make_builder(dir.path(), limits, HashMap::new());
    let ts = 200_000i64;
    let mut req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", "nhcb")],
            histograms: vec![mimir_proto::cortexpb::Histogram {
                count: Some(histogram::Count::CountInt(3)),
                zero_count: Some(histogram::ZeroCount::ZeroCountInt(0)),
                sum: 6.0,
                schema: -53,
                timestamp: ts,
                custom_values: vec![1.0, 2.0, 5.0],
                positive_spans: vec![mimir_proto::cortexpb::BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 0, 0],
                ..Default::default()
            }],
            created_timestamp: ts - 100,
            ..Default::default()
        }],
        ..Default::default()
    };
    req.timeseries[0].created_timestamp = ts - 100;
    builder
        .push_to_storage_and_release_request("user1", &req)
        .unwrap();
    let metas = compact_upload(&builder);
    assert!(!metas.is_empty());
}

#[allow(dead_code)]
fn _assert_types(_: Histogram, _: FloatHistogram, _: HistogramSpan, _: CounterResetHint) {}

#[test]
fn test_verify_block_helper() {
    let dir = TempDir::new().unwrap();
    let builder = make_builder(dir.path(), LimitsConfig::default(), HashMap::new());
    builder
        .push_to_storage_and_release_request("user1", &float_req("foo", 1000, 1.0, 0))
        .unwrap();
    let metas = builder
        .compact_and_upload(|_tenant, dir, metas| {
            for meta in metas {
                let block_dir = Path::new(dir).join(meta.ulid.to_string());
                mimir_blockbuilder::blockbuilder::tsdb::verify_block(
                    &block_dir,
                    meta.min_time,
                    meta.max_time,
                    true,
                )?;
            }
            Ok(())
        })
        .unwrap();
    assert!(!metas.is_empty());
}

#[test]
fn test_sparse_header_file_contents() {
    use flate2::read::GzDecoder;
    use mimir_blockbuilder::blockbuilder::sparse_header::{Sparse, Symbols};
    use prost::Message;
    use std::io::Read;

    let dir = TempDir::new().unwrap();
    let mut cfg = builder_config(dir.path());
    cfg.generate_sparse_index_headers = true;
    cfg.blocks_storage
        .bucket_store
        .postings_offsets_in_mem_sampling = 1;
    let overrides = Arc::new(Overrides::new(LimitsConfig::default()));
    let builder = new_tsdb_builder(0, Arc::new(cfg), overrides, TsdbBuilderMetrics::default());
    builder
        .push_to_storage_and_release_request("user1", &float_req("foo", 1000, 1.0, 0))
        .unwrap();
    let mut captured = None;
    builder
        .compact_and_upload(|_tenant, dir, metas| {
            let block_dir = Path::new(dir).join(metas[0].ulid.to_string());
            let mut bytes = Vec::new();
            GzDecoder::new(std::fs::File::open(block_dir.join("sparse-index-header")).unwrap())
                .read_to_end(&mut bytes)
                .unwrap();
            captured = Some(bytes);
            Ok(())
        })
        .unwrap();
    let bytes = captured.unwrap();
    let sparse = Sparse::decode(bytes.as_slice()).unwrap();
    let symbols: &Symbols = sparse.symbols.as_ref().unwrap();
    assert!(symbols.symbols_count > 0);
    assert!(!symbols.offsets.is_empty());
    assert_eq!(symbols.offsets[0], 8);
    let table = sparse.postings_offset_table.as_ref().unwrap();
    assert_eq!(table.posting_offset_in_memory_sampling, 1);
    let name_values = table.postings.get("__name__").unwrap();
    assert!(name_values
        .offsets
        .iter()
        .any(|offset| offset.value == "foo"));
    assert!(name_values.last_val_offset > 0);
}

// Parallel ingestion writers create distinct series of one tenant concurrently; the last series
// slot must go to exactly one of them.
#[test]
fn test_tsdb_builder_parallel_writers_cannot_both_claim_the_last_series_slot() {
    const WRITERS: usize = 8;
    let dir = TempDir::new().unwrap();
    let limits = LimitsConfig {
        max_global_series_per_user: 1,
        ..Default::default()
    };
    let mut cfg = builder_config(dir.path());
    cfg.apply_max_global_series_per_user_below = 50;
    let overrides = Arc::new(Overrides::new(limits));
    let builder = Arc::new(new_tsdb_builder(
        0,
        Arc::new(cfg),
        overrides,
        TsdbBuilderMetrics::default(),
    ));
    let ts = 2 * 3_600_000 + 1_800_000;
    for round in 0..100 {
        let tenant = format!("user{round}");
        let barrier = Arc::new(std::sync::Barrier::new(WRITERS));
        let threads: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let builder = Arc::clone(&builder);
                let barrier = Arc::clone(&barrier);
                let tenant = tenant.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let _ = builder.push_to_storage_and_release_request(
                        &tenant,
                        &float_req(&format!("foo{writer}"), ts, 1.0, 0),
                    );
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let db = builder
            .get_or_create_tsdb(TsdbTenant {
                partition_id: 0,
                tenant_id: tenant.clone(),
            })
            .unwrap();
        assert_eq!(db.db.head().num_series(), 1, "round {round}");
    }
}
