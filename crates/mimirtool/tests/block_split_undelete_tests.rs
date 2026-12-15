use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{
    upload_block, BlockMeta, BlockMetaCompaction, BlockStats, SourceType, ThanosMeta,
    DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME, TSDB_VERSION_1,
};
use mimir_storage::tsdb_blocks::block::index::{
    read_block_series, update_stats, write_block, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};
use mimir_storage::tsdb_blocks::block::markers::{
    deletion_mark_filepath, no_compact_mark_filepath,
};
use mimir_tsdb::chunkenc::{EncodedChunk, XorChunk};
use mimirtool::commands::blocks::split::{split_blocks, split_local_block, SplitConfig};
use mimirtool::commands::blocks::undelete::{
    build_restore, delete_markers_shadowing_target, get_blocks_from_json, get_blocks_from_lines,
    handle_delete_markers, handle_no_compact_marker, list_global_markers, restore,
    version_to_restore, GlobalMarkerState, RestoreInfo, Version, VersionInfo,
};
use ulid::Ulid;

const HOUR_MS: i64 = 60 * 60 * 1000;

fn xor_chunk(samples: &[(i64, f64)]) -> ChunkMeta {
    let mut chunk = XorChunk::new();
    {
        let mut app = chunk.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    chunk.compact();

    let encoded = EncodedChunk::Xor(chunk);
    let data = encoded.as_bytes().to_vec();
    let num_samples = encoded.num_samples() as u64;
    ChunkMeta {
        ref_id: 0,
        min_time: samples.first().map_or(0, |s| s.0),
        max_time: samples.last().map_or(0, |s| s.0),
        chunk: ChunkData {
            encoding: ChunkEncoding::Xor,
            num_samples,
            data,
        },
    }
}

fn build_series_spec(start_of_day: i64) -> Vec<SeriesEntry> {
    vec![
        SeriesEntry {
            labels: vec![(
                "__name__".to_string(),
                "1_series_with_one_chunk_with_samples_covering_multiple_days".to_string(),
            )],
            chunks: vec![xor_chunk(&[
                (start_of_day + 10 * 60 * 1000, 1.0),
                (start_of_day + 12 * HOUR_MS, 2.0),
                (start_of_day + 24 * HOUR_MS, 3.0),
                (start_of_day + 36 * HOUR_MS, 4.0),
                (start_of_day + 48 * HOUR_MS, 5.0),
            ])],
        },
        SeriesEntry {
            labels: vec![(
                "__name__".to_string(),
                "2_series_with_multiple_chunks_not_crossing_24h_boundary".to_string(),
            )],
            chunks: vec![
                xor_chunk(&[(start_of_day, 1.0), (start_of_day + 12 * HOUR_MS, 2.0)]),
                xor_chunk(&[
                    (start_of_day + 24 * HOUR_MS, 3.0),
                    (start_of_day + 36 * HOUR_MS, 4.0),
                ]),
                xor_chunk(&[(start_of_day + 48 * HOUR_MS, 5.0)]),
            ],
        },
        SeriesEntry {
            labels: vec![(
                "__name__".to_string(),
                "3_series_with_samples_on_second_day".to_string(),
            )],
            chunks: vec![xor_chunk(&[
                (start_of_day + 24 * HOUR_MS, 1.0),
                (start_of_day + 25 * HOUR_MS, 2.0),
                (start_of_day + 26 * HOUR_MS, 3.0),
            ])],
        },
    ]
}

fn generate_block_from_spec(parent: &std::path::Path, mut specs: Vec<SeriesEntry>) -> BlockMeta {
    let id = Ulid::new();
    let min_time = specs
        .iter()
        .flat_map(|s| s.chunks.iter().map(|c| c.min_time))
        .min()
        .unwrap();
    let max_time = specs
        .iter()
        .flat_map(|s| s.chunks.iter().map(|c| c.max_time))
        .max()
        .unwrap()
        + 1;

    let mut stats = BlockStats::default();
    for series in &specs {
        update_stats(&mut stats, 1, &series.chunks);
    }

    let meta = BlockMeta {
        ulid: id,
        min_time,
        max_time,
        stats,
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            source: SourceType::Empty,
            ..Default::default()
        },
    };
    let dir = parent.join(id.to_string());
    write_block(&dir, &meta, &mut specs).unwrap();
    meta
}

fn list_series_and_chunks_from_block(block_dir: &std::path::Path) -> Vec<SeriesEntry> {
    read_block_series(block_dir).unwrap()
}

fn assert_labels(actual: &[(String, String)], expected_name: &str) {
    assert_eq!(
        actual,
        &[("__name__".to_string(), expected_name.to_string())]
    );
}

// Upstream: pkg/mimirtool/commands/blocks/split/split_test.go::TestSplitBlocks
#[test]
#[allow(non_snake_case)]
fn TestSplitBlocks() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let bucket_dir = tempfile::tempdir().unwrap();
        let bkt = BucketClient::new_filesystem(bucket_dir.path()).unwrap();
        let output_dir = tempfile::tempdir().unwrap();
        let blocks_dir = tempfile::tempdir().unwrap();

        let start_of_day = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64)
            / (24 * HOUR_MS)
            * (24 * HOUR_MS);
        let specs = build_series_spec(start_of_day);
        let meta = generate_block_from_spec(blocks_dir.path(), specs);
        let block_dir = blocks_dir.path().join(meta.ulid.to_string());
        upload_block(&bkt, &block_dir, Some(meta)).await.unwrap();

        for dry_run in [true, false] {
            let cfg = SplitConfig {
                output_dir: output_dir.path().to_path_buf(),
                block_concurrency: 2,
                max_block_duration: Duration::from_secs(24 * 60 * 60),
                dry_run,
                ..Default::default()
            };
            split_blocks(&bkt, &cfg).await.unwrap();

            let entries = std::fs::read_dir(&cfg.output_dir).unwrap().count();
            assert_eq!(entries, if dry_run { 0 } else { 3 });
        }
    });
}

// Upstream: pkg/mimirtool/commands/blocks/split/split_test.go::TestSplitLocalBlock
#[test]
#[allow(non_snake_case)]
fn TestSplitLocalBlock() {
    let dir = tempfile::tempdir().unwrap();
    let start_of_day = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64)
        / (24 * HOUR_MS)
        * (24 * HOUR_MS);

    let specs = build_series_spec(start_of_day);
    let meta = generate_block_from_spec(dir.path(), specs);
    let block_dir = dir.path().join(meta.ulid.to_string());

    let blocks = split_local_block(
        dir.path(),
        &block_dir,
        &meta,
        Duration::from_secs(24 * 60 * 60),
        true,
    )
    .unwrap();

    assert_eq!(blocks.len(), 3);

    // First block.
    {
        let spec = list_series_and_chunks_from_block(&dir.path().join(blocks[0].to_string()));

        assert_labels(
            &spec[0].labels,
            "1_series_with_one_chunk_with_samples_covering_multiple_days",
        );
        assert_eq!(spec[0].chunks.len(), 1);
        assert_eq!(spec[0].chunks[0].chunk.num_samples, 2);
        assert_eq!(spec[0].chunks[0].min_time, start_of_day + 10 * 60 * 1000);
        assert_eq!(spec[0].chunks[0].max_time, start_of_day + 12 * HOUR_MS);

        assert_labels(
            &spec[1].labels,
            "2_series_with_multiple_chunks_not_crossing_24h_boundary",
        );
        assert_eq!(spec[1].chunks.len(), 1);
        assert_eq!(spec[1].chunks[0].chunk.num_samples, 2);
        assert_eq!(spec[1].chunks[0].min_time, start_of_day);
        assert_eq!(spec[1].chunks[0].max_time, start_of_day + 12 * HOUR_MS);

        assert_eq!(spec.len(), 2);
    }

    // Second block has all three series.
    {
        let spec = list_series_and_chunks_from_block(&dir.path().join(blocks[1].to_string()));

        assert_labels(
            &spec[0].labels,
            "1_series_with_one_chunk_with_samples_covering_multiple_days",
        );
        assert_eq!(spec[0].chunks.len(), 1);
        assert_eq!(spec[0].chunks[0].chunk.num_samples, 2);
        assert_eq!(spec[0].chunks[0].min_time, start_of_day + 24 * HOUR_MS);
        assert_eq!(spec[0].chunks[0].max_time, start_of_day + 36 * HOUR_MS);

        assert_labels(
            &spec[1].labels,
            "2_series_with_multiple_chunks_not_crossing_24h_boundary",
        );
        assert_eq!(spec[1].chunks.len(), 1);
        assert_eq!(spec[1].chunks[0].chunk.num_samples, 2);
        assert_eq!(spec[1].chunks[0].min_time, start_of_day + 24 * HOUR_MS);
        assert_eq!(spec[1].chunks[0].max_time, start_of_day + 36 * HOUR_MS);

        assert_labels(&spec[2].labels, "3_series_with_samples_on_second_day");
        assert_eq!(spec[2].chunks.len(), 1);
        assert_eq!(spec[2].chunks[0].chunk.num_samples, 3);
        assert_eq!(spec[2].chunks[0].min_time, start_of_day + 24 * HOUR_MS);
        assert_eq!(spec[2].chunks[0].max_time, start_of_day + 26 * HOUR_MS);

        assert_eq!(spec.len(), 3);
    }

    // Last block, only has series 1 and 2 again.
    {
        let spec = list_series_and_chunks_from_block(&dir.path().join(blocks[2].to_string()));

        assert_labels(
            &spec[0].labels,
            "1_series_with_one_chunk_with_samples_covering_multiple_days",
        );
        assert_eq!(spec[0].chunks.len(), 1);
        assert_eq!(spec[0].chunks[0].chunk.num_samples, 1);
        assert_eq!(spec[0].chunks[0].min_time, start_of_day + 48 * HOUR_MS);
        assert_eq!(spec[0].chunks[0].max_time, start_of_day + 48 * HOUR_MS);

        assert_labels(
            &spec[1].labels,
            "2_series_with_multiple_chunks_not_crossing_24h_boundary",
        );
        assert_eq!(spec[1].chunks.len(), 1);
        assert_eq!(spec[1].chunks[0].chunk.num_samples, 1);
        assert_eq!(spec[1].chunks[0].min_time, start_of_day + 48 * HOUR_MS);
        assert_eq!(spec[1].chunks[0].max_time, start_of_day + 48 * HOUR_MS);

        assert_eq!(spec.len(), 2);
    }
}

type BlocksCase = (
    &'static str,
    String,
    fn(&str) -> bool,
    Option<BTreeMap<String, Vec<Ulid>>>,
    bool,
);
type VersionCase = (
    &'static str,
    Vec<Version>,
    Option<i64>,
    Option<Version>,
    bool,
);
type ShadowingCase = (&'static str, Vec<Version>, Option<(usize, usize)>);

fn ids() -> Vec<Ulid> {
    (0..2).map(|i| Ulid::from_parts(i, 0)).collect()
}

fn nop_tenant_filter(_tenant: &str) -> bool {
    true
}

fn exclude_tenant2(tenant: &str) -> bool {
    tenant != "tenant2"
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestBlocksFromJSON
#[test]
#[allow(non_snake_case)]
fn TestBlocksFromJSON() {
    let ids = ids();
    let valid = serde_json::json!({
        "tenant1": [ids[0].to_string(), ids[1].to_string()],
        "tenant2": [ids[0].to_string(), ids[1].to_string()],
    })
    .to_string();

    let all = BTreeMap::from([
        ("tenant1".to_string(), ids.clone()),
        ("tenant2".to_string(), ids.clone()),
    ]);
    let filtered = BTreeMap::from([("tenant1".to_string(), ids.clone())]);

    let cases: Vec<BlocksCase> = vec![
        ("valid", valid.clone(), nop_tenant_filter, Some(all), false),
        (
            "valid, filtered",
            valid,
            exclude_tenant2,
            Some(filtered),
            false,
        ),
        ("invalid", "}{".to_string(), nop_tenant_filter, None, true),
    ];

    for (name, content, filter, expected, expect_error) in cases {
        let result = get_blocks_from_json(content.as_bytes(), filter);
        if expect_error {
            assert!(result.is_err(), "{name}");
        } else {
            assert_eq!(result.unwrap(), expected.unwrap(), "{name}");
        }
    }
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestGetBlocksFromLines
#[test]
#[allow(non_snake_case)]
fn TestGetBlocksFromLines() {
    let ids = ids();
    let valid = [
        format!("tenant1/{}", ids[0]),
        format!("tenant1/{}", ids[1]),
        format!("tenant2/{}/", ids[0]),
        format!("tenant2/{}/", ids[1]),
    ]
    .join("\n");

    let all = BTreeMap::from([
        ("tenant1".to_string(), ids.clone()),
        ("tenant2".to_string(), ids.clone()),
    ]);
    let filtered = BTreeMap::from([("tenant1".to_string(), ids.clone())]);

    let cases: Vec<BlocksCase> = vec![
        ("valid", valid.clone(), nop_tenant_filter, Some(all), false),
        (
            "valid, filtered",
            valid,
            exclude_tenant2,
            Some(filtered),
            false,
        ),
        (
            "invalid",
            "tenant/a".to_string(),
            nop_tenant_filter,
            None,
            true,
        ),
    ];

    for (name, content, filter, expected, expect_error) in cases {
        let result = get_blocks_from_lines(content.as_bytes(), filter);
        if expect_error {
            assert!(result.is_err(), "{name}");
        } else {
            assert_eq!(result.unwrap(), expected.unwrap(), "{name}");
        }
    }
}

fn v(t: i64, is_delete_marker: bool) -> Version {
    Version {
        object_name: String::new(),
        last_modified: UNIX_EPOCH + Duration::new(t as u64, 0),
        size: 0,
        info: VersionInfo {
            version_id: t.to_string(),
            is_current: false,
            is_delete_marker,
        },
    }
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestVersionToRestore
#[test]
#[allow(non_snake_case)]
fn TestVersionToRestore() {
    let matching_size = 1;
    let mismatch_size = 2;

    let current_version = Version {
        size: matching_size,
        info: VersionInfo {
            version_id: "1".to_string(),
            is_current: true,
            is_delete_marker: false,
        },
        ..v(0, false)
    };
    let delete_marker_version = Version {
        info: VersionInfo {
            version_id: "2".to_string(),
            is_current: false,
            is_delete_marker: true,
        },
        ..v(0, false)
    };
    let older_noncurrent_version = Version {
        size: matching_size,
        last_modified: UNIX_EPOCH + Duration::new(1, 1),
        info: VersionInfo {
            version_id: "3".to_string(),
            is_current: false,
            is_delete_marker: false,
        },
        ..v(0, false)
    };
    let noncurrent_version = Version {
        size: matching_size,
        last_modified: UNIX_EPOCH + Duration::new(2, 2),
        info: VersionInfo {
            version_id: "4".to_string(),
            is_current: false,
            is_delete_marker: false,
        },
        ..v(0, false)
    };
    assert!(noncurrent_version.last_modified > older_noncurrent_version.last_modified);

    let cases: Vec<VersionCase> = vec![
        ("no versions", vec![], None, None, false),
        (
            "current version",
            vec![current_version.clone()],
            None,
            None,
            true,
        ),
        (
            "size mismatch",
            vec![current_version.clone()],
            Some(mismatch_size),
            None,
            false,
        ),
        (
            "delete marker",
            vec![delete_marker_version.clone()],
            None,
            None,
            false,
        ),
        (
            "noncurrent version",
            vec![delete_marker_version.clone(), noncurrent_version.clone()],
            Some(matching_size),
            Some(noncurrent_version.clone()),
            true,
        ),
        (
            "choose more recent noncurrent",
            vec![
                older_noncurrent_version.clone(),
                noncurrent_version.clone(),
                older_noncurrent_version.clone(),
            ],
            Some(matching_size),
            Some(noncurrent_version.clone()),
            true,
        ),
    ];

    for (name, versions, target_size, expected, expected_ok) in cases {
        let (version, ok) = version_to_restore(&versions, target_size);
        assert_eq!(version, expected.as_ref(), "{name}");
        assert_eq!(ok, expected_ok, "{name}");
    }
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestHandleDeleteMarkers
#[test]
#[allow(non_snake_case)]
fn TestHandleDeleteMarkers() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let tenant_id = "tenant";
        let block_id = Ulid::from_parts(0, 0);
        let local_marker_path = format!("{tenant_id}/{block_id}/{DELETION_MARK_FILENAME}");

        let current_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: true,
                is_delete_marker: false,
            },
            ..v(0, false)
        }];
        let recoverable_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: false,
                is_delete_marker: false,
            },
            ..v(0, false)
        }];
        let unrecoverable_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: false,
                is_delete_marker: true,
            },
            ..v(0, false)
        }];

        let cases: Vec<(&str, Vec<Version>, bool, bool)> = vec![
            ("no local no global", vec![], false, false),
            ("no local with global", vec![], true, true),
            (
                "current local no global",
                current_local.clone(),
                false,
                true,
            ),
            (
                "current local with global",
                current_local.clone(),
                true,
                true,
            ),
            (
                "recoverable local no global",
                recoverable_local.clone(),
                false,
                false,
            ),
            (
                "recoverable local with global",
                recoverable_local.clone(),
                true,
                true,
            ),
            (
                "unrecoverable local no global",
                unrecoverable_local.clone(),
                false,
                false,
            ),
            (
                "unrecoverable local with global",
                unrecoverable_local.clone(),
                true,
                true,
            ),
        ];

        for (name, local_versions, global_delete_marker_exists, expected_delete) in cases {
            let global_state = GlobalMarkerState {
                delete_marker_exists: global_delete_marker_exists,
                no_compact_marker_exists: false,
            };
            let mut versions = HashMap::new();
            if !local_versions.is_empty() {
                versions.insert(local_marker_path.clone(), local_versions);
            }

            let deleted =
                handle_delete_markers(None, tenant_id, block_id, &global_state, &versions, true)
                    .await
                    .unwrap();
            assert_eq!(deleted, expected_delete, "{name}");
        }
    });
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestHandleNoCompactMarker
#[test]
#[allow(non_snake_case)]
fn TestHandleNoCompactMarker() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let tenant_id = "tenant";
        let block_id = Ulid::from_parts(0, 0);
        let local_marker_path = format!("{tenant_id}/{block_id}/{NO_COMPACT_MARK_FILENAME}");

        let current_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: true,
                is_delete_marker: false,
            },
            ..v(0, false)
        }];
        let recoverable_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: false,
                is_delete_marker: false,
            },
            ..v(0, false)
        }];
        let unrecoverable_local = vec![Version {
            info: VersionInfo {
                version_id: "1".to_string(),
                is_current: false,
                is_delete_marker: true,
            },
            ..v(0, false)
        }];

        let cases: Vec<(&str, Vec<Version>, bool, bool, bool)> = vec![
            ("no local no global", vec![], false, false, false),
            ("no local with global", vec![], true, false, false),
            (
                "current local no global",
                current_local.clone(),
                false,
                false,
                true,
            ),
            (
                "current local with global",
                current_local.clone(),
                true,
                false,
                false,
            ),
            (
                "recoverable local no global",
                recoverable_local.clone(),
                false,
                false,
                true,
            ),
            (
                "recoverable local with global",
                recoverable_local.clone(),
                true,
                false,
                true,
            ),
            (
                "unrecoverable local no global",
                unrecoverable_local.clone(),
                false,
                true,
                false,
            ),
            (
                "unrecoverable local with global",
                unrecoverable_local.clone(),
                true,
                true,
                false,
            ),
        ];

        for (name, local_versions, global_no_compact_marker_exists, expect_error, expect_written) in
            cases
        {
            let global_state = GlobalMarkerState {
                delete_marker_exists: false,
                no_compact_marker_exists: global_no_compact_marker_exists,
            };
            let mut versions = HashMap::new();
            if !local_versions.is_empty() {
                versions.insert(local_marker_path.clone(), local_versions);
            }

            let result =
                handle_no_compact_marker(None, tenant_id, block_id, &global_state, &versions, true)
                    .await;
            if expect_error {
                assert!(result.is_err(), "{name}");
            } else {
                assert_eq!(result.unwrap(), expect_written, "{name}");
            }
        }
    });
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestShadowingDeleteMarkers
#[test]
#[allow(non_snake_case)]
fn TestShadowingDeleteMarkers() {
    let target_time = 5;
    let target = v(target_time, false);

    let cases: Vec<ShadowingCase> = vec![
        ("empty", vec![], None),
        (
            "single delete",
            vec![target.clone(), v(target_time + 1, true)],
            Some((1, 2)),
        ),
        (
            "surrounding delete",
            vec![
                v(target_time - 1, true),
                target.clone(),
                v(target_time + 1, true),
            ],
            Some((2, 3)),
        ),
        (
            "multiple delete",
            vec![
                target.clone(),
                v(target_time + 1, true),
                v(target_time + 2, true),
            ],
            Some((1, 3)),
        ),
        (
            "single delete unordered",
            vec![v(target_time + 1, true), target.clone()],
            Some((0, 1)),
        ),
        (
            "non-delete marker shadow",
            vec![target.clone(), v(target_time + 1, false)],
            None,
        ),
        (
            "mixed shadow",
            vec![
                target.clone(),
                v(target_time + 1, true),
                v(target_time + 2, false),
            ],
            None,
        ),
    ];

    for (name, versions, expected) in cases {
        let actual = delete_markers_shadowing_target(&versions, &target);
        match expected {
            Some((start, end)) => assert_eq!(actual, versions[start..end].to_vec(), "{name}"),
            None => assert!(actual.is_empty(), "{name}"),
        }
    }
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestBuildRestore
#[test]
#[allow(non_snake_case)]
fn TestBuildRestore() {
    let target_time = 5;
    let target = v(target_time, false);
    let versions = vec![target.clone(), v(target_time + 1, true)];

    for allow_version_delete in [false, true] {
        let restore_info = build_restore(&versions, target.clone(), allow_version_delete);
        assert_eq!(restore_info.target, target);
        if allow_version_delete {
            assert_eq!(
                restore_info.shadowing_delete_markers,
                versions[1..2].to_vec()
            );
        } else {
            assert!(restore_info.shadowing_delete_markers.is_empty());
        }
    }
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestRestoreDryRun
#[test]
#[allow(non_snake_case)]
fn TestRestoreDryRun() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut r = RestoreInfo {
            shadowing_delete_markers: vec![v(0, true)],
            target: v(0, false),
        };

        // Passing a nil bucket as a trap. A dry run should not touch it.
        restore(None, &r, true).await.unwrap();
        r.shadowing_delete_markers = vec![];
        restore(None, &r, true).await.unwrap();
    });
}

// Upstream: pkg/mimirtool/commands/blocks/undelete/undelete_test.go::TestListGlobalMarkers
#[test]
#[allow(non_snake_case)]
fn TestListGlobalMarkers() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let tenant_id = "tenant";
        let deletion_only = Ulid::from_parts(1, 0);
        let no_compact_only = Ulid::from_parts(3, 0);
        let both = Ulid::from_parts(3, 0);

        let bkt = BucketClient::new_in_memory("test");
        let marker = |path: String| format!("{tenant_id}/{path}");
        bkt.upload(&marker(deletion_mark_filepath(deletion_only)), vec![1])
            .await
            .unwrap();
        bkt.upload(&marker(no_compact_mark_filepath(no_compact_only)), vec![1])
            .await
            .unwrap();
        bkt.upload(&marker(no_compact_mark_filepath(both)), vec![1])
            .await
            .unwrap();
        bkt.upload(&marker(deletion_mark_filepath(both)), vec![1])
            .await
            .unwrap();

        let m = list_global_markers(&bkt, tenant_id).await.unwrap();

        let expected = BTreeMap::from([
            (
                deletion_only,
                GlobalMarkerState {
                    delete_marker_exists: true,
                    no_compact_marker_exists: false,
                },
            ),
            (
                no_compact_only,
                GlobalMarkerState {
                    delete_marker_exists: false,
                    no_compact_marker_exists: true,
                },
            ),
            (
                both,
                GlobalMarkerState {
                    delete_marker_exists: true,
                    no_compact_marker_exists: true,
                },
            ),
        ]);
        assert_eq!(m, expected);
    });
}

#[test]
fn blocks_split_cli_logs_fractional_millisecond_times() {
    let dir = tempfile::tempdir().unwrap();
    let bucket_dir = dir.path().join("bucket");
    let output_dir = dir.path().join("out");
    let block_id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
    let block_dir = bucket_dir.join(block_id.to_string());
    std::fs::create_dir_all(&block_dir).unwrap();
    let meta = serde_json::json!({
        "ulid": block_id.to_string(),
        "minTime": 1_797_333_720_123_i64,
        "maxTime": 1_797_334_260_456_i64,
        "stats": {},
        "compaction": { "level": 1 },
        "version": 1
    });
    std::fs::write(block_dir.join("meta.json"), meta.to_string()).unwrap();

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_mimirtool"))
        .args([
            "blocks",
            "split",
            "--backend=filesystem",
            &format!("--filesystem.dir={}", bucket_dir.display()),
            &format!("--output.dir={}", output_dir.display()),
            "--dry-run",
        ])
        .output()
        .expect("run mimirtool blocks split");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "mimirtool blocks split failed (status={:?}): {stderr}",
        output.status
    );
    let time_line = stderr
        .lines()
        .find(|line| line.contains("block_min_time="))
        .unwrap_or_else(|| panic!("missing block_min_time/block_max_time log line in stderr: {stderr}"));
    assert!(time_line.contains(&format!("block={block_id}")), "{time_line}");
    assert!(
        time_line.contains("block_min_time=2026-12-15T11:22:00.123Z"),
        "{time_line}"
    );
    assert!(
        time_line.contains("block_max_time=2026-12-15T11:31:00.456Z"),
        "{time_line}"
    );
}
