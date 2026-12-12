//! Ports of Mimir pkg/storage/tsdb/block/blockvalidation/{meta,disk}_test.go.

use std::collections::BTreeMap;
use std::fs;

use mimir_storage::shipper::{
    gather_file_stats, BlockFile, BlockMeta, BlockMetaCompaction, BlockStats, ThanosMeta,
    META_FILENAME, TSDB_VERSION_1,
};
use mimir_storage::tsdb_blocks::block::index::{
    write_block, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};
use mimir_storage::tsdb_blocks::block::validation::{
    check_block_on_disk, check_max_block_size, check_meta, sanitize_for_upload,
    sanitize_for_upload_with_source, CheckBlockOnDiskOptions, CheckMetaOptions,
    MaxBlockInvalidSizeError, COMPACTOR_SHARD_ID_EXTERNAL_LABEL,
    DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, DEPRECATED_SHARD_ID_EXTERNAL_LABEL,
    DEPRECATED_TENANT_ID_EXTERNAL_LABEL, MAX_BLOCK_SIZE_BYTES_FORMAT,
};
use ulid::Ulid;

fn new_ulid(n: u64) -> Ulid {
    Ulid::from_parts(n.max(1), n as u128 + 1)
}

fn new_valid_meta() -> BlockMeta {
    let id = new_ulid(1);
    BlockMeta {
        ulid: id,
        min_time: 1_000,
        max_time: 2_000,
        stats: BlockStats::default(),
        compaction: BlockMetaCompaction::default(),
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::new(),
            downsample: Default::default(),
            source: Default::default(),
            segment_files: Vec::new(),
            files: vec![
                BlockFile {
                    rel_path: "index".into(),
                    size_bytes: 100,
                },
                BlockFile {
                    rel_path: "chunks/000001".into(),
                    size_bytes: 200,
                },
                BlockFile {
                    rel_path: META_FILENAME.into(),
                    size_bytes: 0,
                },
            ],
        },
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_NilMeta
#[test]
fn test_check_meta_nil_meta() {
    let err = check_meta(None, CheckMetaOptions::default()).expect_err("error");
    assert!(err.to_string().contains("missing block metadata"));
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_ValidBlock
#[test]
fn test_check_meta_valid_block() {
    check_meta(Some(&new_valid_meta()), CheckMetaOptions::default()).expect("valid");
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_Downsampled
#[test]
fn test_check_meta_downsampled() {
    let mut meta = new_valid_meta();
    meta.thanos.downsample.resolution = 300_000;
    let err = check_meta(Some(&meta), CheckMetaOptions::default()).expect_err("error");
    assert!(err.to_string().contains("downsampled"));
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_ExternalLabels
#[test]
fn test_check_meta_external_labels() {
    let cases = [
        (
            "valid compactor shard label",
            vec![(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "1_of_4")],
            None,
        ),
        (
            "empty compactor shard label is accepted",
            vec![(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "")],
            None,
        ),
        (
            "invalid compactor shard label",
            vec![(COMPACTOR_SHARD_ID_EXTERNAL_LABEL, "nope")],
            Some("invalid __compactor_shard_id__ external label"),
        ),
        (
            "deprecated labels are accepted",
            vec![
                (DEPRECATED_TENANT_ID_EXTERNAL_LABEL, "anything"),
                (DEPRECATED_INGESTER_ID_EXTERNAL_LABEL, "anything"),
                (DEPRECATED_SHARD_ID_EXTERNAL_LABEL, "anything"),
            ],
            None,
        ),
        (
            "unknown label is rejected",
            vec![("custom_label", "value")],
            Some("unsupported external label: custom_label"),
        ),
    ];
    for (name, labels, expected) in cases {
        let mut meta = new_valid_meta();
        meta.thanos.labels = labels
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let result = check_meta(Some(&meta), CheckMetaOptions::default());
        match expected {
            None => assert!(result.is_ok(), "{name}: {result:?}"),
            Some(expected) => {
                let err = result.expect_err(name);
                assert!(err.to_string().contains(expected), "{name}: {err}");
            }
        }
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_Files
#[test]
fn test_check_meta_files() {
    let cases = [
        (
            "valid file paths",
            vec![("index", 10), ("chunks/000001", 10), ("chunks/000999", 10)],
            None,
        ),
        (
            "invalid file path",
            vec![("index", 10), ("chunks/abc", 10)],
            Some("file with invalid path: chunks/abc"),
        ),
        (
            "zero file size",
            vec![("index", 0)],
            Some("file with invalid size: index"),
        ),
        (
            "negative file size",
            vec![("index", -1)],
            Some("file with invalid size: index"),
        ),
    ];
    for (name, files, expected) in cases {
        let mut meta = new_valid_meta();
        meta.thanos.files = files
            .into_iter()
            .map(|(rel_path, size_bytes)| BlockFile {
                rel_path: rel_path.to_string(),
                size_bytes,
            })
            .collect();
        let result = check_meta(Some(&meta), CheckMetaOptions::default());
        match expected {
            None => assert!(result.is_ok(), "{name}: {result:?}"),
            Some(expected) => {
                let err = result.expect_err(name);
                assert!(err.to_string().contains(expected), "{name}: {err}");
            }
        }
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_MaxBlockSize
#[test]
fn test_check_meta_max_block_size() {
    let meta = new_valid_meta();
    check_meta(
        Some(&meta),
        CheckMetaOptions {
            max_block_size_bytes: 0,
        },
    )
    .expect("no limit");
    check_meta(
        Some(&meta),
        CheckMetaOptions {
            max_block_size_bytes: 300,
        },
    )
    .expect("exact");
    let err = check_meta(
        Some(&meta),
        CheckMetaOptions {
            max_block_size_bytes: 299,
        },
    )
    .expect_err("too large");
    assert_eq!(
        MAX_BLOCK_SIZE_BYTES_FORMAT.replace("%d", "299"),
        err.to_string()
    );
    match err {
        mimir_storage::tsdb_blocks::block::validation::BlockValidationError::MaxBlockSize(e) => {
            assert_eq!(
                MaxBlockInvalidSizeError {
                    limit_bytes: 299,
                    size_bytes: 300
                },
                e
            );
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMaxBlockSize
#[test]
fn test_check_max_block_size() {
    const MAX_I64: i64 = i64::MAX;
    let cases = [
        ("no limit", 0, vec![MAX_I64], false),
        ("under limit", 4, vec![1, 2], false),
        ("exact limit", 3, vec![1, 2], false),
        ("under limit with zero-size file", 2, vec![1, 0], false),
        ("over limit", 1, vec![1, 1], true),
        ("negative file size", 2, vec![2, -1], true),
        ("overflow", MAX_I64, vec![MAX_I64, MAX_I64, MAX_I64], true),
    ];
    for (name, limit, sizes, expect_err) in cases {
        let files: Vec<BlockFile> = sizes
            .into_iter()
            .map(|size_bytes| BlockFile {
                rel_path: String::new(),
                size_bytes,
            })
            .collect();
        let result = check_max_block_size(&files, limit);
        assert_eq!(expect_err, result.is_err(), "{name}: {result:?}");
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_Version
#[test]
fn test_check_meta_version() {
    let mut meta = new_valid_meta();
    meta.version = 99;
    let err = check_meta(Some(&meta), CheckMetaOptions::default()).expect_err("error");
    assert!(err.to_string().contains("version must be"));
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestCheckMeta_TimeRange
#[test]
fn test_check_meta_time_range() {
    let future = chrono::Utc::now().timestamp_millis() + 3_600_000;
    let cases = [
        ("negative minTime", -1, 10, "invalid minTime/maxTime"),
        ("negative maxTime", 0, -1, "invalid minTime/maxTime"),
        ("max before min", 10, 5, "invalid minTime/maxTime"),
        (
            "min in future",
            future,
            future + 1000,
            "greater than the present",
        ),
        ("max in future", 0, future, "greater than the present"),
    ];
    for (name, min_time, max_time, expected) in cases {
        let mut meta = new_valid_meta();
        meta.min_time = min_time;
        meta.max_time = max_time;
        let err = check_meta(Some(&meta), CheckMetaOptions::default()).expect_err(name);
        assert!(err.to_string().contains(expected), "{name}: {err}");
    }
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestSanitizeForUpload_AssignsULID
#[test]
fn test_sanitize_for_upload_assigns_ulid() {
    let mut meta = new_valid_meta();
    let original = meta.ulid;
    let new_id = new_ulid(2);
    assert_ne!(original, new_id);
    sanitize_for_upload(Some(&mut meta), new_id);
    assert_eq!(new_id, meta.ulid);
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestSanitizeForUpload_StripsDeprecatedAndEmptyLabels
#[test]
fn test_sanitize_for_upload_strips_deprecated_and_empty_labels() {
    let mut meta = new_valid_meta();
    meta.thanos.labels = BTreeMap::from([
        (COMPACTOR_SHARD_ID_EXTERNAL_LABEL.to_string(), String::new()),
        (DEPRECATED_TENANT_ID_EXTERNAL_LABEL.to_string(), "x".into()),
        (
            DEPRECATED_INGESTER_ID_EXTERNAL_LABEL.to_string(),
            "y".into(),
        ),
        (DEPRECATED_SHARD_ID_EXTERNAL_LABEL.to_string(), "z".into()),
    ]);
    sanitize_for_upload(Some(&mut meta), new_ulid(2));
    assert!(meta.thanos.labels.is_empty());
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestSanitizeForUpload_PreservesValidShardLabel
#[test]
fn test_sanitize_for_upload_preserves_valid_shard_label() {
    let mut meta = new_valid_meta();
    meta.thanos.labels = BTreeMap::from([(
        COMPACTOR_SHARD_ID_EXTERNAL_LABEL.to_string(),
        "1_of_4".to_string(),
    )]);
    sanitize_for_upload(Some(&mut meta), new_ulid(2));
    assert_eq!(
        "1_of_4",
        meta.thanos.labels[COMPACTOR_SHARD_ID_EXTERNAL_LABEL]
    );
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestSanitizeForUpload_ResetsCompactionAndSource
#[test]
fn test_sanitize_for_upload_resets_compaction_and_source() {
    let mut meta = new_valid_meta();
    meta.compaction.parents = vec![mimir_storage::shipper::BlockDesc {
        ulid: new_ulid(3),
        min_time: 0,
        max_time: 0,
    }];
    meta.compaction.sources = vec![new_ulid(4)];
    let new_id = new_ulid(5);
    let source = sanitize_for_upload_with_source(Some(&mut meta), new_id);
    assert!(meta.compaction.parents.is_empty());
    assert_eq!(vec![new_id], meta.compaction.sources);
    assert_eq!(Some("upload".to_string()), source);
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/meta_test.go::TestSanitizeForUpload_NilMeta
#[test]
fn test_sanitize_for_upload_nil_meta() {
    sanitize_for_upload(None, new_ulid(2));
}

fn make_chunk(samples: u64, min: i64, max: i64) -> ChunkMeta {
    ChunkMeta {
        ref_id: 0,
        min_time: min,
        max_time: max,
        chunk: ChunkData::for_test(ChunkEncoding::Xor, samples),
    }
}

fn generate_block_on_disk(parent: &std::path::Path) -> (std::path::PathBuf, BlockMeta) {
    let id = new_ulid(10);
    let dir = parent.join(id.to_string());
    let mut meta = BlockMeta {
        ulid: id,
        min_time: 1000,
        max_time: 3001,
        stats: BlockStats {
            num_samples: 3,
            num_series: 2,
            ..Default::default()
        },
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            ..Default::default()
        },
    };
    let mut series = vec![
        SeriesEntry {
            labels: vec![("__name__".into(), "metric_a".into())],
            chunks: vec![make_chunk(3, 1000, 3000)],
        },
        SeriesEntry {
            labels: vec![("__name__".into(), "metric_b".into())],
            chunks: vec![make_chunk(3, 1000, 3000)],
        },
    ];
    write_block(&dir, &meta, &mut series).expect("write block");
    meta.thanos.files = gather_file_stats(&dir).expect("gather files");
    meta.write_to_dir(&dir).expect("write meta");
    (dir, meta)
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_NilMeta
#[test]
fn test_check_block_on_disk_nil_meta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let err = check_block_on_disk(dir.path(), None, CheckBlockOnDiskOptions::default())
        .expect_err("error");
    assert!(err.to_string().contains("missing block metadata"));
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_Valid
#[test]
fn test_check_block_on_disk_valid() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    check_block_on_disk(
        &dir,
        Some(&meta),
        CheckBlockOnDiskOptions {
            check_chunks: false,
            max_block_size_bytes: 0,
        },
    )
    .expect("valid");
    check_block_on_disk(
        &dir,
        Some(&meta),
        CheckBlockOnDiskOptions {
            check_chunks: true,
            max_block_size_bytes: 0,
        },
    )
    .expect("valid with chunks");
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_MissingFile
#[test]
fn test_check_block_on_disk_missing_file() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    fs::remove_file(dir.join("index")).expect("remove index");
    let err = check_block_on_disk(&dir, Some(&meta), CheckBlockOnDiskOptions::default())
        .expect_err("error");
    assert!(err.to_string().contains("failed to stat index"), "{err}");
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_SizeMismatch
#[test]
fn test_check_block_on_disk_size_mismatch() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    let file = fs::OpenOptions::new()
        .write(true)
        .open(dir.join("chunks/000001"))
        .expect("open");
    file.set_len(10).expect("truncate");
    let err = check_block_on_disk(&dir, Some(&meta), CheckBlockOnDiskOptions::default())
        .expect_err("error");
    assert!(
        err.to_string()
            .contains("file size mismatch for chunks/000001"),
        "{err}"
    );
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_NotARegularFile
#[test]
fn test_check_block_on_disk_not_a_regular_file() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    let index = dir.join("index");
    fs::remove_file(&index).expect("remove");
    fs::create_dir(&index).expect("mkdir");
    let err = check_block_on_disk(&dir, Some(&meta), CheckBlockOnDiskOptions::default())
        .expect_err("error");
    assert!(err.to_string().contains("not a file: index"), "{err}");
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_MaxBlockSizeEnforced
#[test]
fn test_check_block_on_disk_max_block_size_enforced() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    let declared: i64 = meta.thanos.files.iter().map(|f| f.size_bytes).sum();
    assert!(declared > 0);
    let err = check_block_on_disk(
        &dir,
        Some(&meta),
        CheckBlockOnDiskOptions {
            check_chunks: false,
            max_block_size_bytes: declared - 1,
        },
    )
    .expect_err("error");
    assert_eq!(
        MAX_BLOCK_SIZE_BYTES_FORMAT.replace("%d", &(declared - 1).to_string()),
        err.to_string()
    );
}

// Upstream: pkg/storage/tsdb/block/blockvalidation/disk_test.go::TestCheckBlockOnDisk_VerifyBlockCatchesMangledIndex
#[test]
fn test_check_block_on_disk_verify_block_catches_mangled_index() {
    let parent = tempfile::tempdir().expect("tempdir");
    let (dir, meta) = generate_block_on_disk(parent.path());
    let mut index = fs::read(dir.join("index")).expect("read index");
    for byte in index.iter_mut().take(100) {
        *byte = 0;
    }
    fs::write(dir.join("index"), index).expect("write index");
    let err = check_block_on_disk(&dir, Some(&meta), CheckBlockOnDiskOptions::default())
        .expect_err("error");
    assert!(err.to_string().contains("error validating block"), "{err}");
}
