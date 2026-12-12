//! Ports of Mimir pkg/storage/tsdb/bucketindex/index_test.go.

use std::collections::BTreeMap;

use mimir_storage::shipper::{BlockFile, BlockMeta, BlockMetaCompaction, ThanosMeta};
use mimir_storage::tsdb_blocks::bucketindex::{
    block_from_thanos_meta, detect_block_segments_format, Block, BlockDeletionMark,
    BlockDeletionMarks, Blocks, Index, COMPACTOR_SHARD_ID_EXTERNAL_LABEL,
    SEGMENTS_FORMAT_1_BASED_6_DIGITS, SEGMENTS_FORMAT_UNKNOWN,
};
use ulid::Ulid;

fn block(id: u64) -> Ulid {
    Ulid::from_parts(id, 0)
}

fn empty_meta() -> BlockMeta {
    BlockMeta {
        ulid: Ulid::nil(),
        min_time: 0,
        max_time: 0,
        stats: Default::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta::default(),
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestIndex_RemoveBlock
#[test]
fn test_index_remove_block() {
    let block1 = block(1);
    let block2 = block(2);
    let block3 = block(3);
    let mut idx = Index {
        version: 1,
        blocks: Blocks(vec![
            Block {
                id: block1,
                ..Default::default()
            },
            Block {
                id: block2,
                ..Default::default()
            },
            Block {
                id: block3,
                ..Default::default()
            },
        ]),
        block_deletion_marks: BlockDeletionMarks(vec![
            BlockDeletionMark {
                id: block2,
                deletion_time: 0,
            },
            BlockDeletionMark {
                id: block3,
                deletion_time: 0,
            },
        ]),
        updated_at: 0,
    };
    idx.remove_block(block2);
    let mut blocks = idx.blocks.get_ulids();
    blocks.sort();
    let mut expected = vec![block1, block3];
    expected.sort();
    assert_eq!(expected, blocks);
    assert_eq!(vec![block3], idx.block_deletion_marks.get_ulids());
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestDetectBlockSegmentsFormat
#[test]
fn test_detect_block_segments_format() {
    let cases = [
        ("empty", empty_meta(), SEGMENTS_FORMAT_UNKNOWN, 0),
        (
            "segment files 0 based",
            BlockMeta {
                thanos: ThanosMeta {
                    segment_files: vec!["000000".into(), "000001".into(), "000002".into()],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_UNKNOWN,
            0,
        ),
        (
            "segment files 1 based",
            BlockMeta {
                thanos: ThanosMeta {
                    segment_files: vec!["000001".into(), "000002".into(), "000003".into()],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_1_BASED_6_DIGITS,
            3,
        ),
        (
            "segment files non consecutive",
            BlockMeta {
                thanos: ThanosMeta {
                    segment_files: vec!["000001".into(), "000003".into(), "000004".into()],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_UNKNOWN,
            0,
        ),
        (
            "files 0 based",
            BlockMeta {
                thanos: ThanosMeta {
                    files: vec![
                        BlockFile {
                            rel_path: "index".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000000".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000001".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000002".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "tombstone".into(),
                            size_bytes: 0,
                        },
                    ],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_UNKNOWN,
            0,
        ),
        (
            "files 1 based",
            BlockMeta {
                thanos: ThanosMeta {
                    files: vec![
                        BlockFile {
                            rel_path: "index".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000001".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000002".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000003".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "tombstone".into(),
                            size_bytes: 0,
                        },
                    ],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_1_BASED_6_DIGITS,
            3,
        ),
        (
            "files non consecutive",
            BlockMeta {
                thanos: ThanosMeta {
                    files: vec![
                        BlockFile {
                            rel_path: "index".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000001".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000003".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "chunks/000004".into(),
                            size_bytes: 0,
                        },
                        BlockFile {
                            rel_path: "tombstone".into(),
                            size_bytes: 0,
                        },
                    ],
                    ..Default::default()
                },
                ..empty_meta()
            },
            SEGMENTS_FORMAT_UNKNOWN,
            0,
        ),
    ];
    for (name, meta, format, num) in cases {
        assert_eq!(
            (format.to_string(), num),
            detect_block_segments_format(&meta),
            "{name}"
        );
    }
}

fn meta_with_labels(labels: BTreeMap<String, String>) -> BlockMeta {
    BlockMeta {
        ulid: block(1),
        min_time: 10,
        max_time: 20,
        stats: Default::default(),
        compaction: BlockMetaCompaction {
            level: 1,
            ..Default::default()
        },
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            labels,
            source: mimir_storage::shipper::SourceType::Test,
            ..Default::default()
        },
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestBlockFromThanosMeta
#[test]
fn test_block_from_thanos_meta() {
    let id = block(1);
    let mut meta = meta_with_labels(BTreeMap::new());
    meta.ulid = id;
    let b = block_from_thanos_meta(&meta);
    assert_eq!(id, b.id);
    assert_eq!(10, b.min_time);
    assert_eq!(20, b.max_time);
    assert_eq!(SEGMENTS_FORMAT_UNKNOWN, b.segments_format);
    assert_eq!(0, b.segments_num);
    assert_eq!("test", b.source);
    assert_eq!(1, b.compaction_level);

    let mut meta = meta_with_labels(BTreeMap::from([
        ("a".into(), "b".into()),
        ("c".into(), "d".into()),
        (COMPACTOR_SHARD_ID_EXTERNAL_LABEL.into(), "10_of_20".into()),
    ]));
    meta.thanos.segment_files = vec!["000001".into(), "000002".into(), "000003".into()];
    meta.compaction.hints = vec!["from-out-of-order".into()];
    meta.stats.num_series = 12345;
    let b = block_from_thanos_meta(&meta);
    assert_eq!("10_of_20", b.compactor_shard_id);
    assert_eq!(SEGMENTS_FORMAT_1_BASED_6_DIGITS, b.segments_format);
    assert_eq!(3, b.segments_num);
    assert!(b.out_of_order);
    assert_eq!(12345, b.num_series);
    assert_eq!(
        BTreeMap::from([
            ("a".into(), "b".into()),
            ("c".into(), "d".into()),
            (COMPACTOR_SHARD_ID_EXTERNAL_LABEL.into(), "10_of_20".into()),
        ]),
        b.labels
    );
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestBlock_Within
#[test]
fn test_block_within() {
    let b = Block {
        min_time: 10,
        max_time: 20,
        ..Default::default()
    };
    for (min_t, max_t, expected) in [
        (5, 9, false),
        (5, 10, true),
        (5, 10, true),
        (11, 13, true),
        (19, 21, true),
        (20, 21, false),
    ] {
        assert_eq!(expected, b.within(min_t, max_t), "{min_t}..{max_t}");
    }
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestBlock_ThanosMeta
#[test]
fn test_block_thanos_meta() {
    let id = block(1);
    let b = Block {
        id,
        min_time: 10,
        max_time: 20,
        segments_format: SEGMENTS_FORMAT_1_BASED_6_DIGITS.into(),
        segments_num: 3,
        source: "test".into(),
        compaction_level: 1,
        out_of_order: true,
        ..Default::default()
    };
    let meta = b.thanos_meta();
    assert_eq!(id, meta.ulid);
    assert_eq!(10, meta.min_time);
    assert_eq!(20, meta.max_time);
    assert_eq!(1, meta.version);
    assert_eq!(1, meta.compaction.level);
    assert_eq!(vec!["from-out-of-order".to_string()], meta.compaction.hints);
    assert_eq!(1, meta.thanos.version);
    assert_eq!(
        vec!["000001".to_string(), "000002".into(), "000003".into()],
        meta.thanos.segment_files
    );
    assert_eq!("test", meta.thanos.source.as_str());

    let b = Block {
        id,
        min_time: 10,
        max_time: 20,
        ..Default::default()
    };
    let meta = b.thanos_meta();
    assert!(meta.thanos.segment_files.is_empty());
    assert_eq!(1, meta.thanos.version);

    let b = Block {
        id,
        min_time: 10,
        max_time: 20,
        labels: BTreeMap::from([("my_key".into(), "0x8413".into())]),
        ..Default::default()
    };
    assert_eq!(
        BTreeMap::from([("my_key".into(), "0x8413".into())]),
        b.thanos_meta().thanos.labels
    );

    let b = Block {
        id,
        min_time: 10,
        max_time: 20,
        compaction_level: 1,
        num_series: 12345,
        ..Default::default()
    };
    let meta = b.thanos_meta();
    assert_eq!(12345, meta.stats.num_series);
    assert_eq!(1, meta.compaction.level);
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestBlockDeletionMark_ThanosDeletionMark
#[test]
fn test_block_deletion_mark_thanos_deletion_mark() {
    let mark = BlockDeletionMark {
        id: block(1),
        deletion_time: 1,
    };
    let thanos = mark.thanos_deletion_mark();
    assert_eq!(block(1), thanos.id);
    assert_eq!(1, thanos.version);
    assert_eq!(1, thanos.deletion_time);
}

// Upstream: pkg/storage/tsdb/bucketindex/index_test.go::TestBlockDeletionMarks_Clone
#[test]
fn test_block_deletion_marks_clone() {
    let orig = BlockDeletionMarks(vec![
        BlockDeletionMark {
            id: block(1),
            deletion_time: 1,
        },
        BlockDeletionMark {
            id: block(2),
            deletion_time: 2,
        },
    ]);
    let clone = orig.clone_marks();
    assert_eq!(orig, clone);
    let mut orig = orig;
    orig.0[0].deletion_time = -1;
    assert_eq!(1, clone.0[0].deletion_time);
}
