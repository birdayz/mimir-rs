//! Bucket index format types.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/bucketindex/index.go

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::shipper::{
    BlockFile, BlockMeta, BlockMetaCompaction, BlockStats, SourceType, ThanosMeta, CHUNKS_DIRNAME,
    COMPACTION_HINT_FROM_OUT_OF_ORDER, TSDB_VERSION_1,
};

use super::ulid_serde;

pub const INDEX_FILENAME: &str = "bucket-index.json";
pub const INDEX_COMPRESSED_FILENAME: &str = "bucket-index.json.gz";
pub const INDEX_VERSION_1: i32 = 1;
pub const INDEX_VERSION_2: i32 = 2; // Added CompactorShardID field.
pub const SEGMENTS_FORMAT_UNKNOWN: &str = "";
/// Segments numbered with 6 digits numbers in a sequence starting from number 1
/// eg. (000001, 000002, 000003).
pub const SEGMENTS_FORMAT_1_BASED_6_DIGITS: &str = "1b6d";

/// Compactor shard external label (block.CompactorShardIDExternalLabel).
pub const COMPACTOR_SHARD_ID_EXTERNAL_LABEL: &str = "__compactor_shard_id__";

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

fn is_empty_string(v: &str) -> bool {
    v.is_empty()
}

/// Index contains all known blocks and markers of a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Index {
    #[serde(default)]
    pub version: i32,
    #[serde(default, deserialize_with = "super::deserialize_null_default")]
    pub blocks: Blocks,
    #[serde(default, deserialize_with = "super::deserialize_null_default")]
    pub block_deletion_marks: BlockDeletionMarks,
    #[serde(default)]
    pub updated_at: i64,
}

impl Index {
    pub fn get_updated_at(&self) -> i64 {
        self.updated_at
    }

    /// RemoveBlock removes block and its deletion mark (if any) from index.
    pub fn remove_block(&mut self, id: Ulid) {
        if let Some(pos) = self.blocks.0.iter().position(|b| b.id == id) {
            self.blocks.0.remove(pos);
        }
        if let Some(pos) = self.block_deletion_marks.0.iter().position(|m| m.id == id) {
            self.block_deletion_marks.0.remove(pos);
        }
    }

    pub fn metadata(&self) -> Metadata {
        Metadata {
            version: self.version,
            updated_at: self.updated_at,
        }
    }
}

/// Metadata contains metadata about the bucket index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    pub version: i32,
    pub updated_at: i64,
}

/// Block holds the information about a block in the index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Block {
    #[serde(with = "ulid_serde", rename = "block_id")]
    pub id: Ulid,
    pub min_time: i64,
    pub max_time: i64,
    #[serde(default, skip_serializing_if = "is_empty_string")]
    pub segments_format: String,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub segments_num: i32,
    #[serde(default)]
    pub uploaded_at: i64,
    #[serde(default, skip_serializing_if = "is_empty_string")]
    pub compactor_shard_id: String,
    #[serde(default, skip_serializing_if = "is_empty_string")]
    pub source: String,
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub compaction_level: i32,
    #[serde(default, skip_serializing_if = "is_false")]
    pub out_of_order: bool,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub num_series: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}

impl Default for Block {
    fn default() -> Self {
        Self {
            id: Ulid::nil(),
            min_time: 0,
            max_time: 0,
            segments_format: SEGMENTS_FORMAT_UNKNOWN.to_string(),
            segments_num: 0,
            uploaded_at: 0,
            compactor_shard_id: String::new(),
            source: String::new(),
            compaction_level: 0,
            out_of_order: false,
            num_series: 0,
            labels: BTreeMap::new(),
        }
    }
}

impl Block {
    pub fn id(&self) -> Ulid {
        self.id
    }

    /// Within returns whether the block contains samples within the provided range.
    /// Input minT and maxT are both inclusive.
    pub fn within(&self, min_t: i64, max_t: i64) -> bool {
        // NOTE: Block intervals are half-open: [MinTime, MaxTime).
        self.min_time <= max_t && min_t < self.max_time
    }

    pub fn get_uploaded_at(&self) -> i64 {
        self.uploaded_at
    }

    pub fn get_min_time(&self) -> i64 {
        self.min_time
    }

    pub fn get_max_time(&self) -> i64 {
        self.max_time
    }

    /// ThanosMeta returns a block meta based on the known information in the index.
    /// The returned meta doesn't include all original meta.json data but only a subset of it.
    pub fn thanos_meta(&self) -> BlockMeta {
        let compaction_hints = if self.out_of_order {
            vec![COMPACTION_HINT_FROM_OUT_OF_ORDER.to_string()]
        } else {
            Vec::new()
        };

        BlockMeta {
            ulid: self.id,
            min_time: self.min_time,
            max_time: self.max_time,
            stats: BlockStats {
                num_series: self.num_series,
                ..Default::default()
            },
            compaction: BlockMetaCompaction {
                level: self.compaction_level,
                hints: compaction_hints,
                ..Default::default()
            },
            version: TSDB_VERSION_1,
            out_of_order: false,
            thanos: ThanosMeta {
                version: 1,
                labels: self.labels.clone(),
                downsample: Default::default(),
                source: source_type_from_str(&self.source),
                segment_files: self.thanos_meta_segment_files(),
                files: Vec::new(),
            },
        }
    }

    fn thanos_meta_segment_files(&self) -> Vec<String> {
        if self.segments_format == SEGMENTS_FORMAT_1_BASED_6_DIGITS {
            return (1..=self.segments_num).map(|i| format!("{i:06}")).collect();
        }
        Vec::new()
    }
}

impl fmt::Display for Block {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shard = if self.compactor_shard_id.is_empty() {
            "none"
        } else {
            &self.compactor_shard_id
        };
        write!(
            f,
            "{} (min time: {} max time: {}, compactor shard: {})",
            self.id, self.min_time, self.max_time, shard
        )
    }
}

/// block_from_thanos_meta builds a bucket-index block from a block meta.
pub fn block_from_thanos_meta(meta: &BlockMeta) -> Block {
    let (segments_format, segments_num) = detect_block_segments_format(meta);
    let labels: BTreeMap<String, String> = meta.thanos.labels.clone();
    let compactor_shard_id = labels
        .get(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
        .cloned()
        .unwrap_or_default();

    Block {
        id: meta.ulid,
        min_time: meta.min_time,
        max_time: meta.max_time,
        segments_format,
        segments_num,
        uploaded_at: 0,
        compactor_shard_id,
        source: source_type_str(&meta.thanos.source).to_string(),
        compaction_level: meta.compaction.level,
        out_of_order: meta.compaction.from_out_of_order(),
        num_series: meta.stats.num_series,
        labels,
    }
}

pub fn detect_block_segments_format(meta: &BlockMeta) -> (String, i32) {
    if let Some(num) = detect_block_segments_format_1_based_6_digits(meta) {
        return (SEGMENTS_FORMAT_1_BASED_6_DIGITS.to_string(), num);
    }
    (SEGMENTS_FORMAT_UNKNOWN.to_string(), 0)
}

pub fn detect_block_segments_format_1_based_6_digits(meta: &BlockMeta) -> Option<i32> {
    // Check the (deprecated) SegmentFiles.
    if !meta.thanos.segment_files.is_empty() {
        for (i, f) in meta.thanos.segment_files.iter().enumerate() {
            if format!("{:06}", i + 1) != *f {
                return None;
            }
        }
        return Some(meta.thanos.segment_files.len() as i32);
    }

    // Check the Files.
    if !meta.thanos.files.is_empty() {
        let mut num: i32 = 0;
        for file in &meta.thanos.files {
            if !file_path_in_chunks(&file.rel_path) {
                continue;
            }
            if format!("{}/{:06}", CHUNKS_DIRNAME, num + 1) != file.rel_path {
                return None;
            }
            num += 1;
        }
        if num > 0 {
            return Some(num);
        }
    }
    None
}

fn file_path_in_chunks(rel_path: &str) -> bool {
    rel_path.starts_with(&format!("{CHUNKS_DIRNAME}/"))
}

pub(crate) fn source_type_str(source: &SourceType) -> &'static str {
    source.as_str()
}

fn source_type_from_str(source: &str) -> SourceType {
    match source {
        "receive" => SourceType::Receive,
        "compactor" => SourceType::Compactor,
        "compactor.repair" => SourceType::CompactorRepair,
        "bucket.repair" => SourceType::BucketRepair,
        "block-builder" => SourceType::BlockBuilder,
        "split-blocks" => SourceType::SplitBlocks,
        "test" => SourceType::Test,
        _ => SourceType::Empty,
    }
}

/// BlockDeletionMark holds the information about a block's deletion mark in the index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct BlockDeletionMark {
    #[serde(with = "ulid_serde", rename = "block_id")]
    pub id: Ulid,
    #[serde(default)]
    pub deletion_time: i64,
}

impl BlockDeletionMark {
    pub fn id(&self) -> Ulid {
        self.id
    }

    pub fn get_deletion_time(&self) -> i64 {
        self.deletion_time
    }

    pub fn thanos_deletion_mark(&self) -> crate::shipper::DeletionMark {
        crate::shipper::DeletionMark {
            id: self.id,
            version: crate::shipper::DELETION_MARK_VERSION_1,
            details: String::new(),
            deletion_time: self.deletion_time,
        }
    }
}

pub fn block_deletion_mark_from_thanos_marker(
    mark: &crate::shipper::DeletionMark,
) -> BlockDeletionMark {
    BlockDeletionMark {
        id: mark.id,
        deletion_time: mark.deletion_time,
    }
}

impl BlockDeletionMark {
    /// Alias matching the upstream Go name BlockDeletionMarkFromThanosMarker.
    pub fn from_thanos_marker(mark: &crate::shipper::DeletionMark) -> Self {
        block_deletion_mark_from_thanos_marker(mark)
    }
}

/// BlockDeletionMarks holds a set of block deletion marks in the index. No ordering guaranteed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BlockDeletionMarks(pub Vec<BlockDeletionMark>);

impl BlockDeletionMarks {
    pub fn get_ulids(&self) -> Vec<Ulid> {
        self.0.iter().map(|m| m.id).collect()
    }

    /// Ported from BlockDeletionMarks.Clone (deep copy of the marks).
    pub fn clone_marks(&self) -> BlockDeletionMarks {
        BlockDeletionMarks(self.0.clone())
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, BlockDeletionMark> {
        self.0.iter()
    }
}

impl std::ops::Deref for BlockDeletionMarks {
    type Target = Vec<BlockDeletionMark>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl std::ops::DerefMut for BlockDeletionMarks {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
impl IntoIterator for BlockDeletionMarks {
    type Item = BlockDeletionMark;
    type IntoIter = std::vec::IntoIter<BlockDeletionMark>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}
impl<'a> IntoIterator for &'a BlockDeletionMarks {
    type Item = &'a BlockDeletionMark;
    type IntoIter = std::slice::Iter<'a, BlockDeletionMark>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
impl From<Vec<BlockDeletionMark>> for BlockDeletionMarks {
    fn from(value: Vec<BlockDeletionMark>) -> Self {
        Self(value)
    }
}

/// Blocks holds a set of blocks in the index. No ordering guaranteed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Blocks(pub Vec<Block>);

impl Blocks {
    pub fn get_ulids(&self) -> Vec<Ulid> {
        self.0.iter().map(|b| b.id).collect()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Block> {
        self.0.iter()
    }
}

impl fmt::Display for Blocks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, m) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{m}")?;
        }
        Ok(())
    }
}

impl std::ops::Deref for Blocks {
    type Target = Vec<Block>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl std::ops::DerefMut for Blocks {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}
impl IntoIterator for Blocks {
    type Item = Block;
    type IntoIter = std::vec::IntoIter<Block>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}
impl<'a> IntoIterator for &'a Blocks {
    type Item = &'a Block;
    type IntoIter = std::slice::Iter<'a, Block>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
impl From<Vec<Block>> for Blocks {
    fn from(value: Vec<Block>) -> Self {
        Self(value)
    }
}

#[allow(dead_code)]
fn _assert_block_file_type(_: BlockFile) {}
