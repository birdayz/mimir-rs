//! Ported from github.com/grafana/mimir/pkg/compactor/split_merge_grouper.go

use std::collections::{BTreeMap, HashMap};

use mimir_storage::shipper::{BlockMeta, ThanosMeta};
use mimir_storage::tsdb_blocks::block::validation::COMPACTOR_SHARD_ID_EXTERNAL_LABEL;
use mimir_storage::{
    hash_block_id, sharding::format_shard_id_label_value, OUT_OF_ORDER_EXTERNAL_LABEL,
    OUT_OF_ORDER_EXTERNAL_LABEL_VALUE,
};
use mimir_tsdb::block::BlockMeta as TsdbBlockMeta;
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

use crate::job::Job;
use crate::split_merge_job::{labels_without_shard, BlocksGroup, CompactionStage, SplitMergeJob};

pub trait CompactorConfigProvider {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64;
    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64;
    fn compactor_split_groups(&self, user_id: &str) -> i64;
}

#[derive(Clone, Debug, Default)]
pub struct StaticConfigProvider {
    pub split_and_merge_shards: HashMap<String, i64>,
    pub ooo_split_and_merge_shards: HashMap<String, i64>,
    pub split_groups: HashMap<String, i64>,
}

impl CompactorConfigProvider for StaticConfigProvider {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.split_and_merge_shards
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        self.ooo_split_and_merge_shards
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        self.split_groups.get(user_id).copied().unwrap_or(0)
    }
}

impl<T: CompactorConfigProvider + ?Sized> CompactorConfigProvider for &T {
    fn compactor_split_and_merge_shards(&self, user_id: &str) -> i64 {
        (**self).compactor_split_and_merge_shards(user_id)
    }

    fn compactor_ooo_split_and_merge_shards(&self, user_id: &str) -> i64 {
        (**self).compactor_ooo_split_and_merge_shards(user_id)
    }

    fn compactor_split_groups(&self, user_id: &str) -> i64 {
        (**self).compactor_split_groups(user_id)
    }
}

pub struct SplitAndMergeGrouper<P> {
    user_id: String,
    ranges: Vec<i64>,
    cfg_provider: P,
}

impl<P: CompactorConfigProvider> SplitAndMergeGrouper<P> {
    pub fn new(user_id: impl Into<String>, ranges: Vec<i64>, cfg_provider: P) -> Self {
        Self {
            user_id: user_id.into(),
            ranges,
            cfg_provider,
        }
    }

    pub fn groups(&self, blocks: &BTreeMap<Ulid, BlockMeta>) -> Result<Vec<Job>, String> {
        let flat_blocks: Vec<BlockMeta> = blocks.values().cloned().collect();
        let mut out = Vec::new();

        for job in plan_compaction(
            &self.user_id,
            &flat_blocks,
            &self.ranges,
            &self.cfg_provider,
        ) {
            let job_shard_count =
                effective_shard_count(job.blocks(), &self.user_id, &self.cfg_provider);

            if job_shard_count == 0 && job.stage == CompactionStage::Split {
                return Err(format!(
                    "unexpected split stage job because splitting is disabled: {job}"
                ));
            }

            let first = job
                .blocks()
                .first()
                .ok_or_else(|| "planned job has no blocks".to_string())?;
            let group_key = format!(
                "{}-{}-{}-{}-{}",
                default_group_key_without_shard_id(&first.thanos),
                job.stage,
                job.shard_id,
                job.range_start(),
                job.range_end()
            );
            let resolution = first.thanos.downsample.resolution;
            let external_labels = first.thanos.labels.clone();

            let mut compaction_job = Job::new(
                self.user_id.clone(),
                group_key,
                external_labels,
                resolution,
                job.stage == CompactionStage::Split,
                job_shard_count,
                job.sharding_key(),
            );
            for meta in job.blocks() {
                compaction_job
                    .append_meta(meta.clone())
                    .map_err(|err| format!("add block to compaction group: {err}"))?;
            }
            out.push(compaction_job);
        }

        Ok(out)
    }
}

pub fn is_ooo_block(meta: &BlockMeta) -> bool {
    meta.thanos
        .labels
        .get(OUT_OF_ORDER_EXTERNAL_LABEL)
        .is_some_and(|v| v == OUT_OF_ORDER_EXTERNAL_LABEL_VALUE)
}

pub fn effective_shard_count<P: CompactorConfigProvider + ?Sized>(
    blocks: &[BlockMeta],
    user_id: &str,
    cfg_provider: &P,
) -> u32 {
    if blocks.first().is_some_and(is_ooo_block) {
        let ooo = cfg_provider.compactor_ooo_split_and_merge_shards(user_id);
        if ooo > 0 {
            return ooo as u32;
        }
    }
    cfg_provider.compactor_split_and_merge_shards(user_id) as u32
}

pub fn plan_compaction<P: CompactorConfigProvider + ?Sized>(
    user_id: &str,
    blocks: &[BlockMeta],
    ranges: &[i64],
    cfg_provider: &P,
) -> Vec<SplitMergeJob> {
    if blocks.is_empty() || ranges.is_empty() {
        return Vec::new();
    }

    let mut main_groups: BTreeMap<String, Vec<BlockMeta>> = BTreeMap::new();
    for block in blocks {
        let key = default_group_key_without_shard_id(&block.thanos);
        main_groups.entry(key).or_default().push(block.clone());
    }

    // Go: uint32(cfgProvider.CompactorSplitGroups(userID)) — negative values wrap.
    let split_groups = cfg_provider.compactor_split_groups(user_id) as u32;
    let mut jobs: Vec<SplitMergeJob> = Vec::new();

    for mut main_blocks in main_groups.into_values() {
        sort_metas_by_min_time(&mut main_blocks);
        let group_shard_count = effective_shard_count(&main_blocks, user_id, cfg_provider);

        for (range_idx, tr) in ranges.iter().copied().enumerate() {
            'next_job: for job in plan_compaction_by_range(
                user_id,
                &main_blocks,
                tr,
                range_idx == 0,
                group_shard_count,
                split_groups,
            ) {
                for existing in &jobs {
                    if job.conflicts(existing) {
                        continue 'next_job;
                    }
                }
                jobs.push(job);
            }
        }
    }

    let highest_max_time = blocks.iter().map(|b| b.max_time).max().unwrap_or(i64::MIN);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let mut idx = 0;
    while idx < jobs.len() {
        let job = &jobs[idx];
        let group = &job.blocks_group;

        if group.range_end <= highest_max_time
            || group.range_end.saturating_add(group.range_length()) <= now_ms
            || group.max_compaction_level() == 1
            || group.max_time().saturating_sub(group.min_time()) == group.range_length()
        {
            idx += 1;
        } else {
            jobs.remove(idx);
        }
    }

    jobs.sort_by(|a, b| {
        let a_key = a.sharding_key();
        let b_key = b.sharding_key();
        a_key.cmp(&b_key).then_with(|| {
            let a_group = a
                .blocks()
                .first()
                .map(|b| default_group_key_without_shard_id(&b.thanos))
                .unwrap_or_default();
            let b_group = b
                .blocks()
                .first()
                .map(|b| default_group_key_without_shard_id(&b.thanos))
                .unwrap_or_default();
            a_group.cmp(&b_group)
        })
    });

    jobs
}

pub fn plan_compaction_by_range(
    user_id: &str,
    blocks: &[BlockMeta],
    tr: i64,
    is_smallest_range: bool,
    shard_count: u32,
    split_groups: u32,
) -> Vec<SplitMergeJob> {
    let mut jobs = Vec::new();

    for group in group_blocks_by_range(blocks, tr) {
        if shard_count > 0 && is_smallest_range {
            let split_jobs = plan_splitting(user_id, &group, split_groups);
            if !split_jobs.is_empty() {
                jobs.extend(split_jobs);
                continue;
            }
        }

        for (shard_id, shard_blocks) in group_blocks_by_shard_id(&group.blocks) {
            if shard_blocks.len() < 2 {
                continue;
            }
            jobs.push(SplitMergeJob {
                user_id: user_id.to_string(),
                stage: CompactionStage::Merge,
                shard_id,
                blocks_group: BlocksGroup {
                    range_start: group.range_start,
                    range_end: group.range_end,
                    blocks: shard_blocks,
                },
            });
        }
    }

    jobs
}

pub fn plan_splitting(
    user_id: &str,
    group: &BlocksGroup,
    mut split_groups: u32,
) -> Vec<SplitMergeJob> {
    let blocks = group.get_non_sharded_blocks();
    if blocks.is_empty() {
        return Vec::new();
    }

    if split_groups == 0 {
        split_groups = 1;
    }

    let mut jobs: BTreeMap<u32, SplitMergeJob> = BTreeMap::new();
    for block in blocks {
        let split_group = hash_block_id(block.ulid) % split_groups;
        let job = jobs.entry(split_group).or_insert_with(|| SplitMergeJob {
            user_id: user_id.to_string(),
            stage: CompactionStage::Split,
            shard_id: format_shard_id_label_value(u64::from(split_group), u64::from(split_groups)),
            blocks_group: BlocksGroup {
                range_start: group.range_start,
                range_end: group.range_end,
                blocks: Vec::new(),
            },
        });
        job.blocks_group.blocks.push(block);
    }

    jobs.into_values().collect()
}

pub fn group_blocks_by_shard_id(blocks: &[BlockMeta]) -> BTreeMap<String, Vec<BlockMeta>> {
    let mut groups: BTreeMap<String, Vec<BlockMeta>> = BTreeMap::new();
    for block in blocks {
        let shard_id = block
            .thanos
            .labels
            .get(COMPACTOR_SHARD_ID_EXTERNAL_LABEL)
            .cloned()
            .unwrap_or_default();
        groups.entry(shard_id).or_default().push(block.clone());
    }
    groups
}

pub fn group_blocks_by_range(blocks: &[BlockMeta], tr: i64) -> Vec<BlocksGroup> {
    let mut out = Vec::new();
    let mut i = 0;

    while i < blocks.len() {
        let m = &blocks[i];
        let range_start = get_range_start(m.min_time, tr);
        let range_end = range_start + tr;

        if m.max_time > range_end {
            i += 1;
            continue;
        }

        let mut group = BlocksGroup {
            range_start,
            range_end,
            blocks: Vec::new(),
        };

        while i < blocks.len() {
            if blocks[i].min_time >= group.range_end {
                break;
            }
            if blocks[i].max_time > group.range_end {
                i += 1;
                continue;
            }
            group.blocks.push(blocks[i].clone());
            i += 1;
        }

        if !group.blocks.is_empty() {
            out.push(group);
        }
    }

    out
}

pub fn get_range_start(min_time: i64, tr: i64) -> i64 {
    if tr == 0 {
        return 0;
    }
    if min_time >= 0 {
        tr * (min_time / tr)
    } else {
        tr * ((min_time - tr + 1) / tr)
    }
}

pub fn sort_metas_by_min_time(metas: &mut [BlockMeta]) {
    metas.sort_by(|a, b| {
        a.min_time.cmp(&b.min_time).then_with(|| {
            Labels::compare(
                &labels_from_map(&a.thanos.labels),
                &labels_from_map(&b.thanos.labels),
            )
            .cmp(&0)
        })
    });
}

pub fn get_max_time(blocks: &[BlockMeta]) -> i64 {
    blocks.iter().map(|b| b.max_time).max().unwrap_or(i64::MIN)
}

pub fn labels_without_shard_from_map(
    labels: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    labels_without_shard(labels)
}

pub fn default_group_key(resolution: i64, labels: &BTreeMap<String, String>) -> String {
    format!("{resolution}@{}", labels_from_map(labels).stable_hash())
}

pub fn default_group_key_without_shard_id(meta: &ThanosMeta) -> String {
    default_group_key(
        meta.downsample.resolution,
        &labels_without_shard(&meta.labels),
    )
}

fn labels_from_map(labels: &BTreeMap<String, String>) -> Labels {
    Labels::from_map(labels.iter().map(|(k, v)| (k.as_str(), v.as_str())))
}

pub fn tsdb_block_meta_to_shipper(meta: &TsdbBlockMeta) -> BlockMeta {
    tsdb_to_shipper(meta)
}

pub fn shipper_block_meta_to_tsdb(meta: &BlockMeta) -> TsdbBlockMeta {
    shipper_to_tsdb(meta)
}

fn tsdb_to_shipper(meta: &TsdbBlockMeta) -> BlockMeta {
    use mimir_storage::shipper::{BlockFile, BlockMetaCompaction, BlockStats, ThanosDownsample};
    use mimir_tsdb::block::ThanosFile;

    let thanos = meta.thanos.as_ref();
    let convert_files = |files: &[ThanosFile]| -> Vec<BlockFile> {
        files
            .iter()
            .map(|f| BlockFile {
                rel_path: f.rel_path.clone(),
                size_bytes: f.size_bytes,
            })
            .collect()
    };
    let thanos_meta = thanos.map_or_else(ThanosMeta::default, |t| ThanosMeta {
        version: t.version,
        labels: t.labels.clone(),
        downsample: ThanosDownsample {
            resolution: t.downsample.resolution,
        },
        source: source_from_str(&t.source),
        segment_files: t.segment_files.clone(),
        files: convert_files(&t.files),
    });

    BlockMeta {
        ulid: meta.ulid,
        min_time: meta.min_time,
        max_time: meta.max_time,
        stats: BlockStats {
            num_samples: meta.stats.num_samples,
            num_float_samples: meta.stats.num_float_samples,
            num_histogram_samples: meta.stats.num_histogram_samples,
            num_series: meta.stats.num_series,
            num_chunks: meta.stats.num_chunks,
            num_tombstones: meta.stats.num_tombstones,
        },
        compaction: BlockMetaCompaction {
            level: meta.compaction.level,
            sources: meta.compaction.sources.clone(),
            deletable: meta.compaction.deletable,
            parents: meta
                .compaction
                .parents
                .iter()
                .map(|p| mimir_storage::shipper::BlockDesc {
                    ulid: p.ulid,
                    min_time: p.min_time,
                    max_time: p.max_time,
                })
                .collect(),
            failed: meta.compaction.failed,
            hints: meta.compaction.hints.clone(),
        },
        version: meta.version,
        out_of_order: meta.out_of_order,
        thanos: thanos_meta,
    }
}

fn shipper_to_tsdb(meta: &BlockMeta) -> TsdbBlockMeta {
    use mimir_storage::shipper::BlockFile;
    use mimir_tsdb::block::{
        BlockMetaCompaction, BlockStats, ThanosDownsample, ThanosFile, ThanosMeta as TsdbThanosMeta,
    };

    let t = &meta.thanos;
    let files: Vec<ThanosFile> = t
        .files
        .iter()
        .map(|f: &BlockFile| ThanosFile {
            rel_path: f.rel_path.clone(),
            size_bytes: f.size_bytes,
        })
        .collect();

    TsdbBlockMeta {
        ulid: meta.ulid,
        min_time: meta.min_time,
        max_time: meta.max_time,
        stats: BlockStats {
            num_samples: meta.stats.num_samples,
            num_float_samples: meta.stats.num_float_samples,
            num_histogram_samples: meta.stats.num_histogram_samples,
            num_series: meta.stats.num_series,
            num_chunks: meta.stats.num_chunks,
            num_tombstones: meta.stats.num_tombstones,
        },
        compaction: BlockMetaCompaction {
            level: meta.compaction.level,
            sources: meta.compaction.sources.clone(),
            deletable: meta.compaction.deletable,
            parents: meta
                .compaction
                .parents
                .iter()
                .map(|p| mimir_tsdb::block::BlockDesc {
                    ulid: p.ulid,
                    min_time: p.min_time,
                    max_time: p.max_time,
                })
                .collect(),
            failed: meta.compaction.failed,
            hints: meta.compaction.hints.clone(),
        },
        version: meta.version,
        out_of_order: meta.out_of_order,
        thanos: Some(TsdbThanosMeta {
            version: t.version,
            labels: t.labels.clone(),
            downsample: ThanosDownsample {
                resolution: t.downsample.resolution,
            },
            source: t.source.as_str().to_string(),
            segment_files: t.segment_files.clone(),
            files,
        }),
    }
}

fn source_from_str(source: &str) -> mimir_storage::shipper::SourceType {
    mimir_storage::shipper::SourceType::from_go(source)
}
