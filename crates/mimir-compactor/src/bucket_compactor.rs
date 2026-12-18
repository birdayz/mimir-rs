//! Ported from github.com/grafana/mimir/pkg/compactor/bucket_compactor.go

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use mimir_common::services::ServiceContext;
use mimir_storage::indexheader::index::{
    indexheaderpb, sparse_postings_offsets_table_to_proto, sparse_symbols_to_proto,
    sparse_values_from_postings_offsets_table, sparse_values_from_symbols_table,
    InMemoryDecbufFactory,
};
use mimir_storage::indexheader::stream_binary_reader::write_sparse_header_proto_to_disk;
use mimir_storage::shipper::{
    get_segment_files, BlockMeta, NoCompactReason, SourceType, ThanosMeta, DELETION_MARK_FILENAME,
    META_FILENAME, NO_COMPACT_MARK_FILENAME,
};
use mimir_storage::tsdb_blocks::block::fetcher::{
    MetaFetcher, MetaFetcherError, MetadataFilter, MARKED_FOR_NO_COMPACTION_META,
};
use mimir_storage::tsdb_blocks::block::index::HealthStats;
use mimir_storage::tsdb_blocks::bucketindex::{read_index, write_index, BucketIndexError, Updater};
use mimir_storage::{BucketClient, BucketError, ObjectAttributes};
use mimir_tsdb::block::{read_meta_file, Block, BlockMetaCompaction};
use mimir_tsdb::chunkenc::Encoding;
use mimir_tsdb::compact::{
    compact_block_metas, compact_blocks_with_float_encoding_and_segment_size_and_metrics,
    compact_blocks_with_splitting_and_float_encoding, open_blocks_for_compaction,
    write_block_from_series, CompactError, CompactionSeries, CompactorMetrics,
};
use mimir_tsdb::index::{IndexError, IndexToc};
use mimir_tsdb::labels::Labels;
use prometheus::{Counter, GaugeVec, Histogram, HistogramOpts, Registry};
use thiserror::Error;
use tokio::sync::Mutex;
use ulid::Ulid;

use crate::job::Job;
use crate::job_wait_period_filter::JobWaitPeriodFilter;
use crate::split_merge_job::COMPACTOR_SHARD_ID_LABEL;
use crate::split_merge_planner::SplitAndMergePlanner;

pub const DELETION_MARK_FILENAME_STR: &str = DELETION_MARK_FILENAME;
pub const NO_COMPACT_MARK_FILENAME_STR: &str = NO_COMPACT_MARK_FILENAME;

#[derive(Debug, Error)]
pub enum CompactorError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("bucket error: {0}")]
    Bucket(#[from] BucketError),
    #[error("shipper error: {0}")]
    Shipper(#[from] mimir_storage::shipper::ShipperError),
    #[error("meta fetch error: {0}")]
    MetaFetch(#[from] MetaFetcherError),
    #[error("tsdb block error: {0}")]
    Block(#[from] mimir_tsdb::block::BlockError),
    #[error("compaction error: {0}")]
    Compact(#[from] CompactError),
    #[error("bucket index error: {0}")]
    BucketIndex(#[from] BucketIndexError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("context canceled")]
    ContextCanceled,
    #[error("context deadline exceeded")]
    ContextDeadlineExceeded,
    #[error("block {id} file not found in bucket: {message}")]
    BlockFileNotFound { id: Ulid, message: String },
    #[error("{message} (block: {id})")]
    Issue347 { id: Ulid, message: String },
    #[error("{message} (block: {id})")]
    OutOfOrderChunks { id: Ulid, message: String },
    #[error("{message} (block: {id})")]
    Critical { id: Ulid, message: String },
    #[error("group {key}: {source}")]
    Group {
        key: String,
        source: Box<CompactorError>,
    },
    #[error("{}", format_multi_error(.0))]
    Multi(Vec<CompactorError>),
    #[error("{0}")]
    Other(String),
}

fn index_error_reason(err: &IndexError) -> Option<NoCompactReason> {
    match err {
        IndexError::PostingsOffsetTableTooLarge(_) => {
            Some(NoCompactReason::PostingsOffsetTableTooLarge)
        }
        IndexError::IndexExceeds64GiB(_) => Some(NoCompactReason::IndexExceeds64GiB),
        IndexError::SymbolTableTooLarge(_) => Some(NoCompactReason::SymbolTableTooLarge),
        _ => None,
    }
}

fn block_error_reason(err: &mimir_tsdb::block::BlockError) -> Option<NoCompactReason> {
    match err {
        mimir_tsdb::block::BlockError::Index(e) => index_error_reason(e),
        _ => None,
    }
}

/// Go `errors.Is` against the typed index size-limit errors.
pub fn permanent_index_error_reason(err: &CompactorError) -> Option<NoCompactReason> {
    match err {
        CompactorError::Group { source, .. } => permanent_index_error_reason(source),
        CompactorError::Multi(errs) => errs.iter().find_map(permanent_index_error_reason),
        CompactorError::Compact(e) => compact_error_reason(e),
        CompactorError::Block(e) => block_error_reason(e),
        _ => None,
    }
}

fn compact_error_reason(err: &CompactError) -> Option<NoCompactReason> {
    match err {
        CompactError::Index(e) => index_error_reason(e),
        CompactError::Block(e) => block_error_reason(e),
        CompactError::Aggregate { primary, .. } => compact_error_reason(primary),
        _ => None,
    }
}

fn format_multi_error(errs: &[CompactorError]) -> String {
    let joined = errs
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ");
    if errs.len() > 1 {
        format!("{} errors: {joined}", errs.len())
    } else {
        joined
    }
}

/// dskit `runutil.DeleteAll`: removes everything in `dir` except the (possibly nested) relative
/// paths in `ignore_dirs`. A missing `dir` is not an error.
pub fn delete_all(dir: &Path, ignore_dirs: &[String]) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut first_err = None;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = entry.path();
        if !entry.file_type()?.is_dir() {
            if let Err(err) = std::fs::remove_file(&path) {
                first_err.get_or_insert(err);
            }
            continue;
        }
        let mut matching = Vec::new();
        let mut ignore = false;
        for ignore_dir in ignore_dirs {
            let mut parts = ignore_dir.split('/');
            if parts.next() == Some(name.as_str()) {
                let rest: Vec<&str> = parts.filter(|p| !p.is_empty()).collect();
                if rest.is_empty() {
                    ignore = true;
                    break;
                }
                matching.push(rest.join("/"));
            }
        }
        if ignore {
            continue;
        }
        let result = if matching.is_empty() {
            std::fs::remove_dir_all(&path)
        } else {
            delete_all(&path, &matching)
        };
        if let Err(err) = result {
            first_err.get_or_insert(err);
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

impl CompactorError {
    /// Go `errors.Is` semantics over `group %s: %w` wrapping and multierrors.
    pub fn any_cause(&self, pred: &dyn Fn(&CompactorError) -> bool) -> bool {
        match self {
            CompactorError::Group { source, .. } => source.any_cause(pred),
            CompactorError::Multi(errs) => errs.iter().any(|e| e.any_cause(pred)),
            other => pred(other),
        }
    }

    /// Go `errors.Is(err, syscall.ENOSPC)`.
    pub fn is_out_of_space(&self) -> bool {
        fn io_enospc(err: &std::io::Error) -> bool {
            err.raw_os_error() == Some(28) || err.kind() == std::io::ErrorKind::StorageFull
        }
        self.any_cause(&|e| match e {
            CompactorError::Io(err) => io_enospc(err),
            CompactorError::Shipper(mimir_storage::shipper::ShipperError::Io(err)) => {
                io_enospc(err)
            }
            CompactorError::Bucket(BucketError::Io(err)) => io_enospc(err),
            CompactorError::Compact(CompactError::Io(err)) => io_enospc(err),
            CompactorError::Compact(CompactError::Aggregate { primary, .. }) => {
                matches!(primary.as_ref(), CompactError::Io(err) if io_enospc(err))
            }
            other => {
                let msg = other.to_string();
                msg.contains("No space left on device") || msg.contains("os error 28")
            }
        })
    }
}

impl CompactorError {
    pub fn other(message: impl Into<String>) -> Self {
        Self::Other(message.into())
    }
}

pub type Result<T> = std::result::Result<T, CompactorError>;

fn check_job_canceled(cancel: &ServiceContext) -> Result<()> {
    if cancel.is_canceled() {
        return Err(CompactorError::ContextCanceled);
    }
    Ok(())
}

async fn cancelable<T, E: Into<CompactorError>>(
    cancel: &ServiceContext,
    fut: impl std::future::Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    check_job_canceled(cancel)?;
    tokio::select! {
        biased;
        _ = cancel.canceled() => Err(CompactorError::ContextCanceled),
        result = fut => result.map_err(Into::into),
    }
}

fn is_context_cancelled(err: &CompactorError) -> bool {
    matches!(err, CompactorError::ContextCanceled)
}

pub fn default_group_key(resolution: i64, labels: &BTreeMap<String, String>) -> String {
    let labels = Labels::from_map(labels.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    format!("{resolution}@{}", labels.stable_hash())
}

pub fn min_time(metas: &[BlockMeta]) -> i64 {
    metas.iter().map(|m| m.min_time).min().unwrap_or(0)
}

pub fn max_time(metas: &[BlockMeta]) -> i64 {
    metas.iter().map(|m| m.max_time).max().unwrap_or(0)
}

pub fn has_non_zero_ulids(ids: &[Ulid]) -> bool {
    ids.iter().any(|id| *id != Ulid::nil())
}

pub fn job_block_compaction_level(job: &Job, id: Ulid) -> i32 {
    job.metas()
        .iter()
        .find(|meta| meta.ulid == id)
        .map(|meta| meta.compaction.level)
        .unwrap_or(0)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UlidWithShardIndex {
    pub ulid: Ulid,
    pub shard_index: usize,
    pub labels: BTreeMap<String, String>,
}

pub fn convert_compaction_result_to_for_each_jobs(
    compacted_blocks: &[Ulid],
    _split_job: bool,
) -> Vec<UlidWithShardIndex> {
    let mut out = Vec::new();
    for (index, id) in compacted_blocks.iter().copied().enumerate() {
        if id == Ulid::nil() {
            continue;
        }
        out.push(UlidWithShardIndex {
            ulid: id,
            shard_index: index,
            labels: BTreeMap::new(),
        });
    }
    out
}

pub fn verify_compacted_blocks_time_ranges(
    compacted_blocks: &[Ulid],
    source_min_time: i64,
    source_max_time: i64,
    dir: &Path,
) -> Result<()> {
    let mut min_found = false;
    let mut max_found = false;
    for id in compacted_blocks {
        if *id == Ulid::nil() {
            continue;
        }
        let block_dir = dir.join(id.to_string());
        let meta = read_meta_file(&block_dir).map_err(|err| {
            CompactorError::other(format!(
                "failed to read meta.json from {} during block time range verification: {err}",
                block_dir.display()
            ))
        })?;
        if meta.min_time < source_min_time {
            return Err(CompactorError::other(format!(
                "invalid minTime for block {id}, compacted block minTime {} is before source minTime {source_min_time}",
                meta.min_time
            )));
        }
        if meta.max_time > source_max_time {
            return Err(CompactorError::other(format!(
                "invalid maxTime for block {id}, compacted block maxTime {} is after source maxTime {source_max_time}",
                meta.max_time
            )));
        }
        min_found |= meta.min_time == source_min_time;
        max_found |= meta.max_time == source_max_time;
    }
    if !min_found || !max_found {
        return Err(CompactorError::other(format!(
            "compacted block(s) do not contain minTime {source_min_time} and maxTime {source_max_time} from the source blocks"
        )));
    }
    Ok(())
}

pub fn is_block_file_not_found_error(err: &CompactorError) -> Option<Ulid> {
    match err {
        CompactorError::BlockFileNotFound { id, .. } => Some(*id),
        _ => None,
    }
}

pub fn is_issue_347_error(err: &CompactorError) -> Option<Ulid> {
    match err {
        CompactorError::Issue347 { id, .. } => Some(*id),
        _ => None,
    }
}

pub fn is_out_of_order_chunk_error(err: &CompactorError) -> Option<Ulid> {
    match err {
        CompactorError::OutOfOrderChunks { id, .. } => Some(*id),
        _ => None,
    }
}

pub fn is_critical_error(err: &CompactorError) -> Option<Ulid> {
    match err {
        CompactorError::Critical { id, .. } => Some(*id),
        _ => None,
    }
}

fn counter(name: &str, help: &str) -> Counter {
    Counter::with_opts(prometheus::Opts::new(name, help)).unwrap_or_else(|_| {
        Counter::with_opts(prometheus::Opts::new("invalid_metric", "invalid"))
            .unwrap_or_else(|_| unreachable!("static metric is valid"))
    })
}

fn linear_buckets(start: f64, width: f64, count: usize) -> Vec<f64> {
    (0..count).map(|i| start + width * i as f64).collect()
}

fn histogram_with_buckets(name: &str, help: &str, buckets: Vec<f64>) -> Histogram {
    Histogram::with_opts(HistogramOpts::new(name, help).buckets(buckets)).unwrap_or_else(|_| {
        Histogram::with_opts(HistogramOpts::new("invalid_metric", "invalid"))
            .unwrap_or_else(|_| unreachable!("static metric is valid"))
    })
}

fn native_histogram_vec_with_buckets(
    name: &str,
    help: &str,
    labels: &[&str],
    buckets: Vec<f64>,
) -> mimir_common::native_histogram::HistogramVec {
    mimir_common::native_histogram::HistogramVec::new(
        mimir_common::native_histogram::HistogramOpts::new(name, help)
            .buckets(buckets)
            .native(1.1, 100, Duration::from_secs(3600)),
        labels,
    )
    .unwrap_or_else(|_| unreachable!("static metric is valid"))
}

fn register(reg: Option<&Registry>, collector: Box<dyn prometheus::core::Collector>) {
    if let Some(reg) = reg {
        let _ = reg.register(collector);
    }
}

pub fn gather_block_health(block_dir: &Path, min_time: i64, max_time: i64) -> Result<HealthStats> {
    // mimir-storage's GatherBlockHealthStats port currently panics on valid
    // indexes with an empty postings body, so compute the same health stats
    // directly from the TSDB block. This is still a full index/chunk scan.
    let block = Block::open(block_dir)
        .map_err(|err| CompactorError::other(format!("open block for health validation: {err}")))?;
    let index_bytes = std::fs::read(block_dir.join("index"))?;
    let index_format = *index_bytes
        .get(4)
        .ok_or_else(|| CompactorError::other("index file too short"))?;
    let toc = IndexToc::parse(&index_bytes)
        .map_err(|err| CompactorError::other(format!("read index TOC: {err}")))?;
    let mut stats = HealthStats {
        index_format,
        symbol_table_size: toc.series.saturating_sub(toc.symbols),
        ..Default::default()
    };
    let index = block.index();
    let postings = index
        .postings("", &[""])
        .map_err(|err| CompactorError::other(format!("get all postings: {err}")))?;
    let mut last_labels: Option<Labels> = None;
    for id in postings {
        let (labels, chunks) = index
            .series(id)
            .map_err(|err| CompactorError::other(format!("read series: {err}")))?;
        if labels.is_empty() {
            return Err(CompactorError::other(format!(
                "empty label set for series {id}"
            )));
        }
        if let Some(previous) = &last_labels {
            if &labels <= previous {
                return Err(CompactorError::other(format!("series {id} out of order")));
            }
        }
        let mut last_name = "";
        for (idx, (name, _)) in labels.iter().enumerate() {
            if idx > 0 && name < last_name {
                stats.out_of_order_labels += 1;
            }
            last_name = name;
        }
        if chunks.is_empty() {
            return Err(CompactorError::other(format!(
                "empty chunks for series {id}"
            )));
        }
        stats.total_series += 1;
        let mut out_of_order = 0i64;
        for (chunk_idx, chunk) in chunks.iter().enumerate() {
            if chunk.min_time < min_time || chunk.max_time > max_time {
                stats.outside_chunks += 1;
                if chunk.min_time > max_time || chunk.max_time < min_time {
                    stats.complete_outside_chunks += 1;
                } else if chunk.min_time == max_time {
                    stats.issue_347_outside_chunks += 1;
                }
            }
            if chunk_idx == 0 {
                continue;
            }
            let prev = &chunks[chunk_idx - 1];
            if chunk.min_time > prev.max_time {
                continue;
            }
            if chunk.min_time == prev.min_time && chunk.max_time == prev.max_time {
                stats.duplicated_chunks += 1;
                continue;
            }
            out_of_order += 1;
        }
        if out_of_order > 0 {
            stats.out_of_order_series += 1;
            stats.out_of_order_chunks += out_of_order;
        }
        last_labels = Some(labels);
    }
    Ok(stats)
}

pub fn build_and_write_sparse_index_header(
    block_id: Ulid,
    dir: &Path,
    sparse_sample_factor: usize,
) -> Result<PathBuf> {
    let block_dir = dir.join(block_id.to_string());
    let index = std::fs::read(block_dir.join("index"))?;
    let toc = IndexToc::parse(&index).map_err(|err| CompactorError::other(err.to_string()))?;
    let factory = InMemoryDecbufFactory::new(Arc::<[u8]>::from(index));
    let sparse_symbols = sparse_values_from_symbols_table(&factory, toc.symbols as usize, false)
        .map_err(|err| CompactorError::other(err.to_string()))?;
    let sparse_postings = sparse_values_from_postings_offsets_table(
        &factory,
        toc.postings_table as usize,
        toc.postings_table,
        sparse_sample_factor,
        false,
    )
    .map_err(|err| CompactorError::other(err.to_string()))?;
    let proto = indexheaderpb::Sparse {
        symbols: Some(sparse_symbols_to_proto(&sparse_symbols)),
        postings_offset_table: Some(sparse_postings_offsets_table_to_proto(
            &sparse_postings,
            sparse_sample_factor,
        )),
    };
    write_sparse_header_proto_to_disk(block_dir.join("sparse-index-header"), &proto)
        .map_err(|err| CompactorError::other(err.to_string()))?;
    Ok(block_dir.join("sparse-index-header"))
}

pub async fn download_block(bucket: &BucketClient, id: Ulid, dest: &Path) -> Result<()> {
    std::fs::create_dir_all(dest)?;
    let prefix = id.to_string();
    // Go: pkg/storage/tsdb/block/block.go Download downloads meta.json directly,
    // then calls objstore.DownloadDir ignoring meta.json (no pre-check list_all).
    bucket
        .download_to_file(
            &format!("{prefix}/{META_FILENAME}"),
            &dest.join(META_FILENAME),
        )
        .await
        .map_err(|err| {
            if err.is_not_found() {
                CompactorError::BlockFileNotFound {
                    id,
                    message: err.to_string(),
                }
            } else {
                CompactorError::Bucket(err)
            }
        })?;

    bucket
        .download_dir(
            &prefix,
            &prefix,
            dest,
            mimir_storage::bucket::DownloadDirOptions {
                ignored_paths: vec![META_FILENAME.to_string()],
                ..Default::default()
            },
        )
        .await
        .map_err(|err| {
            if err.is_not_found() {
                CompactorError::BlockFileNotFound {
                    id,
                    message: err.to_string(),
                }
            } else {
                CompactorError::Bucket(err)
            }
        })?;

    let chunks_dir = dest.join("chunks");
    if !chunks_dir.exists() {
        std::fs::create_dir(&chunks_dir)?;
    }
    Ok(())
}

pub fn block_meta_from_tsdb_dir(dir: &Path) -> Result<BlockMeta> {
    let tsdb = read_meta_file(dir)?;
    Ok(tsdb_to_shipper(&tsdb))
}

fn tsdb_to_shipper(meta: &mimir_tsdb::block::BlockMeta) -> BlockMeta {
    crate::split_merge_grouper::tsdb_block_meta_to_shipper(meta)
}

fn shipper_to_tsdb(meta: &BlockMeta) -> mimir_tsdb::block::BlockMeta {
    crate::split_merge_grouper::shipper_block_meta_to_tsdb(meta)
}

/// Uploads a block like `block.Upload`: chunks, index and the optional sparse index header
/// first, `meta.json` last. `cancel` is checked before every file and before `meta.json`, so a
/// revoked job never publishes the block; a partially uploaded block is cleaned up.
pub async fn upload_block_dir(
    bucket: &BucketClient,
    block_dir: &Path,
    meta: &BlockMeta,
    cancel: &ServiceContext,
) -> Result<BlockMeta> {
    upload_block_dir_observed(bucket, block_dir, meta, cancel, &mut |_| {}).await
}

#[doc(hidden)]
pub async fn upload_block_dir_observed(
    bucket: &BucketClient,
    block_dir: &Path,
    meta: &BlockMeta,
    cancel: &ServiceContext,
    uploaded: &mut (dyn FnMut(&str) + Send),
) -> Result<BlockMeta> {
    use mimir_storage::shipper::{
        gather_file_stats, CHUNKS_DIRNAME, INDEX_FILENAME, SPARSE_INDEX_HEADER_FILENAME,
    };

    if !std::fs::metadata(block_dir)?.is_dir() {
        return Err(CompactorError::other(format!(
            "invalid block directory {}",
            block_dir.display()
        )));
    }
    let id = block_dir
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| Ulid::from_string(name).ok())
        .ok_or_else(|| {
            CompactorError::other(format!("invalid block directory {}", block_dir.display()))
        })?;

    let mut meta = meta.clone();
    meta.thanos.files = gather_file_stats(block_dir)?;
    let meta_bytes = meta.encode_json_bytes()?;
    let mut cleanup = UploadCleanup::new(bucket, id);

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    let chunks_dir = block_dir.join(CHUNKS_DIRNAME);
    if chunks_dir.exists() {
        let mut chunks = Vec::new();
        for entry in std::fs::read_dir(&chunks_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() {
                chunks.push((entry.file_name().to_string_lossy().into_owned(), path));
            }
        }
        chunks.sort();
        files.extend(
            chunks
                .into_iter()
                .map(|(name, path)| (format!("{CHUNKS_DIRNAME}/{name}"), path)),
        );
    }
    files.push((INDEX_FILENAME.to_string(), block_dir.join(INDEX_FILENAME)));
    if meta
        .thanos
        .files
        .iter()
        .any(|file| file.rel_path == SPARSE_INDEX_HEADER_FILENAME)
    {
        files.push((
            SPARSE_INDEX_HEADER_FILENAME.to_string(),
            block_dir.join(SPARSE_INDEX_HEADER_FILENAME),
        ));
    }

    for (rel_path, path) in &files {
        if let Err(err) = check_job_canceled(cancel) {
            cleanup.run().await;
            return Err(err);
        }
        if let Err(err) = bucket.upload_file(&format!("{id}/{rel_path}"), path).await {
            return Err(match cleanup.run_checked().await {
                Ok(()) => CompactorError::other(format!("upload {rel_path}: {err}")),
                Err(clean_err) => CompactorError::other(format!(
                    "upload {rel_path}: failed to clean block after upload issue. Partial block in system. Err: {clean_err}: {err}"
                )),
            });
        }
        uploaded(rel_path);
    }

    if let Err(err) = check_job_canceled(cancel) {
        cleanup.run().await;
        return Err(err);
    }
    // Once meta.json publication starts its outcome can be ambiguous (late commit after a lease
    // abort or a timed-out PUT); never delete chunks/index from under a possibly published block.
    cleanup.disarm();
    bucket
        .upload(&format!("{id}/{META_FILENAME}"), Bytes::from(meta_bytes))
        .await
        .map_err(|err| CompactorError::other(format!("upload meta.json: {err}")))?;
    Ok(meta)
}

/// Runs `fut` on its own task, so dropping the caller (a job aborted on a revoked lease) cannot
/// cancel it half-way.
async fn run_to_completion<T: Send + 'static>(
    fut: impl std::future::Future<Output = T> + Send + 'static,
) -> Result<T> {
    tokio::spawn(fut)
        .await
        .map_err(|err| CompactorError::other(format!("detached bucket operation failed: {err}")))
}

/// Deletes a partially uploaded block, also when the upload future is dropped mid-flight.
struct UploadCleanup {
    bucket: BucketClient,
    id: Ulid,
    armed: bool,
}

impl UploadCleanup {
    fn new(bucket: &BucketClient, id: Ulid) -> Self {
        Self {
            bucket: bucket.clone(),
            id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn run_checked(&mut self) -> std::result::Result<(), mimir_storage::BucketError> {
        self.armed = false;
        let (bucket, id) = (self.bucket.clone(), self.id);
        match run_to_completion(
            async move { mimir_storage::shipper::delete_block(&bucket, id).await },
        )
        .await
        {
            Ok(result) => result,
            Err(err) => Err(mimir_storage::BucketError::Config(err.to_string())),
        }
    }

    async fn run(&mut self) {
        let _ = self.run_checked().await;
    }
}

impl Drop for UploadCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let (bucket, id) = (self.bucket.clone(), self.id);
            handle.spawn(async move {
                let _ = mimir_storage::shipper::delete_block(&bucket, id).await;
            });
        }
    }
}

pub async fn mark_block_for_deletion(
    bucket: &BucketClient,
    id: Ulid,
    details: &str,
    counter: &Counter,
) -> Result<()> {
    let (bucket, details, counter) = (bucket.clone(), details.to_string(), counter.clone());
    run_to_completion(async move {
        crate::global_markers::mark_for_deletion(&bucket, id, &details, Some(&counter))
            .await
            .map_err(CompactorError::from)
    })
    .await?
}

pub async fn mark_block_for_no_compact(
    bucket: &BucketClient,
    id: Ulid,
    reason: NoCompactReason,
    details: &str,
    counters: &[Counter],
) -> Result<()> {
    let (bucket, details, counters) = (bucket.clone(), details.to_string(), counters.to_vec());
    run_to_completion(async move {
        let counters: Vec<&Counter> = counters.iter().collect();
        crate::global_markers::mark_for_no_compact(&bucket, id, reason, &details, &counters)
            .await
            .map_err(CompactorError::from)
    })
    .await?
}

pub async fn garbage_collect_blocks(
    bucket: &BucketClient,
    duplicate_ids: &[Ulid],
    metrics: &BucketSyncerMetrics,
    metas: &mut HashMap<Ulid, BlockMeta>,
) -> Result<()> {
    let start = Instant::now();
    for id in duplicate_ids {
        mark_block_for_deletion(
            bucket,
            *id,
            "outdated block",
            &metrics.blocks_marked_for_deletion,
        )
        .await
        .map_err(|err| {
            metrics.garbage_collection_failures.inc();
            CompactorError::other(format!("mark block {id} for deletion: {err}"))
        })?;
        metas.remove(id);
    }
    metrics.garbage_collections.inc();
    metrics
        .garbage_collection_duration
        .observe(start.elapsed().as_secs_f64());
    Ok(())
}

#[derive(Clone)]
pub struct MetaSyncer {
    fetcher: Arc<MetaFetcher>,
    dedup: Arc<ShardAwareDeduplicateFilter>,
    bucket: BucketClient,
    pub metrics: BucketSyncerMetrics,
}

impl MetaSyncer {
    pub fn new(
        bucket: BucketClient,
        fetcher: MetaFetcher,
        dedup: Arc<ShardAwareDeduplicateFilter>,
        blocks_marked_for_deletion: Counter,
    ) -> Self {
        Self::new_with_registry(bucket, fetcher, dedup, blocks_marked_for_deletion, None)
    }

    pub fn new_with_registry(
        bucket: BucketClient,
        fetcher: MetaFetcher,
        dedup: Arc<ShardAwareDeduplicateFilter>,
        blocks_marked_for_deletion: Counter,
        reg: Option<&Registry>,
    ) -> Self {
        Self {
            fetcher: Arc::new(fetcher),
            dedup,
            bucket,
            metrics: BucketSyncerMetrics::new_with_registry(blocks_marked_for_deletion, reg),
        }
    }

    pub async fn sync_metas(&self) -> Result<HashMap<Ulid, BlockMeta>> {
        let (metas, _) = self.fetcher.fetch_without_marked_for_deletion().await?;
        Ok(metas)
    }

    pub async fn garbage_collect(&self, metas: &mut HashMap<Ulid, BlockMeta>) -> Result<()> {
        let ids = self.dedup.duplicate_ids().await;
        garbage_collect_blocks(&self.bucket, &ids, &self.metrics, metas).await
    }
}

#[async_trait]
pub trait Planner: Send + Sync {
    async fn plan(&self, metas_by_min_time: &[BlockMeta]) -> Result<Vec<BlockMeta>>;
}

#[derive(Clone, Debug)]
pub struct SplitAndMergePlannerAdapter {
    inner: SplitAndMergePlanner,
}

impl SplitAndMergePlannerAdapter {
    pub fn new(ranges: Vec<i64>) -> Self {
        Self {
            inner: SplitAndMergePlanner::new(ranges),
        }
    }
}

#[async_trait]
impl Planner for SplitAndMergePlannerAdapter {
    async fn plan(&self, metas_by_min_time: &[BlockMeta]) -> Result<Vec<BlockMeta>> {
        self.inner
            .plan(metas_by_min_time)
            .map_err(CompactorError::other)
    }
}

#[async_trait]
pub trait Grouper: Send + Sync {
    async fn groups(&self, blocks: &BTreeMap<Ulid, BlockMeta>) -> Result<Vec<Job>>;
}

#[async_trait]
pub trait BlocksCompactor: Send + Sync {
    async fn compact(
        &self,
        dest: &Path,
        dirs: &[PathBuf],
        open: &[Arc<Block>],
    ) -> Result<Vec<Ulid>>;

    async fn compact_with_splitting(
        &self,
        dest: &Path,
        dirs: &[PathBuf],
        open: &[Arc<Block>],
        shard_count: u64,
    ) -> Result<Vec<Ulid>>;
}

/// Go `tsdb.LeveledCompactorConcurrencyOptions`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeveledCompactorConcurrencyOptions {
    pub max_opening_blocks: usize,
    pub max_closing_blocks: usize,
    pub symbols_flushers_count: usize,
}

impl Default for LeveledCompactorConcurrencyOptions {
    /// Go `tsdb.DefaultLeveledCompactorConcurrencyOptions`.
    fn default() -> Self {
        Self {
            max_opening_blocks: 1,
            max_closing_blocks: 1,
            symbols_flushers_count: 1,
        }
    }
}

/// The `tsdb.CompactorMetrics` counters that `mimir_tsdb::compact::CompactorMetrics` leaves to the
/// DB: `Ran` and `Duration`, observed once per `LeveledCompactor.write`.
#[derive(Clone)]
pub struct CompactionRunMetrics {
    pub ran: Counter,
    pub duration: Histogram,
}

impl CompactionRunMetrics {
    pub fn new(reg: Option<&Registry>) -> Result<Self> {
        let ran = Counter::new(
            "prometheus_tsdb_compactions_total",
            "Total number of compactions that were executed for the partition.",
        )
        .map_err(|e| CompactorError::other(e.to_string()))?;
        let duration = Histogram::with_opts(
            HistogramOpts::new(
                "prometheus_tsdb_compaction_duration_seconds",
                "Duration of compaction runs",
            )
            .buckets(
                prometheus::exponential_buckets(1.0, 2.0, 14)
                    .map_err(|e| CompactorError::other(e.to_string()))?,
            ),
        )
        .map_err(|e| CompactorError::other(e.to_string()))?;
        if let Some(reg) = reg {
            let _ = reg.register(Box::new(ran.clone()));
            let _ = reg.register(Box::new(duration.clone()));
        }
        Ok(Self { ran, duration })
    }
}

#[derive(Clone)]
pub struct TsdbCompactor {
    ranges: Vec<i64>,
    float_encoding: Encoding,
    metrics: Option<Arc<CompactorMetrics>>,
    run_metrics: Option<CompactionRunMetrics>,
    segment_size: usize,
    open_concurrency: usize,
    concurrency_opts: LeveledCompactorConcurrencyOptions,
}

impl TsdbCompactor {
    pub fn new(
        ranges: Vec<i64>,
        float_encoding: Encoding,
        metrics: Option<Arc<CompactorMetrics>>,
    ) -> Self {
        Self {
            ranges,
            float_encoding,
            metrics,
            run_metrics: None,
            segment_size: 0,
            open_concurrency: 1,
            concurrency_opts: LeveledCompactorConcurrencyOptions::default(),
        }
    }

    pub fn with_concurrency(mut self, open_concurrency: usize) -> Self {
        self.open_concurrency = open_concurrency.max(1);
        self.concurrency_opts.max_opening_blocks = self.open_concurrency;
        self
    }

    /// Go `LeveledCompactor.SetConcurrencyOptions`.
    pub fn with_concurrency_options(mut self, opts: LeveledCompactorConcurrencyOptions) -> Self {
        self.open_concurrency = opts.max_opening_blocks.max(1);
        self.concurrency_opts = opts;
        self
    }

    pub fn concurrency_options(&self) -> LeveledCompactorConcurrencyOptions {
        self.concurrency_opts
    }

    pub fn with_run_metrics(mut self, run_metrics: CompactionRunMetrics) -> Self {
        self.run_metrics = Some(run_metrics);
        self
    }

    fn observe_run(&self, start: Instant) {
        if let Some(m) = &self.run_metrics {
            m.ran.inc();
            m.duration.observe(start.elapsed().as_secs_f64());
        }
    }

    pub fn ranges(&self) -> &[i64] {
        &self.ranges
    }

    fn open(&self, dirs: &[PathBuf], open: &[Arc<Block>]) -> Result<Vec<Arc<Block>>> {
        let (_, to_close, result) = open_blocks_for_compaction(dirs, open, self.open_concurrency);
        if let Err(err) = result {
            return Err(CompactorError::Block(err));
        }
        Ok(to_close)
    }
}

#[async_trait]
impl BlocksCompactor for TsdbCompactor {
    async fn compact(
        &self,
        dest: &Path,
        dirs: &[PathBuf],
        open: &[Arc<Block>],
    ) -> Result<Vec<Ulid>> {
        let this = self.clone();
        let dest = dest.to_path_buf();
        let dirs = dirs.to_vec();
        let open = open.to_vec();
        tokio::task::spawn_blocking(move || {
            let blocks = this.open(&dirs, &open)?;
            let refs: Vec<&Block> = blocks.iter().map(|b| b.as_ref()).collect();
            let start = Instant::now();
            let meta = compact_blocks_with_float_encoding_and_segment_size_and_metrics(
                &dest,
                &refs,
                this.float_encoding,
                this.segment_size,
                this.metrics.as_deref(),
            );
            this.observe_run(start);
            Ok(meta?.map(|m| vec![m.ulid]).unwrap_or_default())
        })
        .await
        .map_err(|err| CompactorError::other(format!("compaction task failed: {err}")))?
    }

    async fn compact_with_splitting(
        &self,
        dest: &Path,
        dirs: &[PathBuf],
        open: &[Arc<Block>],
        shard_count: u64,
    ) -> Result<Vec<Ulid>> {
        let this = self.clone();
        let dest = dest.to_path_buf();
        let dirs = dirs.to_vec();
        let open = open.to_vec();
        tokio::task::spawn_blocking(move || {
            let blocks = this.open(&dirs, &open)?;
            let refs: Vec<&Block> = blocks.iter().map(|b| b.as_ref()).collect();
            let start = Instant::now();
            if let Some(m) = &this.metrics {
                m.populating_blocks.set(1.0);
            }
            let ids = compact_blocks_with_splitting_and_float_encoding(
                &dest,
                &refs,
                shard_count,
                this.float_encoding,
            );
            if let Some(m) = &this.metrics {
                m.populating_blocks.set(0.0);
            }
            this.observe_run(start);
            let ids = ids?;
            Ok(ids
                .into_iter()
                .map(|id| id.unwrap_or_else(Ulid::nil))
                .collect())
        })
        .await
        .map_err(|err| CompactorError::other(format!("compaction task failed: {err}")))?
    }
}

pub type OwnJobFn = dyn Fn(&Job) -> Result<bool> + Send + Sync;

#[derive(Clone)]
pub struct BucketCompactor {
    pub compact_dir: PathBuf,
    pub bucket: BucketClient,
    pub concurrency: usize,
    pub skip_unhealthy_blocks: bool,
    pub block_symbol_table_size_threshold: u64,
    pub sparse_index_header_sampling_rate: usize,
    pub max_per_block_upload_concurrency: usize,
    pub block_sync_concurrency: usize,
    pub block_health_validation_concurrency: usize,
    pub metrics: BucketCompactorMetrics,
    pub compactor: Arc<dyn BlocksCompactor>,
    pub planner: Arc<dyn Planner>,
    pub grouper: Option<Arc<dyn Grouper>>,
    pub own_job: Option<Arc<OwnJobFn>>,
    pub sort_jobs: Option<crate::job_sorting::JobsOrderFunc>,
    pub wait_period: Option<JobWaitPeriodFilter<BucketClient>>,
}

impl BucketCompactor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        compact_dir: impl Into<PathBuf>,
        bucket: BucketClient,
        compactor: Arc<dyn BlocksCompactor>,
        planner: Arc<dyn Planner>,
        concurrency: usize,
        skip_unhealthy_blocks: bool,
        block_symbol_table_size_threshold: u64,
        block_sync_concurrency: usize,
        block_health_validation_concurrency: usize,
        metrics: BucketCompactorMetrics,
        sparse_index_header_sampling_rate: usize,
        max_per_block_upload_concurrency: usize,
    ) -> Result<Self> {
        if concurrency == 0 {
            return Err(CompactorError::other(format!(
                "invalid concurrency level ({concurrency}), concurrency level must be > 0"
            )));
        }
        if max_per_block_upload_concurrency == 0 {
            return Err(CompactorError::other(format!(
                "invalid per block upload concurrency level ({max_per_block_upload_concurrency}), concurrency must be > 0"
            )));
        }
        Ok(Self {
            compact_dir: compact_dir.into(),
            bucket,
            concurrency,
            skip_unhealthy_blocks,
            block_symbol_table_size_threshold,
            sparse_index_header_sampling_rate,
            max_per_block_upload_concurrency,
            block_sync_concurrency: block_sync_concurrency.max(1),
            block_health_validation_concurrency,
            metrics,
            compactor,
            planner,
            grouper: None,
            own_job: None,
            sort_jobs: None,
            wait_period: None,
        })
    }

    pub fn with_grouper(mut self, grouper: Arc<dyn Grouper>) -> Self {
        self.grouper = Some(grouper);
        self
    }

    pub fn with_own_job<F>(mut self, own_job: F) -> Self
    where
        F: Fn(&Job) -> Result<bool> + Send + Sync + 'static,
    {
        self.own_job = Some(Arc::new(own_job));
        self
    }

    pub fn with_sort_jobs(mut self, sort_jobs: crate::job_sorting::JobsOrderFunc) -> Self {
        self.sort_jobs = Some(sort_jobs);
        self
    }

    pub async fn run_compaction_job(&self, job: &Job) -> Result<(bool, Vec<Ulid>)> {
        self.run_compaction_job_with_cancel(job, &ServiceContext::background())
            .await
    }

    /// Like [`Self::run_compaction_job`], but stops with `ContextCanceled` as soon as
    /// `cancel` fires and before any step that mutates the bucket (uploading an output
    /// block, marking a source block for deletion).
    pub async fn run_compaction_job_with_cancel(
        &self,
        job: &Job,
        cancel: &ServiceContext,
    ) -> Result<(bool, Vec<Ulid>)> {
        let job_start = Instant::now();
        let job_type = if job.use_splitting() {
            "split"
        } else {
            "merge"
        };
        let sub_dir = self.compact_dir.join(job.key());
        if sub_dir.exists() {
            std::fs::remove_dir_all(&sub_dir)?;
        }
        std::fs::create_dir_all(&sub_dir)?;
        // Armed for the whole await: scheduler lease revocation drops this future
        // (executor.rs:847-860), so remove sub_dir on cancellation too.
        let _sub_dir_guard = RemoveDirOnDrop(sub_dir.clone());
        let result = self.run_compaction_job_inner(job, &sub_dir, cancel).await;
        let elapsed = job_start.elapsed().as_secs_f64();
        if result.is_ok() {
            self.metrics
                .compaction_job_duration
                .with_label_values(&[job_type])
                .observe(elapsed);
            self.metrics
                .compaction_job_blocks
                .with_label_values(&[job_type])
                .observe(job.metas().len() as f64);
        }
        result
    }

    async fn run_compaction_job_inner(
        &self,
        job: &Job,
        sub_dir: &Path,
        cancel: &ServiceContext,
    ) -> Result<(bool, Vec<Ulid>)> {
        check_job_canceled(cancel)?;
        let to_compact = cancelable(cancel, self.planner.plan(job.metas())).await?;
        if to_compact.is_empty() {
            return Ok((false, Vec::new()));
        }
        let source_min_time = min_time(&to_compact);
        let source_max_time = max_time(&to_compact);
        let mut dirs = Vec::with_capacity(to_compact.len());
        for meta in &to_compact {
            check_job_canceled(cancel)?;
            let dir = sub_dir.join(meta.ulid.to_string());
            cancelable(cancel, download_block(&self.bucket, meta.ulid, &dir)).await?;
            dirs.push(dir);
        }

        let health_gate = Arc::new(tokio::sync::Semaphore::new(
            self.block_health_validation_concurrency.max(1),
        ));
        let mut health = Vec::with_capacity(to_compact.len());
        for (meta, dir) in to_compact.iter().zip(&dirs) {
            let permit = if self.block_health_validation_concurrency > 0 {
                Some(
                    health_gate
                        .clone()
                        .acquire_owned()
                        .await
                        .map_err(|err| CompactorError::other(err.to_string()))?,
                )
            } else {
                None
            };
            let stats = gather_block_health(dir, meta.min_time, meta.max_time)?;
            drop(permit);
            if let Some(err) = stats.critical_err() {
                return Err(CompactorError::Critical {
                    id: meta.ulid,
                    message: format!(
                        "block with unhealthy index found {}; Compaction level {}; Labels: {:?}: {err}",
                        dir.display(),
                        meta.compaction.level,
                        meta.thanos.labels
                    ),
                });
            }
            if let Some(err) = stats.out_of_order_chunks_err() {
                return Err(CompactorError::OutOfOrderChunks {
                    id: meta.ulid,
                    message: format!(
                        "blocks with out-of-order chunks are dropped from compaction: {}: {err}",
                        dir.display()
                    ),
                });
            }
            if let Some(err) = stats.issue_347_outside_chunks_err() {
                return Err(CompactorError::Issue347 {
                    id: meta.ulid,
                    message: format!("invalid, but repairable block {}: {err}", dir.display()),
                });
            }
            if let Some(err) = stats.out_of_order_labels_err() {
                return Err(CompactorError::other(format!(
                    "block id {}: {err}",
                    meta.ulid
                )));
            }
            health.push(stats);
        }

        let compaction_begin = std::time::SystemTime::now();
        let compaction_start = Instant::now();
        check_job_canceled(cancel)?;
        let compacted_ids = if job.use_splitting() {
            self.compactor
                .compact_with_splitting(sub_dir, &dirs, &[], u64::from(job.splitting_shards()))
                .await?
        } else {
            self.compactor.compact(sub_dir, &dirs, &[]).await?
        };
        check_job_canceled(cancel)?;
        let _ = compaction_start;

        if !has_non_zero_ulids(&compacted_ids) {
            check_job_canceled(cancel)?;
            for meta in &to_compact {
                if meta.stats.num_samples == 0 {
                    check_job_canceled(cancel)?;
                    // Go deleteBlock: RemoveAll(bdir) then mark "source of compacted block".
                    // If the removal fails, Go returns before writing the deletion mark.
                    let source_dir = sub_dir.join(meta.ulid.to_string());
                    if let Err(err) = std::fs::remove_dir_all(&source_dir) {
                        if err.kind() != std::io::ErrorKind::NotFound {
                            tracing::warn!(block = %meta.ulid, %err, "failed to remove empty source block dir");
                            continue;
                        }
                    }
                    let _ = mark_block_for_deletion(
                        &self.bucket,
                        meta.ulid,
                        "source of compacted block",
                        &self.metrics.blocks_marked_for_deletion,
                    )
                    .await;
                }
            }
            return Ok((true, Vec::new()));
        }
        if let Err(err) = verify_compacted_blocks_time_ranges(
            &compacted_ids,
            source_min_time,
            source_max_time,
            sub_dir,
        ) {
            self.metrics.compaction_blocks_verification_failed.inc();
            // Go: log the verification failure and continue the compaction.
            tracing::warn!(%err, "compacted blocks verification failed");
        }

        let mut uploads =
            convert_compaction_result_to_for_each_jobs(&compacted_ids, job.use_splitting());
        let mut upload_health: Vec<HealthStats> = Vec::with_capacity(uploads.len());
        for block in &mut uploads {
            let block_dir = sub_dir.join(block.ulid.to_string());
            let mut new_labels = job.labels().clone();
            if job.use_splitting() {
                new_labels.insert(
                    COMPACTOR_SHARD_ID_LABEL.to_string(),
                    mimir_storage::sharding::format_shard_id_label_value(
                        block.shard_index as u64,
                        u64::from(job.splitting_shards()),
                    ),
                );
            }
            block.labels = new_labels.clone();
            let mut new_meta = block_meta_from_tsdb_dir(&block_dir)?;
            new_meta.thanos = ThanosMeta {
                version: 0,
                labels: new_labels,
                downsample: mimir_storage::shipper::ThanosDownsample {
                    resolution: job.resolution(),
                },
                source: SourceType::Compactor,
                segment_files: get_segment_files(&block_dir),
                files: Vec::new(),
            };
            new_meta.write_to_dir(&block_dir)?;
            let tombstones = block_dir.join("tombstones");
            if tombstones.exists() {
                std::fs::remove_file(tombstones)?;
            }
            let stats = gather_block_health(&block_dir, new_meta.min_time, new_meta.max_time)?;
            if let Some(err) = stats.any_err() {
                return Err(CompactorError::other(format!(
                    "invalid result block {}: {err}",
                    block_dir.display()
                )));
            }
            if self.sparse_index_header_sampling_rate > 0 {
                if let Err(err) = build_and_write_sparse_index_header(
                    block.ulid,
                    sub_dir,
                    self.sparse_index_header_sampling_rate,
                ) {
                    self.metrics
                        .compaction_blocks_build_sparse_headers_failed
                        .inc();
                    return Err(CompactorError::other(format!(
                        "failed to build sparse index-header for block {}: {err}",
                        block.ulid
                    )));
                }
            }
            upload_health.push(stats);
        }

        check_job_canceled(cancel)?;
        self.metrics
            .block_uploads_started
            .inc_by(uploads.len() as f64);
        for (idx, block) in uploads.iter().enumerate() {
            check_job_canceled(cancel)?;
            let block_dir = sub_dir.join(block.ulid.to_string());
            let begin = Instant::now();
            let meta = block_meta_from_tsdb_dir(&block_dir)?;
            let uploaded = upload_block_dir(&self.bucket, &block_dir, &meta, cancel).await?;
            self.metrics
                .block_uploads_duration
                .with_label_values(&[if job.use_splitting() {
                    "split"
                } else {
                    "merge"
                }])
                .observe(begin.elapsed().as_secs_f64());
            let level = uploaded.compaction.level;
            if self.block_symbol_table_size_threshold > 0
                && upload_health
                    .get(idx)
                    .is_some_and(|h| h.symbol_table_size > self.block_symbol_table_size_threshold)
            {
                check_job_canceled(cancel)?;
                let _ = mark_block_for_no_compact(
                    &self.bucket,
                    block.ulid,
                    NoCompactReason::Preemptive,
                    "block exceeds configured size threshold",
                    &self
                        .metrics
                        .marked_for_no_compact_counters(NoCompactReason::Preemptive, level),
                )
                .await;
            }
        }

        let _ = health;
        for meta in &to_compact {
            check_job_canceled(cancel)?;
            match self
                .bucket
                .attributes(&format!("{}/{META_FILENAME}", meta.ulid))
                .await
            {
                Ok(attrs) => {
                    let last_modified = std::time::UNIX_EPOCH
                        + Duration::new(
                            attrs.last_modified_unix_secs.max(0) as u64,
                            attrs.last_modified_subsec_nanos,
                        );
                    let delay_secs = match compaction_begin.duration_since(last_modified) {
                        Ok(d) => d.as_secs_f64(),
                        Err(err) => -err.duration().as_secs_f64(),
                    };
                    self.metrics
                        .block_compaction_delay
                        .with_label_values(&[&meta.compaction.level.to_string()])
                        .observe(delay_secs);
                }
                Err(err) => {
                    tracing::warn!(
                        block = %meta.ulid,
                        %err,
                        "failed to determine block upload time"
                    );
                }
            }
            let source_dir = sub_dir.join(meta.ulid.to_string());
            let _ = std::fs::remove_dir_all(&source_dir);
            mark_block_for_deletion(
                &self.bucket,
                meta.ulid,
                "source of compacted block",
                &self.metrics.blocks_marked_for_deletion,
            )
            .await
            .map_err(|err| {
                CompactorError::other(format!("mark old block for deletion from bucket: {err}"))
            })?;
        }
        Ok((true, compacted_ids))
    }

    /// Single compaction iteration without a max compaction time.
    pub async fn compact_once(&self, syncer: &MetaSyncer) -> Result<bool> {
        let (should_continue, _) = self
            .compact_once_with_deadline(syncer, Duration::ZERO, None)
            .await?;
        Ok(should_continue)
    }

    /// Go `compactOnce`: syncs metas, plans jobs and dispatches them to `concurrency` workers.
    /// Returns whether another iteration should run and the max compaction time deadline, which is
    /// initialised after the first planning and shared across iterations.
    pub async fn compact_once_with_deadline(
        &self,
        syncer: &MetaSyncer,
        max_compaction_time: Duration,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<(bool, Option<tokio::time::Instant>)> {
        self.compact_once_with_deadline_and_cancel(
            syncer,
            max_compaction_time,
            deadline,
            &ServiceContext::background(),
        )
        .await
    }

    pub async fn compact_once_with_deadline_and_cancel(
        &self,
        syncer: &MetaSyncer,
        max_compaction_time: Duration,
        deadline: Option<tokio::time::Instant>,
        cancel: &ServiceContext,
    ) -> Result<(bool, Option<tokio::time::Instant>)> {
        check_job_canceled(cancel)?;
        let mut deadline = deadline;
        tracing::info!("start sync of metas");
        let mut metas = cancelable(cancel, syncer.sync_metas()).await?;
        tracing::info!("start of GC");
        cancelable(cancel, syncer.garbage_collect(&mut metas)).await?;
        let mut jobs = if let Some(grouper) = &self.grouper {
            let metas: std::collections::BTreeMap<_, _> = metas.into_iter().collect();
            cancelable(cancel, grouper.groups(&metas)).await?
        } else {
            let mut jobs = Vec::new();
            for meta in metas.into_values() {
                let key = format!(
                    "{}-merge--{}-{}",
                    default_group_key(meta.thanos.downsample.resolution, &meta.thanos.labels),
                    meta.min_time,
                    meta.max_time
                );
                let mut job = Job::new(
                    "",
                    key,
                    meta.thanos.labels.clone(),
                    meta.thanos.downsample.resolution,
                    false,
                    0,
                    "",
                );
                let _ = job.append_meta(meta);
                jobs.push(job);
            }
            jobs
        };
        jobs = self.filter_own_jobs(jobs)?;

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        for delta in self.block_max_time_deltas(now_ms, &jobs) {
            self.metrics.blocks_max_time_delta.observe(delta);
        }

        if let Some(wait) = &self.wait_period {
            jobs = cancelable(cancel, wait.filter(jobs)).await?;
        }
        if let Some(sort) = self.sort_jobs {
            jobs = sort(jobs);
        }

        let mut ignore_dirs = Vec::new();
        for job in &jobs {
            for id in job.ids() {
                ignore_dirs.push(format!("{}/{id}", job.key()));
            }
        }
        if let Err(err) = delete_all(&self.compact_dir, &ignore_dirs) {
            tracing::warn!(err = %err, dir = %self.compact_dir.display(), "failed deleting non-compaction job directories/files, some disk space usage might have leaked. Continuing");
        }

        tracing::info!("start of compactions");
        if deadline.is_none() && !max_compaction_time.is_zero() {
            deadline = Some(tokio::time::Instant::now() + max_compaction_time);
        }

        let this = Arc::new(self.clone());
        let concurrency = self.concurrency.max(1);
        // One permit per idle worker: a job is handed over only when a worker is ready to take it,
        // like Go's unbuffered job channel.
        let idle = Arc::new(tokio::sync::Semaphore::new(concurrency));
        let (job_tx, job_rx) =
            tokio::sync::mpsc::unbounded_channel::<(Job, tokio::sync::OwnedSemaphorePermit)>();
        let job_rx = Arc::new(Mutex::new(job_rx));
        let (err_tx, mut err_rx) = tokio::sync::mpsc::channel::<CompactorError>(concurrency);
        let finished_all_jobs = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut workers = tokio::task::JoinSet::new();
        for _ in 0..concurrency {
            let this = Arc::clone(&this);
            let cancel = cancel.clone();
            let job_rx = Arc::clone(&job_rx);
            let err_tx = err_tx.clone();
            let finished_all_jobs = Arc::clone(&finished_all_jobs);
            workers.spawn(async move {
                loop {
                    let next = { job_rx.lock().await.recv().await };
                    let Some((job, permit)) = next else {
                        return;
                    };
                    if check_job_canceled(&cancel).is_err() {
                        return;
                    }
                    if let Some(own) = &this.own_job {
                        match own(&job) {
                            Err(err) => {
                                tracing::info!(groupKey = job.key(), err = %err, "skipped compaction because unable to check whether the job is owned by the compactor instance");
                                continue;
                            }
                            Ok(false) => {
                                tracing::info!(groupKey = job.key(), "skipped compaction because job is not owned by the compactor instance anymore");
                                continue;
                            }
                            Ok(true) => {}
                        }
                    }
                    this.metrics.group_compaction_runs_started.inc();
                    match this.run_compaction_job_with_cancel(&job, &cancel).await {
                        Ok((rerun, ids)) => {
                            this.metrics.group_compaction_runs_completed.inc();
                            if has_non_zero_ulids(&ids) {
                                this.metrics.group_compactions.inc();
                            }
                            if rerun {
                                finished_all_jobs
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                            }
                        }
                        Err(err) if is_context_cancelled(&err) => {
                            return;
                        }
                        Err(err) => {
                            this.metrics.group_compaction_runs_failed.inc();
                            if this
                                .handle_known_compaction_errors_with_cancel(&job, &err, &cancel)
                                .await
                                .is_ok() {
                                finished_all_jobs
                                    .store(false, std::sync::atomic::Ordering::SeqCst);
                                continue;
                            }
                            permit.forget();
                            let _ = err_tx
                                .send(CompactorError::Group {
                                    key: job.key().to_string(),
                                    source: Box::new(err),
                                })
                                .await;
                            return;
                        }
                    }
                    drop(permit);
                }
            });
        }
        drop(err_tx);

        let mut job_errs = Vec::new();
        let mut max_compaction_time_reached = false;
        let mut canceled = false;
        for job in jobs {
            let timer = async {
                match deadline {
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending::<()>().await,
                }
            };
            // The timer arm comes before the permit arm: with an idle worker the permit is ready
            // immediately, which would otherwise start a job after the deadline has passed.
            let permit = tokio::select! {
                biased;
                _ = cancel.canceled() => {
                    canceled = true;
                    break;
                }
                _ = timer => {
                    max_compaction_time_reached = true;
                    tracing::info!("max compaction time reached, no more compactions will be started");
                    break;
                }
                Some(err) = err_rx.recv() => {
                    job_errs.push(err);
                    break;
                }
                permit = Arc::clone(&idle).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            if job_tx.send((job, permit)).is_err() {
                break;
            }
        }
        drop(job_tx);
        while let Some(joined) = workers.join_next().await {
            if let Err(err) = joined {
                job_errs.push(CompactorError::other(format!(
                    "compaction worker failed: {err}"
                )));
            }
        }
        while let Ok(err) = err_rx.try_recv() {
            job_errs.push(err);
        }

        if canceled || cancel.is_canceled() {
            return Err(CompactorError::ContextCanceled);
        }
        match job_errs.len() {
            0 => {}
            1 => return Err(job_errs.remove(0)),
            _ => return Err(CompactorError::Multi(job_errs)),
        }
        if max_compaction_time_reached
            || finished_all_jobs.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Ok((false, deadline));
        }
        Ok((true, deadline))
    }

    /// Go `BucketCompactor.Compact`: if `max_compaction_time` is positive, no new compactions are
    /// started once it has elapsed since the first planning. The compaction work directory is kept
    /// on error so the next run does not have to download everything again.
    pub async fn compact(&self, syncer: &MetaSyncer, max_compaction_time: Duration) -> Result<()> {
        self.compact_with_cancel(syncer, max_compaction_time, &ServiceContext::background())
            .await
    }

    pub async fn compact_with_cancel(
        &self,
        syncer: &MetaSyncer,
        max_compaction_time: Duration,
        cancel: &ServiceContext,
    ) -> Result<()> {
        let mut deadline = None;
        loop {
            check_job_canceled(cancel)?;
            let (should_continue, next_deadline) = self
                .compact_once_with_deadline_and_cancel(
                    syncer,
                    max_compaction_time,
                    deadline,
                    cancel,
                )
                .await?;
            deadline = next_deadline;
            if !should_continue {
                break;
            }
        }
        tracing::info!("compaction iterations done");
        if let Err(err) = std::fs::remove_dir_all(&self.compact_dir) {
            if err.kind() != std::io::ErrorKind::NotFound {
                tracing::error!(path = %self.compact_dir.display(), err = %err, "failed to remove compaction work directory");
            }
        }
        Ok(())
    }

    pub fn filter_own_jobs(&self, mut jobs: Vec<Job>) -> Result<Vec<Job>> {
        let Some(own) = &self.own_job else {
            return Ok(jobs);
        };
        let mut ix = 0;
        while ix < jobs.len() {
            if own(&jobs[ix])? {
                ix += 1;
            } else {
                jobs.remove(ix);
            }
        }
        Ok(jobs)
    }

    pub fn block_max_time_deltas(&self, now_ms: i64, jobs: &[Job]) -> Vec<f64> {
        let mut out = Vec::new();
        for job in jobs {
            for meta in job.metas() {
                out.push((now_ms - meta.max_time) as f64 / 1000.0);
            }
        }
        out
    }

    pub async fn handle_known_compaction_errors(
        &self,
        job: &Job,
        err: &CompactorError,
    ) -> Result<()> {
        self.handle_known_compaction_errors_with_cancel(job, err, &ServiceContext::background())
            .await
    }

    /// Like [`Self::handle_known_compaction_errors`], but stops with `ContextCanceled` before
    /// any step that mutates the bucket once `cancel` fires.
    pub async fn handle_known_compaction_errors_with_cancel(
        &self,
        job: &Job,
        err: &CompactorError,
        cancel: &ServiceContext,
    ) -> Result<()> {
        check_job_canceled(cancel)?;
        if let Some(id) = is_issue_347_error(err) {
            return repair_issue_347_with_cancel(
                &self.bucket,
                &self.metrics.blocks_marked_for_deletion,
                id,
                cancel,
            )
            .await;
        }
        if let Some(id) = is_out_of_order_chunk_error(err) {
            if !self.skip_unhealthy_blocks {
                return Err(CompactorError::other(err.to_string()));
            }
            return mark_block_for_no_compact(
                &self.bucket,
                id,
                NoCompactReason::OutOfOrderChunks,
                "OutofOrderChunk: marking block with out-of-order series/chunks as no compact to unblock compaction",
                &self.metrics.marked_for_no_compact_counters(
                    NoCompactReason::OutOfOrderChunks,
                    job_block_compaction_level(job, id),
                ),
            )
            .await;
        }
        if let Some(id) = is_critical_error(err) {
            if !self.skip_unhealthy_blocks {
                return Err(CompactorError::other(err.to_string()));
            }
            return mark_block_for_no_compact(
                &self.bucket,
                id,
                NoCompactReason::Critical,
                "UnhealthyBlock: marking unhealthy block as no compact to unblock compaction",
                &self.metrics.marked_for_no_compact_counters(
                    NoCompactReason::Critical,
                    job_block_compaction_level(job, id),
                ),
            )
            .await;
        }

        if let Some(reason) = permanent_index_error_reason(err) {
            if !self.skip_unhealthy_blocks {
                return Err(CompactorError::other(err.to_string()));
            }
            let mut metas = job.metas().to_vec();
            if metas.len() > 2 {
                metas.sort_by(|a, b| {
                    a.min_time
                        .cmp(&b.min_time)
                        .then_with(|| a.ulid.cmp(&b.ulid))
                });
                metas.truncate(metas.len() / 2);
            }
            let mut all_marked = true;
            let reason_key = serde_json::to_value(&reason)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_else(|| format!("{reason:?}"));
            for meta in &metas {
                check_job_canceled(cancel)?;
                let details = format!(
                    "{reason_key}: marking input block as no compact to unblock compaction"
                );
                if mark_block_for_no_compact(
                    &self.bucket,
                    meta.ulid,
                    reason.clone(),
                    &details,
                    &self
                        .metrics
                        .marked_for_no_compact_counters(reason.clone(), meta.compaction.level),
                )
                .await
                .is_err()
                {
                    all_marked = false;
                }
            }
            if all_marked {
                return Ok(());
            }
        }
        Err(CompactorError::other(err.to_string()))
    }
}

/// Removes a work directory when dropped, like Go's `defer os.RemoveAll(subDir)` in
/// runCompactionJob. Dropping the compaction future on scheduler lease revocation must not
/// leave the job's downloaded blocks behind (executor.go:266-285).
struct RemoveDirOnDrop(PathBuf);

impl Drop for RemoveDirOnDrop {
    fn drop(&mut self) {
        match std::fs::remove_dir_all(&self.0) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(%err, path = %self.0.display(), "failed to remove work directory");
            }
        }
    }
}

/// Removes the scratch directory of a repair when dropped, like Go's `defer os.RemoveAll(tmpdir)`.
struct RepairDir(PathBuf);

impl RepairDir {
    fn create(id: Ulid) -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        let dir = std::env::temp_dir().join(format!(
            "repair-issue-347-id-{id}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for RepairDir {
    fn drop(&mut self) {
        if let Err(err) = std::fs::remove_dir_all(&self.0) {
            tracing::warn!(%err, tmpdir = %self.0.display(), "failed to remove tmpdir");
        }
    }
}

/// Go `repairIssue347`: downloads the block, rewrites it without the chunks whose min time equals
/// the block max time (Go `block.Repair` with `IgnoreIssue347OutsideChunk`), verifies and uploads
/// the repaired block with source `compactor-repair`, then marks the broken block for deletion.
pub async fn repair_issue_347(
    bucket: &BucketClient,
    blocks_marked_for_deletion: &Counter,
    id: Ulid,
) -> Result<()> {
    repair_issue_347_with_cancel(
        bucket,
        blocks_marked_for_deletion,
        id,
        &ServiceContext::background(),
    )
    .await
}

/// [`repair_issue_347`] that stops with `ContextCanceled` before uploading the repaired block
/// and before marking the broken block for deletion once `cancel` fires.
pub async fn repair_issue_347_with_cancel(
    bucket: &BucketClient,
    blocks_marked_for_deletion: &Counter,
    id: Ulid,
    cancel: &ServiceContext,
) -> Result<()> {
    check_job_canceled(cancel)?;
    tracing::info!(%id, "repairing block broken by https://github.com/prometheus/tsdb/issues/347");
    let tmp = RepairDir::create(id)?;
    let bdir = tmp.0.join(id.to_string());
    download_block(bucket, id, &bdir)
        .await
        .map_err(|err| CompactorError::other(format!("download block {id}: {err}")))?;
    let meta = block_meta_from_tsdb_dir(&bdir).map_err(|err| {
        CompactorError::other(format!("read meta from {}: {err}", bdir.display()))
    })?;

    let repaired = repair_block_ignoring_issue_347(&tmp.0, &bdir, &meta)
        .map_err(|err| CompactorError::other(format!("repair failed for block {id}: {err}")))?;
    if let Some((res_id, res_meta)) = repaired {
        let res_dir = tmp.0.join(res_id.to_string());
        // Go: block.VerifyBlock(ctx, logger, dir, meta.MinTime, meta.MaxTime, false)
        let stats = gather_block_health(&res_dir, meta.min_time, meta.max_time)?;
        if let Some(err) = stats.any_err() {
            return Err(CompactorError::other(format!(
                "repaired block is invalid {res_id}: {err}"
            )));
        }
        check_job_canceled(cancel)?;
        tracing::info!(new_id = %res_id, "uploading repaired block");
        upload_block_dir(bucket, &res_dir, &res_meta, cancel)
            .await
            .map_err(|err| CompactorError::other(format!("upload of {res_id} failed: {err}")))?;
    }
    check_job_canceled(cancel)?;
    tracing::info!(%id, "deleting broken block");
    mark_block_for_deletion(
        bucket,
        id,
        "source of repaired block",
        blocks_marked_for_deletion,
    )
    .await
    .map_err(|err| {
        CompactorError::other(format!(
            "marking old block {id} for deletion has failed: {err}"
        ))
    })
}

/// Go `block.Repair(..., CompactorRepairSource, clampChunks=false, IgnoreIssue347OutsideChunk)`.
/// Returns `None` when no series is left, in which case there is nothing to upload.
fn repair_block_ignoring_issue_347(
    work_dir: &Path,
    src: &Path,
    meta: &BlockMeta,
) -> Result<Option<(Ulid, BlockMeta)>> {
    if meta.thanos.downsample.resolution > 0 {
        return Err(CompactorError::other("cannot repair downsampled block"));
    }
    let block =
        Block::open(src).map_err(|err| CompactorError::other(format!("open block: {err}")))?;
    let index = block.index();
    let refs = index
        .postings("", &[""])
        .map_err(|err| CompactorError::other(format!("postings: {err}")))?;
    let mut series = Vec::with_capacity(refs.len());
    for series_ref in refs {
        let (labels, metas) = index
            .series(series_ref)
            .map_err(|err| CompactorError::other(format!("series: {err}")))?;
        let mut chunks = Vec::with_capacity(metas.len());
        for mut chunk_meta in metas {
            // IgnoreIssue347OutsideChunk: a "near" outsider starting exactly at the block max time.
            if chunk_meta.min_time == meta.max_time {
                continue;
            }
            chunk_meta.chunk = Some(
                block
                    .chunks()
                    .chunk(chunk_meta.ref_id)
                    .map_err(|err| CompactorError::other(format!("chunk read: {err}")))?,
            );
            chunks.push(chunk_meta);
        }
        if chunks.is_empty() {
            continue;
        }
        chunks.sort_by_key(|c| c.min_time);
        series.push(CompactionSeries {
            labels,
            chunks,
            tombstones: Vec::new(),
        });
    }

    let compaction = shipper_to_tsdb(meta).compaction;
    let Some(written) = write_block_from_series(
        work_dir,
        meta.min_time,
        meta.max_time,
        series,
        compaction,
        meta.out_of_order,
        0,
    )
    .map_err(|err| CompactorError::other(format!("rewrite block: {err}")))?
    else {
        return Ok(None);
    };
    let res_dir = work_dir.join(written.ulid.to_string());
    let mut res_meta = tsdb_to_shipper(&written);
    // Go copies the original meta: same external labels and compaction, new ULID, new source.
    res_meta.thanos = meta.thanos.clone();
    res_meta.thanos.source = SourceType::CompactorRepair;
    res_meta.thanos.segment_files = get_segment_files(&res_dir);
    res_meta.thanos.files = Vec::new();
    res_meta.compaction = meta.compaction.clone();
    Ok(Some((written.ulid, res_meta)))
}

pub async fn update_bucket_index(bucket: &BucketClient, user: &str) -> Result<()> {
    let old = match read_index(bucket, user).await {
        Ok(index) => Some(index),
        Err(err) if err.is_index_not_found() || err.is_index_corrupted() => None,
        Err(err) => return Err(CompactorError::BucketIndex(err)),
    };
    let updater = Updater::for_bucket(bucket, user, 16, 16);
    let (index, _) = updater.update_index(old.as_ref()).await?;
    write_index(bucket, user, &index).await?;
    Ok(())
}

pub fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn read_deletion_marked_blocks(bucket_root: &Path, user: &str) -> Result<Vec<Ulid>> {
    let mut out = Vec::new();
    let root = bucket_root.join(user);
    let Ok(entries) = std::fs::read_dir(root) else {
        return Ok(out);
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if Ulid::from_string(name).is_ok() && entry.path().join(DELETION_MARK_FILENAME).exists() {
            out.push(
                Ulid::from_string(name).map_err(|err| CompactorError::other(err.to_string()))?,
            );
        }
    }
    out.sort();
    Ok(out)
}

pub fn object_attributes_for_meta(
    bucket: &BucketClient,
    id: Ulid,
) -> impl std::future::Future<Output = Result<ObjectAttributes>> + Send + '_ {
    let bucket = bucket.clone();
    async move {
        bucket
            .attributes(&format!("{id}/meta.json"))
            .await
            .map_err(Into::into)
    }
}

pub fn no_compact_mark_filename(id: Ulid) -> String {
    format!("{id}/{NO_COMPACT_MARK_FILENAME}")
}

pub fn deletion_mark_filename(id: Ulid) -> String {
    format!("{id}/{DELETION_MARK_FILENAME}")
}

pub fn block_level_after_compaction(metas: &[BlockMeta]) -> i32 {
    metas.iter().map(|m| m.compaction.level).max().unwrap_or(0) + 1
}

pub fn compact_metas_only(out: Ulid, metas: &[&BlockMeta]) -> BlockMeta {
    let owned: Vec<mimir_tsdb::block::BlockMeta> =
        metas.iter().map(|meta| shipper_to_tsdb(meta)).collect();
    let tsdb: Vec<&mimir_tsdb::block::BlockMeta> = owned.iter().collect();
    let merged = compact_block_metas(out, &tsdb);
    crate::split_merge_grouper::tsdb_block_meta_to_shipper(&merged)
}

pub fn make_tsdb_compaction_meta(metas: &[&BlockMeta]) -> BlockMetaCompaction {
    metas
        .iter()
        .map(|m| shipper_to_tsdb(m).compaction)
        .max_by_key(|c| c.level)
        .unwrap_or_default()
}

#[derive(Clone)]
pub struct BucketCompactorMetrics {
    pub group_compaction_runs_started: Counter,
    pub group_compaction_runs_completed: Counter,
    pub group_compaction_runs_failed: Counter,
    pub group_compactions: Counter,
    pub block_compaction_delay: mimir_common::native_histogram::HistogramVec,
    pub compaction_blocks_verification_failed: Counter,
    pub compaction_blocks_build_sparse_headers_failed: Counter,
    pub blocks_marked_for_deletion: Counter,
    pub blocks_marked_for_no_compact: prometheus::CounterVec,
    pub blocks_marked_for_no_compact_by_level: prometheus::CounterVec,
    pub blocks_max_time_delta: Histogram,
    pub compaction_job_duration: mimir_common::native_histogram::HistogramVec,
    pub compaction_job_blocks: mimir_common::native_histogram::HistogramVec,
    pub block_uploads_started: Counter,
    pub block_uploads_failed: prometheus::CounterVec,
    pub block_uploads_duration: mimir_common::native_histogram::HistogramVec,
}

impl BucketCompactorMetrics {
    pub fn new(blocks_marked_for_deletion: Counter, reg: Option<&Registry>) -> Self {
        let metrics = Self {
            group_compaction_runs_started: counter(
                "cortex_compactor_group_compaction_runs_started_total",
                "Total number of group compaction attempts.",
            ),
            group_compaction_runs_completed: counter(
                "cortex_compactor_group_compaction_runs_completed_total",
                "Total number of group completed compaction runs. This also includes compactor group runs that resulted with no compaction.",
            ),
            group_compaction_runs_failed: counter(
                "cortex_compactor_group_compactions_failures_total",
                "Total number of failed group compactions.",
            ),
            group_compactions: counter(
                "cortex_compactor_group_compactions_total",
                "Total number of group compaction attempts that resulted in new block(s).",
            ),
            block_compaction_delay: native_histogram_vec_with_buckets(
                "cortex_compactor_block_compaction_delay_seconds",
                "Delay between a block being uploaded and successfully compacting it.",
                &["level"],
                vec![
                    60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 10800.0, 14400.0, 18000.0, 36000.0,
                    72000.0,
                ],
            ),
            compaction_blocks_verification_failed: counter(
                "cortex_compactor_blocks_verification_failures_total",
                "Total number of failures when verifying min/max time ranges of compacted blocks.",
            ),
            compaction_blocks_build_sparse_headers_failed: counter(
                "cortex_compactor_build_sparse_headers_failures_total",
                "Total number of failures when building sparse index headers.",
            ),
            blocks_marked_for_deletion,
            blocks_marked_for_no_compact: prometheus::CounterVec::new(
                prometheus::Opts::new(
                    "cortex_compactor_blocks_marked_for_no_compaction_total",
                    "Total number of blocks that were marked for no-compaction.",
                ),
                &["reason"],
            )
            .unwrap_or_else(|_| unreachable!("static metric is valid")),
            blocks_marked_for_no_compact_by_level: prometheus::CounterVec::new(
                prometheus::Opts::new(
                    "cortex_compactor_blocks_marked_for_no_compaction_by_level_total",
                    "Total number of blocks that were marked for no-compaction, by reason and compaction level of the marked block.",
                ),
                &["reason", "level"],
            )
            .unwrap_or_else(|_| unreachable!("static metric is valid")),
            blocks_max_time_delta: histogram_with_buckets(
                "cortex_compactor_block_max_time_delta_seconds",
                "Difference between now and the max time of a block being compacted in seconds.",
                linear_buckets(86400.0, 43200.0, 8),
            ),
            compaction_job_duration: native_histogram_vec_with_buckets(
                "cortex_compactor_compaction_job_duration_seconds",
                "Duration of successful compaction job.",
                &["type"],
                vec![60.0, 300.0, 600.0, 900.0, 1200.0, 1800.0, 2700.0, 3600.0, 5400.0],
            ),
            compaction_job_blocks: native_histogram_vec_with_buckets(
                "cortex_compactor_compaction_job_blocks",
                "Number of compacted blocks in successful compaction jobs.",
                &["type"],
                vec![4.0, 8.0, 16.0, 24.0, 32.0, 40.0, 48.0, 56.0, 64.0, 96.0],
            ),
            block_uploads_started: counter(
                "cortex_compactor_block_uploads_started_total",
                "Total number of block uploads started.",
            ),
            block_uploads_failed: prometheus::CounterVec::new(
                prometheus::Opts::new(
                    "cortex_compactor_block_uploads_failed_total",
                    "Total number of block uploads failed.",
                ),
                &["type"],
            )
            .unwrap_or_else(|_| unreachable!("static metric is valid")),
            block_uploads_duration: native_histogram_vec_with_buckets(
                "cortex_compactor_block_upload_duration_seconds",
                "Duration of successful block uploads.",
                &["type"],
                prometheus::exponential_buckets(0.004, 2.0, 14)
                    .unwrap_or_else(|_| unreachable!("static buckets are valid")),
            ),
        };
        for reason in [
            "block-index-out-of-order-chunk",
            "critical",
            "postings-offset-table-too-large",
            "index-exceeds-64gib",
            "symbol-table-too-large",
            "preemptive",
        ] {
            metrics
                .blocks_marked_for_no_compact
                .with_label_values(&[reason])
                .inc_by(0.0);
        }
        register(reg, Box::new(metrics.group_compaction_runs_started.clone()));
        register(
            reg,
            Box::new(metrics.group_compaction_runs_completed.clone()),
        );
        register(reg, Box::new(metrics.group_compaction_runs_failed.clone()));
        register(reg, Box::new(metrics.group_compactions.clone()));
        register(reg, Box::new(metrics.block_compaction_delay.clone()));
        register(
            reg,
            Box::new(metrics.compaction_blocks_verification_failed.clone()),
        );
        register(
            reg,
            Box::new(
                metrics
                    .compaction_blocks_build_sparse_headers_failed
                    .clone(),
            ),
        );
        register(reg, Box::new(metrics.blocks_marked_for_deletion.clone()));
        register(reg, Box::new(metrics.blocks_marked_for_no_compact.clone()));
        register(
            reg,
            Box::new(metrics.blocks_marked_for_no_compact_by_level.clone()),
        );
        register(reg, Box::new(metrics.blocks_max_time_delta.clone()));
        register(reg, Box::new(metrics.compaction_job_duration.clone()));
        register(reg, Box::new(metrics.compaction_job_blocks.clone()));
        register(reg, Box::new(metrics.block_uploads_started.clone()));
        register(reg, Box::new(metrics.block_uploads_failed.clone()));
        register(reg, Box::new(metrics.block_uploads_duration.clone()));
        metrics
    }

    pub fn marked_for_no_compact_counters(
        &self,
        reason: NoCompactReason,
        compaction_level: i32,
    ) -> Vec<Counter> {
        let reason = serde_json::to_value(&reason)
            .ok()
            .and_then(|v| v.as_str().map(str::to_owned))
            .unwrap_or_else(|| format!("{reason:?}"));
        vec![
            self.blocks_marked_for_no_compact
                .with_label_values(&[&reason])
                .clone(),
            self.blocks_marked_for_no_compact_by_level
                .with_label_values(&[&reason, &compaction_level.to_string()])
                .clone(),
        ]
    }
}

#[derive(Clone)]
pub struct BucketSyncerMetrics {
    pub garbage_collections: Counter,
    pub garbage_collection_failures: Counter,
    pub garbage_collection_duration: Histogram,
    pub blocks_marked_for_deletion: Counter,
}

impl BucketSyncerMetrics {
    pub fn new(blocks_marked_for_deletion: Counter) -> Self {
        Self::new_with_registry(blocks_marked_for_deletion, None)
    }

    pub fn new_with_registry(blocks_marked_for_deletion: Counter, reg: Option<&Registry>) -> Self {
        let metrics = Self {
            garbage_collections: counter(
                "thanos_compact_garbage_collection_total",
                "Total number of garbage collection operations.",
            ),
            garbage_collection_failures: counter(
                "thanos_compact_garbage_collection_failures_total",
                "Total number of failed garbage collection operations.",
            ),
            garbage_collection_duration: Histogram::with_opts(
                HistogramOpts::new(
                    "thanos_compact_garbage_collection_duration_seconds",
                    "Time it took to perform garbage collection iteration.",
                )
                .buckets(vec![
                    0.01, 0.1, 0.3, 0.6, 1.0, 3.0, 6.0, 9.0, 20.0, 30.0, 60.0, 90.0, 120.0, 240.0,
                    360.0, 720.0,
                ]),
            )
            .unwrap_or_else(|_| unreachable!("static metric is valid")),
            blocks_marked_for_deletion,
        };
        register(reg, Box::new(metrics.garbage_collections.clone()));
        register(reg, Box::new(metrics.garbage_collection_failures.clone()));
        register(reg, Box::new(metrics.garbage_collection_duration.clone()));
        metrics
    }
}

#[derive(Clone)]
pub struct LabelRemoverFilter {
    pub labels: Vec<String>,
}

impl LabelRemoverFilter {
    pub fn new(labels: Vec<String>) -> Self {
        Self { labels }
    }
}

#[async_trait]
impl MetadataFilter for LabelRemoverFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        _synced: &GaugeVec,
    ) -> std::result::Result<(), MetaFetcherError> {
        for meta in metas.values_mut() {
            for label in &self.labels {
                meta.thanos.labels.remove(label);
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct ShardAwareDeduplicateFilter {
    duplicate_ids: Mutex<Vec<Ulid>>,
}

impl ShardAwareDeduplicateFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn duplicate_ids(&self) -> Vec<Ulid> {
        self.duplicate_ids.lock().await.clone()
    }

    pub fn find_duplicates(
        &self,
        input: &mut [BlockMeta],
    ) -> std::result::Result<HashSet<Ulid>, MetaFetcherError> {
        input.sort_by(|a, b| {
            a.compaction
                .sources
                .len()
                .cmp(&b.compaction.sources.len())
                .then_with(|| a.ulid.cmp(&b.ulid))
        });
        let source_sets: Vec<HashSet<Ulid>> = input
            .iter()
            .map(|meta| meta.compaction.sources.iter().copied().collect())
            .collect();
        let shards: Vec<String> = input
            .iter()
            .map(|meta| {
                meta.thanos
                    .labels
                    .get(COMPACTOR_SHARD_ID_LABEL)
                    .cloned()
                    .unwrap_or_default()
            })
            .collect();
        let mut duplicates = HashSet::new();
        for i in 0..input.len() {
            let mut successor_shards = Vec::new();
            for j in (i + 1)..input.len() {
                if is_included_in(&source_sets[i], &source_sets[j], &shards[i], &shards[j]) {
                    successor_shards.push(shards[j].clone());
                }
            }
            if is_fully_included_in_successors(&shards[i], &successor_shards) {
                duplicates.insert(input[i].ulid);
            }
        }
        Ok(duplicates)
    }
}

fn is_included_in(
    sources: &HashSet<Ulid>,
    other_sources: &HashSet<Ulid>,
    shard: &str,
    other_shard: &str,
) -> bool {
    if !shard.is_empty() && shard != other_shard {
        return false;
    }
    if other_sources.len() < sources.len() {
        return false;
    }
    sources.iter().all(|source| other_sources.contains(source))
}

fn is_fully_included_in_successors(shard: &str, successor_shards: &[String]) -> bool {
    if successor_shards.is_empty() {
        return false;
    }
    if !shard.is_empty() {
        return true;
    }
    let mut shard_count = 0u64;
    let mut shards = HashSet::new();
    for successor in successor_shards {
        if successor.is_empty() {
            return true;
        }
        let Ok((index, count)) = mimir_storage::sharding::parse_shard_id_label_value(successor)
        else {
            return false;
        };
        if shard_count == 0 {
            shard_count = count;
        }
        shards.insert(index);
    }
    shards.len() as u64 == shard_count
}

#[async_trait]
impl MetadataFilter for ShardAwareDeduplicateFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> std::result::Result<(), MetaFetcherError> {
        let mut by_resolution: BTreeMap<i64, Vec<BlockMeta>> = BTreeMap::new();
        for meta in metas.values() {
            by_resolution
                .entry(meta.thanos.downsample.resolution)
                .or_default()
                .push(meta.clone());
        }
        let mut duplicate_ids = Vec::new();
        for mut group in by_resolution.into_values() {
            for id in self.find_duplicates(&mut group)? {
                if metas.remove(&id).is_some() {
                    duplicate_ids.push(id);
                }
                synced.with_label_values(&["duplicate"]).inc();
            }
        }
        *self.duplicate_ids.lock().await = duplicate_ids;
        Ok(())
    }
}

pub struct NoCompactionMarkFilter {
    bucket: BucketClient,
    marked: Mutex<HashSet<Ulid>>,
    pub marked_count: Counter,
}

impl NoCompactionMarkFilter {
    pub fn new(bucket: BucketClient) -> Self {
        Self {
            bucket,
            marked: Mutex::new(HashSet::new()),
            marked_count: counter(
                "cortex_compactor_no_compact_marked_blocks",
                "Blocks marked for no compaction.",
            ),
        }
    }

    pub async fn no_compact_marked_blocks(&self) -> HashSet<Ulid> {
        self.marked.lock().await.clone()
    }
}

#[async_trait]
impl MetadataFilter for NoCompactionMarkFilter {
    async fn filter(
        &self,
        metas: &mut HashMap<Ulid, BlockMeta>,
        synced: &GaugeVec,
    ) -> std::result::Result<(), MetaFetcherError> {
        let mut marked = HashSet::new();
        let names = self
            .bucket
            .iter_dir("markers/")
            .await
            .map_err(MetaFetcherError::Bucket)?;
        for name in names {
            let base = name.rsplit('/').next().unwrap_or(&name);
            let (block_id, ok) =
                mimir_storage::tsdb_blocks::block::markers::is_no_compact_mark_filename(base);
            if ok && metas.remove(&block_id).is_some() {
                marked.insert(block_id);
                synced
                    .with_label_values(&[MARKED_FOR_NO_COMPACTION_META])
                    .inc();
                self.marked_count.inc();
            }
        }
        *self.marked.lock().await = marked;
        Ok(())
    }
}

#[cfg(test)]
mod cancel_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingFilter {
        calls: Arc<AtomicUsize>,
        cancel_on_call: Option<ServiceContext>,
    }

    #[async_trait]
    impl MetadataFilter for CountingFilter {
        async fn filter(
            &self,
            _metas: &mut HashMap<Ulid, BlockMeta>,
            _synced: &GaugeVec,
        ) -> std::result::Result<(), mimir_storage::tsdb_blocks::block::fetcher::MetaFetcherError>
        {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(ctx) = &self.cancel_on_call {
                ctx.cancel();
                std::future::pending::<()>().await;
            }
            Ok(())
        }
    }

    fn fixture(
        dir: &Path,
        calls: Arc<AtomicUsize>,
        cancel_on_call: Option<ServiceContext>,
    ) -> (BucketCompactor, MetaSyncer) {
        let bucket = BucketClient::new_in_memory("test");
        let filter: Arc<dyn MetadataFilter> = Arc::new(CountingFilter {
            calls,
            cancel_on_call,
        });
        let fetcher = MetaFetcher::new(
            bucket.clone(),
            1,
            dir.join("meta"),
            None,
            vec![filter],
            Duration::ZERO,
        )
        .unwrap();
        let syncer = MetaSyncer::new(
            bucket.clone(),
            fetcher,
            Arc::new(ShardAwareDeduplicateFilter::new()),
            Counter::new("marked", "marked").unwrap(),
        );
        let bc = BucketCompactor::new(
            dir.join("work"),
            bucket,
            Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None)),
            Arc::new(SplitAndMergePlannerAdapter::new(vec![10_000])),
            1,
            true,
            0,
            1,
            0,
            BucketCompactorMetrics::new(Counter::new("m", "m").unwrap(), None),
            32,
            1,
        )
        .unwrap();
        (bc, syncer)
    }

    #[tokio::test]
    async fn compact_with_cancel_does_not_start_sync_when_already_canceled() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let (bc, syncer) = fixture(dir.path(), calls.clone(), None);
        let ctx = ServiceContext::background();
        ctx.cancel();
        let res = bc.compact_with_cancel(&syncer, Duration::ZERO, &ctx).await;
        assert!(matches!(res, Err(CompactorError::ContextCanceled)));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn compact_with_cancel_aborts_in_flight_sync() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let ctx = ServiceContext::background();
        let (bc, syncer) = fixture(dir.path(), calls.clone(), Some(ctx.clone()));
        let res = tokio::time::timeout(
            Duration::from_secs(1),
            bc.compact_with_cancel(&syncer, Duration::ZERO, &ctx),
        )
        .await
        .expect("compaction must stop promptly on cancel");
        assert!(matches!(res, Err(CompactorError::ContextCanceled)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    struct BlockingPlanner {
        entered: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Planner for BlockingPlanner {
        async fn plan(&self, _metas_by_min_time: &[BlockMeta]) -> Result<Vec<BlockMeta>> {
            self.entered.notify_one();
            std::future::pending::<()>().await;
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn dropping_compaction_future_removes_job_work_dir() {
        // Go runCompactionJob defers os.RemoveAll(subDir), so dropping the job future
        // on scheduler lease revocation must not leave <compact-dir>/<job-key> behind.
        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().join("compact-0");
        std::fs::create_dir_all(&work_dir).unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let bc = BucketCompactor::new(
            &work_dir,
            BucketClient::new_in_memory("test"),
            Arc::new(TsdbCompactor::new(vec![10_000], Encoding::Xor, None)),
            Arc::new(BlockingPlanner {
                entered: Arc::clone(&entered),
            }),
            1,
            true,
            0,
            1,
            0,
            BucketCompactorMetrics::new(Counter::new("m", "m").unwrap(), None),
            32,
            1,
        )
        .unwrap();
        let mut job = Job::new("t", "job-key", BTreeMap::new(), 0, false, 0, "");
        job.append_meta(BlockMeta {
            ulid: Ulid::from_parts(1, 0),
            min_time: 0,
            max_time: 10,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: Default::default(),
        })
        .unwrap();

        let job_dir = work_dir.join("job-key");
        let mut fut = Box::pin(bc.run_compaction_job(&job));
        tokio::select! {
            _ = &mut fut => panic!("job must block in the planner"),
            _ = entered.notified() => {}
        }
        assert!(job_dir.is_dir(), "job work dir must exist mid-compaction");
        drop(fut);
        assert!(
            !job_dir.exists(),
            "dropping the compaction future must remove the job work dir"
        );
    }
}
