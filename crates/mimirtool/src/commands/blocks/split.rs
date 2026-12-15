//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/split/split.go.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{BlockMeta, BlockStats, SourceType, META_FILENAME, TSDB_VERSION_1};
use mimir_storage::tsdb_blocks::block::index::{
    self, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding};
use mimir_tsdb::compact::{
    decode_chunk_samples, encode_samples_into_chunks_with_encodings, DecodedSample,
};
use ulid::Ulid;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context;

use super::bucket_config::{standard_bucket, PrefixedLogger};
use super::list::block_on;

const DEFAULT_MAX_BLOCK_DURATION: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_BLOCK_CONCURRENCY: usize = 5;
const SAMPLES_PER_CHUNK: usize = 120;

#[derive(Debug, Clone)]
pub struct SplitConfig {
    pub blocks: Vec<String>,
    pub bucket_prefix: String,
    pub output_dir: PathBuf,
    pub block_concurrency: usize,
    pub full: bool,
    pub dry_run: bool,
    pub max_block_duration: Duration,
    pub verify_blocks: bool,
}

impl Default for SplitConfig {
    fn default() -> Self {
        Self {
            blocks: Vec::new(),
            bucket_prefix: String::new(),
            output_dir: PathBuf::new(),
            block_concurrency: DEFAULT_BLOCK_CONCURRENCY,
            full: false,
            dry_run: false,
            max_block_duration: DEFAULT_MAX_BLOCK_DURATION,
            verify_blocks: false,
        }
    }
}

impl SplitConfig {
    pub fn validate(&self) -> Result<()> {
        if self.max_block_duration < Duration::from_secs(2 * 60 * 60) {
            return Err(anyhow!("max-block-duration must be at least 2 hours"));
        }
        let millis = self.max_block_duration.as_millis();
        if !millis.is_multiple_of(60 * 60 * 1000) {
            return Err(anyhow!("max-block-duration should be aligned to hours"));
        }
        let day_millis: u128 = 24 * 60 * 60 * 1000;
        if !day_millis.is_multiple_of(millis) {
            return Err(anyhow!(
                "max-block-duration should divide 24h without remainder"
            ));
        }
        if self.output_dir.as_os_str().is_empty() {
            return Err(anyhow!("output-dir is required"));
        }
        if self.block_concurrency < 1 {
            return Err(anyhow!("block-concurrency must be positive"));
        }
        Ok(())
    }
}

pub async fn split_blocks(bucket: &BucketClient, cfg: &SplitConfig) -> Result<()> {
    cfg.validate()?;
    let bucket = if cfg.bucket_prefix.is_empty() {
        bucket.clone()
    } else {
        bucket.with_prefix(&cfg.bucket_prefix)
    };

    let block_ids = target_blocks(&bucket, cfg).await?;
    for block_id in block_ids {
        let meta = download_meta(&bucket, block_id).await?;
        if meta.min_time > meta.max_time {
            return Err(anyhow!("block has an invalid minTime greater than maxTime"));
        }

        let allowed_max_time = truncate_millis(meta.min_time, cfg.max_block_duration)
            .saturating_add(duration_millis(cfg.max_block_duration));
        let needs_split = meta.max_time > allowed_max_time;

        if !needs_split {
            if cfg.full {
                if cfg.dry_run {
                    continue;
                }
                let block_dir = cfg.output_dir.join(block_id.to_string());
                download_block(&bucket, block_id, &block_dir).await?;
                if cfg.verify_blocks {
                    index::verify_block(&block_dir, meta.min_time, meta.max_time, true)
                        .map_err(|err| anyhow!("block verification failed: {err}"))?;
                }
            }
            continue;
        }

        if cfg.dry_run {
            continue;
        }

        let block_dir = cfg.output_dir.join(block_id.to_string());
        download_block(&bucket, block_id, &block_dir).await?;
        split_local_block(
            &cfg.output_dir,
            &block_dir,
            &meta,
            cfg.max_block_duration,
            cfg.verify_blocks,
        )?;
    }
    Ok(())
}

pub fn split_local_block(
    parent_dir: &Path,
    block_dir: &Path,
    meta: &BlockMeta,
    max_duration: Duration,
    verify_blocks: bool,
) -> Result<Vec<Ulid>> {
    let original_max_time = meta.max_time;
    let mut min_time = meta.min_time;
    let mut result = Vec::new();

    while min_time < original_max_time {
        let max_time = truncate_millis(min_time, max_duration)
            .saturating_add(duration_millis(max_duration))
            .min(original_max_time);
        let split_id = Ulid::new();
        let split_dir = parent_dir.join(split_id.to_string());

        let mut split_meta = meta.clone();
        split_meta.ulid = split_id;
        split_meta.min_time = min_time;
        split_meta.max_time = max_time;
        split_meta.stats = BlockStats::default();
        split_meta.thanos.source = SourceType::SplitBlocks;

        let mut series = read_and_clamp_series(block_dir, min_time, max_time)?;
        for entry in &series {
            index::update_stats(&mut split_meta.stats, 1, &entry.chunks);
        }
        index::write_block(&split_dir, &split_meta, &mut series)?;
        split_meta.thanos.segment_files = mimir_storage::shipper::get_segment_files(&split_dir);
        split_meta.write_to_dir(&split_dir)?;

        if verify_blocks {
            index::verify_block(&split_dir, min_time, max_time, true)
                .map_err(|err| anyhow!("block verification failed: {err}"))?;
        }

        if split_meta.stats.num_series == 0 {
            std::fs::remove_dir_all(&split_dir)?;
        } else {
            result.push(split_id);
        }

        min_time = max_time;
    }

    std::fs::remove_dir_all(block_dir)?;
    Ok(result)
}

fn read_and_clamp_series(
    block_dir: &Path,
    min_time: i64,
    max_time: i64,
) -> Result<Vec<SeriesEntry>> {
    let source = index::read_block_series(block_dir)?;
    let mut result = Vec::new();
    for mut entry in source {
        let mut chunks = Vec::new();
        for chunk in entry.chunks.drain(..) {
            if chunk.chunk.num_samples == 0
                || chunk.min_time >= max_time
                || chunk.max_time < min_time
            {
                continue;
            }
            if min_time <= chunk.min_time && chunk.max_time < max_time {
                chunks.push(chunk);
                continue;
            }
            chunks.extend(clamp_chunk(&chunk, min_time, max_time)?);
        }
        if !chunks.is_empty() {
            entry.chunks = chunks;
            result.push(entry);
        }
    }
    Ok(result)
}

fn clamp_chunk(chunk: &ChunkMeta, min_time: i64, max_time: i64) -> Result<Vec<ChunkMeta>> {
    let encoding = encoding_from_storage(chunk.chunk.encoding)?;
    let encoded = EncodedChunk::from_bytes(encoding, chunk.chunk.data.clone())?;
    let samples: Vec<DecodedSample> = decode_chunk_samples(&encoded)?
        .into_iter()
        .filter(|sample| sample.t >= min_time && sample.t < max_time)
        .collect();
    if samples.is_empty() {
        return Ok(Vec::new());
    }

    let (float_enc, hist_enc, fhist_enc) = target_encodings(chunk.chunk.encoding);
    let mut result = Vec::new();
    for encoded in encode_samples_into_chunks_with_encodings(
        &samples,
        SAMPLES_PER_CHUNK,
        float_enc,
        hist_enc,
        fhist_enc,
    )? {
        let Some(chunk) = encoded.chunk else {
            continue;
        };
        result.push(ChunkMeta {
            ref_id: 0,
            min_time: encoded.min_time,
            max_time: encoded.max_time,
            chunk: ChunkData {
                encoding: encoding_to_storage(chunk.encoding())?,
                num_samples: chunk.num_samples() as u64,
                data: chunk.as_bytes().to_vec(),
            },
        });
    }
    Ok(result)
}

fn target_encodings(encoding: ChunkEncoding) -> (Encoding, Encoding, Encoding) {
    match encoding {
        ChunkEncoding::Xor => (Encoding::Xor, Encoding::Histogram, Encoding::FloatHistogram),
        ChunkEncoding::Xor2 => (
            Encoding::Xor2,
            Encoding::Histogram,
            Encoding::FloatHistogram,
        ),
        ChunkEncoding::Histogram => (Encoding::Xor, Encoding::Histogram, Encoding::FloatHistogram),
        ChunkEncoding::HistogramSt => (
            Encoding::Xor,
            Encoding::HistogramSt,
            Encoding::FloatHistogram,
        ),
        ChunkEncoding::FloatHistogram => {
            (Encoding::Xor, Encoding::Histogram, Encoding::FloatHistogram)
        }
        ChunkEncoding::FloatHistogramSt => (
            Encoding::Xor,
            Encoding::Histogram,
            Encoding::FloatHistogramSt,
        ),
    }
}

fn encoding_from_storage(encoding: ChunkEncoding) -> Result<Encoding> {
    match encoding {
        ChunkEncoding::Xor => Ok(Encoding::Xor),
        ChunkEncoding::Histogram => Ok(Encoding::Histogram),
        ChunkEncoding::FloatHistogram => Ok(Encoding::FloatHistogram),
        ChunkEncoding::Xor2 => Ok(Encoding::Xor2),
        ChunkEncoding::HistogramSt => Ok(Encoding::HistogramSt),
        ChunkEncoding::FloatHistogramSt => Ok(Encoding::FloatHistogramSt),
    }
}

fn encoding_to_storage(encoding: Encoding) -> Result<ChunkEncoding> {
    match encoding {
        Encoding::Xor => Ok(ChunkEncoding::Xor),
        Encoding::Histogram => Ok(ChunkEncoding::Histogram),
        Encoding::FloatHistogram => Ok(ChunkEncoding::FloatHistogram),
        Encoding::Xor2 => Ok(ChunkEncoding::Xor2),
        Encoding::HistogramSt => Ok(ChunkEncoding::HistogramSt),
        Encoding::FloatHistogramSt => Ok(ChunkEncoding::FloatHistogramSt),
        other => Err(anyhow!("unsupported chunk encoding: {other:?}")),
    }
}

async fn target_blocks(bucket: &BucketClient, cfg: &SplitConfig) -> Result<Vec<Ulid>> {
    if !cfg.blocks.is_empty() {
        return cfg
            .blocks
            .iter()
            .map(|block| {
                Ulid::from_string(block).map_err(|_| {
                    anyhow!("a blockID in --blocks was invalid: {block}: ulid: bad data size when unmarshaling")
                })
            })
            .collect();
    }

    let mut blocks = Vec::new();
    for name in bucket.list_all("").await? {
        let first = name.split('/').next().unwrap_or_default();
        if let Ok(id) = Ulid::from_string(first) {
            if !blocks.contains(&id) {
                blocks.push(id);
            }
        }
    }
    Ok(blocks)
}

async fn download_meta(bucket: &BucketClient, block_id: Ulid) -> Result<BlockMeta> {
    let path = format!("{block_id}/{META_FILENAME}");
    let bytes = bucket
        .download(&path)
        .await
        .map_err(|err| anyhow!("meta.json bkt get for {block_id}: {err}"))?;
    let meta: BlockMeta = serde_json::from_slice(&bytes)?;
    if meta.version != TSDB_VERSION_1 {
        return Err(anyhow!("unexpected meta version {}", meta.version));
    }
    Ok(meta)
}

async fn split_block(bucket: &BucketClient, cfg: &SplitConfig, meta: &BlockMeta) -> Result<()> {
    let original_block_dir = cfg.output_dir.join(meta.ulid.to_string());
    download_block(bucket, meta.ulid, &original_block_dir)
        .await
        .map_err(|err| anyhow!("failed to download block: {err}"))?;
    split_local_block(
        &cfg.output_dir,
        &original_block_dir,
        meta,
        cfg.max_block_duration,
        cfg.verify_blocks,
    )?;
    Ok(())
}

async fn download_block(bucket: &BucketClient, block_id: Ulid, dest: &Path) -> Result<()> {
    std::fs::create_dir_all(dest)?;
    let prefix = block_id.to_string();
    for name in bucket.list_all(&prefix).await? {
        let rel = name
            .strip_prefix(&format!("{prefix}/"))
            .unwrap_or(name.as_str());
        if rel.is_empty() {
            continue;
        }
        let bytes = bucket.download(&name).await?;
        let path = dest.join(rel);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, bytes)?;
    }
    Ok(())
}

fn duration_millis(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

fn truncate_millis(value: i64, duration: Duration) -> i64 {
    let duration = duration_millis(duration).max(1);
    value.div_euclid(duration).saturating_mul(duration)
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    run_with_sink(ctx, None)
}

fn run_with_sink(
    ctx: &Context,
    sink: Option<std::sync::Arc<std::sync::Mutex<Vec<u8>>>>,
) -> Result<()> {
    let cfg = SplitConfig {
        blocks: ctx
            .flags("blocks")
            .iter()
            .flat_map(|value| value.split(',').map(str::to_string))
            .collect(),
        bucket_prefix: ctx.flag("bucket-prefix").to_string(),
        output_dir: PathBuf::from(ctx.flag("output.dir")),
        block_concurrency: if ctx.has("block-concurrency") {
            ctx.int("block-concurrency").max(0) as usize
        } else {
            DEFAULT_BLOCK_CONCURRENCY
        },
        full: ctx.bool("full"),
        dry_run: ctx.bool("dry-run"),
        max_block_duration: if ctx.has("max-block-duration") {
            ctx.duration("max-block-duration")
        } else {
            DEFAULT_MAX_BLOCK_DURATION
        },
        verify_blocks: ctx.bool("verify-blocks"),
    };
    cfg.validate()?;
    let bucket = standard_bucket(ctx)?;
    let base_logger = PrefixedLogger::new(ctx, Vec::new()).with_sink(sink.clone());
    block_on(async move {
        let bucket = if cfg.bucket_prefix.is_empty() {
            bucket
        } else {
            bucket.with_prefix(&cfg.bucket_prefix)
        };
        let block_ids = target_blocks(&bucket, &cfg).await?;
        for block_id in block_ids {
            let logger =
                PrefixedLogger::new(ctx, vec![("block", block_id.to_string())]).with_sink(sink.clone());
            let _ = &base_logger;
            let meta = match download_meta(&bucket, block_id).await {
                Ok(meta) => meta,
                Err(err) => {
                    logger.error(
                        "failed to read block's meta.json file",
                        &[("err", err.to_string())],
                    );
                    return Err(err);
                }
            };
            logger.info_no_msg(&[
                (
                    "block_min_time",
                    super::bucket_config::format_rfc3339_nano_ms(meta.min_time),
                ),
                (
                    "block_max_time",
                    super::bucket_config::format_rfc3339_nano_ms(meta.max_time),
                ),
            ]);
            if meta.min_time > meta.max_time {
                logger.error(
                    "block has an invalid minTime greater than maxTime",
                    &[("block", block_id.to_string())],
                );
                return Err(anyhow!("block has an invalid minTime greater than maxTime"));
            }
            let allowed_max_time = truncate_millis(meta.min_time, cfg.max_block_duration)
                .saturating_add(duration_millis(cfg.max_block_duration));
            let needs_split = meta.max_time > allowed_max_time;
            if !needs_split {
                logger.info("block does not need to be split", &[]);
                if cfg.full {
                    if cfg.dry_run {
                        logger.info("dry run: would download block", &[]);
                        continue;
                    }
                    let block_dir = cfg.output_dir.join(block_id.to_string());
                    if let Err(err) = download_block(&bucket, block_id, &block_dir).await {
                        return Err(anyhow!("failed to download block: {err}"));
                    }
                    if cfg.verify_blocks {
                        logger.info("verifying block", &[("blockID", block_id.to_string())]);
                        index::verify_block(&block_dir, meta.min_time, meta.max_time, true)
                            .map_err(|err| anyhow!("block verification failed: {err}"))?;
                    }
                }
                continue;
            }
            if cfg.dry_run {
                logger.info("dry run: would split block", &[]);
                continue;
            }
            if let Err(err) = split_block(&bucket, &cfg, &meta).await {
                logger.error(
                    "failed to split block",
                    &[("err", format!("failed while splitting block: {err}"))],
                );
                return Err(anyhow!("failed while splitting block: {err}"));
            }
            logger.info("block split successfully", &[]);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_block_time_formatting_preserves_milliseconds() {
        assert_eq!(
            super::super::bucket_config::format_rfc3339_nano_ms(1_797_334_260_001),
            "2026-12-15T11:31:00.001Z"
        );
        assert_eq!(
            super::super::bucket_config::format_rfc3339_nano_ms(1_797_334_260_000),
            "2026-12-15T11:31:00Z"
        );
    }

    #[test]
    fn split_command_logs_fractional_millisecond_min_and_max_time() {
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

        let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let ctx = Context::new(vec!["blocks".to_string(), "split".to_string()])
            .with_flag("backend", "filesystem")
            .with_flag("filesystem.dir", bucket_dir.to_str().unwrap())
            .with_flag("output.dir", output_dir.to_str().unwrap())
            .with_flag("dry-run", "true");
        run_with_sink(&ctx, Some(std::sync::Arc::clone(&sink))).unwrap();

        let logs = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let time_line = logs
            .lines()
            .find(|line| line.contains("block_min_time="))
            .unwrap_or_else(|| panic!("missing block_min_time/block_max_time log line: {logs}"));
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
}
