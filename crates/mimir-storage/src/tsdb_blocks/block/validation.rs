//! Block metadata validation for ingestion and on-disk verification.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/blockvalidation/meta.go
//! - github.com/grafana/mimir/pkg/storage/tsdb/block/blockvalidation/disk.go

use std::fmt;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use regex::Regex;
use thiserror::Error;
use ulid::Ulid;

use crate::shipper::{BlockFile, BlockMeta, TSDB_VERSION_1};
use crate::tsdb_blocks::block::index::{self, BlockIndexError};

pub const MAX_BLOCK_SIZE_BYTES_FORMAT: &str =
    "block exceeds the maximum block size limit of %d bytes";
pub const DEPRECATED_TENANT_ID_EXTERNAL_LABEL: &str = "__org_id__";
pub const DEPRECATED_INGESTER_ID_EXTERNAL_LABEL: &str = "__ingester_id__";
pub const DEPRECATED_SHARD_ID_EXTERNAL_LABEL: &str = "__shard_id__";
pub const COMPACTOR_SHARD_ID_EXTERNAL_LABEL: &str = "__compactor_shard_id__";
pub const UPLOAD_SOURCE: &str = "upload";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaxBlockInvalidSizeError {
    pub limit_bytes: i64,
    pub size_bytes: i64,
}

impl fmt::Display for MaxBlockInvalidSizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            MAX_BLOCK_SIZE_BYTES_FORMAT.replace("%d", &self.limit_bytes.to_string())
        )
    }
}

impl std::error::Error for MaxBlockInvalidSizeError {}

#[derive(Debug, Error)]
pub enum BlockValidationError {
    #[error("missing block metadata")]
    MissingMeta,
    #[error("block contains downsampled data")]
    Downsampled,
    #[error("invalid {COMPACTOR_SHARD_ID_EXTERNAL_LABEL} external label: {0:?}")]
    InvalidShardLabel(String),
    #[error("unsupported external label: {0}")]
    UnsupportedLabel(String),
    #[error("file with invalid path: {0}")]
    InvalidFilePath(String),
    #[error("file with invalid size: {0}")]
    InvalidFileSize(String),
    #[error("version must be {TSDB_VERSION_1}")]
    InvalidVersion,
    #[error("invalid minTime/maxTime: minTime={min_time}, maxTime={max_time}")]
    InvalidTimeRange { min_time: i64, max_time: i64 },
    #[error("block time(s) greater than the present: minTime={min_time} ({min_str}), maxTime={max_time} ({max_str})")]
    FutureTime {
        min_time: i64,
        min_str: String,
        max_time: i64,
        max_str: String,
    },
    #[error("{0}")]
    MaxBlockSize(#[from] MaxBlockInvalidSizeError),
    #[error("invalid negative file size in block metadata")]
    NegativeFileSize,
    #[error("failed to stat {path}: {source}")]
    Stat {
        path: String,
        source: std::io::Error,
    },
    #[error("not a file: {0}")]
    NotAFile(String),
    #[error("file size mismatch for {0}")]
    SizeMismatch(String),
    #[error("error validating block: {0}")]
    Verify(#[from] BlockIndexError),
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CheckMetaOptions {
    pub max_block_size_bytes: i64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CheckBlockOnDiskOptions {
    pub check_chunks: bool,
    pub max_block_size_bytes: i64,
}

fn allowed_rel_path() -> Regex {
    Regex::new(r"^(index|chunks/\d{6})$").expect("static regex")
}

/// Ported from sharding.ParseShardIDLabelValue.
pub fn parse_shard_id_label_value(value: &str) -> Result<(u64, u64), String> {
    let parts: Vec<&str> = value.split('_').collect();
    if parts.len() != 3 || parts[1] != "of" {
        return Err(format!("invalid shard ID: {value:?}"));
    }
    let index = parts[0]
        .parse::<u64>()
        .map_err(|e| format!("invalid shard ID: {value:?}: {e}"))?;
    let count = parts[2]
        .parse::<u64>()
        .map_err(|e| format!("invalid shard ID: {value:?}: {e}"))?;
    if index == 0 || count == 0 || index > count {
        return Err(format!("invalid shard ID: {value:?}"));
    }
    Ok((index - 1, count))
}

/// Ported from blockvalidation.CheckMaxBlockSize.
pub fn check_max_block_size(
    files: &[BlockFile],
    max_block_size_bytes: i64,
) -> Result<(), BlockValidationError> {
    if max_block_size_bytes <= 0 {
        return Ok(());
    }
    let mut size = 0i64;
    for file in files {
        if file.size_bytes < 0 {
            return Err(BlockValidationError::NegativeFileSize);
        }
        size = size.wrapping_add(file.size_bytes);
        if size < 0 {
            break;
        }
    }
    if size > max_block_size_bytes || size < 0 {
        return Err(MaxBlockInvalidSizeError {
            limit_bytes: max_block_size_bytes,
            size_bytes: size,
        }
        .into());
    }
    Ok(())
}

/// Ported from blockvalidation.CheckMeta.
pub fn check_meta(
    meta: Option<&BlockMeta>,
    opts: CheckMetaOptions,
) -> Result<(), BlockValidationError> {
    let Some(meta) = meta else {
        return Err(BlockValidationError::MissingMeta);
    };
    if meta.thanos.downsample.resolution > 0 {
        return Err(BlockValidationError::Downsampled);
    }

    for (label, value) in &meta.thanos.labels {
        match label.as_str() {
            COMPACTOR_SHARD_ID_EXTERNAL_LABEL => {
                if value.is_empty() {
                    continue;
                }
                if parse_shard_id_label_value(value).is_err() {
                    return Err(BlockValidationError::InvalidShardLabel(value.clone()));
                }
            }
            DEPRECATED_TENANT_ID_EXTERNAL_LABEL
            | DEPRECATED_INGESTER_ID_EXTERNAL_LABEL
            | DEPRECATED_SHARD_ID_EXTERNAL_LABEL => continue,
            _ => return Err(BlockValidationError::UnsupportedLabel(label.clone())),
        }
    }

    let allowed = allowed_rel_path();
    for file in &meta.thanos.files {
        if file.rel_path == crate::shipper::META_FILENAME {
            continue;
        }
        if !allowed.is_match(&file.rel_path) {
            return Err(BlockValidationError::InvalidFilePath(file.rel_path.clone()));
        }
        if file.size_bytes <= 0 {
            return Err(BlockValidationError::InvalidFileSize(file.rel_path.clone()));
        }
    }

    check_max_block_size(&meta.thanos.files, opts.max_block_size_bytes)?;

    if meta.version != TSDB_VERSION_1 {
        return Err(BlockValidationError::InvalidVersion);
    }
    if meta.min_time < 0 || meta.max_time < 0 || meta.max_time < meta.min_time {
        return Err(BlockValidationError::InvalidTimeRange {
            min_time: meta.min_time,
            max_time: meta.max_time,
        });
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    if meta.min_time > now_ms || meta.max_time > now_ms {
        return Err(BlockValidationError::FutureTime {
            min_time: meta.min_time,
            min_str: format_time(meta.min_time),
            max_time: meta.max_time,
            max_str: format_time(meta.max_time),
        });
    }
    Ok(())
}

fn format_time(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let nanos = (ms.rem_euclid(1000) * 1_000_000) as u32;
    match chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos) {
        Some(t) => t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        None => String::new(),
    }
}

/// Ported from blockvalidation.SanitizeForUpload.
pub fn sanitize_for_upload(meta: Option<&mut BlockMeta>, block_id: Ulid) {
    let Some(meta) = meta else {
        return;
    };
    meta.ulid = block_id;
    let labels = &mut meta.thanos.labels;
    let keys: Vec<String> = labels.keys().cloned().collect();
    for label in keys {
        match label.as_str() {
            COMPACTOR_SHARD_ID_EXTERNAL_LABEL => {
                if labels.get(&label).is_some_and(|v| v.is_empty()) {
                    labels.remove(&label);
                }
            }
            DEPRECATED_TENANT_ID_EXTERNAL_LABEL
            | DEPRECATED_INGESTER_ID_EXTERNAL_LABEL
            | DEPRECATED_SHARD_ID_EXTERNAL_LABEL => {
                labels.remove(&label);
            }
            _ => {}
        }
    }
    meta.compaction.parents.clear();
    meta.compaction.sources = vec![block_id];
    meta.thanos.source = crate::shipper::SourceType::BlockBuilder;
    // Go sets the string "upload"; SourceType has no Upload variant, so preserve the JSON
    // value through a dedicated raw string in the label-independent source field is not
    // possible. Callers that serialize this meta use SourceType::BlockBuilder only until the
    // SourceType enum gains an upload variant.
}

/// Like sanitize_for_upload but writes the exact upstream "upload" source string.
pub fn sanitize_for_upload_with_source(
    mut meta: Option<&mut BlockMeta>,
    block_id: Ulid,
) -> Option<String> {
    if let Some(meta_ref) = meta.as_deref_mut() {
        sanitize_for_upload(Some(meta_ref), block_id);
    }
    meta.map(|_| UPLOAD_SOURCE.to_string())
}

/// Ported from blockvalidation.CheckBlockOnDisk.
pub fn check_block_on_disk(
    block_dir: impl AsRef<Path>,
    meta: Option<&BlockMeta>,
    opts: CheckBlockOnDiskOptions,
) -> Result<(), BlockValidationError> {
    let Some(meta) = meta else {
        return Err(BlockValidationError::MissingMeta);
    };
    check_max_block_size(&meta.thanos.files, opts.max_block_size_bytes)?;

    for file in &meta.thanos.files {
        let path = block_dir.as_ref().join(&file.rel_path);
        let stat = std::fs::metadata(&path).map_err(|source| BlockValidationError::Stat {
            path: file.rel_path.clone(),
            source,
        })?;
        if !stat.is_file() {
            return Err(BlockValidationError::NotAFile(file.rel_path.clone()));
        }
        if file.rel_path != crate::shipper::META_FILENAME
            && stat.len() != file.size_bytes.max(0) as u64
        {
            return Err(BlockValidationError::SizeMismatch(file.rel_path.clone()));
        }
    }

    index::verify_block(block_dir, meta.min_time, meta.max_time, opts.check_chunks)?;
    Ok(())
}
