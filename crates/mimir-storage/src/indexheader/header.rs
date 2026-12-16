//! Shared index-header types, configuration, errors, and reader traits.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/indexheader/header.go
//! - github.com/grafana/mimir/pkg/storage/indexheader/toc.go

use std::fmt;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::index::PostingListOffset;

/// Go: index.FormatV2 (Prometheus TSDB index version).
pub const INDEX_FORMAT_V2: i32 = 2;

pub const BINARY_FORMAT_V1: i32 = 1;
pub const BINARY_FORMAT_V2: i32 = 2;

pub const MAGIC_INDEX: u32 = 0xBAAA_D792;
pub const HEADER_LEN: usize = 4 + 1 + 1 + 8;
pub const BINARY_TOC_LEN: usize = 2 * 8 + 4;
pub const INDEX_TOC_LEN: usize = 6 * 8 + 4;
pub const INDEX_HEADER_FILENAME: &str = "index-header";
pub const INDEX_HEADER_FILENAME_V2: &str = "index-header-v2";
pub const SPARSE_INDEX_HEADER_FILENAME: &str = "sparse-index-header";
pub const INDEX_FILENAME: &str = "index";

pub const DEFAULT_LAZY_LOADING_ENABLED: bool = true;
pub const DEFAULT_LAZY_LOADING_IDLE_TIMEOUT: Duration = Duration::from_secs(60 * 60);
pub const DEFAULT_LAZY_LOADING_CONCURRENCY: i32 = 4;
pub const DEFAULT_LAZY_LOADING_CONCURRENCY_QUEUE_TIMEOUT: Duration = Duration::from_secs(5);
pub const DEFAULT_EAGER_LOADING_PERSIST_INTERVAL: Duration = Duration::from_secs(60);

/// Byte range in a TSDB block index. Mirrors prometheus/tsdb/index.Range.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Range {
    pub start: i64,
    pub end: i64,
}

impl Range {
    pub const fn new(start: i64, end: i64) -> Self {
        Self { start, end }
    }
}

/// Mirrors Go's errors.Is(err, NotFoundRangeErr) via IndexHeaderError::NotFoundRange.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexHeaderError {
    NotFoundRange,
    SymbolNotFound,
    InvalidData(String),
    Io(String),
    UnsupportedIndexVersion(i32),
    UnsupportedIndexHeaderVersion(i32),
    ChecksumMismatch { expected: u32, actual: u32 },
    Closed,
    Canceled,
    Timeout,
    GateTimeout,
    Other(String),
}

impl fmt::Display for IndexHeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFoundRange => f.write_str("range not found"),
            Self::SymbolNotFound => f.write_str("symbol not found"),
            Self::InvalidData(s) | Self::Io(s) | Self::Other(s) => f.write_str(s),
            Self::UnsupportedIndexVersion(v) => {
                write!(f, "unknown or unsupported index format version {v}")
            }
            Self::UnsupportedIndexHeaderVersion(v) => {
                write!(f, "unknown or unsupported index header format version {v}")
            }
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "invalid checksum: expected {expected:#x}, got {actual:#x}"
                )
            }
            Self::Closed => f.write_str("index-header reader is closed"),
            Self::Canceled => f.write_str("context canceled"),
            Self::GateTimeout => {
                f.write_str("failed to wait for turn: timeout waiting for concurrency gate")
            }
            Self::Timeout => f.write_str("context deadline exceeded"),
        }
    }
}

impl std::error::Error for IndexHeaderError {}

impl From<std::io::Error> for IndexHeaderError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.to_string())
    }
}

pub type Result<T> = std::result::Result<T, IndexHeaderError>;

/// Go: indexheader.Config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub max_idle_file_handles: usize,
    pub lazy_loading_enabled: bool,
    pub lazy_loading_idle_timeout: Duration,
    pub lazy_loading_concurrency: i32,
    pub lazy_loading_concurrency_queue_timeout: Duration,
    pub eager_loading_persist_interval: Duration,
    pub verify_on_load: bool,
    pub version: i32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_idle_file_handles: 1,
            lazy_loading_enabled: DEFAULT_LAZY_LOADING_ENABLED,
            lazy_loading_idle_timeout: DEFAULT_LAZY_LOADING_IDLE_TIMEOUT,
            lazy_loading_concurrency: DEFAULT_LAZY_LOADING_CONCURRENCY,
            lazy_loading_concurrency_queue_timeout: DEFAULT_LAZY_LOADING_CONCURRENCY_QUEUE_TIMEOUT,
            eager_loading_persist_interval: DEFAULT_EAGER_LOADING_PERSIST_INTERVAL,
            verify_on_load: false,
            version: BINARY_FORMAT_V1,
        }
    }
}

impl Config {
    /// Go: Config.Validate.
    pub fn validate(&self) -> Result<()> {
        if self.lazy_loading_concurrency < 0 {
            return Err(IndexHeaderError::InvalidData(
                "invalid index-header lazy loading max concurrency; must be non-negative"
                    .to_string(),
            ));
        }
        if self.version != BINARY_FORMAT_V1 && self.version != BINARY_FORMAT_V2 {
            return Err(IndexHeaderError::InvalidData(format!(
                "invalid index-header version; must be {BINARY_FORMAT_V1} or {BINARY_FORMAT_V2}: {}",
                self.version
            )));
        }
        Ok(())
    }
}

/// Go: TOCCompat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TOCCompat {
    pub index_version: i32,
    pub symbols: u64,
    pub postings_list_end: u64,
    pub postings_offset_table: u64,
}

/// Go: OnDiskIndexHeader.
#[derive(Clone, Debug)]
pub struct OnDiskIndexHeader {
    pub version: i32,
    pub path: PathBuf,
    pub info: fs::Metadata,
}

/// Go: index.SymbolsReader. Implementations require monotonically increasing symbol IDs.
pub trait SymbolsReader: Send + Sync {
    fn read(&self, offset: u32) -> Result<String>;
    fn read_batch(
        &self,
        offsets: &[u32],
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<()> {
        out_data.clear();
        out_bounds.clear();
        out_bounds.reserve(offsets.len() + 1);
        out_bounds.push(0);
        for &offset in offsets {
            let sym = self.read(offset)?;
            out_data.push_str(&sym);
            out_bounds.push(out_data.len());
        }
        Ok(())
    }
    fn close(&self) -> Result<()> {
        Ok(())
    }
}

/// Callback used by label-value scans.
pub trait LabelFilter: Send + Sync {
    fn matches(&self, value: &str) -> bool;
}

impl<F> LabelFilter for F
where
    F: Fn(&str) -> bool + Send + Sync,
{
    fn matches(&self, value: &str) -> bool {
        self(value)
    }
}

/// Go: indexheader.Reader. Methods take &self because lazy readers synchronize internally.
#[async_trait]
pub trait Reader: Send + Sync {
    async fn close(&self) -> Result<()>;
    async fn index_version(&self) -> Result<i32>;
    async fn postings_offset(&self, name: &str, value: &str) -> Result<Range>;
    async fn lookup_symbol(&self, offset: u32) -> Result<String>;
    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>>;
    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>>;
    async fn label_values_offsets_until<'cancel>(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
        cancelled: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'cancel>>,
    ) -> Result<Vec<PostingListOffset>> {
        tokio::select! {
            biased;
            _ = cancelled => Err(IndexHeaderError::Canceled),
            offsets = self.label_values_offsets(name, prefix, filter) => offsets,
        }
    }
    async fn label_names(&self) -> Result<Vec<String>>;
}

/// Positional BlockMeta helper used by index-header readers and tests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockMeta {
    pub block_id: ulid::Ulid,
    pub min_time: i64,
    pub max_time: i64,
}

/// Convenience used by tests and callers that only need the directory layout.
pub fn block_dir(parent: impl AsRef<std::path::Path>, block_id: ulid::Ulid) -> PathBuf {
    parent.as_ref().join(block_id.to_string())
}
