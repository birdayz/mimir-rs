//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/*.go.
//!
//! This module contains the stream index-header readers: symbols, sparse symbols,
//! postings offset tables and sparse postings offset tables.

pub mod encoding;
pub mod sparse_pb;
pub mod sparse_postings;
pub mod sparse_symbols;
pub mod symbols;

pub use sparse_pb as indexheaderpb;

pub mod postings;
pub use crate::indexheader::encoding::{
    Crc32Table, Decbuf, DecbufFactory, EncodingError as DecbufError,
};
pub use encoding::InMemoryDecbufFactory;
pub use postings::{
    new_postings_offsets_table_reader, PostingListOffset, PostingsOffsetsTable,
    PostingsOffsetsTableV2, CHECK_CONTEXT_EVERY_N_ITERATIONS, POSTING_LENGTH_FIELD_SIZE,
};
pub use sparse_postings::{
    sparse_postings_offsets_table_from_proto, sparse_postings_offsets_table_to_proto,
    sparse_values_from_postings_offsets_table, step_size, SparseTableOffsetsForLabel,
    TableOffsetForLabelValue,
};
pub use sparse_symbols::{
    num_sampled_symbols, sparse_symbols_from_proto, sparse_symbols_to_proto,
    sparse_values_from_symbols_table, SharedDecbufFactory, SparseSymbols, SYMBOL_FACTOR,
};
pub use symbols::{
    new_symbols_table_reader, ErrReverseSymbolsReader, ErrSymbolNotFound, SymbolsReader,
    SymbolsTable, SymbolsTableReaderV2,
};

use thiserror::Error;

/// Byte range of a posting list in an index file (Prometheus index.Range).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Range {
    pub start: i64,
    pub end: i64,
}

impl Range {
    pub const fn new(start: i64, end: i64) -> Self {
        Self { start, end }
    }
}

pub use crate::indexheader::INDEX_FORMAT_V2;

/// Errors returned by the index-header readers.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum IndexError {
    #[error("unknown or unsupported index version {0}")]
    UnknownIndexVersion(i32),

    #[error("invalid size")]
    InvalidSize,

    #[error("invalid checksum")]
    InvalidChecksum,

    #[error("invalid varint encoding")]
    InvalidVarint,

    #[error("invalid UTF-8 string in buffer")]
    InvalidUtf8,

    #[error("symbol not found: {0}")]
    SymbolNotFound(String),

    #[error("trying to read symbol at earlier position: at {at} requesting {requested}")]
    ReverseSymbolsReader { at: u32, requested: u32 },

    #[error("unknown symbol {0:?} - no symbols")]
    NoSymbolsForReverse(String),

    #[error("no symbols")]
    NoSymbols,

    #[error("unexpected key length for posting table {0}")]
    UnexpectedKeyCount(u64),

    #[error("sparse index-header sampling rate not set")]
    SparseSamplingRateNotSet,

    #[error("sparse index-header sampling rate exceeds in-mem-sampling rate")]
    SparseSamplingRateExceeds,

    #[error("sparse index-header sampling rate not compatible with in-mem-sampling rate")]
    SparseSamplingRateIncompatible,

    #[error("context canceled")]
    ContextCanceled,

    #[error("lock poisoned: {0}")]
    LockPoisoned(&'static str),

    #[error("close {what}: {source}")]
    Close {
        what: &'static str,
        source: Box<IndexError>,
    },

    #[error("{0}")]
    Other(String),
}

impl IndexError {
    pub fn is_invalid_size(&self) -> bool {
        matches!(self, IndexError::InvalidSize)
    }

    pub fn is_symbol_not_found(&self) -> bool {
        matches!(self, IndexError::SymbolNotFound(_))
    }

    pub fn is_reverse_symbols_reader(&self) -> bool {
        matches!(self, IndexError::ReverseSymbolsReader { .. })
    }

    pub fn other(msg: impl Into<String>) -> Self {
        IndexError::Other(msg.into())
    }
}

impl From<std::io::Error> for IndexError {
    fn from(value: std::io::Error) -> Self {
        IndexError::Other(value.to_string())
    }
}

impl From<&crate::indexheader::encoding::EncodingError> for IndexError {
    fn from(value: &crate::indexheader::encoding::EncodingError) -> Self {
        use crate::indexheader::encoding::EncodingError as E;
        match value {
            E::InvalidSize => IndexError::InvalidSize,
            E::InvalidChecksum => IndexError::InvalidChecksum,
            E::Context { source, .. } => source.as_ref().into(),
            E::Io(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                IndexError::InvalidSize
            }
            E::Io(err) => IndexError::Other(err.to_string()),
            E::Eof => IndexError::InvalidSize,
            other => IndexError::Other(other.to_string()),
        }
    }
}

impl From<crate::indexheader::encoding::EncodingError> for IndexError {
    fn from(value: crate::indexheader::encoding::EncodingError) -> Self {
        (&value).into()
    }
}
