//! Error type shared by the index-header encoding port.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/encoding/encoding.go
//! and github.com/grafana/mimir/pkg/util/filepool/filepool.go.

use thiserror::Error;

use crate::bucket::BucketError;

/// Errors returned while reading or decoding index-header data.
#[derive(Debug, Error)]
pub enum EncodingError {
    #[error("invalid size")]
    InvalidSize,
    #[error("invalid checksum")]
    InvalidChecksum,
    #[error("EOF")]
    Eof,
    #[error("file handle pool is stopped")]
    PoolStopped,
    #[error("buffer full")]
    BufferFull,
    #[error("decbuf has no reader")]
    MissingReader,
    #[error("{0}")]
    Unsupported(String),
    #[error("{context}: {source}")]
    Context {
        context: String,
        #[source]
        source: Box<EncodingError>,
    },
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("{0}")]
    Message(String),
}

impl EncodingError {
    pub fn context(context: impl Into<String>, source: EncodingError) -> Self {
        Self::Context {
            context: context.into(),
            source: Box::new(source),
        }
    }

    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    pub fn is(&self, expected: &EncodingError) -> bool {
        match self {
            EncodingError::Context { source, .. } => source.is(expected),
            _ => std::mem::discriminant(self) == std::mem::discriminant(expected),
        }
    }

    pub fn is_invalid_size(&self) -> bool {
        self.is(&EncodingError::InvalidSize)
    }

    pub fn is_invalid_checksum(&self) -> bool {
        self.is(&EncodingError::InvalidChecksum)
    }

    pub fn is_pool_stopped(&self) -> bool {
        self.is(&EncodingError::PoolStopped)
    }

    pub fn is_buffer_full(&self) -> bool {
        self.is(&EncodingError::BufferFull)
    }

    pub fn is_missing_reader(&self) -> bool {
        self.is(&EncodingError::MissingReader)
    }

    pub fn is_io_eof(&self) -> bool {
        match self {
            EncodingError::Eof => true,
            EncodingError::Io(e) => e.kind() == std::io::ErrorKind::UnexpectedEof,
            EncodingError::Context { source, .. } => source.is_io_eof(),
            _ => false,
        }
    }

    pub fn is_eof(&self) -> bool {
        matches!(self, EncodingError::Eof)
            || matches!(self, EncodingError::Context { source, .. } if source.is_eof())
    }
}

pub type Result<T> = std::result::Result<T, EncodingError>;
