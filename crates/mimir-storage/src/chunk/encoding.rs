//! `pkg/storage/chunk/factory.go` chunk encoding identifiers and constructors.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/factory.go.

use mimir_tsdb::chunkenc::ChunkError;

/// Chunk encoding identifier used by Mimir's storage layer.
///
/// The numeric values are part of the on-wire/on-disk contract and must not be
/// changed: they are the Prometheus chunk encoding byte used by Mimir.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Encoding {
    PrometheusXorChunk = 4,
    PrometheusHistogramChunk = 5,
    PrometheusFloatHistogramChunk = 6,
    PrometheusXor2Chunk = 7,
    PrometheusHistogramSTChunk = 8,
    PrometheusFloatHistogramSTChunk = 9,
}

impl Encoding {
    /// Returns the Go `Encoding.String()` representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrometheusXorChunk => "PrometheusXorChunk",
            Self::PrometheusHistogramChunk => "PrometheusHistogramChunk",
            Self::PrometheusFloatHistogramChunk => "PrometheusFloatHistogramChunk",
            Self::PrometheusXor2Chunk => "PrometheusXor2Chunk",
            Self::PrometheusHistogramSTChunk => "PrometheusHistogramSTChunk",
            Self::PrometheusFloatHistogramSTChunk => "PrometheusFloatHistogramSTChunk",
        }
    }

    /// Prometheus TSDB chunk encoding byte corresponding to this Mimir encoding.
    pub const fn tsdb_encoding(self) -> mimir_tsdb::chunkenc::Encoding {
        match self {
            Self::PrometheusXorChunk => mimir_tsdb::chunkenc::Encoding::Xor,
            Self::PrometheusHistogramChunk => mimir_tsdb::chunkenc::Encoding::Histogram,
            Self::PrometheusFloatHistogramChunk => mimir_tsdb::chunkenc::Encoding::FloatHistogram,
            Self::PrometheusXor2Chunk => mimir_tsdb::chunkenc::Encoding::Xor2,
            Self::PrometheusHistogramSTChunk => mimir_tsdb::chunkenc::Encoding::HistogramSt,
            Self::PrometheusFloatHistogramSTChunk => {
                mimir_tsdb::chunkenc::Encoding::FloatHistogramSt
            }
        }
    }

    /// Maps a TSDB encoding to the Mimir encoding.
    pub const fn from_tsdb(encoding: mimir_tsdb::chunkenc::Encoding) -> Option<Self> {
        match encoding {
            mimir_tsdb::chunkenc::Encoding::Xor => Some(Self::PrometheusXorChunk),
            mimir_tsdb::chunkenc::Encoding::Histogram => Some(Self::PrometheusHistogramChunk),
            mimir_tsdb::chunkenc::Encoding::FloatHistogram => {
                Some(Self::PrometheusFloatHistogramChunk)
            }
            mimir_tsdb::chunkenc::Encoding::Xor2 => Some(Self::PrometheusXor2Chunk),
            mimir_tsdb::chunkenc::Encoding::HistogramSt => Some(Self::PrometheusHistogramSTChunk),
            mimir_tsdb::chunkenc::Encoding::FloatHistogramSt => {
                Some(Self::PrometheusFloatHistogramSTChunk)
            }
            mimir_tsdb::chunkenc::Encoding::None => None,
        }
    }

    /// Equivalent to Go `chunk.Encoding` conversion via `Encoding(v)`.
    #[inline]
    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            4 => Some(Self::PrometheusXorChunk),
            5 => Some(Self::PrometheusHistogramChunk),
            6 => Some(Self::PrometheusFloatHistogramChunk),
            7 => Some(Self::PrometheusXor2Chunk),
            8 => Some(Self::PrometheusHistogramSTChunk),
            9 => Some(Self::PrometheusFloatHistogramSTChunk),
            _ => None,
        }
    }

    /// Constructs the appropriate encoded chunk implementation.
    pub fn new_for_encoding(self) -> Result<Box<dyn crate::chunk::EncodedChunk>, ChunkError> {
        Ok(match self {
            Self::PrometheusXorChunk => Box::new(crate::chunk::PrometheusXorChunk::new()),
            Self::PrometheusHistogramChunk => {
                Box::new(crate::chunk::PrometheusHistogramChunk::new())
            }
            Self::PrometheusFloatHistogramChunk => {
                Box::new(crate::chunk::PrometheusFloatHistogramChunk::new())
            }
            Self::PrometheusXor2Chunk => Box::new(crate::chunk::PrometheusXor2Chunk::new()),
            Self::PrometheusHistogramSTChunk => {
                Box::new(crate::chunk::PrometheusHistogramSTChunk::new())
            }
            Self::PrometheusFloatHistogramSTChunk => {
                Box::new(crate::chunk::PrometheusFloatHistogramSTChunk::new())
            }
        })
    }
}

impl std::fmt::Display for Encoding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Go `chunk.NewForEncoding`.
pub fn new_for_encoding(
    encoding: Encoding,
) -> Result<Box<dyn crate::chunk::EncodedChunk>, ChunkError> {
    encoding.new_for_encoding()
}

/// Builds a chunk from a raw Mimir encoding byte, returning Go's
/// `unknown chunk encoding: %v` error text for unknown values.
pub fn new_for_encoding_id(
    encoding: u8,
) -> Result<Box<dyn crate::chunk::EncodedChunk>, crate::chunk::ChunkError> {
    match Encoding::from_u8(encoding) {
        Some(encoding) => new_for_encoding(encoding).map_err(crate::chunk::ChunkError::from),
        None => Err(crate::chunk::ChunkError::UnsupportedMessage(format!(
            "unknown chunk encoding: {encoding}"
        ))),
    }
}

impl TryFrom<u8> for Encoding {
    type Error = crate::chunk::ChunkError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_u8(value).ok_or_else(|| {
            crate::chunk::ChunkError::UnsupportedMessage(format!("unknown chunk encoding: {value}"))
        })
    }
}

impl From<Encoding> for u8 {
    fn from(value: Encoding) -> Self {
        value as u8
    }
}
