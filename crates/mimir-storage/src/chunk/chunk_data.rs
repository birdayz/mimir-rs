//! Query-side encoded chunk storage: either an owned TSDB chunk or received
//! bytes aliased the way Go `chunkenc.FromData` aliases them.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/prometheus_chunk.go
//! (prometheusChunk.chunk).

use std::sync::Arc;

use bytes::Bytes;
use mimir_tsdb::chunkenc::{self, Encoding};

use super::iterator::ChunkError;

/// The payload of a query-side Prometheus chunk wrapper.
#[derive(Clone, Debug)]
pub enum ChunkData {
    /// Built or mutated locally (Add*, unmarshal_from_buf, tests).
    Owned(Arc<chunkenc::EncodedChunk>),
    /// Received bytes aliased like Go chunkenc.FromData; never mutated in place.
    Shared { encoding: Encoding, bytes: Bytes },
}

impl ChunkData {
    pub fn shared(encoding: Encoding, bytes: Bytes) -> Result<Self, ChunkError> {
        if encoding == Encoding::None {
            return Err(ChunkError::Unsupported("unknown chunk encoding"));
        }
        Ok(Self::Shared { encoding, bytes })
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned(chunk) => chunk.as_bytes(),
            Self::Shared { bytes, .. } => bytes,
        }
    }

    #[inline]
    pub fn encoding(&self) -> Encoding {
        match self {
            Self::Owned(chunk) => chunk.encoding(),
            Self::Shared { encoding, .. } => *encoding,
        }
    }

    #[inline]
    pub fn num_samples(&self) -> usize {
        match self {
            Self::Owned(chunk) => chunk.num_samples(),
            Self::Shared { encoding, bytes } => chunkenc::header_num_samples(*encoding, bytes),
        }
    }

    pub fn to_tsdb(&self) -> chunkenc::EncodedChunk {
        match self {
            Self::Owned(chunk) => (**chunk).clone(),
            Self::Shared { encoding, bytes } => decode_tsdb_chunk(*encoding, bytes)
                .expect("ChunkData::Shared always has a concrete encoding"),
        }
    }

    pub(crate) fn make_mut(&mut self) -> &mut chunkenc::EncodedChunk {
        if let Self::Shared { .. } = self {
            *self = Self::Owned(Arc::new(self.to_tsdb()));
        }
        match self {
            Self::Owned(chunk) => Arc::make_mut(chunk),
            Self::Shared { .. } => unreachable!("converted to Owned above"),
        }
    }
}

impl From<Arc<chunkenc::EncodedChunk>> for ChunkData {
    fn from(chunk: Arc<chunkenc::EncodedChunk>) -> Self {
        Self::Owned(chunk)
    }
}

impl From<chunkenc::EncodedChunk> for ChunkData {
    fn from(chunk: chunkenc::EncodedChunk) -> Self {
        Self::Owned(Arc::new(chunk))
    }
}

#[cfg(test)]
#[path = "chunk_data_tests.rs"]
mod chunk_data_tests;

pub(crate) fn decode_tsdb_chunk(
    encoding: Encoding,
    buf: &[u8],
) -> Result<chunkenc::EncodedChunk, ChunkError> {
    Ok(match encoding {
        Encoding::Xor => chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(buf.to_vec())),
        Encoding::Xor2 => {
            chunkenc::EncodedChunk::Xor2(chunkenc::Xor2Chunk::from_bytes(buf.to_vec()))
        }
        Encoding::Histogram => {
            chunkenc::EncodedChunk::Histogram(chunkenc::HistogramChunk::from_bytes(buf.to_vec()))
        }
        Encoding::HistogramSt => chunkenc::EncodedChunk::HistogramSt(
            chunkenc::HistogramStChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::FloatHistogram => chunkenc::EncodedChunk::FloatHistogram(
            chunkenc::FloatHistogramChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::FloatHistogramSt => chunkenc::EncodedChunk::FloatHistogramSt(
            chunkenc::FloatHistogramStChunk::from_bytes(buf.to_vec()),
        ),
        Encoding::None => return Err(ChunkError::Unsupported("unknown chunk encoding")),
    })
}
